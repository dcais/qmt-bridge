"""External-process configuration. Never bundled into a QMT strategy."""
from dataclasses import dataclass, field
import math
import os
import re

from .auth import validate_optional_token, validate_token
from .order.background import (
    DEFAULT_AUTHORITY_CHECK_INTERVAL_SECONDS,
    DEFAULT_AUTHORITY_LEASE_SECONDS,
    validate_authority_lease_settings,
)


_WORKER_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,32}$")


def parse_ipc_target(raw, env_name="QMT_BRIDGE_TARGET"):
    if not isinstance(raw, str):
        raise ValueError(f"{env_name} must be 'legacy' or 'unified:<worker_id>'")
    if raw != raw.strip():
        raise ValueError(f"{env_name} must not contain leading or trailing whitespace")
    if raw == "legacy":
        return "legacy", None
    if raw.startswith("unified:"):
        worker_id = raw[len("unified:"):]
        if _WORKER_ID_RE.fullmatch(worker_id):
            return "unified", worker_id
    raise ValueError(f"{env_name} must be 'legacy' or 'unified:<worker_id>'")


@dataclass(frozen=True)
class Config:
    host: str = "127.0.0.1"
    port: int = 8888
    bridge_id: str = "default"
    account_id: str = "66027616"
    token: str = field(default="", repr=False)
    pg_config: dict | None = field(default=None, repr=False)
    request_timeout: int = 10
    download_timeout: int = 120
    timeout_keep_alive: int = 10
    log_level: str = "INFO"
    log_directory: str = "var/log/ipc_bridge"
    settings: dict = field(default_factory=lambda: dict(
        submit_batch_size=10, cancel_batch_size=10, reconcile_batch_size=100,
        schedule_budget_ms=50, reconcile_interval_seconds=30))
    feed_workers: int = 32
    feed_max_in_flight: int = 64
    order_command_workers: int = 16
    order_command_max_in_flight: int = 128
    order_ipc_read_workers: int = 8
    order_ipc_read_max_in_flight: int = 8
    order_db_read_workers: int = 8
    order_db_read_max_in_flight: int = 16
    metrics_token: str | None = field(default=None, repr=False)
    authority_lease_seconds: float = DEFAULT_AUTHORITY_LEASE_SECONDS
    authority_check_interval_seconds: float = DEFAULT_AUTHORITY_CHECK_INTERVAL_SECONDS
    order_target: str = "legacy"
    feed_target: str = "legacy"

    def __post_init__(self):
        lane_specs = (
            ("feed_workers", "QMT_BRIDGE_FEED_WORKERS", 1, 128),
            ("feed_max_in_flight", "QMT_BRIDGE_FEED_MAX_IN_FLIGHT", 1, 128),
            ("order_command_workers", "QMT_BRIDGE_ORDER_COMMAND_WORKERS", 1, 128),
            ("order_command_max_in_flight", "QMT_BRIDGE_ORDER_COMMAND_MAX_IN_FLIGHT", 1, 512),
            ("order_ipc_read_workers", "QMT_BRIDGE_ORDER_IPC_READ_WORKERS", 1, 64),
            ("order_ipc_read_max_in_flight", "QMT_BRIDGE_ORDER_IPC_READ_MAX_IN_FLIGHT", 1, 64),
            ("order_db_read_workers", "QMT_BRIDGE_ORDER_DB_READ_WORKERS", 1, 64),
            ("order_db_read_max_in_flight", "QMT_BRIDGE_ORDER_DB_READ_MAX_IN_FLIGHT", 1, 128),
        )
        for attr, env_name, minimum, maximum in lane_specs:
            val = getattr(self, attr)
            if type(val) is not int:
                raise ValueError(env_name + " must be a positive integer")
            if not minimum <= val <= maximum:
                raise ValueError(env_name + " is outside its valid range")
        lane_pairs = (
            ("feed_workers", "feed_max_in_flight", "QMT_BRIDGE_FEED_WORKERS", "QMT_BRIDGE_FEED_MAX_IN_FLIGHT"),
            ("order_command_workers", "order_command_max_in_flight",
             "QMT_BRIDGE_ORDER_COMMAND_WORKERS", "QMT_BRIDGE_ORDER_COMMAND_MAX_IN_FLIGHT"),
            ("order_ipc_read_workers", "order_ipc_read_max_in_flight",
             "QMT_BRIDGE_ORDER_IPC_READ_WORKERS", "QMT_BRIDGE_ORDER_IPC_READ_MAX_IN_FLIGHT"),
            ("order_db_read_workers", "order_db_read_max_in_flight",
             "QMT_BRIDGE_ORDER_DB_READ_WORKERS", "QMT_BRIDGE_ORDER_DB_READ_MAX_IN_FLIGHT"),
        )
        for workers_attr, cap_attr, workers_env, cap_env in lane_pairs:
            if getattr(self, cap_attr) < getattr(self, workers_attr):
                raise ValueError(f"{cap_env} must be >= {workers_env}")
        lease_seconds, check_interval_seconds = validate_authority_lease_settings(
            self.authority_lease_seconds,
            self.authority_check_interval_seconds,
        )
        object.__setattr__(self, "authority_lease_seconds", lease_seconds)
        object.__setattr__(self, "authority_check_interval_seconds", check_interval_seconds)
        order_mode, order_wid = parse_ipc_target(self.order_target, "QMT_BRIDGE_ORDER_TARGET")
        feed_mode, feed_wid = parse_ipc_target(self.feed_target, "QMT_BRIDGE_FEED_TARGET")
        # v3-Nit-3: reject case-only worker_id collisions across order/feed targets.
        if (
            order_mode == "unified"
            and feed_mode == "unified"
            and order_wid != feed_wid
            and order_wid.lower() == feed_wid.lower()
        ):
            raise ValueError(
                "QMT_BRIDGE_ORDER_TARGET and QMT_BRIDGE_FEED_TARGET worker_id must not differ only by case"
            )

    def target_for(self, role):
        if role not in ("feed", "order"):
            raise ValueError("invalid IPC role")
        target = self.feed_target if role == "feed" else self.order_target
        if target == "legacy":
            return "legacy", None
        return "unified", target[len("unified:"):]

    def pipe_name(self, role):
        mode, worker_id = self.target_for(role)
        if mode == "legacy":
            return "\\\\.\\pipe\\qmt-bridge.{}.{}".format(self.bridge_id, role)
        return "\\\\.\\pipe\\qmt-bridge.{}.u.{}.{}".format(self.bridge_id, worker_id, role)

    @classmethod
    def from_env(cls, environ=None, dotenv_path=".env"):
        if environ is None:
            from dotenv import dotenv_values
            values = {**dotenv_values(dotenv_path), **os.environ}
        else:
            values = dict(environ)

        def value(key, default):
            return values.get("QMT_BRIDGE_" + key, default)

        def integer(key, default, maximum=2147483647):
            raw = value(key, str(default))
            if not isinstance(raw, str) or not raw.isascii() or not raw.isdecimal():
                raise ValueError("QMT_BRIDGE_" + key + " must be a positive integer")
            number = int(raw)
            if not 1 <= number <= maximum:
                raise ValueError("QMT_BRIDGE_" + key + " is outside its valid range")
            return number

        def positive_float(key, default):
            raw = value(key, str(default))
            if (
                not isinstance(raw, str)
                or not raw
                or not raw.isascii()
                or raw != raw.strip()
                or "_" in raw
            ):
                raise ValueError("QMT_BRIDGE_" + key + " must be a positive finite number")
            try:
                number = float(raw)
            except ValueError:
                raise ValueError("QMT_BRIDGE_" + key + " must be a positive finite number") from None
            if not math.isfinite(number) or number <= 0:
                raise ValueError("QMT_BRIDGE_" + key + " must be a positive finite number")
            return number

        bridge_id = value("ID", "default")
        if not isinstance(bridge_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", bridge_id):
            raise ValueError("QMT_BRIDGE_ID must contain 1..64 letters, digits, '_' or '-'")
        account = value("ACCOUNT_ID", "66027616")
        if not isinstance(account, str) or not account.strip():
            raise ValueError("QMT_BRIDGE_ACCOUNT_ID must be a nonempty string")
        if "QMT_BRIDGE_PG_SCHEMA" in values:
            raise ValueError("database schema is fixed to qmt_order")
        for unsupported_pipe_key in ("QMT_BRIDGE_ORDER_PIPE_NAME", "QMT_BRIDGE_FEED_PIPE_NAME"):
            if unsupported_pipe_key in values:
                raise ValueError(
                    f"{unsupported_pipe_key} is unsupported; use QMT_BRIDGE_ORDER_TARGET / QMT_BRIDGE_FEED_TARGET"
                )

        def ipc_target(key):
            env_name = "QMT_BRIDGE_" + key
            raw = values.get(env_name)
            # v3-Nit-3: absent or empty string normalizes to "legacy"; whitespace-only is rejected.
            if raw is None or raw == "":
                return "legacy"
            parse_ipc_target(raw, env_name)
            return raw

        order_target = ipc_target("ORDER_TARGET")
        feed_target = ipc_target("FEED_TARGET")
        pg = None
        keys = ("PG_DATABASE", "PG_USER", "PG_PASSWORD")
        if any(value(key, "") for key in keys):
            if any(not isinstance(value(key, None), str) or not value(key, "") for key in keys):
                raise ValueError("set QMT_BRIDGE_PG_DATABASE, PG_USER and PG_PASSWORD together")
            pg = {"pg_host": value("PG_HOST", "127.0.0.1"),
                  "pg_port": integer("PG_PORT", 5432, 65535),
                  "pg_database": value("PG_DATABASE", None),
                  "pg_user": value("PG_USER", None),
                  "pg_password": value("PG_PASSWORD", None), "pg_schema": "qmt_order"}
            if "QMT_BRIDGE_PG_EXECUTOR_STATEMENT_TIMEOUT_MS" in values:
                pg["pg_executor_statement_timeout_ms"] = integer(
                    "PG_EXECUTOR_STATEMENT_TIMEOUT_MS", 10000
                )
        settings = {key: integer(key.upper(), default) for key, default in
                    cls().settings.items()}
        host = value("HOST", "127.0.0.1")
        if not isinstance(host, str) or not host.strip():
            raise ValueError("QMT_BRIDGE_HOST must be nonempty")
        level = value("LOG_LEVEL", "INFO").upper()
        if level not in ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"):
            raise ValueError("invalid QMT_BRIDGE_LOG_LEVEL")
        token = validate_token(value("TOKEN", None))
        metrics_token = validate_optional_token(value("METRICS_TOKEN", None))
        return cls(host=host, port=integer("PORT", 8888, 65535),
                   bridge_id=bridge_id, account_id=account,
                   order_target=order_target, feed_target=feed_target,
                   token=token,
                   metrics_token=metrics_token, pg_config=pg,
                   request_timeout=integer("REQUEST_TIMEOUT", 10),
                   download_timeout=integer("DOWNLOAD_TIMEOUT", 120),
                   timeout_keep_alive=integer("TIMEOUT_KEEP_ALIVE", 10),
                   feed_workers=integer("FEED_WORKERS", 32, 128),
                   feed_max_in_flight=integer("FEED_MAX_IN_FLIGHT", 64, 128),
                   order_command_workers=integer("ORDER_COMMAND_WORKERS", 16, 128),
                   order_command_max_in_flight=integer("ORDER_COMMAND_MAX_IN_FLIGHT", 128, 512),
                   order_ipc_read_workers=integer("ORDER_IPC_READ_WORKERS", 8, 64),
                   order_ipc_read_max_in_flight=integer("ORDER_IPC_READ_MAX_IN_FLIGHT", 8, 64),
                   order_db_read_workers=integer("ORDER_DB_READ_WORKERS", 8, 64),
                   order_db_read_max_in_flight=integer("ORDER_DB_READ_MAX_IN_FLIGHT", 16, 128),
                   authority_lease_seconds=positive_float(
                       "AUTHORITY_LEASE_SECONDS", DEFAULT_AUTHORITY_LEASE_SECONDS
                   ),
                   authority_check_interval_seconds=positive_float(
                       "AUTHORITY_CHECK_INTERVAL_SECONDS",
                       DEFAULT_AUTHORITY_CHECK_INTERVAL_SECONDS,
                   ),
                   log_level=level, log_directory=value("LOG_DIRECTORY", "var/log/ipc_bridge"),
                   settings=settings)
