"""Single HTTP surface preserving the Feed and Order wire contracts."""
import asyncio
from contextlib import asynccontextmanager
import json
import threading
import time
import uuid
from urllib.parse import parse_qs, unquote

from fastapi import FastAPI, Request
from fastapi.responses import Response
from starlette.exceptions import HTTPException

from .auth import BearerAuthMiddleware, validate_optional_token, validate_token
from .config import Config
from .executors import BridgeExecutors
from .feed.requests import FEED_METHODS
from .feed.service import FeedService
from .metrics import BridgeMetrics
from .transport.pipe.client import BridgeLink, RemoteError
from service.ipc_bridge.ipc_protocol.order_queries import METHODS as ORDER_QUERIES
from .order.async_log import AsyncOrderLogger
from .order.service import OrderService


ORDER_METHODS = set(ORDER_QUERIES) | {
    "submit_order", "cancel_order", "order", "orders", "order_events", "capabilities",
    "order_events_evidence_v1", "order_events_compact_v1", "order_event_source_v1", "recovery_evidence_v1", "order_fee_evidence_v1", "health"}
MAX_BODY_BYTES = 1024 * 1024
EXIT_AUTHORITY_LOST = 75
EXIT_AUTHORITY_CONFLICT = 78


class BridgeHost:
    def __init__(self, config, on_authority_lost=None):
        self.config = config
        self.instance_id = uuid.uuid4().hex
        self.lifecycle = "STARTING"
        self.exit_code = 0
        self.on_authority_lost = on_authority_lost
        self.logger = AsyncOrderLogger(config.log_directory)
        self.metrics = BridgeMetrics(host=self)
        feed_mode, feed_worker_id = config.target_for("feed")
        order_mode, order_worker_id = config.target_for("order")
        self.feed_link = BridgeLink(config.pipe_name("feed"), "feed", config.bridge_id,
                                    None, logger=self.log,
                                    low_priority_max_pending=None,
                                    metrics=self.metrics,
                                    expected_mode=feed_mode,
                                    expected_worker_id=feed_worker_id)
        self.order_link = BridgeLink(config.pipe_name("order"), "order", config.bridge_id,
                                     config.account_id, logger=self.log,
                                     low_priority_max_pending=config.order_ipc_read_max_in_flight,
                                     metrics=self.metrics,
                                     expected_mode=order_mode,
                                     expected_worker_id=order_worker_id)
        settings = dict(
            config.settings,
            request_timeout_seconds=config.request_timeout,
            authority_lease_seconds=config.authority_lease_seconds,
            authority_check_interval_seconds=config.authority_check_interval_seconds,
        )
        self.order = OrderService(config.account_id, config.pg_config, settings,
                                  self.order_link, logger=self.log,
                                  on_authority_lost=self._handle_authority_lost,
                                  metrics=self.metrics)
        self.order_link.authorize = self.order.authorize_lease
        self.order_link.on_event = self.order.observe_remote
        self.order_link.on_gap = self.order.report_gap
        self.feed = None
        self.command_slots = threading.BoundedSemaphore(config.order_command_max_in_flight)
        self._command_slot_local = threading.local()
        self.executors = BridgeExecutors(config, command_slots=self.command_slots)

    def _handle_authority_lost(self, error_code):
        self.exit_code = (
            EXIT_AUTHORITY_CONFLICT
            if error_code in ("EXECUTOR_ALREADY_RUNNING", "EXECUTOR_HOST_MISMATCH")
            else EXIT_AUTHORITY_LOST
        )
        self.log("ERROR", "Order authority terminated; shutting down bridge",
                 error_code=error_code, exit_code=self.exit_code)
        if callable(self.on_authority_lost):
            self.on_authority_lost(error_code, self.exit_code)

    def log(self, level, message, **fields):
        levels = {"DEBUG": 10, "INFO": 20, "WARNING": 30, "ERROR": 40, "CRITICAL": 50}
        if levels.get(level, 20) >= levels[self.config.log_level]:
            self.logger(level, message, **fields)

    def start(self):
        self.logger.start()
        try:
            self.feed_link.start()
            self.order_link.start()
            self.feed = FeedService(self.feed_link.call, self.config.request_timeout,
                                    self.config.download_timeout)
            self.order.start()
            self.lifecycle = "RUNNING"
            self.log("INFO", "IPC bridge started", bridge_id=self.config.bridge_id,
                     account_id=self.config.account_id, http_port=self.config.port)
        except Exception:
            self.stop()
            raise

    def stop(self):
        self.lifecycle = "STOPPING"
        if self.feed is not None:
            self.feed.stop()
        self.order.stop()
        # Interrupt remote waiters so the durable worker can record UNKNOWN and drain.
        self.feed_link.stop()
        self.order_link.stop()
        self.order.runtime.stopped_event.wait(self.config.request_timeout + 2)
        self.executors.shutdown(wait=True)
        # Drain any DB connections returned to the pool by in-flight HTTP threads after repo.close().
        repo = getattr(self.order.runtime, "repo", None)
        close_pool = getattr(repo, "_close_pool", None)
        if callable(close_pool):
            try:
                close_pool()
            except Exception:
                pass
        self.lifecycle = "STOPPED"
        self.logger.request_stop()
        self.logger.join(2)

    def topology_state(self):
        """Return (topology, unified_mode, topology_conflict) across 7 mutually-exclusive states."""
        ord_ident = self.order_link.peer_identity()
        feed_ident = self.feed_link.peer_identity()
        ord_conn, ord_mode, ord_wid, ord_uid = ord_ident
        feed_conn, feed_mode, feed_wid, feed_uid = feed_ident
        if not ord_conn and not feed_conn:
            return "disconnected", 0, 0
        if ord_conn != feed_conn:
            return "partial", 0, 0
        if ord_mode == "legacy" and feed_mode == "legacy":
            return "dual", 0, 0
        if ord_mode == "unified" and feed_mode == "unified":
            if ord_wid == feed_wid and ord_uid == feed_uid:
                return "unified_single", 1, 0
            if ord_wid != feed_wid and ord_uid != feed_uid:
                return "unified_split", 1, 0
            return "mixed_conflict", 0, 1
        expected_ord_mode, _ = self.config.target_for("order")
        expected_feed_mode, _ = self.config.target_for("feed")
        if ord_mode == expected_ord_mode and feed_mode == expected_feed_mode:
            return "hybrid", 1, 0
        return "mixed_conflict", 0, 1

    def health(self):
        result = self.order.health()
        topology, _, _ = self.topology_state()
        _, order_worker_id = self.config.target_for("order")
        _, feed_worker_id = self.config.target_for("feed")
        result.update(http_running=self.lifecycle == "RUNNING",
                      http_lifecycle=self.lifecycle, instance_id=self.instance_id,
                      account_id=self.config.account_id, schedule_settings=self.config.settings,
                      logging=self.logger.health(), feed=self.feed_link.health(),
                      order=self.order_link.health(), executors=self.executors.health(),
                      bridge={"id": self.config.bridge_id,
                              "instance_id": self.instance_id,
                              "lifecycle": self.lifecycle,
                              "topology": topology,
                              "order_target": self.config.order_target,
                              "feed_target": self.config.feed_target,
                              "order_worker_id": order_worker_id,
                              "feed_worker_id": feed_worker_id})
        return result

    def handle(self, method, params, verb):
        if method == "health":
            if verb != "GET":
                raise RemoteError(405, "METHOD_NOT_ALLOWED", "health only accepts GET")
            if params:
                raise RemoteError(400, "INVALID_PARAMS", "health accepts no query parameters")
            return 200, self.health()
        if self.lifecycle != "RUNNING":
            raise RemoteError(503, "ORDER_STOPPING", "IPC bridge is stopping")
        if method in ORDER_METHODS:
            slot_local = getattr(self, "_command_slot_local", None)
            slot_held = (
                isinstance(slot_local, threading.local)
                and getattr(slot_local, "acquired", False) is True
            )
            command = (
                method in ("submit_order", "cancel_order")
                and verb == "POST"
                and not slot_held
            )
            if command and not self.command_slots.acquire(False):
                raise RemoteError(429, "COMMAND_CAPACITY_EXCEEDED", "command capacity reached; retry with the same id")
            try:
                return self.order.handle(method, params, verb)
            finally:
                if command:
                    self.command_slots.release()
        if method in FEED_METHODS:
            return self.feed.handle(method, params, verb)
        raise RemoteError(404, "METHOD_NOT_FOUND", "unknown method")


def json_response(status, payload, feed=False):
    body = json.dumps(payload, ensure_ascii=False, default=str if feed else None,
                      allow_nan=feed, separators=(",", ":")).encode("utf-8")
    return Response(body, status_code=status,
                    headers={"Content-Type": "application/json; charset=utf-8"})


def error_response(status, code, message):
    return json_response(status, {"error": {"code": code, "message": message}})


def create_app(config=None, host=None, on_authority_lost=None):
    config = config or Config.from_env()
    validate_token(config.token)
    metrics_token = validate_optional_token(getattr(config, "metrics_token", None))
    host = host or BridgeHost(config, on_authority_lost=on_authority_lost)
    host_executors = getattr(host, "executors", None)
    owned_executors = None
    if isinstance(host_executors, BridgeExecutors):
        executors = host_executors
    else:
        slots = getattr(host, "command_slots", None)
        if not isinstance(slots, threading.Semaphore):
            slots = None
        owned_executors = BridgeExecutors(config, command_slots=slots)
        executors = owned_executors
    metrics = getattr(host, "metrics", None)
    if metrics is None:
        metrics = BridgeMetrics(host=host, executors=executors)

    @asynccontextmanager
    async def lifespan(app):
        await asyncio.to_thread(host.start)
        try:
            yield
        finally:
            try:
                await asyncio.to_thread(host.stop)
            finally:
                if owned_executors is not None:
                    await asyncio.to_thread(owned_executors.shutdown, True)

    app = FastAPI(title="QMT IPC Bridge", lifespan=lifespan,
                  docs_url=None, redoc_url=None, openapi_url=None,
                  redirect_slashes=False)
    app.state.bridge = host
    app.state.executors = executors
    app.state.metrics = metrics

    @app.exception_handler(HTTPException)
    async def http_error(request, exc):
        return error_response(exc.status_code,
                              "METHOD_NOT_ALLOWED" if exc.status_code == 405 else "METHOD_NOT_FOUND",
                              "only GET and POST are supported" if exc.status_code == 405 else "unknown method")

    async def dispatch(request: Request):
        began, request_id = time.monotonic(), uuid.uuid4().hex
        parts = [unquote(part) for part in request.url.path.split("/") if part]
        method = parts[0] if len(parts) == 1 else None
        feed = method in FEED_METHODS and method not in ORDER_METHODS
        status = 500
        error_code = None
        lane_name = "control"
        try:
            if request.method not in ("GET", "POST"):
                raise RemoteError(405, "METHOD_NOT_ALLOWED", "only GET and POST are supported")
            if method is None:
                raise RemoteError(404, "METHOD_NOT_FOUND", "expected /{method}")
            query = request.url.query
            if request.method == "GET":
                params = {key: values[0] if len(values) == 1 else values
                          for key, values in parse_qs(query, keep_blank_values=True).items()}
            else:
                if method in ("health", "metrics", "get_history_trade_detail_data", "history_capabilities"):
                    raise RemoteError(405, "METHOD_NOT_ALLOWED", "this query only accepts GET")
                if not feed and query:
                    raise RemoteError(400, "INVALID_PARAMS", "POST query params are unsupported")
                try:
                    length = int(request.headers.get("content-length", "0"))
                except ValueError:
                    raise RemoteError(400, "INVALID_CONTENT_LENGTH", "invalid Content-Length") from None
                if length < 0:
                    raise RemoteError(413 if feed else 400,
                                      "BODY_TOO_LARGE" if feed else "INVALID_CONTENT_LENGTH",
                                      "invalid Content-Length")
                if length > MAX_BODY_BYTES:
                    raise RemoteError(413, "BODY_TOO_LARGE", "JSON body is too large")
                raw = bytearray()
                async for chunk in request.stream():
                    if len(raw) + len(chunk) > MAX_BODY_BYTES:
                        raise RemoteError(413, "BODY_TOO_LARGE", "JSON body is too large")
                    raw.extend(chunk)
                try:
                    def invalid_constant(value):
                        raise ValueError("non-finite JSON value")
                    kwargs = {} if feed else {"parse_constant": invalid_constant}
                    params = json.loads(raw.decode("utf-8"), **kwargs) if raw else {}
                except (ValueError, UnicodeDecodeError):
                    raise RemoteError(400, "INVALID_JSON", "request body must be UTF-8 JSON") from None
                if not isinstance(params, dict):
                    raise RemoteError(400, "INVALID_PARAMS", "JSON body must be an object")
            lane_name = executors.lane_for(method, request.method)
            lifecycle = getattr(host, "lifecycle", None)
            if method not in ("health", "metrics") and isinstance(lifecycle, str) and lifecycle != "RUNNING":
                raise RemoteError(503, "ORDER_STOPPING", "IPC bridge is stopping")
            if method == "metrics":
                if request.method != "GET":
                    raise RemoteError(405, "METHOD_NOT_ALLOWED", "metrics only accepts GET")
                if params:
                    raise RemoteError(400, "INVALID_PARAMS", "metrics accepts no query parameters")
                body, content_type = metrics.render_prometheus()
                status = 200
                return Response(
                    body,
                    status_code=200,
                    media_type=content_type,
                    headers={"Cache-Control": "no-store"},
                )
            if lane_name == "control":
                status, payload = host.handle(method, params, request.method)
            elif lane_name == "order_command":
                def _invoke_command():
                    slot_local = getattr(host, "_command_slot_local", None)
                    if isinstance(slot_local, threading.local):
                        previous = getattr(slot_local, "acquired", False)
                        slot_local.acquired = True
                        try:
                            return host.handle(method, params, request.method)
                        finally:
                            slot_local.acquired = previous
                    return host.handle(method, params, request.method)

                status, payload = await executors.get_lane(lane_name).run(_invoke_command)
            else:
                status, payload = await executors.get_lane(lane_name).run(
                    host.handle, method, params, request.method
                )
            return json_response(status, payload, feed=feed)
        except Exception as exc:
            if all(hasattr(exc, key) for key in ("status", "code", "message")):
                status = exc.status
                error_code = exc.code
                return error_response(status, exc.code, exc.message)
            status = 503
            error_code = "PERSISTENCE_UNAVAILABLE" if method in ORDER_METHODS else "QMT_ERROR"
            # Never expose database driver text, configuration or connection credentials.
            host.log("ERROR", "Request failed", request_id=request_id, method=method,
                     lane=lane_name, error_type=type(exc).__name__)
            return error_response(503, error_code, "bridge could not complete the request")
        finally:
            elapsed_s = max(0.0, time.monotonic() - began)
            try:
                metrics.record_http_request(
                    method=method,
                    lane=lane_name,
                    status=status,
                    error_code=error_code,
                    duration_seconds=elapsed_s,
                )
            except Exception:
                pass
            level = "DEBUG" if method in ("health", "metrics") and status < 400 else "INFO"
            host.log(level, "Request finished", request_id=request_id, method=method,
                     lane=lane_name, status=status, elapsed_ms=round(elapsed_s * 1000, 2))

    # Preserve repeated/trailing slash normalization, without FastAPI redirects.
    verbs = ["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS", "TRACE", "CONNECT"]
    app.add_api_route("/", dispatch, methods=verbs)
    app.add_api_route("/{path:path}", dispatch, methods=verbs)
    app.add_middleware(
        BearerAuthMiddleware,
        token=config.token,
        host=host,
        metrics_token=metrics_token,
        metrics=metrics,
    )
    return app
