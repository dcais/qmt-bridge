"""Tests for Prometheus GET /metrics endpoint, auth scoping, zero-blocking, and telemetry."""
import asyncio
import os
from pathlib import Path
import queue
import threading
import time
from unittest.mock import patch

from fastapi.testclient import TestClient
import httpx
from prometheus_client import REGISTRY as GLOBAL_REGISTRY
from prometheus_client.parser import text_string_to_metric_families
import pytest

from service.ipc_bridge.__main__ import main
from service.ipc_bridge.app import BridgeHost, create_app
from service.ipc_bridge.auth import BearerAuthMiddleware, UNAUTHORIZED_BODY, validate_optional_token
from service.ipc_bridge.config import Config
from service.ipc_bridge.executors import CONTROL_METHODS
from service.ipc_bridge.ipc_protocol.order_common import OrderError, new_order_document
from service.ipc_bridge.ipc_protocol.winpipe import PipeDisconnected, QueueFull
from service.ipc_bridge.ipc_protocol.wire import ProtocolError
from service.ipc_bridge.metrics import BridgeMetrics, BridgeStateCollector, normalize_error_code
from service.ipc_bridge.order.async_log import AsyncOrderLogger
from service.ipc_bridge.order.runtime import OrderRuntime
from service.ipc_bridge.qmt_runtime.executor import QmtRuntime
from service.ipc_bridge.transport.pipe.client import BridgeLink, RemoteError


PRIMARY_TOKEN = "primary-metrics-test-token-0123456789abcdef"
METRICS_TOKEN = "readonly-metrics-only-token-fedcba9876543210"
OTHER_TOKEN = "other-invalid-token-11223344556677889900aabb"


def _parse_metrics(text):
    """Parse Prometheus exposition text into {metric_name: {frozenset(labels): value}}."""
    parsed = {}
    for family in text_string_to_metric_families(text):
        for sample in family.samples:
            key = frozenset(sample.labels.items())
            parsed.setdefault(sample.name, {})[key] = sample.value
    return parsed


def _metric_value(parsed, name, **labels):
    return parsed.get(name, {}).get(frozenset(labels.items()))


def _make_stub_bridge_host(tmp_path, *, metrics_token=None, **cfg_kwargs):
    cfg = Config(
        bridge_id="test_metrics",
        account_id="66027616",
        token=PRIMARY_TOKEN,
        metrics_token=metrics_token,
        log_directory=str(tmp_path),
        **cfg_kwargs,
    )
    host = BridgeHost(cfg)
    captured_logs = []

    def stub_log(level, message, **fields):
        captured_logs.append((level, message, fields))

    host.log = stub_log
    host.logger.start = lambda: None
    host.logger.request_stop = lambda: None
    host.logger.join = lambda _t=None: True
    host.feed_link.start = lambda: None
    host.order_link.start = lambda: None
    host.order.start = lambda: None
    host.feed_link.stop = lambda: None
    host.order_link.stop = lambda: None
    host.order.stop = lambda: None
    host.order.runtime.stopped_event.set()
    return cfg, host, captured_logs


# ---------------------------------------------------------------------------
# 1. GET /metrics HTTP contract, headers, verb/query validation, DEBUG logging
# ---------------------------------------------------------------------------


def test_metrics_http_contract_headers_and_debug_logging(tmp_path):
    cfg, host, logs = _make_stub_bridge_host(tmp_path)
    headers = {"Authorization": f"Bearer {PRIMARY_TOKEN}"}

    with TestClient(create_app(cfg, host)) as client:
        r = client.get("/metrics", headers=headers)
        assert r.status_code == 200
        assert r.headers.get("cache-control") == "no-store"
        assert r.headers.get("content-type") == "text/plain; version=0.0.4; charset=utf-8"
        parsed = _parse_metrics(r.text)
        assert _metric_value(parsed, "qmt_bridge_accepting_orders") == 0.0
        assert _metric_value(parsed, "qmt_bridge_ipc_connected", role="feed") == 0.0
        assert _metric_value(parsed, "qmt_bridge_ipc_connected", role="order") == 0.0
        assert _metric_value(parsed, "qmt_bridge_log_dropped_total") == 0.0
        assert _metric_value(parsed, "qmt_bridge_lane_capacity", lane="order_command") == 128.0

        # Query parameters are rejected with 400.
        r_query = client.get("/metrics?foo=1", headers=headers)
        assert r_query.status_code == 400
        assert r_query.json()["error"]["code"] == "INVALID_PARAMS"

        r_blank_query = client.get("/metrics?empty=", headers=headers)
        assert r_blank_query.status_code == 400
        assert r_blank_query.json()["error"]["code"] == "INVALID_PARAMS"

        # Non-GET verbs are rejected with 405.
        for verb in ("post", "put", "delete", "patch", "head", "options"):
            resp = getattr(client, verb)("/metrics", headers=headers)
            assert resp.status_code == 405, f"{verb} /metrics should return 405"
            if verb != "head":
                assert resp.json()["error"]["code"] == "METHOD_NOT_ALLOWED"

        # Second scrape observes HTTP counters for the previous /metrics calls.
        r2 = client.get("/metrics", headers=headers)
        assert r2.status_code == 200
        parsed2 = _parse_metrics(r2.text)
        assert _metric_value(
            parsed2,
            "qmt_bridge_http_requests_total",
            method="metrics",
            lane="control",
            status="200",
            error_code="NONE",
        ) == 1.0
        assert _metric_value(
            parsed2,
            "qmt_bridge_http_requests_total",
            method="metrics",
            lane="control",
            status="400",
            error_code="INVALID_PARAMS",
        ) == 2.0
        assert _metric_value(
            parsed2,
            "qmt_bridge_http_requests_total",
            method="metrics",
            lane="control",
            status="405",
            error_code="METHOD_NOT_ALLOWED",
        ) == 6.0

    # Successful /metrics requests log at DEBUG; 400/405 log at INFO.
    metrics_logs = [
        (lvl, fields)
        for lvl, msg, fields in logs
        if msg == "Request finished" and fields.get("method") == "metrics"
    ]
    assert any(lvl == "DEBUG" and f["status"] == 200 for lvl, f in metrics_logs)
    assert all(lvl == "DEBUG" for lvl, f in metrics_logs if f["status"] == 200)
    assert any(lvl == "INFO" and f["status"] == 400 for lvl, f in metrics_logs)
    assert "metrics" in CONTROL_METHODS


def test_metrics_accessible_during_starting_and_stopping_lifecycle(tmp_path):
    cfg, host, _ = _make_stub_bridge_host(tmp_path)
    app = create_app(cfg, host)
    headers = {"Authorization": f"Bearer {PRIMARY_TOKEN}"}

    for state in ("STARTING", "STOPPING"):
        host.lifecycle = state
        transport = httpx.ASGITransport(app=app)

        async def _scrape():
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                return await client.get("/metrics", headers=headers)

        r = asyncio.run(_scrape())
        assert r.status_code == 200
        assert r.headers.get("cache-control") == "no-store"


def test_isolated_registry_does_not_pollute_global_registry(tmp_path):
    before_names = {m.name for m in GLOBAL_REGISTRY.collect()}
    cfg1, host1, _ = _make_stub_bridge_host(tmp_path / "a")
    cfg2, host2, _ = _make_stub_bridge_host(tmp_path / "b")
    assert host1.metrics.registry is not host2.metrics.registry
    assert host1.metrics.registry is not GLOBAL_REGISTRY
    after_names = {m.name for m in GLOBAL_REGISTRY.collect()}
    assert after_names == before_names
    assert not any(name.startswith("qmt_bridge_") for name in after_names)


# ---------------------------------------------------------------------------
# 2. Authentication & QMT_BRIDGE_METRICS_TOKEN least-privilege enforcement
# ---------------------------------------------------------------------------


def test_metrics_auth_requires_token_and_enforces_metrics_token_scope(tmp_path):
    cfg, host, logs = _make_stub_bridge_host(tmp_path, metrics_token=METRICS_TOKEN)
    order_calls = []
    host.order.handle = lambda method, params, verb: (
        order_calls.append((method, params, verb)) or (200, {"ok": True})
    )
    app = create_app(cfg, host)

    primary_headers = {"Authorization": f"Bearer {PRIMARY_TOKEN}"}
    metrics_headers = {"Authorization": f"Bearer {METRICS_TOKEN}"}
    bad_headers = {"Authorization": f"Bearer {OTHER_TOKEN}"}

    with TestClient(app) as client:
        # Unauthenticated /metrics -> 401.
        r_no_auth = client.get("/metrics")
        assert r_no_auth.status_code == 401
        assert r_no_auth.headers.get("www-authenticate") == "Bearer"
        assert r_no_auth.content == UNAUTHORIZED_BODY

        # Wrong token -> 401.
        assert client.get("/metrics", headers=bad_headers).status_code == 401
        # Malformed header -> 401.
        assert client.get("/metrics", headers={"Authorization": "Basic abc"}).status_code == 401
        # Duplicate Authorization headers -> 401.
        assert client.get(
            "/metrics",
            headers=[
                ("Authorization", f"Bearer {METRICS_TOKEN}"),
                ("Authorization", f"Bearer {METRICS_TOKEN}"),
            ],
        ).status_code == 401

        # Dedicated QMT_BRIDGE_METRICS_TOKEN can scrape GET /metrics.
        r_ro = client.get("/metrics", headers=metrics_headers)
        assert r_ro.status_code == 200
        assert r_ro.headers.get("cache-control") == "no-store"

        # Primary QMT_BRIDGE_TOKEN can also scrape GET /metrics.
        r_primary = client.get("/metrics", headers=primary_headers)
        assert r_primary.status_code == 200

        # QMT_BRIDGE_METRICS_TOKEN is strictly rejected on ALL non-(GET /metrics) requests.
        forbidden_calls = [
            ("GET", "/health", None),
            ("POST", "/submit_order", {"client_order_id": "cid-1"}),
            ("POST", "/cancel_order", {"cancel_request_id": "kid-1"}),
            ("GET", "/positions", None),
            ("GET", "/get_positions", None),
            ("GET", "/account", None),
            ("GET", "/orders", None),
            ("GET", "/get_full_tick", None),
            ("POST", "/metrics", {}),
            ("GET", "/metrics/", None),
            ("GET", "//metrics", None),
            ("GET", "/METRICS", None),
            ("HEAD", "/metrics", None),
            ("GET", "/metrics/../health", None),
            ("GET", "/%6detrics", None),
        ]
        for verb, path, body in forbidden_calls:
            if verb == "POST":
                resp = client.post(path, json=body, headers=metrics_headers)
            elif verb == "HEAD":
                resp = client.head(path, headers=metrics_headers)
            else:
                resp = client.get(path, headers=metrics_headers)
            assert resp.status_code == 401, f"{verb} {path} must reject QMT_BRIDGE_METRICS_TOKEN with 401"
            assert resp.headers.get("www-authenticate") == "Bearer"
            if verb == "HEAD":
                assert resp.content == b""
            else:
                assert resp.content == UNAUTHORIZED_BODY

        assert order_calls == []

        # Verify auth failure metrics breakdown by low-cardinality reason.
        r_after = client.get("/metrics", headers=metrics_headers)
        assert r_after.status_code == 200
        parsed = _parse_metrics(r_after.text)
        assert _metric_value(parsed, "qmt_bridge_auth_failures_total", reason="missing_header") == 1.0
        assert _metric_value(parsed, "qmt_bridge_auth_failures_total", reason="invalid_token") == 1.0
        assert _metric_value(parsed, "qmt_bridge_auth_failures_total", reason="malformed_header") == 1.0
        assert _metric_value(parsed, "qmt_bridge_auth_failures_total", reason="duplicate_header") == 1.0
        assert (
            _metric_value(parsed, "qmt_bridge_auth_failures_total", reason="insufficient_scope")
            == float(len(forbidden_calls))
        )

        # Ensure neither token leaks in repr, /health, /metrics, or logs.
        health_resp = client.get("/health", headers=primary_headers)
        assert health_resp.status_code == 200
        for secret in (PRIMARY_TOKEN, METRICS_TOKEN, OTHER_TOKEN):
            assert secret not in repr(cfg)
            assert secret not in health_resp.text
            assert secret not in r_after.text
            assert secret not in str(logs)


@pytest.mark.parametrize(
    "bad_metrics_token",
    [
        "short-token-31-chars-0123456789",
        " " * 32,
        "abc def-0123456789abcdef0123456789",
        "abc\tdef-0123456789abcdef0123456789",
        "non-ascii-\u4e2d\u6587-0123456789abcdef012345",
        "ctrl-\x00-0123456789abcdef0123456789abc",
    ],
)
def test_invalid_metrics_token_fails_closed_at_startup(tmp_path, monkeypatch, bad_metrics_token):
    with pytest.raises(ValueError) as exc_info:
        Config.from_env({
            "QMT_BRIDGE_TOKEN": PRIMARY_TOKEN,
            "QMT_BRIDGE_METRICS_TOKEN": bad_metrics_token,
        })
    assert "QMT_BRIDGE_METRICS_TOKEN" in str(exc_info.value)
    assert bad_metrics_token not in str(exc_info.value)

    with pytest.raises(ValueError):
        validate_optional_token(bad_metrics_token)

    with patch("service.ipc_bridge.app.BridgeHost") as mock_host, pytest.raises(ValueError):
        create_app(Config(token=PRIMARY_TOKEN, metrics_token=bad_metrics_token))
    mock_host.assert_not_called()

    with pytest.raises(ValueError):
        BearerAuthMiddleware(lambda *a: None, token=PRIMARY_TOKEN, metrics_token=bad_metrics_token)

    if "\x00" not in bad_metrics_token:
        monkeypatch.chdir(tmp_path)
        Path(".env.staging").write_text(
            f"QMT_BRIDGE_ID=staging\nQMT_BRIDGE_TOKEN={PRIMARY_TOKEN}\n",
            encoding="utf-8",
        )
        with patch.dict(os.environ, {"QMT_BRIDGE_METRICS_TOKEN": bad_metrics_token}, clear=True), \
                patch("service.ipc_bridge.app.create_app") as mock_create, \
                patch("uvicorn.run") as mock_run, \
                pytest.raises(ValueError, match="QMT_BRIDGE_METRICS_TOKEN"):
            main(["--env-file", ".env.staging"])
        mock_create.assert_not_called()
        mock_run.assert_not_called()


def test_empty_or_absent_metrics_token_is_disabled():
    assert validate_optional_token(None) is None
    assert validate_optional_token("") is None
    cfg_none = Config.from_env({"QMT_BRIDGE_TOKEN": PRIMARY_TOKEN})
    assert cfg_none.metrics_token is None
    cfg_empty = Config.from_env({"QMT_BRIDGE_TOKEN": PRIMARY_TOKEN, "QMT_BRIDGE_METRICS_TOKEN": ""})
    assert cfg_empty.metrics_token is None


# ---------------------------------------------------------------------------
# 3. Core Zero-Blocking Test: admission_lock held + saturated lanes
# ---------------------------------------------------------------------------


def test_metrics_zero_blocking_while_admission_lock_held(tmp_path):
    cfg, host, _ = _make_stub_bridge_host(tmp_path)
    host.lifecycle = "RUNNING"

    # Guard against any accidental DB or IPC call during /metrics collection.
    class _ForbiddenRepo:
        def __getattr__(self, name):
            raise AssertionError(f"GET /metrics must never access repository.{name}")

    host.order.runtime.repo = _ForbiddenRepo()
    host.order_link.call = lambda *a, **kw: (_ for _ in ()).throw(
        AssertionError("GET /metrics must never invoke order_link.call")
    )
    host.feed_link.call = lambda *a, **kw: (_ for _ in ()).throw(
        AssertionError("GET /metrics must never invoke feed_link.call")
    )

    lock_acquired = threading.Event()
    release_lock = threading.Event()

    def hold_admission_lock():
        with host.order.runtime.admission_lock:
            lock_acquired.set()
            release_lock.wait(2.0)

    holder = threading.Thread(target=hold_admission_lock, daemon=True)
    holder.start()
    assert lock_acquired.wait(1.0)

    app = create_app(cfg, host)
    headers = {"Authorization": f"Bearer {PRIMARY_TOKEN}"}

    async def concurrent_scrapes():
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test", headers=headers) as client:
            async def one_scrape():
                t0 = time.monotonic()
                resp = await client.get("/metrics")
                return resp, time.monotonic() - t0

            return await asyncio.gather(*(one_scrape() for _ in range(10)))

    try:
        results = asyncio.run(concurrent_scrapes())
        for resp, elapsed in results:
            assert resp.status_code == 200
            assert resp.headers.get("cache-control") == "no-store"
            assert elapsed < 0.1, f"GET /metrics took {elapsed:.4f}s while admission_lock was held"
            parsed = _parse_metrics(resp.text)
            assert _metric_value(parsed, "qmt_bridge_accepting_orders") == 0.0
    finally:
        release_lock.set()
        holder.join(2.0)


def test_metrics_zero_blocking_when_all_business_lanes_saturated(tmp_path):
    cfg = Config(
        bridge_id="test_sat",
        token=PRIMARY_TOKEN,
        log_directory=str(tmp_path),
        feed_workers=1,
        feed_max_in_flight=1,
        order_command_workers=1,
        order_command_max_in_flight=1,
        order_ipc_read_workers=1,
        order_ipc_read_max_in_flight=1,
        order_db_read_workers=1,
        order_db_read_max_in_flight=1,
    )
    host = BridgeHost(cfg)
    host.lifecycle = "RUNNING"
    gate = threading.Event()
    entered = {"feed": 0, "order_command": 0, "order_ipc_read": 0, "order_db_read": 0}
    entered_lock = threading.Lock()

    def blocked_handle(method, params, verb):
        lane = host.executors.lane_for(method, verb)
        if lane in entered:
            with entered_lock:
                entered[lane] += 1
            gate.wait(3.0)
        return 200, {"method": method}

    host.handle = blocked_handle
    app = create_app(cfg, host)
    headers = {"Authorization": f"Bearer {PRIMARY_TOKEN}"}

    async def scenario():
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test", headers=headers) as client:
            tasks = [
                asyncio.create_task(client.get("/get_full_tick")),
                asyncio.create_task(client.post("/submit_order", json={})),
                asyncio.create_task(client.get("/account")),
                asyncio.create_task(client.get("/orders")),
            ]
            deadline = time.monotonic() + 3.0
            while True:
                with entered_lock:
                    if all(v == 1 for v in entered.values()):
                        break
                assert time.monotonic() < deadline
                await asyncio.sleep(0.005)

            # Trigger 1 rejection on feed lane.
            rej = await client.get("/get_sector_list")
            assert rej.status_code == 429

            # GET /metrics runs on control lane and completes immediately.
            t0 = time.monotonic()
            m_resp = await client.get("/metrics")
            elapsed = time.monotonic() - t0
            assert m_resp.status_code == 200
            assert elapsed < 0.1
            parsed = _parse_metrics(m_resp.text)
            for lane in ("feed", "order_command", "order_ipc_read", "order_db_read"):
                assert _metric_value(parsed, "qmt_bridge_lane_active", lane=lane) == 1.0
                assert _metric_value(parsed, "qmt_bridge_lane_capacity", lane=lane) == 1.0
            assert _metric_value(parsed, "qmt_bridge_lane_rejected_total", lane="feed") == 1.0

            gate.set()
            await asyncio.gather(*tasks)

    try:
        asyncio.run(scenario())
    finally:
        gate.set()
        host.executors.shutdown(wait=True)


# ---------------------------------------------------------------------------
# 4. High-Cardinality Protection Test
# ---------------------------------------------------------------------------


def test_unknown_paths_and_error_codes_fold_to_low_cardinality_labels(tmp_path):
    cfg, host, _ = _make_stub_bridge_host(tmp_path)
    original_handle = host.handle

    def custom_handle(method, params, verb):
        if method == "order":
            raise RemoteError(400, "UNLISTED_DYNAMIC_ERR_98765", "boom")
        return original_handle(method, params, verb)

    host.handle = custom_handle
    headers = {"Authorization": f"Bearer {PRIMARY_TOKEN}"}

    dynamic_paths = [
        "/foo/12345-uuid",
        "/foo/67890-uuid",
        "/submit_order/client-oid-abc",
        "/nonexistent_probe_alpha",
        "/nonexistent_probe_beta",
        "/600000.SH/ticks",
    ]
    with TestClient(create_app(cfg, host)) as client:
        for path in dynamic_paths:
            resp = client.get(path, headers=headers)
            assert resp.status_code == 404

        err_resp = client.get("/order", headers=headers)
        assert err_resp.status_code == 400
        assert err_resp.json()["error"]["code"] == "UNLISTED_DYNAMIC_ERR_98765"

        metrics_resp = client.get("/metrics", headers=headers)
        assert metrics_resp.status_code == 200
        body = metrics_resp.text

    for forbidden in (
        "12345-uuid",
        "67890-uuid",
        "client-oid-abc",
        "nonexistent_probe_alpha",
        "nonexistent_probe_beta",
        "600000.SH",
        "UNLISTED_DYNAMIC_ERR_98765",
    ):
        assert forbidden not in body

    parsed = _parse_metrics(body)
    assert _metric_value(
        parsed,
        "qmt_bridge_http_requests_total",
        method="UNKNOWN",
        lane="control",
        status="404",
        error_code="METHOD_NOT_FOUND",
    ) == float(len(dynamic_paths))
    assert _metric_value(
        parsed,
        "qmt_bridge_http_requests_total",
        method="order",
        lane="order_db_read",
        status="400",
        error_code="OTHER",
    ) == 1.0


# ---------------------------------------------------------------------------
# 5. IPC, Heartbeat, Order Authority, Admission Lock Wait, Logger Telemetry
# ---------------------------------------------------------------------------


def test_ipc_link_heartbeat_call_disconnect_and_gap_telemetry():
    metrics = BridgeMetrics()

    class _DummyEndpoint:
        def __init__(self):
            self.sent = []
            self.closed = False

        def send(self, frame):
            self.sent.append(frame)

        def close(self):
            self.closed = True

    link = BridgeLink("pipe-test", "order", "stg", "66027616", metrics=metrics, low_priority_max_pending=4)
    link._endpoint = _DummyEndpoint()

    # Hello + Heartbeat with qmt_ms, authority_ready, seen_count.
    link._frame({
        "type": "hello",
        "protocol": 1,
        "role": "order",
        "bridge_id": "stg",
        "account_id": "66027616",
        "boot_id": "boot-1",
    })
    assert link.session_id is not None
    link._frame({
        "type": "heartbeat",
        "session_id": link.session_id,
        "boot_id": "boot-1",
        "ready": True,
        "authority_ready": True,
        "qmt_ms": 12.5,
        "gap": False,
        "seen_count": 42,
    })

    assert link.peer_qmt_ms == 12.5
    assert link.peer_authority_ready is True
    assert link.peer_seen_count == 42

    # health() public schema remains unchanged (does not inject peer_qmt_ms).
    health = link.health()
    assert "peer_qmt_ms" not in health
    assert health["seen_count"] == 42

    snap = link.metrics_snapshot()
    assert snap["connected"] is True
    assert snap["ready"] is True
    assert snap["execution_ready"] is True
    assert snap["peer_qmt_ms"] == 12.5
    assert snap["peer_authority_ready"] is True
    assert set(snap["queues"].keys()) == {"pending", "pending_low", "outgoing_high", "outgoing_low", "events"}

    # Successful IPC call (respond from background thread).
    def responder():
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            try:
                _sess, req = link._outgoing_low.get(timeout=0.05)
                link._frame({
                    "type": "result",
                    "session_id": link.session_id,
                    "boot_id": "boot-1",
                    "request_id": req["request_id"],
                    "status": 200,
                    "payload": {"ok": True},
                })
                return
            except queue.Empty:
                continue

    t = threading.Thread(target=responder, daemon=True)
    t.start()
    assert link.call("order.query", {}, timeout=1.0, priority="low") == {"ok": True}
    t.join(2.0)

    # Timeout IPC call.
    with pytest.raises(RemoteError) as exc_to:
        link.call("order.submit", {}, timeout=0.02, priority="high")
    assert exc_to.value.code == "QMT_TIMEOUT"

    # Gap with retry should only increment counter once.
    gap_attempts = []

    def flaky_gap(reason):
        gap_attempts.append(reason)
        if len(gap_attempts) == 1:
            raise RuntimeError("db temporarily down")

    link.on_gap = flaky_gap
    link._mark_gap("QMT_EVENT_GAP")
    link._mark_gap("QMT_EVENT_GAP", _retry=True)
    assert len(gap_attempts) == 2

    # Disconnect clears peer_qmt_ms / peer_authority_ready and records disconnect + gap.
    link._disconnect(PipeDisconnected("pipe broken"))
    assert link.peer_qmt_ms is None
    assert link.peer_authority_ready is None

    # Exercise QueueFull, ProtocolError, and EOFError disconnect reasons explicitly.
    for exc in (QueueFull("outbox full"), ProtocolError("bad frame"), EOFError("pipe closed")):
        link._endpoint = _DummyEndpoint()
        link._disconnect(exc)

    # Not-ready call records outcome="not_ready".
    with pytest.raises(RemoteError) as exc_nr:
        link.call("order.submit", {}, timeout=1.0, priority="high")
    assert exc_nr.value.code == "EXECUTOR_NOT_READY"

    body, _ = metrics.render_prometheus()
    parsed = _parse_metrics(body.decode("utf-8"))
    assert _metric_value(parsed, "qmt_bridge_ipc_call_duration_seconds_count", role="order", priority="low", outcome="ok") == 1.0
    assert _metric_value(parsed, "qmt_bridge_ipc_call_duration_seconds_count", role="order", priority="high", outcome="timeout") == 1.0
    assert _metric_value(parsed, "qmt_bridge_ipc_call_duration_seconds_count", role="order", priority="high", outcome="not_ready") == 1.0
    assert _metric_value(parsed, "qmt_bridge_ipc_disconnects_total", role="order", reason="PipeDisconnected") == 1.0
    assert _metric_value(parsed, "qmt_bridge_ipc_disconnects_total", role="order", reason="QueueFull") == 1.0
    assert _metric_value(parsed, "qmt_bridge_ipc_disconnects_total", role="order", reason="ProtocolError") == 1.0
    assert _metric_value(parsed, "qmt_bridge_ipc_disconnects_total", role="order", reason="EOFError") == 1.0
    assert _metric_value(parsed, "qmt_bridge_ipc_disconnects_total", role="order", reason="OTHER") is None
    assert _metric_value(parsed, "qmt_bridge_ipc_gaps_total", role="order", reason="QMT_EVENT_GAP") == 1.0
    assert _metric_value(parsed, "qmt_bridge_ipc_gaps_total", role="order", reason="IPC_DISCONNECTED") == 1.0


def test_authority_check_and_admission_lock_wait_and_collector_full_gauges(tmp_path):
    cfg, host, _ = _make_stub_bridge_host(tmp_path)
    metrics = host.metrics

    # Populate in-memory order background sample & grant + peer heartbeat to verify all collector gauges.
    bg = host.order.runtime.background
    now = host.order.runtime.clock()
    host.order.runtime.last_tick = now
    host.order.runtime.recovery_complete = True
    bg.db_ready = True
    bg.grant = ("inst-1", 7, now + 0.65)
    bg.sample = {"ready": True, "unknown_order_count": 3, "pending_count": 11}
    bg.overflows = 2

    # Populate order_link heartbeat so qmt_tick_duration_seconds & heartbeat_age appear.
    host.order_link.session_id = "sess-1"
    host.order_link.boot_id = "boot-1"
    host.order_link._frame({
        "type": "heartbeat",
        "session_id": "sess-1",
        "boot_id": "boot-1",
        "ready": True,
        "authority_ready": True,
        "qmt_ms": 18.0,
        "gap": False,
        "seen_count": 5,
    })

    # Overflow a tiny AsyncOrderLogger to verify qmt_bridge_log_dropped_total.
    tiny_logger = AsyncOrderLogger(str(tmp_path), capacity=1)
    assert tiny_logger("INFO", "first") is True
    assert tiny_logger("INFO", "dropped-1") is False
    assert tiny_logger("INFO", "dropped-2") is False
    host.logger = tiny_logger

    body, _ = metrics.render_prometheus()
    parsed = _parse_metrics(body.decode("utf-8"))
    assert _metric_value(parsed, "qmt_bridge_accepting_orders") == 1.0
    assert _metric_value(parsed, "qmt_bridge_executor_owned") == 1.0
    assert _metric_value(parsed, "qmt_bridge_recovery_complete") == 1.0
    assert _metric_value(parsed, "qmt_bridge_database_available") == 1.0
    rem = _metric_value(parsed, "qmt_bridge_authority_remaining_seconds")
    assert rem is not None and 0.0 < rem <= 0.75
    assert _metric_value(parsed, "qmt_bridge_order_unknown_count") == 3.0
    assert _metric_value(parsed, "qmt_bridge_order_pending_count") == 11.0
    assert _metric_value(parsed, "qmt_bridge_observation_overflows_total") == 2.0
    for qname in ("cancel", "submit", "prepare", "query", "results", "observations"):
        assert _metric_value(parsed, "qmt_bridge_order_background_queue_depth", queue=qname) == 0.0
    assert _metric_value(parsed, "qmt_bridge_ipc_connected", role="order") == 1.0
    assert _metric_value(parsed, "qmt_bridge_ipc_ready", role="order") == 1.0
    assert _metric_value(parsed, "qmt_bridge_ipc_execution_ready", role="order") == 1.0
    assert _metric_value(parsed, "qmt_bridge_ipc_heartbeat_age_seconds", role="order") is not None
    assert _metric_value(parsed, "qmt_bridge_qmt_tick_duration_seconds", role="order") == pytest.approx(0.018, abs=1e-6)
    for qname in ("pending", "pending_low", "outgoing_high", "outgoing_low", "events"):
        assert _metric_value(parsed, "qmt_bridge_ipc_queue_depth", role="order", queue=qname) == 0.0
    assert _metric_value(parsed, "qmt_bridge_log_dropped_total") == 2.0


def test_order_background_authority_check_records_ok_timeout_and_error():
    metrics = BridgeMetrics()

    class _Adapter:
        execution_ready = True

    class _Repo:
        def __init__(self):
            self.step = 0
            self.closed = False

        def acquire_executor(self, instance_id, host_id):
            return {"epoch": 1}

        def check_executor(self):
            self.step += 1
            if self.step == 1:
                return True
            if self.step == 2:
                raise OrderError(503, "EXECUTOR_CHECK_TIMEOUT", "timeout")
            raise OrderError(503, "EXECUTOR_LOCK_LOST", "lost")

        def close(self):
            self.closed = True

    runtime = OrderRuntime(
        {},
        None,
        "66027616",
        repository=_Repo(),
        adapter=_Adapter(),
        settings={
            "authority_check_max_timeouts": 3,
            "authority_lease_seconds": 0.75,
            "authority_check_interval_seconds": 0.15,
        },
        metrics=metrics,
    )
    runtime.background.schema_ready.set()
    runtime.background._authority()

    body, _ = metrics.render_prometheus()
    parsed = _parse_metrics(body.decode("utf-8"))
    assert _metric_value(parsed, "qmt_bridge_authority_check_duration_seconds_count", outcome="ok") == 1.0
    assert _metric_value(parsed, "qmt_bridge_authority_check_duration_seconds_count", outcome="timeout") == 1.0
    assert _metric_value(parsed, "qmt_bridge_authority_check_duration_seconds_count", outcome="error") == 1.0
    assert _metric_value(parsed, "qmt_bridge_authority_check_timeouts_total") == 1.0


def test_order_runtime_records_admission_lock_wait_duration():
    metrics = BridgeMetrics()

    class _Adapter:
        execution_ready = True

    class _Repo:
        def get_order(self, _cid):
            raise OrderError(404, "ORDER_NOT_FOUND", "missing")

        def accept_order(self, req):
            doc = new_order_document(req)
            return True, doc

        def request_cancel(self, _req):
            return 202, {"cancel_status": "QUEUED"}

    runtime = OrderRuntime(
        {},
        None,
        "66027616",
        repository=_Repo(),
        adapter=_Adapter(),
        metrics=metrics,
    )
    runtime.initialized = True
    runtime.recovery_complete = True
    runtime.background.db_ready = True
    runtime.background.grant = ("inst", 1, runtime.clock() + 10.0)

    # Hold admission_lock briefly from another thread while cancel_order waits for it.
    entered = threading.Event()

    def hold_briefly():
        with runtime.admission_lock:
            entered.set()
            time.sleep(0.04)

    holder = threading.Thread(target=hold_briefly, daemon=True)
    holder.start()
    assert entered.wait(1.0)

    status, _ = runtime.handle(
        "cancel_order",
        {
            "account_id": "66027616",
            "client_order_id": "cid-1",
            "cancel_request_id": "kr-1",
        },
        "POST",
    )
    holder.join(2.0)
    assert status == 202

    # Also exercise submit_order admission_lock wait recording.
    status2, _ = runtime.handle(
        "submit_order",
        {
            "account_id": "66027616",
            "client_order_id": "cid-1",
            "order_type": "SINGLE",
            "symbol": "600000.SH",
            "side": "BUY",
            "sizing_type": "QUANTITY",
            "quantity": 100,
            "price_type": "LIMIT",
            "limit_price": "10.00",
            "execution": {"type": "DIRECT"},
        },
        "POST",
    )
    assert status2 == 202

    body, _ = metrics.render_prometheus()
    parsed = _parse_metrics(body.decode("utf-8"))
    assert _metric_value(parsed, "qmt_bridge_order_admission_lock_wait_seconds_count", method="cancel_order") == 1.0
    assert _metric_value(parsed, "qmt_bridge_order_admission_lock_wait_seconds_sum", method="cancel_order") >= 0.025
    assert _metric_value(parsed, "qmt_bridge_order_admission_lock_wait_seconds_count", method="submit_order") == 1.0


def test_state_collector_degrades_gracefully_on_missing_or_failing_subsystems():
    class _BrokenSubsystem:
        def health(self):
            raise RuntimeError("boom")

        def metrics_snapshot(self):
            raise RuntimeError("boom")

    class _PartialHost:
        executors = _BrokenSubsystem()
        order = _BrokenSubsystem()
        feed_link = _BrokenSubsystem()
        order_link = None
        logger = _BrokenSubsystem()

    metrics_broken = BridgeMetrics(host=_PartialHost())
    body, content_type = metrics_broken.render_prometheus()
    assert content_type == "text/plain; version=0.0.4; charset=utf-8"
    assert list(text_string_to_metric_families(body.decode("utf-8"))) is not None

    metrics_empty = BridgeMetrics(host=None)
    body2, _ = metrics_empty.render_prometheus()
    assert list(text_string_to_metric_families(body2.decode("utf-8"))) is not None
    assert isinstance(metrics_empty.state_collector, BridgeStateCollector)


def test_metrics_token_equal_to_primary_token_and_raw_asgi_path_boundaries(tmp_path):
    cfg, host, _ = _make_stub_bridge_host(tmp_path, metrics_token=PRIMARY_TOKEN)
    app = create_app(cfg, host)
    headers = {"Authorization": f"Bearer {PRIMARY_TOKEN}"}
    with TestClient(app) as client:
        assert client.get("/health", headers=headers).status_code == 200
        assert client.get("/metrics", headers=headers).status_code == 200

    # Raw ASGI verification of percent-encoded and traversal raw_path with dedicated metrics_token.
    cfg2, host2, _ = _make_stub_bridge_host(tmp_path / "raw", metrics_token=METRICS_TOKEN)
    app2 = create_app(cfg2, host2)

    async def run_asgi(method, path, raw_path):
        sent = []

        async def receive():
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(msg):
            sent.append(msg)

        scope = {
            "type": "http",
            "method": method,
            "path": path,
            "raw_path": raw_path,
            "query_string": b"",
            "headers": [(b"authorization", f"Bearer {METRICS_TOKEN}".encode("ascii"))],
        }
        await app2(scope, receive, send)
        return sent[0]["status"]

    assert asyncio.run(run_asgi("GET", "/metrics", b"/metrics")) == 200
    assert asyncio.run(run_asgi("GET", "/metrics", b"/%6detrics")) == 401
    assert asyncio.run(run_asgi("GET", "/metrics/../health", b"/metrics/../health")) == 401
    assert asyncio.run(run_asgi("GET", "//metrics", b"//metrics")) == 401
    assert asyncio.run(run_asgi("HEAD", "/metrics", b"/metrics")) == 401


def test_defensive_telemetry_isolation_and_critical_error_codes(tmp_path):
    # P2-3: Critical static error codes are preserved (not folded to OTHER).
    for code in (
        "PERSISTENCE_OUTCOME_UNKNOWN",
        "DUPLICATE_REQUEST",
        "REQUEST_CAPACITY_EXHAUSTED",
        "BATCH_CAPACITY_EXHAUSTED",
        "EVIDENCE_CORRECTION_INVALID",
        "EVIDENCE_VOID_INVALID",
        "INVALID_PERSISTENCE_CONFIG",
    ):
        assert normalize_error_code(code, 503) == code

    # P2-2: Failure in metrics.record_http_request never masks a successful response.
    cfg, host, _ = _make_stub_bridge_host(tmp_path)
    host.metrics.record_http_request = lambda **kwargs: (_ for _ in ()).throw(
        RuntimeError("metrics sink failure")
    )
    with TestClient(create_app(cfg, host)) as client:
        resp = client.get("/health", headers={"Authorization": f"Bearer {PRIMARY_TOKEN}"})
        assert resp.status_code == 200
        assert resp.json()["http_running"] is True

    # P2-1: _timed_admission_lock releases admission_lock even on BaseException during metric record.
    class _ExplodingMetrics:
        def record_admission_lock_wait(self, _method, _wait):
            raise KeyboardInterrupt("simulated interrupt")

    class _Adapter:
        execution_ready = True

    runtime = OrderRuntime({}, None, "66027616", adapter=_Adapter(), metrics=_ExplodingMetrics())
    with pytest.raises(KeyboardInterrupt):
        with runtime._timed_admission_lock("submit_order"):
            pass

    # Confirm the lock is NOT leaked (another thread can acquire it non-blockingly).
    acquired_by_other = []

    def try_acquire():
        ok = runtime.admission_lock.acquire(blocking=False)
        acquired_by_other.append(ok)
        if ok:
            runtime.admission_lock.release()

    t = threading.Thread(target=try_acquire)
    t.start()
    t.join(2.0)
    assert acquired_by_other == [True]


@pytest.mark.skipif(os.name != "nt", reason="Windows named pipe integration")
def test_end_to_end_real_pipes_heartbeat_and_metrics_scrape(tmp_path):
    import uuid

    cfg = Config(
        bridge_id="test_m_" + uuid.uuid4().hex[:16],
        account_id="66027616",
        token=PRIMARY_TOKEN,
        metrics_token=METRICS_TOKEN,
        log_directory=str(tmp_path),
    )
    host = BridgeHost(cfg)
    stop = threading.Event()
    threads = []

    def run_peer(peer):
        try:
            while not stop.is_set():
                peer.tick()
                stop.wait(0.002)
        finally:
            peer.close()

    def order_exec(method, params):
        if method == "order.query":
            return {"m_accountID": params["request"]["params"]["accountId"], "m_available": 100.0}
        return {}

    def feed_exec(method, params):
        return ["sector-a"]

    primary_headers = {"Authorization": f"Bearer {PRIMARY_TOKEN}"}
    metrics_headers = {"Authorization": f"Bearer {METRICS_TOKEN}"}

    try:
        with TestClient(create_app(cfg, host)) as client:
            for role, execute in (("feed", feed_exec), ("order", order_exec)):
                peer = QmtRuntime(role, cfg.bridge_id, cfg.account_id, cfg.pipe_name(role), execute)
                t = threading.Thread(target=run_peer, args=(peer,), daemon=True)
                threads.append(t)
                t.start()

            deadline = time.monotonic() + 3.0
            while not (host.feed_link.ready and host.order_link.ready):
                assert time.monotonic() < deadline
                time.sleep(0.01)

            assert client.get("/account?accountType=stock", headers=primary_headers).status_code == 200
            assert client.get("/get_sector_list", headers=primary_headers).status_code == 200

            # Read-only metrics token succeeds on /metrics and sees real QMT heartbeat + IPC call metrics.
            m = client.get("/metrics", headers=metrics_headers)
            assert m.status_code == 200
            assert m.headers.get("cache-control") == "no-store"
            parsed = _parse_metrics(m.text)

            for role in ("feed", "order"):
                assert _metric_value(parsed, "qmt_bridge_ipc_connected", role=role) == 1.0
                assert _metric_value(parsed, "qmt_bridge_ipc_ready", role=role) == 1.0
                assert _metric_value(parsed, "qmt_bridge_ipc_execution_ready", role=role) == 1.0
                assert _metric_value(parsed, "qmt_bridge_ipc_heartbeat_age_seconds", role=role) is not None
                assert _metric_value(parsed, "qmt_bridge_qmt_tick_duration_seconds", role=role) is not None

            assert (
                _metric_value(
                    parsed,
                    "qmt_bridge_ipc_call_duration_seconds_count",
                    role="order",
                    priority="low",
                    outcome="ok",
                )
                == 1.0
            )
            assert (
                _metric_value(
                    parsed,
                    "qmt_bridge_ipc_call_duration_seconds_count",
                    role="feed",
                    priority="high",
                    outcome="ok",
                )
                == 1.0
            )
            assert (
                _metric_value(
                    parsed,
                    "qmt_bridge_http_requests_total",
                    method="account",
                    lane="order_ipc_read",
                    status="200",
                    error_code="NONE",
                )
                == 1.0
            )
            assert (
                _metric_value(
                    parsed,
                    "qmt_bridge_http_requests_total",
                    method="get_sector_list",
                    lane="feed",
                    status="200",
                    error_code="NONE",
                )
                == 1.0
            )
    finally:
        stop.set()
        for t in threads:
            t.join(3.0)

