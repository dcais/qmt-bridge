"""Comprehensive unit, guardrail (v3-Nit-1..4), and real-pipe topology tests for IPC_UNIFIED (v3)."""
import io
import os
import threading
import time
import uuid
from contextlib import redirect_stdout
from types import SimpleNamespace
from unittest.mock import Mock, patch

from prometheus_client.parser import text_string_to_metric_families
import pytest

from service.ipc_bridge.app import BridgeHost
from service.ipc_bridge.config import Config, parse_ipc_target
from service.ipc_bridge.ipc_protocol.feed_contracts import FeedError
from service.ipc_bridge.ipc_protocol.winpipe import LocalNamedMutex, PipeEndpoint, normalize_pipe_key
from service.ipc_bridge.metrics import BridgeMetrics
from service.ipc_bridge.qmt_runtime import entrypoint
from service.ipc_bridge.qmt_runtime.executor import DeferredResult, QmtRuntime
from service.ipc_bridge.qmt_runtime.unified.entrypoint import create_unified_feed_executor, start_unified
from service.ipc_bridge.qmt_runtime.unified_executor import UnifiedQmtRuntime
from service.ipc_bridge.qmt_runtime.unified_scheduler import BoundedFairScheduler, UNIFIED_PRIORITIES
from service.ipc_bridge.transport.pipe.client import BridgeLink, RemoteError
from tools import build_ipc_strategies as builder


TOKEN = "unified-test-token-0123456789abcdef012345"


class FakeClock:
    def __init__(self, start=100.0):
        self.now = float(start)

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += float(seconds)


class FakePipeEndpoint:
    """In-memory controllable endpoint supporting last_connect_error simulation."""

    def __init__(self, name, server=False, *, connect_behavior=None):
        self.name = name
        self.server = server
        self.connected = False
        self.closed = False
        self.last_connect_error = 0
        self.frames = []
        self.sent = []
        self.flush_calls = []
        self.poll_calls = 0
        self._connect_behavior = connect_behavior

    def poll(self):
        self.poll_calls += 1
        if self.closed:
            raise RuntimeError("closed")
        if not self.connected:
            if callable(self._connect_behavior):
                ok, err = self._connect_behavior(self)
                self.last_connect_error = err
                self.connected = bool(ok)
                if not self.connected:
                    return []
            else:
                self.last_connect_error = 0
                self.connected = True
        out = list(self.frames)
        self.frames.clear()
        return out

    def send(self, msg):
        if self.closed:
            raise RuntimeError("closed")
        self.sent.append(dict(msg))

    def flush_writes(self, max_steps=16):
        self.flush_calls.append(max_steps)
        return True

    def close(self):
        self.closed = True
        self.connected = False


class FakeFrame:
    ndim = 2

    def __init__(self, rows, cols):
        self.index = [f"2026010{i + 1}" for i in range(rows)]
        self.columns = list(cols)
        self._data = [[float(r + c) for c in range(len(cols))] for r in range(rows)]

    @property
    def values(self):
        data = self._data
        return SimpleNamespace(tolist=lambda: data)


def _unique_bridge_id(prefix="u3"):
    return f"{prefix}_{uuid.uuid4().hex[:10]}"


def _wait_until(predicate, timeout=3.0, interval=0.01):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return bool(predicate())


def _parse_prometheus(text):
    """Parse Prometheus text and assert zero duplicate (metric_name, labels) series."""
    seen = set()
    parsed = {}
    for family in text_string_to_metric_families(text):
        for sample in family.samples:
            key = (sample.name, frozenset(sample.labels.items()))
            assert key not in seen, f"Duplicated timeseries: {key}"
            seen.add(key)
            parsed.setdefault(sample.name, {})[frozenset(sample.labels.items())] = sample.value
    return parsed


def _metric(parsed, name, **labels):
    return parsed.get(name, {}).get(frozenset(labels.items()))


def _make_stub_host(tmp_path, **cfg_kwargs):
    cfg = Config(
        bridge_id=_unique_bridge_id("stub"),
        account_id="66027616",
        token=TOKEN,
        log_directory=str(tmp_path),
        **cfg_kwargs,
    )
    host = BridgeHost(cfg)
    host.logger.start = lambda: None
    host.logger.request_stop = lambda: None
    host.logger.join = lambda _t=None: True
    host.order.start = lambda: None
    host.order.stop = lambda: None
    host.order.runtime.stopped_event.set()
    return cfg, host


def _start_runtime_thread(runtime, interval=0.01):
    stop_event = threading.Event()

    def loop():
        while not stop_event.is_set() and not runtime.closed:
            runtime.tick()
            stop_event.wait(interval)

    t = threading.Thread(target=loop, daemon=True)
    t.start()
    return stop_event, t


# ===========================================================================
# 1. v3-Nit-1: Strict panel boolean parsing & pure-feed parameter contract
# ===========================================================================


def test_panel_parameter_normalization(capsys):
    for raw, expected in (
        (True, True),
        (False, False),
        (1, True),
        (0, False),
        (1.0, True),
        (0.0, False),
        ("true", True),
        ("TRUE", True),
        (" 1 ", True),
        ("false", False),
        ("False", False),
        (" 0 ", False),
    ):
        assert entrypoint._panel_boolean(raw, "order_enabled") is expected

    for bad in ("yes", "no", "on", "off", "abc", "", "   ", 2, -1, 0.5, float("nan"), float("inf"), None, []):
        with pytest.raises(ValueError):
            entrypoint._panel_boolean(bad, "order_enabled")

    # Verify QMT GUI string "false" / "0" / 0.0 does NOT fail-open into order_enabled=True.
    for falsy_panel in ("false", "0", 0.0, False):
        ctx = SimpleNamespace(set_account=Mock(), schedule_run=Mock(return_value="t1"), cancel_schedule_run=Mock())
        apis = {
            "bridge_id": "mkt_nit1",
            "worker_id": "A",
            "order_enabled": falsy_panel,
            "account_id": "",
        }
        buf = io.StringIO()
        try:
            with redirect_stdout(buf):
                entrypoint.start_unified_runtime(
                    ctx,
                    apis,
                    lambda *a: (Mock(), Mock()),
                    lambda *a: (lambda m, p: {}, None),
                    lambda *a, **kw: UnifiedQmtRuntime(*a, endpoint_factory=FakePipeEndpoint, **kw),
                )
            rt = entrypoint._RUNTIME
            assert rt is not None
            assert rt.order_enabled is False
            assert rt.order_ch is None
            assert rt.account_id is None
            assert entrypoint._ADAPTER is None
            ctx.set_account.assert_not_called()
            out = buf.getvalue()
            assert "order_enabled=False" in out
            assert "account=" not in out
        finally:
            entrypoint.stop(ctx)

    # Reject invalid boolean strings, legacy pipe_name, and order_pipe_name when order_enabled=False.
    for bad_apis in (
        {"bridge_id": "b1", "order_enabled": "nope"},
        {"bridge_id": "b1", "allow_unified_download": "yes"},
        {"bridge_id": "b1", "pipe_name": r"\\.\pipe\qmt-bridge.b1.feed"},
        {"bridge_id": "b1", "order_enabled": "false", "order_pipe_name": r"\\.\pipe\custom.order"},
    ):
        ctx = SimpleNamespace(set_account=Mock(), schedule_run=Mock(return_value="t1"), cancel_schedule_run=Mock())
        with pytest.raises(ValueError):
            entrypoint.start_unified_runtime(
                ctx,
                bad_apis,
                lambda *a: (Mock(), Mock()),
                lambda *a: (lambda m, p: {}, None),
                lambda *a, **kw: UnifiedQmtRuntime(*a, endpoint_factory=FakePipeEndpoint, **kw),
            )
        assert entrypoint._RUNTIME is None


# ===========================================================================
# 2. v3-Nit-2 & R2-Nit-2: Unique timer names & LocalNamedMutex lifecycle
# ===========================================================================


def test_unique_timer_names_and_mutex_lifecycle():
    assert normalize_pipe_key(r"\\.\PIPE\Qmt-Bridge.Test.U.A.Order") == "qmt-bridge.test.u.a.order"
    assert normalize_pipe_key("Qmt-Bridge.Test.U.A.Order") == "qmt-bridge.test.u.a.order"

    # Unique timer name per (bridge_id, worker_id).
    seen_timers = []
    for wid in ("u1", "u2"):
        ctx = SimpleNamespace(set_account=Mock(), schedule_run=Mock(return_value=f"t_{wid}"), cancel_schedule_run=Mock())
        try:
            entrypoint.start_unified_runtime(
                ctx,
                {"bridge_id": "coexist", "worker_id": wid, "order_enabled": False},
                lambda *a: (Mock(), Mock()),
                lambda *a: (lambda m, p: {}, None),
                lambda *a, **kw: UnifiedQmtRuntime(*a, endpoint_factory=FakePipeEndpoint, **kw),
            )
            seen_timers.append(ctx.schedule_run.call_args.args[4])
        finally:
            entrypoint.stop(ctx)
    assert seen_timers == ["ipc_unified_coexist_u1_timer", "ipc_unified_coexist_u2_timer"]

    if os.name != "nt":
        pytest.skip("Windows named mutex test")

    bid = _unique_bridge_id("mtx")
    ord_pipe = rf"\\.\pipe\qmt-bridge.{bid}.u.u1.order"
    feed_pipe = rf"\\.\pipe\qmt-bridge.{bid}.u.u1.feed"

    # 1. Invalid param in __init__ must NOT acquire/leak mutex.
    with pytest.raises(ValueError):
        UnifiedQmtRuntime(
            bid, "u1", "66027616", ord_pipe, feed_pipe,
            lambda m, p: None, lambda m, p: None,
            budget_ms=-5,
        )
    # Mutex is still free after failed __init__.
    probe = LocalNamedMutex(ord_pipe)
    probe.close()

    # 2. Partial acquisition rollback: pre-hold order pipe mutex (higher sort key),
    # ensure feed pipe mutex is NOT leaked when UnifiedQmtRuntime fails on order pipe mutex.
    blocker = LocalNamedMutex(ord_pipe.upper())  # case-insensitive collision
    try:
        with pytest.raises(RuntimeError, match="CONFLICTING_IPC_STRATEGY_RUNNING"):
            UnifiedQmtRuntime(
                bid, "u1", "66027616", ord_pipe, feed_pipe,
                lambda m, p: None, lambda m, p: None,
            )
        # Feed pipe mutex must have been rolled back!
        feed_probe = LocalNamedMutex(feed_pipe)
        feed_probe.close()
    finally:
        blocker.close()

    # 3. Normal lifecycle: transient disconnect() does NOT release mutex; close() / active stop() DOES.
    rt = UnifiedQmtRuntime(
        bid, "u1", "66027616", ord_pipe, feed_pipe,
        lambda m, p: None, lambda m, p: None,
    )
    try:
        with pytest.raises(RuntimeError, match="CONFLICTING_IPC_STRATEGY_RUNNING"):
            LocalNamedMutex(ord_pipe)
        # Transient channel disconnect must NOT release mutex.
        rt._disconnect_channel(rt.order_ch)
        rt._disconnect_channel(rt.feed_ch)
        with pytest.raises(RuntimeError, match="CONFLICTING_IPC_STRATEGY_RUNNING"):
            LocalNamedMutex(ord_pipe)
    finally:
        rt.close()
    # Released after terminal close().
    m1 = LocalNamedMutex(ord_pipe)
    m2 = LocalNamedMutex(feed_pipe)
    m1.close()
    m2.close()

    # 4. QmtRuntime also holds mutex across transient disconnect() and releases on _shutdown_closed().
    legacy_pipe = rf"\\.\pipe\qmt-bridge.{bid}.order"
    qrt = QmtRuntime("order", bid, "66027616", legacy_pipe, lambda m, p: None)
    try:
        qrt.disconnect()
        with pytest.raises(RuntimeError, match="CONFLICTING_IPC_STRATEGY_RUNNING"):
            LocalNamedMutex(legacy_pipe)
    finally:
        qrt.close()
    m3 = LocalNamedMutex(legacy_pipe)
    m3.close()


def test_mutex_released_when_stop_called_during_active_execute():
    if os.name != "nt":
        pytest.skip("Windows named mutex test")
    bid = _unique_bridge_id("execstop")
    feed_pipe = rf"\\.\pipe\qmt-bridge.{bid}.u.u1.feed"
    server = PipeEndpoint(feed_pipe, server=True)
    rt_holder = []

    def feed_exec(method, params):
        # Simulate QMT calling stop() while inside execute()!
        rt_holder[0].close()
        return {"ok": True}

    rt = UnifiedQmtRuntime(
        bid, "u1", None, None, feed_pipe,
        None, feed_exec, order_enabled=False,
    )
    rt_holder.append(rt)
    try:
        # Handshake over real pipe.
        for _ in range(30):
            rt.tick()
            frames = server.poll()
            for f in frames:
                if f.get("type") == "hello":
                    server.send({
                        "type": "welcome", "protocol": 1, "role": "feed",
                        "bridge_id": bid, "worker_id": "u1", "session_id": "s1",
                    })
                    server.flush_writes()
            if rt.feed_ch.session_id == "s1":
                break
            time.sleep(0.01)
        assert rt.feed_ch.session_id == "s1"

        server.send({
            "type": "request", "session_id": "s1", "request_id": "r1",
            "method": "get_sector_list", "params": {}, "expires_at": time.time() + 10.0,
        })
        server.flush_writes()
        for _ in range(20):
            rt.tick()
            if rt.closed:
                break
            time.sleep(0.01)
        assert rt.closed is True
        # Mutex MUST be released by tick()'s finally -> _shutdown_closed()!
        probe = LocalNamedMutex(feed_pipe)
        probe.close()
    finally:
        rt.close()
        server.close()


# ===========================================================================
# 3. v3-Nit-3: Continuous 231 reset & Config target / case-collision rules
# ===========================================================================


def test_config_declarative_targets_and_case_collision():
    assert parse_ipc_target("legacy") == ("legacy", None)
    assert parse_ipc_target("unified:u1") == ("unified", "u1")
    assert parse_ipc_target("unified:A_B-1") == ("unified", "A_B-1")

    for bad in ("", "   ", " legacy", "unified:", "unified:a.b", "unified:u1:extra", "other:u1", "unified:" + "a" * 33):
        with pytest.raises(ValueError):
            parse_ipc_target(bad)

    # Default & empty string normalize to "legacy".
    cfg = Config.from_env({"QMT_BRIDGE_TOKEN": TOKEN, "QMT_BRIDGE_ORDER_TARGET": "", "QMT_BRIDGE_FEED_TARGET": ""})
    assert cfg.order_target == "legacy"
    assert cfg.feed_target == "legacy"
    assert cfg.pipe_name("order") == r"\\.\pipe\qmt-bridge.default.order"
    assert cfg.pipe_name("feed") == r"\\.\pipe\qmt-bridge.default.feed"

    # Whitespace-only must fail-closed (v3-Nit-3).
    with pytest.raises(ValueError):
        Config.from_env({"QMT_BRIDGE_TOKEN": TOKEN, "QMT_BRIDGE_ORDER_TARGET": "   "})
    with pytest.raises(ValueError):
        Config.from_env({"QMT_BRIDGE_TOKEN": TOKEN, "QMT_BRIDGE_FEED_TARGET": "   "})

    # Unsupported legacy pipe-name env vars fail-closed.
    with pytest.raises(ValueError):
        Config.from_env({"QMT_BRIDGE_TOKEN": TOKEN, "QMT_BRIDGE_ORDER_PIPE_NAME": r"\\.\pipe\x"})
    with pytest.raises(ValueError):
        Config.from_env({"QMT_BRIDGE_TOKEN": TOKEN, "QMT_BRIDGE_FEED_PIPE_NAME": r"\\.\pipe\y"})

    # Case-only collision across targets fail-closed (v3-Nit-3).
    with pytest.raises(ValueError):
        Config(token=TOKEN, order_target="unified:A", feed_target="unified:a")
    with pytest.raises(ValueError):
        Config.from_env({
            "QMT_BRIDGE_TOKEN": TOKEN,
            "QMT_BRIDGE_ORDER_TARGET": "unified:WorkerA",
            "QMT_BRIDGE_FEED_TARGET": "unified:workera",
        })

    # Same exact worker_id (unified_single) and distinct worker_ids (unified_split) both succeed.
    c_single = Config(bridge_id="stg", token=TOKEN, order_target="unified:u1", feed_target="unified:u1")
    assert c_single.pipe_name("order") == r"\\.\pipe\qmt-bridge.stg.u.u1.order"
    assert c_single.pipe_name("feed") == r"\\.\pipe\qmt-bridge.stg.u.u1.feed"
    c_split = Config(bridge_id="stg", token=TOKEN, order_target="unified:B", feed_target="unified:A")
    assert c_split.pipe_name("order") == r"\\.\pipe\qmt-bridge.stg.u.B.order"
    assert c_split.pipe_name("feed") == r"\\.\pipe\qmt-bridge.stg.u.A.feed"


def test_continuous_231_reset_and_250ms_backoff_for_file_not_found():
    clock = FakeClock(10.0)
    wall = FakeClock(1700000000.0)
    sequence = [(False, 231), (False, 2), (False, 2), (False, 231), (False, 231)]
    idx = [0]
    endpoints = {}

    def factory(name, server=False):
        def behavior(_ep):
            i = min(idx[0], len(sequence) - 1)
            idx[0] += 1
            return sequence[i]

        ep = FakePipeEndpoint(name, server=server, connect_behavior=behavior)
        endpoints[name] = ep
        return ep

    rt = UnifiedQmtRuntime(
        "b1", "u1", None, None, r"\\.\pipe\qmt-bridge.b1.u.u1.feed",
        None, lambda m, p: {}, order_enabled=False,
        endpoint_factory=factory, clock=clock, wall_clock=wall,
        conflict_grace_seconds=1.0, unrouted_retry_interval=0.25,
    )
    # Tick 1 at t=10.0: transient 231 -> busy_since=10.0, NO 250ms backoff.
    rt.tick()
    assert rt.feed_ch.busy_since == 10.0
    assert rt.feed_ch.next_connect_at == 0.0
    assert not rt.closed

    # Tick 2 at t=10.05: error=2 (FILE_NOT_FOUND) -> MUST reset busy_since=None and set 250ms backoff!
    clock.advance(0.05)
    rt.tick()
    assert rt.feed_ch.busy_since is None
    assert rt.feed_ch.next_connect_at == pytest.approx(10.30)
    ep = endpoints[rt.feed_ch.pipe_name]
    polls_before = ep.poll_calls

    # Tick 3 at t=10.15 (within 250ms backoff): poll must NOT be called!
    clock.advance(0.10)
    rt.tick()
    assert ep.poll_calls == polls_before

    # Tick 4 at t=10.35 (past 250ms): error=2 again -> stays unrouted, busy_since stays None.
    clock.advance(0.20)
    rt.tick()
    assert ep.poll_calls == polls_before + 1
    assert rt.feed_ch.busy_since is None
    assert not rt.closed

    # Tick 5 at t=10.65: continuous 231 starts at 10.65.
    clock.advance(0.30)
    rt.tick()
    assert rt.feed_ch.busy_since == pytest.approx(10.65)
    assert not rt.closed

    # Tick 6 at t=11.70 (>1.0s continuous 231): terminal shutdown!
    clock.advance(1.05)
    rt.tick()
    assert rt.closed is True


def test_feed_pipe_busy_keeps_stable_order_channel_alive():
    clock = FakeClock(10.0)
    wall = FakeClock(1700000000.0)
    eps = {}

    def factory(name, server=False):
        if name.endswith(".feed"):
            ep = FakePipeEndpoint(name, server=server, connect_behavior=lambda _e: (False, 231))
        else:
            ep = FakePipeEndpoint(name, server=server)
        eps[name] = ep
        return ep

    rt = UnifiedQmtRuntime(
        "b1", "u1", "66027616",
        r"\\.\pipe\qmt-bridge.b1.u.u1.order",
        r"\\.\pipe\qmt-bridge.b1.u.u1.feed",
        lambda m, p: {}, lambda m, p: {},
        order_enabled=True, endpoint_factory=factory, clock=clock, wall_clock=wall,
        conflict_grace_seconds=1.0,
    )
    # Connect order_ch and establish session at t=10.0.
    rt.tick()
    order_ep = eps[rt.order_ch.pipe_name]
    order_ep.frames.append({
        "type": "welcome", "protocol": 1, "role": "order",
        "bridge_id": "b1", "worker_id": "u1", "account_id": "66027616", "session_id": "s_ord",
    })
    rt.tick()
    assert rt.order_ch.session_id == "s_ord"
    # Reset feed busy_since to start after order is stable.
    clock.advance(1.1)
    rt.feed_ch.busy_since = None
    rt.tick()
    assert rt.feed_ch.busy_since == pytest.approx(11.1)
    assert not rt.closed

    clock.advance(1.05)
    rt.tick()
    assert rt.closed is False
    assert rt.order_ch.session_id == "s_ord"
    assert rt.feed_ch.conflict_halted is True
    assert rt.order_ch.capabilities["peer_conflict"] == "feed_pipe_busy"


# ===========================================================================
# 4. v3-Nit-4: BridgeLink frozen identity & _evict_expired session guard
# ===========================================================================


def test_bridge_link_handshake_identity_freeze_and_disconnect_cleanup():
    link = BridgeLink(
        r"\\.\pipe\qmt-bridge.b1.u.A.feed", "feed", "b1", None,
        endpoint_factory=FakePipeEndpoint,
        expected_mode="unified", expected_worker_id="A",
    )
    ep = FakePipeEndpoint(link.name, server=True)
    link._endpoint = ep
    link._frame({
        "type": "hello", "protocol": 1, "role": "feed",
        "bridge_id": "b1", "boot_id": "boot1", "worker_id": "A",
        "capabilities": {
            "protocol": 1, "callbacks": False, "mode": "unified",
            "worker_id": "A", "unified_id": "uid-A", "order_enabled": False,
        },
    })
    assert link.session_id is not None
    assert link.peer_identity() == (True, "unified", "A", "uid-A")
    welcome = ep.sent[-1]
    assert welcome["type"] == "welcome"
    assert welcome["target_mode"] == "unified"
    assert welcome["worker_id"] == "A"

    # Tampered/malformed heartbeats must NOT overwrite frozen identity!
    for bad_caps in (
        None,
        "bad",
        {"mode": "legacy"},
        {"mode": "unified", "worker_id": "B", "unified_id": "uid-A", "order_enabled": False},
        {"mode": "unified", "worker_id": "A", "unified_id": "uid-OTHER", "order_enabled": False},
        {"mode": "unified", "worker_id": "A", "unified_id": "uid-A", "order_enabled": True},
    ):
        link._frame({
            "type": "heartbeat", "session_id": link.session_id, "boot_id": "boot1",
            "ready": True, "qmt_ms": 2.5, "capabilities": bad_caps,
        })
        assert link.capabilities["mode"] == "unified"
        assert link.capabilities["worker_id"] == "A"
        assert link.capabilities["unified_id"] == "uid-A"
        assert link.capabilities["order_enabled"] is False
        assert link.peer_identity() == (True, "unified", "A", "uid-A")

    # Valid heartbeat with extra non-identity field + unified_scheduler IS accepted.
    link._frame({
        "type": "heartbeat", "session_id": link.session_id, "boot_id": "boot1",
        "ready": True, "qmt_ms": 3.0,
        "capabilities": {
            "protocol": 1, "callbacks": False, "mode": "unified",
            "worker_id": "A", "unified_id": "uid-A", "order_enabled": False,
            "peer_conflict": "feed_pipe_busy",
        },
        "unified_scheduler": {
            "queue_depth": {"p1": 0, "p2": 0, "p3": 2, "p4": 1},
            "dispatched": {"p1": 0, "p2": 0, "p3": 5, "p4": 3},
            "preemptions": 1,
            "fairness_grants": {"p2": 0, "p3": 1, "p4": 0},
            "slice_yields": {"get_full_tick": 4},
            "queue_wait_seconds": {
                "p3": {"buckets": [1, 2, 3, 4, 5, 5, 5], "sum": 0.12},
            },
        },
    })
    assert link.capabilities["peer_conflict"] == "feed_pipe_busy"
    assert link.peer_unified_scheduler["dispatched"]["p3"] == 5.0

    # Disconnect clears capabilities, peer_unified_scheduler, and frozen identity.
    link._disconnect(RuntimeError("drop"))
    assert link.capabilities == {}
    assert link.peer_unified_scheduler is None
    assert link.peer_identity() == (False, None, None, None)


def test_evict_expired_respects_session_id_boundary():
    clock = FakeClock(10.0)
    wall = FakeClock(1700000000.0)
    eps = {}

    def factory(name, server=False):
        ep = FakePipeEndpoint(name, server=server)
        eps[name] = ep
        return ep

    rt = UnifiedQmtRuntime(
        "b1", "u1", None, None, r"\\.\pipe\qmt-bridge.b1.u.u1.feed",
        None, lambda m, p: {}, order_enabled=False,
        endpoint_factory=factory, clock=clock, wall_clock=wall,
    )
    rt.tick()
    ep = eps[rt.feed_ch.pipe_name]
    ep.frames.append({
        "type": "welcome", "protocol": 1, "role": "feed",
        "bridge_id": "b1", "worker_id": "u1", "session_id": "s_old",
    })
    rt.tick()

    # Enqueue two requests under s_old: one stays in s_old, one tested after session swap.
    rt.feed_ch.pending_ids.add("req_same")
    rt.scheduler.enqueue("feed", "s_old", "req_same", "get_sector_list", {}, {}, wall.now + 1.0, clock.now)
    rt.feed_ch.pending_ids.add("req_stale")
    rt.scheduler.enqueue("feed", "s_stale", "req_stale", "get_sector_list", {}, {}, wall.now + 1.0, clock.now)

    # Advance ONLY wall clock (proves dual-clock separation R2-Nit-1).
    wall.advance(2.0)
    ep.sent.clear()
    rt._evict_expired(wall.now)

    assert "req_same" not in rt.feed_ch.pending_ids
    assert "req_stale" not in rt.feed_ch.pending_ids
    results = [f for f in ep.sent if f.get("type") == "result"]
    assert len(results) == 1
    assert results[0]["request_id"] == "req_same"
    assert results[0]["status"] == 503
    assert results[0]["code"] == "REQUEST_EXPIRED"


# ===========================================================================
# 5. Core v2 Contracts Retained (P0-1, P0-2, P1-2, P1-4, P2-1, P2-2, R2-Nit-1..3)
# ===========================================================================


def test_p0_callback_gap_and_two_phase_gating():
    clock = FakeClock(10.0)
    wall = FakeClock(1700000000.0)
    eps = {}
    executed = []

    def factory(name, server=False):
        ep = FakePipeEndpoint(name, server=server)
        eps[name] = ep
        return ep

    def order_exec(method, params):
        executed.append((method, dict(rt.request_context)))
        return {"ok": True}

    rt = UnifiedQmtRuntime(
        "b1", "u1", "66027616",
        r"\\.\pipe\qmt-bridge.b1.u.u1.order",
        r"\\.\pipe\qmt-bridge.b1.u.u1.feed",
        order_exec, lambda m, p: {"feed": True},
        order_enabled=True, endpoint_factory=factory, clock=clock, wall_clock=wall,
    )
    rt.tick()
    ord_ep = eps[rt.order_ch.pipe_name]
    ord_ep.frames.append({
        "type": "welcome", "protocol": 1, "role": "order",
        "bridge_id": "b1", "worker_id": "u1", "account_id": "66027616", "session_id": "s1",
    })
    rt.tick()

    # Grant authority.
    challenge = next(f for f in ord_ep.sent if f.get("type") == "authority_challenge")
    ord_ep.frames.append({
        "type": "authority_grant", "session_id": "s1", "challenge_id": challenge["challenge_id"],
        "authority": ["epoch1", 1], "remaining_seconds": 10.0,
    })
    rt.tick()
    assert rt.order_ch.authority == ["epoch1", 1]

    # Expired request in queue must return 503 REQUEST_EXPIRED and NEVER write seen!
    ord_ep.sent.clear()
    ord_ep.frames.append({
        "type": "request", "session_id": "s1", "request_id": "exp_1",
        "method": "order.submit", "params": {"document": {}},
        "authority": ["epoch1", 1], "expires_at": wall.now - 1.0,
    })
    rt.tick()
    res = next(f for f in ord_ep.sent if f.get("type") == "result" and f["request_id"] == "exp_1")
    assert res["code"] == "REQUEST_EXPIRED"
    assert "exp_1" not in rt.order_ch.seen
    assert not executed

    # Callback snapshot exception sets runtime.gap = True via entrypoint callback -> blocks submit!
    bad_adapter = Mock()
    bad_adapter.snapshot.side_effect = RuntimeError("snapshot boom")
    entrypoint._RUNTIME = rt
    entrypoint._ADAPTER = bad_adapter
    try:
        entrypoint.order_callback(None, object())
    finally:
        entrypoint._RUNTIME = None
        entrypoint._ADAPTER = None
    assert rt.gap is True
    assert rt.order_ch.gap is True

    ord_ep.sent.clear()
    ord_ep.frames.append({
        "type": "request", "session_id": "s1", "request_id": "sub_gap",
        "method": "order.submit", "params": {"document": {}},
        "authority": ["epoch1", 1], "expires_at": wall.now + 10.0,
    })
    rt.tick()
    res2 = next(f for f in ord_ep.sent if f.get("type") == "result" and f["request_id"] == "sub_gap")
    assert res2["code"] == "AUTHORITY_UNAVAILABLE"
    assert not executed

    # Clear gap -> submit succeeds with isolated order_ch.request_context.
    rt.gap = False
    ord_ep.sent.clear()
    ord_ep.frames.append({
        "type": "request", "session_id": "s1", "request_id": "sub_ok",
        "method": "order.submit", "params": {"document": {}},
        "authority": ["epoch1", 1], "expires_at": wall.now + 10.0,
    })
    rt.tick()
    res3 = next(f for f in ord_ep.sent if f.get("type") == "result" and f["request_id"] == "sub_ok")
    assert res3["status"] == 200
    assert executed == [("order.submit", {"request_id": "sub_ok", "method": "order.submit"})]
    assert "sub_ok" in rt.order_ch.seen


def test_scheduler_fairness_cooldown_download_and_capacity():
    sched = BoundedFairScheduler(order_max_queued=2, feed_max_queued=2, allow_unified_download=False)
    # 1. Independent channel limits: filling feed (2) does NOT affect order (2).
    sched.enqueue("feed", "sf", "f1", "get_sector_list", {}, {}, 1e12, 1.0)
    sched.enqueue("feed", "sf", "f2", "get_sector_list", {}, {}, 1e12, 1.0)
    with pytest.raises(RuntimeError, match="QUEUE_FULL"):
        sched.enqueue("feed", "sf", "f3", "get_sector_list", {}, {}, 1e12, 1.0)
    sched.enqueue("order", "so", "o1", "order.submit", {}, {}, 1e12, 1.0)
    sched.enqueue("order", "so", "o2", "order.submit", {}, {}, 1e12, 1.0)
    with pytest.raises(RuntimeError, match="REQUEST_CAPACITY_EXHAUSTED"):
        sched.enqueue("order", "so", "o3", "order.submit", {}, {}, 1e12, 1.0)

    # 2. Single-step fairness cooldown lock prevents P3 -> P2 -> P4 triple hit under has_p1.
    s2 = BoundedFairScheduler(allow_unified_download=True)
    for i in range(10):
        s2.enqueue("order", "so", f"p1_{i}", "order.submit", {}, {}, 1e12, 1.0)
    s2.enqueue("order", "so", "p2_0", "order.query", {"kind": "order"}, {}, 1e12, 1.0)
    s2.enqueue("feed", "sf", "p3_0", "get_full_tick", {}, {}, 1e12, 1.0)
    s2.enqueue("feed", "sf", "p4_0", "get_sector_list", {}, {}, 1e12, 1.0)
    # Force all fairness guards simultaneously overdue (t = 1.6s, >250ms, >300ms, >400ms).
    w1 = s2.pick_next(1.6, 0.0, True)
    assert w1.tier == "p3" and w1.is_fairness is True
    # Next pick MUST reclaim P1 due to single-step cooldown lock (NOT jump to P2 or P4!).
    w2 = s2.pick_next(1.6, 0.005, False)
    assert w2.tier == "p1" and w2.reason == "p1_cooldown_reclaim"

    # 3. P4b-heavy never preempts P1a; falls back to P4a/P4b-sliced when ineligible.
    s3 = BoundedFairScheduler()
    s3.enqueue("order", "so", "c1", "order.cancel_action", {}, {}, 1e12, 1.0)
    s3.enqueue("feed", "sf", "h1", "get_financial_data", {}, {}, 1e12, 1.0)
    # Even after 10s wait, P4b-heavy MUST NOT preempt P1a!
    w = s3.pick_next(11.0, 0.0, True)
    assert w.subqueue == "p1a"

    # Add P4a alongside P4b-heavy + P1a: fairness guard falls back to P4a!
    s3.enqueue("order", "so", "c2", "order.cancel_action", {}, {}, 1e12, 1.0)
    s3.enqueue("feed", "sf", "a1", "get_sector_list", {}, {}, 1e12, 1.0)
    w_fb = s3.pick_next(11.0, 0.0, True)
    assert w_fb.subqueue == "p4a" and w_fb.is_fairness is True

    # 4. download_history_data runs ONLY when completely idle & is_first_unit=True.
    s4 = BoundedFairScheduler(allow_unified_download=True)
    s4.enqueue("feed", "sf", "dl1", "download_history_data", {}, {}, 1e12, 1.0)
    s4.enqueue("order", "so", "o1", "order.submit", {}, {}, 1e12, 1.0)
    # Never preempts P1 even after 100s!
    assert s4.pick_next(101.0, 0.0, True).tier == "p1"
    # Even when idle, refuses if is_first_unit=False.
    assert s4.pick_next(101.0, 0.01, False) is None
    # Runs when idle AND is_first_unit=True.
    assert s4.pick_next(101.0, 0.0, True).subqueue == "p4_download"

    # 5. P4a : P4b 4:1 ratio.
    s5 = BoundedFairScheduler()
    for i in range(6):
        s5.enqueue("feed", "sf", f"a{i}", "get_sector_list", {}, {}, 1e12, 1.0)
    s5.enqueue("feed", "sf", "b1", "get_market_data_ex", {}, {}, 1e12, 1.0)
    picked = [s5.pick_next(1.0, 0.0, True).subqueue for _ in range(5)]
    assert picked == ["p4a", "p4a", "p4a", "p4a", "p4b_sliced"]


def test_dedup_micro_slicing_and_mid_slice_expiry():
    # 1. get_full_tick: ["000001.SZ"] * 20 validates on original (<=20), deduplicates -> 1 native call!
    calls_ft = []
    ctx = SimpleNamespace(
        get_full_tick=lambda codes: (calls_ft.append(list(codes)), {c: {"lastPrice": 10.5} for c in codes})[1],
        get_market_data_ex=lambda fields, codes, **kw: {c: FakeFrame(2, fields) for c in codes},
        get_instrument_detail=lambda code, iscomplete=False: {"InstrumentName": code},
    )
    feed_exec, _ = create_unified_feed_executor(ctx, {})
    res = feed_exec("get_full_tick", {"stock_code": ["000001.SZ"] * 20})
    assert not isinstance(res, DeferredResult)
    assert calls_ft == [["000001.SZ"]]
    assert res == {"000001.SZ": {"lastPrice": 10.5}}

    # ["000001.SZ"] * 21 still fails 400 INVALID_PARAMS (pre-dedup validation)!
    with pytest.raises(FeedError) as exc_info:
        feed_exec("get_full_tick", {"stock_code": ["000001.SZ"] * 21})
    assert exc_info.value.status == 400

    # 12 distinct stocks -> 3 slices (5, 5, 2).
    calls_ft.clear()
    stocks12 = [f"0000{i:02d}.SZ" for i in range(12)]
    deferred = feed_exec("get_full_tick", {"stock_code": stocks12})
    assert isinstance(deferred, DeferredResult)
    steps = 0
    done = False
    payload = None
    while not done:
        done, payload = deferred.step()
        steps += 1
    assert steps == 3
    assert [len(c) for c in calls_ft] == [5, 5, 2]
    assert set(payload.keys()) == set(stocks12)

    # 2. get_market_data_ex: estimated_cells validated on ORIGINAL undeduplicated list!
    # 10 fields * 10 stocks * 250 count = 25000 > 20000 -> MUST 400 even though all 10 are duplicates!
    with pytest.raises(FeedError) as md_exc:
        feed_exec("get_market_data_ex", {
            "stock_code": ["000001.SZ"] * 10,
            "fields": ["open", "high", "low", "close", "volume", "amount", "preClose", "suspendFlag", "openInterest", "settelementPrice"],
            "period": "1d",
            "count": 250,
        })
    assert md_exc.value.status == 400

    # 3. Mid-slice expiry returns deterministic 503 REQUEST_EXPIRED (P2-2).
    clock = FakeClock(10.0)
    wall = FakeClock(1700000000.0)
    eps = {}

    def slow_ft(codes):
        wall.advance(1.5)  # expire after slice 1
        clock.advance(0.06)  # exceed tick budget so slice 2 runs next tick
        return {c: {"lastPrice": 1.0} for c in codes}

    ctx2 = SimpleNamespace(get_full_tick=slow_ft)
    feed_exec2, _ = create_unified_feed_executor(ctx2, {})
    rt = UnifiedQmtRuntime(
        "b1", "u1", None, None, r"\\.\pipe\qmt-bridge.b1.u.u1.feed",
        None, feed_exec2, order_enabled=False,
        endpoint_factory=lambda name, server=False: eps.setdefault(name, FakePipeEndpoint(name, server=server)),
        clock=clock, wall_clock=wall,
    )
    rt.tick()
    ep = eps[rt.feed_ch.pipe_name]
    ep.frames.append({"type": "welcome", "protocol": 1, "role": "feed", "bridge_id": "b1", "worker_id": "u1", "session_id": "s1"})
    rt.tick()
    ep.frames.append({
        "type": "request", "session_id": "s1", "request_id": "ft_exp",
        "method": "get_full_tick", "params": {"stock_code": [f"0000{i:02d}.SZ" for i in range(10)]},
        "expires_at": wall.now + 1.0,
    })
    rt.tick()  # slice 1 runs and expires wall clock
    rt.tick()  # slice 2 evicted/expired cleanly
    res = next(f for f in ep.sent if f.get("type") == "result" and f["request_id"] == "ft_exp")
    assert res["status"] == 503
    assert res["code"] == "REQUEST_EXPIRED"


def test_over_budget_phase4_guarantees_and_window_max_qmt_ms():
    clock = FakeClock(10.0)
    wall = FakeClock(1700000000.0)
    eps = {}

    def slow_order(method, params):
        clock.advance(0.080)  # 80ms > 50ms budget!
        return {"ok": True}

    rt = UnifiedQmtRuntime(
        "b1", "u1", "66027616",
        r"\\.\pipe\qmt-bridge.b1.u.u1.order",
        r"\\.\pipe\qmt-bridge.b1.u.u1.feed",
        slow_order, lambda m, p: {},
        order_enabled=True,
        endpoint_factory=lambda name, server=False: eps.setdefault(name, FakePipeEndpoint(name, server=server)),
        clock=clock, wall_clock=wall, budget_ms=50,
    )
    rt.tick()
    ord_ep = eps[rt.order_ch.pipe_name]
    feed_ep = eps[rt.feed_ch.pipe_name]
    ord_ep.frames.append({"type": "welcome", "protocol": 1, "role": "order", "bridge_id": "b1", "worker_id": "u1", "account_id": "66027616", "session_id": "so"})
    feed_ep.frames.append({"type": "welcome", "protocol": 1, "role": "feed", "bridge_id": "b1", "worker_id": "u1", "session_id": "sf"})
    rt.tick()

    # Clear initial heartbeats and advance slightly inside 250ms window.
    ord_ep.sent.clear()
    ord_ep.flush_calls.clear()
    feed_ep.flush_calls.clear()
    clock.advance(0.05)

    # Enqueue 12 callback events AFTER Phase 2 (during slow_order) by using a hook on slow_order.
    def slow_order_with_events(method, params):
        for i in range(12):
            rt.observe("order", {"i": i})
        clock.advance(0.080)  # 80ms spike!
        return {"ok": True}

    rt.order_ch.execute = slow_order_with_events
    ord_ep.frames.append({
        "type": "request", "session_id": "so", "request_id": "q1",
        "method": "order.query", "params": {"kind": "order"}, "expires_at": wall.now + 10.0,
    })
    rt.tick()

    # Phase 4 MUST have pumped guaranteed 8 events even over budget, and flushed with 4/2 steps!
    ev_frames = [f for f in ord_ep.sent if f.get("type") == "event"]
    assert len(ev_frames) == 8
    assert ord_ep.flush_calls[-1] == 4
    assert feed_ep.flush_calls[-1] == 2
    assert rt.order_ch.window_max_qmt_ms >= 80.0

    # Next fast tick (0ms) hits 250ms heartbeat mark -> heartbeat MUST report >=80ms peak, then reset to 0!
    clock.advance(0.25)
    ord_ep.sent.clear()
    rt.tick()
    hb = next(f for f in ord_ep.sent if f.get("type") == "heartbeat")
    assert hb["qmt_ms"] >= 80.0
    assert rt.order_ch.window_max_qmt_ms == 0.0


def test_topology_7_states_and_metrics_single_pass_no_duplicates(tmp_path):
    cfg, host = _make_stub_host(tmp_path, order_target="unified:B", feed_target="unified:A")
    # 1. disconnected
    assert host.topology_state() == ("disconnected", 0, 0)
    assert host.health()["bridge"]["topology"] == "disconnected"
    assert host.health()["bridge"]["order_target"] == "unified:B"
    assert host.health()["bridge"]["feed_target"] == "unified:A"
    assert host.health()["bridge"]["order_worker_id"] == "B"
    assert host.health()["bridge"]["feed_worker_id"] == "A"

    # 2. partial
    host.order_link.session_id = "so"
    host.order_link._session_identity = ("unified", "B", "uid-B", True)
    host.order_link.capabilities = {"mode": "unified", "worker_id": "B", "unified_id": "uid-B", "order_enabled": True}
    assert host.topology_state() == ("partial", 0, 0)

    # 3. unified_split + merged metrics
    host.feed_link.session_id = "sf"
    host.feed_link._session_identity = ("unified", "A", "uid-A", False)
    host.feed_link.capabilities = {"mode": "unified", "worker_id": "A", "unified_id": "uid-A", "order_enabled": False}
    host.order_link.peer_unified_scheduler = {
        "queue_depth": {"p1": 1.0, "p2": 2.0, "p3": 0.0, "p4": 0.0},
        "head_age_seconds": {"p1": 0.01, "p2": 0.02, "p3": 0.0, "p4": 0.0},
        "dispatched": {"p1": 10.0, "p2": 4.0, "p3": 0.0, "p4": 0.0},
        "preemptions": 3.0,
        "fairness_grants": {"p2": 1.0, "p3": 0.0, "p4": 0.0},
        "slice_yields": {"get_full_tick": 0.0},
        "queue_wait_seconds": {
            "p1": {"buckets": [5.0, 8.0, 10.0, 10.0, 10.0, 10.0, 10.0], "sum": 0.08},
            "p2": {"buckets": [2.0, 3.0, 4.0, 4.0, 4.0, 4.0, 4.0], "sum": 0.04},
        },
    }
    host.feed_link.peer_unified_scheduler = {
        "queue_depth": {"p1": 0.0, "p2": 0.0, "p3": 3.0, "p4": 5.0},
        "head_age_seconds": {"p1": 0.0, "p2": 0.0, "p3": 0.03, "p4": 0.09},
        "dispatched": {"p1": 0.0, "p2": 0.0, "p3": 20.0, "p4": 7.0},
        "preemptions": 2.0,
        "fairness_grants": {"p2": 0.0, "p3": 4.0, "p4": 2.0},
        "slice_yields": {"get_full_tick": 9.0, "get_market_data_ex": 6.0},
        "queue_wait_seconds": {
            "p3": {"buckets": [10.0, 15.0, 18.0, 20.0, 20.0, 20.0, 20.0], "sum": 0.25},
            "p4": {"buckets": [1.0, 2.0, 3.0, 5.0, 7.0, 7.0, 7.0], "sum": 0.50},
        },
    }
    assert host.topology_state() == ("unified_split", 1, 0)
    raw_metrics, _ = host.metrics.render_prometheus()
    text = raw_metrics.decode("utf-8")
    assert "_total_total" not in text
    parsed = _parse_prometheus(text)
    assert _metric(parsed, "qmt_bridge_unified_mode") == 1.0
    assert _metric(parsed, "qmt_bridge_unified_topology_conflict") == 0.0
    assert _metric(parsed, "qmt_bridge_topology_info", topology="unified_split") == 1.0
    assert _metric(parsed, "qmt_bridge_topology_info", topology="unified_single") == 0.0
    assert _metric(parsed, "qmt_bridge_unified_dispatched_total", priority="p1") == 10.0
    assert _metric(parsed, "qmt_bridge_unified_dispatched_total", priority="p3") == 20.0
    assert _metric(parsed, "qmt_bridge_unified_preemptions_total") == 5.0
    assert _metric(parsed, "qmt_bridge_unified_fairness_grants_total", priority="p2") == 1.0
    assert _metric(parsed, "qmt_bridge_unified_fairness_grants_total", priority="p3") == 4.0
    assert _metric(parsed, "qmt_bridge_unified_slice_yields_total", method="get_full_tick") == 9.0
    assert _metric(parsed, "qmt_bridge_unified_queue_wait_seconds_sum", priority="p3") == pytest.approx(0.25)
    assert _metric(parsed, "qmt_bridge_unified_queue_wait_seconds_count", priority="p3") == 20.0
    assert _metric(parsed, "qmt_bridge_unified_queue_wait_seconds_bucket", priority="p3", le="+Inf") == 20.0

    # 4. unified_single (no double counting!)
    host.feed_link._session_identity = ("unified", "B", "uid-B", True)
    host.feed_link.capabilities = {"mode": "unified", "worker_id": "B", "unified_id": "uid-B", "order_enabled": True}
    host.feed_link.peer_unified_scheduler = dict(host.order_link.peer_unified_scheduler)
    assert host.topology_state() == ("unified_single", 1, 0)
    parsed_single = _parse_prometheus(host.metrics.render_prometheus()[0].decode("utf-8"))
    assert _metric(parsed_single, "qmt_bridge_unified_preemptions_total") == 3.0

    # 5. mixed_conflict (same worker_id, different unified_id)
    host.feed_link._session_identity = ("unified", "B", "uid-OTHER", False)
    assert host.topology_state() == ("mixed_conflict", 0, 1)

    # 6. dual (both legacy)
    cfg2, host2 = _make_stub_host(tmp_path)
    host2.order_link.session_id = "so"
    host2.order_link._session_identity = ("legacy", None, None, None)
    host2.feed_link.session_id = "sf"
    host2.feed_link._session_identity = ("legacy", None, None, None)
    assert host2.topology_state() == ("dual", 0, 0)

    # 7. hybrid (matches config: legacy order + unified feed)
    cfg3, host3 = _make_stub_host(tmp_path, order_target="legacy", feed_target="unified:A")
    host3.order_link.session_id = "so"
    host3.order_link._session_identity = ("legacy", None, None, None)
    host3.feed_link.session_id = "sf"
    host3.feed_link._session_identity = ("unified", "A", "uid-A", False)
    assert host3.topology_state() == ("hybrid", 1, 0)


# ===========================================================================
# 6. v3 Scheme A+ Real Windows Named-Pipe End-to-End Tests
# ===========================================================================


@pytest.mark.skipif(os.name != "nt", reason="Windows named pipes required")
def test_three_strategies_coexist_and_switch_by_bridge_config(tmp_path):
    bid = _unique_bridge_id("coex")
    legacy_ord = QmtRuntime(
        "order", bid, "66027616",
        rf"\\.\pipe\qmt-bridge.{bid}.order",
        lambda m, p: {"src": "legacy_order", "m": m},
    )
    legacy_feed = QmtRuntime(
        "feed", bid, None,
        rf"\\.\pipe\qmt-bridge.{bid}.feed",
        lambda m, p: {"src": "legacy_feed", "m": m},
    )
    unified = UnifiedQmtRuntime(
        bid, "u1", "66027616",
        rf"\\.\pipe\qmt-bridge.{bid}.u.u1.order",
        rf"\\.\pipe\qmt-bridge.{bid}.u.u1.feed",
        lambda m, p: {"src": "unified_order", "m": m},
        lambda m, p: {"src": "unified_feed", "m": m},
        order_enabled=True,
    )
    threads = [
        _start_runtime_thread(legacy_ord),
        _start_runtime_thread(legacy_feed),
        _start_runtime_thread(unified),
    ]
    try:
        for order_t, feed_t, expected_topo, exp_ord_src, exp_feed_src in (
            ("legacy", "legacy", "dual", "legacy_order", "legacy_feed"),
            ("legacy", "unified:u1", "hybrid", "legacy_order", "unified_feed"),
            ("unified:u1", "unified:u1", "unified_single", "unified_order", "unified_feed"),
        ):
            cfg = Config(
                bridge_id=bid, account_id="66027616", token=TOKEN,
                order_target=order_t, feed_target=feed_t, log_directory=str(tmp_path),
            )
            host = BridgeHost(cfg)
            host.order_link.authorize = lambda: {"authority": ["e1", 1], "remaining_seconds": 10.0}
            host.feed_link.start()
            host.order_link.start()
            try:
                assert _wait_until(lambda: host.feed_link.ready and host.order_link.ready, timeout=3.0)
                assert host.health()["bridge"]["topology"] == expected_topo
                assert host.order_link.call("order.capabilities", {}, timeout=2.0)["src"] == exp_ord_src
                assert host.feed_link.call("get_sector_list", {}, timeout=2.0)["src"] == exp_feed_src
            finally:
                host.feed_link.stop()
                host.order_link.stop()
    finally:
        for stop_ev, t in threads:
            stop_ev.set()
            t.join(2.0)
        legacy_ord.close()
        legacy_feed.close()
        unified.close()


@pytest.mark.skipif(os.name != "nt", reason="Windows named pipes required")
def test_unified_split_and_failover_to_unified_single_without_restarting_b(tmp_path):
    bid = _unique_bridge_id("split")
    qmt_a = UnifiedQmtRuntime(
        bid, "A", None, None,
        rf"\\.\pipe\qmt-bridge.{bid}.u.A.feed",
        None,
        lambda m, p: {"worker": "A", "m": m},
        order_enabled=False,
        unrouted_retry_interval=0.10,
    )
    qmt_b = UnifiedQmtRuntime(
        bid, "B", "66027616",
        rf"\\.\pipe\qmt-bridge.{bid}.u.B.order",
        rf"\\.\pipe\qmt-bridge.{bid}.u.B.feed",
        lambda m, p: {"worker": "B_order", "m": m},
        lambda m, p: {"worker": "B_feed", "m": m},
        order_enabled=True,
        unrouted_retry_interval=0.10,
    )
    stop_a, t_a = _start_runtime_thread(qmt_a)
    stop_b, t_b = _start_runtime_thread(qmt_b)
    try:
        # Phase 1: unified_split (ORDER=B, FEED=A).
        cfg1 = Config(
            bridge_id=bid, account_id="66027616", token=TOKEN,
            order_target="unified:B", feed_target="unified:A", log_directory=str(tmp_path),
        )
        host1 = BridgeHost(cfg1)
        host1.order_link.authorize = lambda: {"authority": ["e1", 1], "remaining_seconds": 10.0}
        host1.feed_link.start()
        host1.order_link.start()
        try:
            assert _wait_until(lambda: host1.feed_link.ready and host1.order_link.ready, timeout=3.0)
            assert host1.health()["bridge"]["topology"] == "unified_split"
            assert host1.order_link.call("order.capabilities", {}, timeout=2.0)["worker"] == "B_order"
            assert host1.feed_link.call("get_full_tick", {"stock_code": ["000001.SZ"]}, timeout=2.0)["worker"] == "A"
            # Let B's unrouted .u.B.feed poll several times -> must NOT conflict_halted!
            time.sleep(0.35)
            assert qmt_b.feed_ch.conflict_halted is False
            assert qmt_b.closed is False
            assert host1.order_link.ready is True

            # Verify merged Prometheus metrics across B (p1/p2) and A (p3/p4) with zero duplicates.
            assert _wait_until(
                lambda: host1.order_link.peer_unified_scheduler is not None
                and host1.feed_link.peer_unified_scheduler is not None,
                timeout=2.0,
            )
            parsed = _parse_prometheus(host1.metrics.render_prometheus()[0].decode("utf-8"))
            assert _metric(parsed, "qmt_bridge_unified_topology_conflict") == 0.0
            assert _metric(parsed, "qmt_bridge_topology_info", topology="unified_split") == 1.0
            assert _metric(parsed, "qmt_bridge_unified_dispatched_total", priority="p2") >= 1.0
            assert _metric(parsed, "qmt_bridge_unified_dispatched_total", priority="p3") >= 1.0
        finally:
            host1.feed_link.stop()
            host1.order_link.stop()

        # Phase 2: A fails; switch ONLY FEED_TARGET=unified:B and restart Bridge (DO NOT restart B!).
        stop_a.set()
        t_a.join(2.0)
        qmt_a.close()

        t_failover_start = time.monotonic()
        cfg2 = Config(
            bridge_id=bid, account_id="66027616", token=TOKEN,
            order_target="unified:B", feed_target="unified:B", log_directory=str(tmp_path),
        )
        host2 = BridgeHost(cfg2)
        host2.order_link.authorize = lambda: {"authority": ["e1", 2], "remaining_seconds": 10.0}
        host2.feed_link.start()
        host2.order_link.start()
        try:
            assert _wait_until(lambda: host2.feed_link.ready and host2.order_link.ready, timeout=2.0)
            elapsed = time.monotonic() - t_failover_start
            assert elapsed <= 1.0
            assert host2.health()["bridge"]["topology"] == "unified_single"
            assert host2.order_link.call("order.capabilities", {}, timeout=2.0)["worker"] == "B_order"
            assert host2.feed_link.call("get_full_tick", {"stock_code": ["000001.SZ"]}, timeout=2.0)["worker"] == "B_feed"
        finally:
            host2.feed_link.stop()
            host2.order_link.stop()
    finally:
        stop_a.set()
        stop_b.set()
        t_a.join(2.0)
        t_b.join(2.0)
        qmt_a.close()
        qmt_b.close()


@pytest.mark.skipif(os.name != "nt", reason="Windows named pipes required")
def test_bidirectional_identity_mismatch_rejections():
    bid = _unique_bridge_id("mis")

    # 1. IPC_UNIFIED(A) forced onto unified:B server -> server rejects with IPC_IDENTITY_MISMATCH.
    pipe_b = rf"\\.\pipe\qmt-bridge.{bid}.u.B.feed"
    link_b = BridgeLink(pipe_b, "feed", bid, None, expected_mode="unified", expected_worker_id="B")
    link_b.start()
    rt_a = UnifiedQmtRuntime(bid, "A", None, None, pipe_b, None, lambda m, p: {}, order_enabled=False)
    try:
        for _ in range(25):
            rt_a.tick()
            if link_b.last_error == "IPC_IDENTITY_MISMATCH":
                break
            time.sleep(0.02)
        assert link_b.last_error == "IPC_IDENTITY_MISMATCH"
        assert link_b.session_id is None
    finally:
        rt_a.close()
        link_b.stop()

    # 2. IPC_UNIFIED(A) forced onto legacy feed server -> server rejects with IPC_IDENTITY_MISMATCH.
    pipe_leg = rf"\\.\pipe\qmt-bridge.{bid}.feed"
    link_leg = BridgeLink(pipe_leg, "feed", bid, None, expected_mode="legacy")
    link_leg.start()
    rt_a2 = UnifiedQmtRuntime(bid, "A", None, None, pipe_leg, None, lambda m, p: {}, order_enabled=False)
    try:
        for _ in range(25):
            rt_a2.tick()
            if link_leg.last_error == "IPC_IDENTITY_MISMATCH":
                break
            time.sleep(0.02)
        assert link_leg.last_error == "IPC_IDENTITY_MISMATCH"
        assert link_leg.session_id is None
    finally:
        rt_a2.close()
        link_leg.stop()

    # 3. Legacy IPC_FEED forced onto unified:A server -> server rejects with IPC_IDENTITY_MISMATCH.
    pipe_a = rf"\\.\pipe\qmt-bridge.{bid}.u.A.feed"
    link_a = BridgeLink(pipe_a, "feed", bid, None, expected_mode="unified", expected_worker_id="A")
    link_a.start()
    rt_leg = QmtRuntime("feed", bid, None, pipe_a, lambda m, p: {})
    try:
        for _ in range(25):
            rt_leg.tick()
            if link_a.last_error == "IPC_IDENTITY_MISMATCH":
                break
            time.sleep(0.02)
        assert link_a.last_error == "IPC_IDENTITY_MISMATCH"
        assert link_a.session_id is None
    finally:
        rt_leg.close()
        link_a.stop()

    # 4. Spoofed order_enabled=False connecting to order_link -> rejected by server.
    link_ord = BridgeLink(
        rf"\\.\pipe\qmt-bridge.{bid}.u.A.order", "order", bid, "66027616",
        endpoint_factory=FakePipeEndpoint, expected_mode="unified", expected_worker_id="A",
    )
    link_ord._endpoint = FakePipeEndpoint(link_ord.name, server=True)
    with pytest.raises(RemoteError) as exc_info:
        link_ord._frame({
            "type": "hello", "protocol": 1, "role": "order",
            "bridge_id": bid, "account_id": "66027616", "boot_id": "b", "worker_id": "A",
            "capabilities": {
                "protocol": 1, "callbacks": True, "mode": "unified",
                "worker_id": "A", "unified_id": "uid-1", "order_enabled": False,
            },
        })
    assert exc_info.value.code == "IPC_IDENTITY_MISMATCH"

    # 5. Client rejects spoofed welcome.worker_id with INVALID_WELCOME.
    eps = {}
    rt_cli = UnifiedQmtRuntime(
        bid, "A", None, None, rf"\\.\pipe\qmt-bridge.{bid}.u.A.feed",
        None, lambda m, p: {}, order_enabled=False,
        endpoint_factory=lambda name, server=False: eps.setdefault(name, FakePipeEndpoint(name, server=server)),
    )
    rt_cli.tick()
    ep = eps[rt_cli.feed_ch.pipe_name]
    ep.frames.append({
        "type": "welcome", "protocol": 1, "role": "feed",
        "bridge_id": bid, "worker_id": "WRONG", "session_id": "s1",
    })
    rt_cli.tick()
    assert rt_cli.feed_ch.session_id is None
    assert rt_cli.feed_ch.endpoint is None


def test_generated_ipc_unified_strategy_executes_and_enforces_submit_deadlines():
    ns = {}
    exec(compile(builder.render("unified"), "<generated ipc_unified>", "exec"), ns)
    real_rt = ns["UnifiedQmtRuntime"]

    def fake_rt(*args, **kwargs):
        kwargs["endpoint_factory"] = FakePipeEndpoint
        kwargs.setdefault("clock", FakeClock(10.0))
        return real_rt(*args, **kwargs)

    ns.update(
        UnifiedQmtRuntime=fake_rt,
        bridge_id="gen_u",
        worker_id="u1",
        account_id="66027616",
        order_enabled=True,
        passorder=Mock(return_value=1),
    )
    ctx = SimpleNamespace(
        set_account=Mock(),
        schedule_run=Mock(return_value="timer_u1"),
        cancel_schedule_run=Mock(),
        get_full_tick=Mock(return_value={"000001.SZ": {"lastPrice": 12.3}}),
    )
    ns["init"](ctx)
    try:
        ctx.set_account.assert_called_once_with("66027616")
        assert ctx.schedule_run.call_args.args[4] == "ipc_unified_gen_u_u1_timer"
        ns["process_ipc_requests"](ctx)
        rt = ns["_RUNTIME"]
        rt.order_ch.endpoint.frames.append({
            "type": "welcome", "protocol": 1, "role": "order",
            "bridge_id": "gen_u", "worker_id": "u1", "account_id": "66027616", "session_id": "so",
        })
        rt.feed_ch.endpoint.frames.append({
            "type": "welcome", "protocol": 1, "role": "feed",
            "bridge_id": "gen_u", "worker_id": "u1", "session_id": "sf",
        })
        ns["process_ipc_requests"](ctx)

        # Grant authority.
        chal = next(f for f in rt.order_ch.endpoint.sent if f.get("type") == "authority_challenge")
        rt.order_ch.endpoint.frames.append({
            "type": "authority_grant", "session_id": "so", "challenge_id": chal["challenge_id"],
            "authority": ["e1", 1], "remaining_seconds": 10.0,
        })
        ns["process_ipc_requests"](ctx)

        # Submit with expired submit_before -> _submit_document 422 ORDER_EXPIRED, zero native passorder call!
        rt.order_ch.endpoint.frames.append({
            "type": "request", "session_id": "so", "request_id": "sub_exp",
            "method": "order.submit",
            "params": {"document": {"submit_before": "2020-01-01T00:00:00+00:00"}},
            "authority": ["e1", 1], "expires_at": time.time() + 10.0,
        })
        # Feed get_full_tick succeeds in same generated strategy.
        rt.feed_ch.endpoint.frames.append({
            "type": "request", "session_id": "sf", "request_id": "ft_1",
            "method": "get_full_tick", "params": {"stock_code": ["000001.SZ"]},
            "expires_at": time.time() + 10.0,
        })
        # download_history_data disabled by default -> 503 DOWNLOAD_DISABLED_IN_UNIFIED.
        rt.feed_ch.endpoint.frames.append({
            "type": "request", "session_id": "sf", "request_id": "dl_1",
            "method": "download_history_data",
            "params": {"stockcode": "000001.SZ", "period": "1d"},
            "expires_at": time.time() + 10.0,
        })
        ns["process_ipc_requests"](ctx)

        ord_res = next(f for f in rt.order_ch.endpoint.sent if f.get("type") == "result" and f["request_id"] == "sub_exp")
        assert ord_res["status"] == 422
        assert ord_res["code"] == "ORDER_EXPIRED"
        ns["passorder"].assert_not_called()

        ft_res = next(f for f in rt.feed_ch.endpoint.sent if f.get("type") == "result" and f["request_id"] == "ft_1")
        assert ft_res["status"] == 200
        assert ft_res["payload"] == {"000001.SZ": {"lastPrice": 12.3}}

        dl_res = next(f for f in rt.feed_ch.endpoint.sent if f.get("type") == "result" and f["request_id"] == "dl_1")
        assert dl_res["status"] == 503
        assert dl_res["code"] == "DOWNLOAD_DISABLED_IN_UNIFIED"
    finally:
        ns["stop"](ctx)
        ctx.cancel_schedule_run.assert_called_once_with("timer_u1")


# ===========================================================================
# 7. CR Round 1 Regression Tests (CR1-P1-1, CR1-P1-2, CR1-P2-2)
# ===========================================================================


@pytest.mark.skipif(os.name != "nt", reason="Windows named mutex required")
def test_tick_finally_close_toctou_does_not_leak_mutex():
    """CR1-P1-1: close() racing between finally `if self.closed:` and `tick_guard.release()`."""

    class RacingGuard:
        def __init__(self, on_first_release):
            self._lock = threading.Lock()
            self._on_first_release = on_first_release
            self._fired = False

        def acquire(self, blocking=True):
            return self._lock.acquire(blocking)

        def release(self):
            if not self._fired:
                self._fired = True
                # Invoke close() from a concurrent thread while lock is still held,
                # reproducing the exact TOCTOU window right before tick_guard.release().
                closer = threading.Thread(target=self._on_first_release)
                closer.start()
                closer.join(2.0)
            self._lock.release()

    # 1. UnifiedQmtRuntime
    bid_u = _unique_bridge_id("toctou_u")
    ord_pipe = rf"\\.\pipe\qmt-bridge.{bid_u}.u.u1.order"
    feed_pipe = rf"\\.\pipe\qmt-bridge.{bid_u}.u.u1.feed"
    rt_u = UnifiedQmtRuntime(
        bid_u, "u1", "66027616", ord_pipe, feed_pipe,
        lambda m, p: {}, lambda m, p: {}, order_enabled=True,
    )
    rt_u.tick_guard = RacingGuard(rt_u.close)
    try:
        rt_u.tick()
        assert rt_u.closed is True
        assert rt_u._mutexes == []
        # Mutexes must be immediately re-acquirable without CONFLICTING_IPC_STRATEGY_RUNNING.
        m_ord = LocalNamedMutex(ord_pipe)
        m_feed = LocalNamedMutex(feed_pipe)
        m_ord.close()
        m_feed.close()
        # Repeated _shutdown_closed() must remain strictly idempotent.
        rt_u._shutdown_closed()
        rt_u._shutdown_closed()
    finally:
        rt_u.close()

    # 2. QmtRuntime
    bid_q = _unique_bridge_id("toctou_q")
    leg_pipe = rf"\\.\pipe\qmt-bridge.{bid_q}.order"
    rt_q = QmtRuntime("order", bid_q, "66027616", leg_pipe, lambda m, p: {})
    rt_q.tick_guard = RacingGuard(rt_q.close)
    try:
        rt_q.tick()
        assert rt_q.closed is True
        assert rt_q._mutex is None
        m_leg = LocalNamedMutex(leg_pipe)
        m_leg.close()
        rt_q._shutdown_closed()
        rt_q._shutdown_closed()
    finally:
        rt_q.close()


def test_build_ipc_strategies_check_accepts_crlf_line_endings(tmp_path):
    """CR1-P1-2: Windows core.autocrlf=true CRLF checkouts must not report stale."""
    strat_dir = tmp_path / "strategies"
    strat_dir.mkdir()
    rendered = {}
    for role in ("feed", "order", "unified"):
        raw_bytes = builder.render(role)
        rendered[role] = raw_bytes
        text_lf = raw_bytes.decode("gbk")
        text_crlf = text_lf.replace("\r\n", "\n").replace("\n", "\r\n")
        assert builder.normalized(text_crlf) == builder.normalized(text_lf)
        (strat_dir / f"ipc_{role}.py").write_bytes(text_crlf.encode("gbk"))

    with patch.object(builder, "ROOT", tmp_path), patch.object(
        builder, "render", side_effect=lambda role, timestamp="2000-01-01 00:00:00": rendered[role]
    ):
        assert builder.main(["--check"]) == 0


def test_deferred_reslice_refreshes_request_context_on_interleaved_requests():
    """CR1-P2-2: resuming DeferredResult slice 2+ must refresh ch.request_context."""
    clock = FakeClock(10.0)
    wall = FakeClock(1700000000.0)
    eps = {}
    observed_contexts = []

    def mock_full_tick(codes):
        observed_contexts.append((len(codes), dict(rt.feed_ch.request_context)))
        return {c: {"lastPrice": 10.0} for c in codes}

    ctx = SimpleNamespace(get_full_tick=mock_full_tick)
    feed_exec, _ = create_unified_feed_executor(ctx, {})
    rt = UnifiedQmtRuntime(
        "b1", "u1", None, None, r"\\.\pipe\qmt-bridge.b1.u.u1.feed",
        None, feed_exec, order_enabled=False,
        endpoint_factory=lambda name, server=False: eps.setdefault(name, FakePipeEndpoint(name, server=server)),
        clock=clock, wall_clock=wall,
    )
    rt.tick()
    ep = eps[rt.feed_ch.pipe_name]
    ep.frames.append({
        "type": "welcome", "protocol": 1, "role": "feed",
        "bridge_id": "b1", "worker_id": "u1", "session_id": "sf",
    })
    rt.tick()

    # req_a has 10 stocks (2 slices of 5); req_b has 1 stock (atomic) interleaved between slices.
    ep.frames.append({
        "type": "request", "session_id": "sf", "request_id": "req_a",
        "method": "get_full_tick", "params": {"stock_code": [f"0000{i:02d}.SZ" for i in range(10)]},
        "expires_at": wall.now + 10.0,
    })
    ep.frames.append({
        "type": "request", "session_id": "sf", "request_id": "req_b",
        "method": "get_full_tick", "params": {"stock_code": ["600000.SH"]},
        "expires_at": wall.now + 10.0,
    })
    rt.tick()

    assert observed_contexts == [
        (5, {"request_id": "req_a", "method": "get_full_tick"}),
        (1, {"request_id": "req_b", "method": "get_full_tick"}),
        (5, {"request_id": "req_a", "method": "get_full_tick"}),
    ]
