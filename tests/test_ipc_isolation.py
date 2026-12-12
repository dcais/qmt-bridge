"""Concurrency isolation, priority protection, cancellation safety, and routing tests."""
import asyncio
import gc
import os
import queue
import tempfile
import threading
import time
import unittest
from unittest.mock import Mock, patch
import uuid
import weakref

import httpx
import pytest

from service.ipc_bridge.app import BridgeHost, ORDER_METHODS, create_app
from service.ipc_bridge.config import Config
from service.ipc_bridge.executors import (
    BoundedLane,
    BridgeExecutors,
    CONTROL_METHODS,
    FEED_LANE_METHODS,
    ORDER_COMMAND_METHODS,
    ORDER_DB_READ_METHODS,
    ORDER_IPC_READ_METHODS,
)
from service.ipc_bridge.feed.requests import FEED_METHODS
from service.ipc_bridge.ipc_protocol.order_common import OrderError
from service.ipc_bridge.ipc_protocol.order_queries import qmt_history_capabilities
from service.ipc_bridge.order.service import OrderService
from service.ipc_bridge.qmt_runtime.executor import QmtRuntime
from service.ipc_bridge.transport.pipe.client import BridgeLink, RemoteError


TEST_TOKEN = "test-ipc-isolation-token-0123456789abcdef012345"
AUTH_HEADERS = {"Authorization": f"Bearer {TEST_TOKEN}"}


def _wait_for(predicate, timeout=3.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.005)
    raise AssertionError("condition did not become true within timeout")


class BlockingSpyHost:
    """Host double with per-method blocking gates for real concurrent HTTP tests."""

    def __init__(self, config):
        self.config = config
        self.lifecycle = "RUNNING"
        self.command_slots = threading.BoundedSemaphore(config.order_command_max_in_flight)
        self.executors = BridgeExecutors(config, command_slots=self.command_slots)
        self.gates = {}
        self.entered = {}
        self.lock = threading.Lock()
        self.calls = []
        self.logs = []
        self.started = False
        self.stopped = False

    def block_method(self, method):
        gate = threading.Event()
        self.gates[method] = gate
        self.entered[method] = 0
        return gate

    def entered_count(self, method):
        with self.lock:
            return self.entered.get(method, 0)

    def start(self):
        self.started = True

    def stop(self):
        self.stopped = True
        self.executors.shutdown(wait=True)

    def log(self, level, message, **fields):
        self.logs.append((level, message, fields))

    def handle(self, method, params, verb):
        with self.lock:
            self.calls.append((method, params, verb))
            if method in self.entered:
                self.entered[method] += 1
        gate = self.gates.get(method)
        if gate is not None:
            gate.wait(5.0)
        if method == "health":
            return 200, {
                "http_running": self.lifecycle == "RUNNING",
                "executors": self.executors.health(),
            }
        if method == "get_download_status":
            return 200, {"task_id": params.get("task_id"), "status": "running"}
        if method == "submit_order":
            return 202, {"status": "accepted", "method": method}
        return 200, {"method": method, "params": params}


# ---------------------------------------------------------------------------
# 1. Feed / Order IPC Read / Order DB Read real concurrent HTTP lane isolation
# ---------------------------------------------------------------------------


def test_feed_saturation_does_not_block_orders_queries_health_or_download_status():
    async def scenario():
        cfg = Config(
            token=TEST_TOKEN,
            feed_workers=2,
            feed_max_in_flight=2,
            order_command_workers=2,
            order_command_max_in_flight=4,
            order_ipc_read_workers=2,
            order_ipc_read_max_in_flight=2,
            order_db_read_workers=2,
            order_db_read_max_in_flight=2,
        )
        host = BlockingSpyHost(cfg)
        feed_gate = host.block_method("get_full_tick")
        app = create_app(cfg, host)

        transport = httpx.ASGITransport(app=app)
        try:
            async with httpx.AsyncClient(transport=transport, base_url="http://test", headers=AUTH_HEADERS) as client:
                blocked = [
                    asyncio.create_task(client.get("/get_full_tick?stock_code=600000.SH")),
                    asyncio.create_task(client.get("/get_full_tick?stock_code=000001.SZ")),
                ]
                deadline = time.monotonic() + 3.0
                while host.entered_count("get_full_tick") < 2:
                    assert time.monotonic() < deadline
                    await asyncio.sleep(0.005)

                # Feed lane is saturated -> new feed request immediately gets 429 QUEUE_FULL.
                overflow = await client.get("/get_market_data_ex?stock_code=600000.SH")
                assert overflow.status_code == 429
                assert overflow.json() == {
                    "error": {"code": "QUEUE_FULL", "message": "feed request capacity reached"}
                }

                # Other lanes and control routes remain completely responsive.
                r_submit = await client.post("/submit_order", json={"client_order_id": "c1"})
                assert r_submit.status_code == 202
                r_cancel = await client.post("/cancel_order", json={"cancel_request_id": "k1"})
                assert r_cancel.status_code == 200
                r_orders = await client.get("/orders")
                assert r_orders.status_code == 200
                r_account = await client.get("/account")
                assert r_account.status_code == 200
                r_health = await client.get("/health")
                assert r_health.status_code == 200
                health_feed = r_health.json()["executors"]["feed"]
                assert health_feed["active"] == 2
                assert health_feed["rejected"] == 1
                r_dl = await client.get("/get_download_status?task_id=task-1")
                assert r_dl.status_code == 200
                assert r_dl.json()["task_id"] == "task-1"

                feed_gate.set()
                responses = await asyncio.gather(*blocked)
                assert [r.status_code for r in responses] == [200, 200]
                assert host.executors.feed.health()["active"] == 0
                assert host.executors.feed.health()["queued"] == 0
        finally:
            feed_gate.set()
            host.stop()

    asyncio.run(scenario())


def test_order_ipc_read_saturation_does_not_block_commands_db_reads_or_health():
    async def scenario():
        cfg = Config(
            token=TEST_TOKEN,
            order_ipc_read_workers=2,
            order_ipc_read_max_in_flight=2,
            order_db_read_workers=2,
            order_db_read_max_in_flight=2,
            order_command_workers=2,
            order_command_max_in_flight=4,
        )
        host = BlockingSpyHost(cfg)
        account_gate = host.block_method("account")
        app = create_app(cfg, host)

        transport = httpx.ASGITransport(app=app)
        try:
            async with httpx.AsyncClient(transport=transport, base_url="http://test", headers=AUTH_HEADERS) as client:
                blocked = [
                    asyncio.create_task(client.get("/account")),
                    asyncio.create_task(client.get("/account")),
                ]
                deadline = time.monotonic() + 3.0
                while host.entered_count("account") < 2:
                    assert time.monotonic() < deadline
                    await asyncio.sleep(0.005)

                for path in ("/account", "/positions"):
                    overflow = await client.get(path)
                    assert overflow.status_code == 429
                    assert overflow.json() == {
                        "error": {
                            "code": "QUERY_CAPACITY_EXCEEDED",
                            "message": "order IPC query capacity reached",
                        }
                    }

                assert (await client.post("/submit_order", json={"client_order_id": "c2"})).status_code == 202
                assert (await client.get("/orders")).status_code == 200
                health = (await client.get("/health")).json()
                assert health["executors"]["order_ipc_read"]["active"] == 2
                assert health["executors"]["order_ipc_read"]["rejected"] == 2

                account_gate.set()
                responses = await asyncio.gather(*blocked)
                assert [r.status_code for r in responses] == [200, 200]
                assert host.executors.order_ipc_read.health()["active"] == 0
        finally:
            account_gate.set()
            host.stop()

    asyncio.run(scenario())


def test_order_db_read_saturation_does_not_block_commands_ipc_reads_or_health():
    async def scenario():
        cfg = Config(
            token=TEST_TOKEN,
            order_db_read_workers=2,
            order_db_read_max_in_flight=2,
            order_ipc_read_workers=2,
            order_ipc_read_max_in_flight=2,
            order_command_workers=2,
            order_command_max_in_flight=4,
        )
        host = BlockingSpyHost(cfg)
        orders_gate = host.block_method("orders")
        app = create_app(cfg, host)

        transport = httpx.ASGITransport(app=app)
        try:
            async with httpx.AsyncClient(transport=transport, base_url="http://test", headers=AUTH_HEADERS) as client:
                blocked = [
                    asyncio.create_task(client.get("/orders")),
                    asyncio.create_task(client.get("/orders")),
                ]
                deadline = time.monotonic() + 3.0
                while host.entered_count("orders") < 2:
                    assert time.monotonic() < deadline
                    await asyncio.sleep(0.005)

                overflow = await client.get("/orders")
                assert overflow.status_code == 429
                assert overflow.json() == {
                    "error": {
                        "code": "QUERY_CAPACITY_EXCEEDED",
                        "message": "order read query capacity reached",
                    }
                }

                assert (await client.post("/submit_order", json={"client_order_id": "c3"})).status_code == 202
                assert (await client.get("/account")).status_code == 200
                health = (await client.get("/health")).json()
                assert health["executors"]["order_db_read"]["active"] == 2
                assert health["executors"]["order_db_read"]["rejected"] == 1

                orders_gate.set()
                responses = await asyncio.gather(*blocked)
                assert [r.status_code for r in responses] == [200, 200]
                assert host.executors.order_db_read.health()["active"] == 0
        finally:
            orders_gate.set()
            host.stop()

    asyncio.run(scenario())


def test_order_command_no_double_slot_acquire_and_direct_handle_guard(tmp_path):
    async def scenario():
        cfg = Config(
            bridge_id="test_cmd_slots",
            token=TEST_TOKEN,
            log_directory=str(tmp_path),
            order_command_workers=1,
            order_command_max_in_flight=1,
        )
        host = BridgeHost(cfg)
        host.lifecycle = "RUNNING"
        entered = threading.Event()
        release = threading.Event()

        def fake_order_handle(method, params, verb):
            if method == "submit_order":
                entered.set()
                release.wait(5.0)
                return 202, {"accepted": True}
            return 200, {"method": method}

        host.order.handle = fake_order_handle
        app = create_app(cfg, host)

        transport = httpx.ASGITransport(app=app)
        try:
            async with httpx.AsyncClient(transport=transport, base_url="http://test", headers=AUTH_HEADERS) as client:
                # Capacity is 1; if HTTP path double-acquired command_slots this would fail with 429.
                first = asyncio.create_task(client.post("/submit_order", json={"client_order_id": "c-1"}))
                deadline = time.monotonic() + 3.0
                while not entered.is_set():
                    assert time.monotonic() < deadline
                    await asyncio.sleep(0.005)
                assert host.command_slots._value == 0

                # Concurrent 2nd command must get 429 COMMAND_CAPACITY_EXCEEDED.
                second = await client.post("/submit_order", json={"client_order_id": "c-2"})
                assert second.status_code == 429
                assert second.json() == {
                    "error": {
                        "code": "COMMAND_CAPACITY_EXCEEDED",
                        "message": "command capacity reached; retry with the same id",
                    }
                }

                # Synchronous direct host.handle() also sees the shared command_slots guard.
                with pytest.raises(RemoteError) as exc_info:
                    host.handle("submit_order", {"client_order_id": "c-3"}, "POST")
                assert exc_info.value.status == 429
                assert exc_info.value.code == "COMMAND_CAPACITY_EXCEEDED"

                release.set()
                r1 = await first
                assert r1.status_code == 202
                assert host.command_slots._value == 1

                # Direct synchronous host.handle() works and releases slot when free.
                assert host.handle("submit_order", {"client_order_id": "c-4"}, "POST")[0] == 202
                assert host.command_slots._value == 1

                # Lifecycle != RUNNING preserves 503 ORDER_STOPPING for non-health routes while health stays 200.
                host.lifecycle = "STOPPING"
                r_stopping = await client.post("/submit_order", json={"client_order_id": "c-5"})
                assert r_stopping.status_code == 503
                assert r_stopping.json()["error"]["code"] == "ORDER_STOPPING"
                r_health = await client.get("/health")
                assert r_health.status_code == 200
        finally:
            release.set()
            host.executors.shutdown(wait=True)

    asyncio.run(scenario())


# ---------------------------------------------------------------------------
# 2. BoundedLane cancellation / client disconnect quota leak protection
# ---------------------------------------------------------------------------


def test_bounded_lane_cancelled_running_task_keeps_slot_until_worker_exits():
    async def scenario():
        lane = BoundedLane("test", workers=1, capacity=1, error_code="QUEUE_FULL", error_message="lane full")
        entered = threading.Event()
        release = threading.Event()
        exited = threading.Event()

        def slow_work():
            entered.set()
            release.wait(5.0)
            exited.set()
            return "done"

        try:
            task = asyncio.create_task(lane.run(slow_work))
            deadline = time.monotonic() + 3.0
            while not entered.is_set():
                assert time.monotonic() < deadline
                await asyncio.sleep(0.005)

            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

            # Worker is still blocked -> slot MUST remain held (no premature release / oversubscription).
            assert lane.health()["active"] == 1
            assert lane.health()["queued"] == 0
            with pytest.raises(RemoteError) as exc_info:
                await lane.run(lambda: "second")
            assert exc_info.value.status == 429
            assert exc_info.value.code == "QUEUE_FULL"
            assert lane.health()["rejected"] == 1

            # Release worker -> slot is released cleanly once thread exits.
            release.set()
            assert exited.wait(3.0)
            _wait_for(lambda: lane.health()["active"] == 0)
            assert await lane.run(lambda: "recovered") == "recovered"
            assert lane.health()["active"] == 0
            assert lane.health()["queued"] == 0
        finally:
            release.set()
            lane.shutdown(wait=True)

    asyncio.run(scenario())


def test_bounded_lane_cancelled_queued_task_releases_slot_without_leak():
    async def scenario():
        lane = BoundedLane("test", workers=1, capacity=2, error_code="QUEUE_FULL", error_message="lane full")
        entered = threading.Event()
        release = threading.Event()
        queued_ran = threading.Event()

        def first_work():
            entered.set()
            release.wait(5.0)
            return "first"

        def second_work():
            queued_ran.set()
            return "second"

        try:
            t1 = asyncio.create_task(lane.run(first_work))
            deadline = time.monotonic() + 3.0
            while not entered.is_set():
                assert time.monotonic() < deadline
                await asyncio.sleep(0.005)

            # Second task fits in capacity=2 but stays queued behind the single worker.
            t2 = asyncio.create_task(lane.run(second_work))
            while lane.health()["queued"] < 1:
                assert time.monotonic() < deadline
                await asyncio.sleep(0.005)

            # Cancel the queued task before it starts -> must release its slot cleanly.
            t2.cancel()
            with pytest.raises(asyncio.CancelledError):
                await t2

            _wait_for(lambda: lane.health()["queued"] == 0)
            assert not queued_ran.is_set()

            # A third task can now take the freed capacity slot while t1 is still active.
            t3 = asyncio.create_task(lane.run(lambda: "third"))
            while lane.health()["queued"] < 1:
                assert time.monotonic() < deadline
                await asyncio.sleep(0.005)

            release.set()
            assert await t1 == "first"
            assert await t3 == "third"
            assert not queued_ran.is_set()
            assert lane.health()["active"] == 0
            assert lane.health()["queued"] == 0
        finally:
            release.set()
            lane.shutdown(wait=True)

    asyncio.run(scenario())


# ---------------------------------------------------------------------------
# 3. BridgeLink high/low priority isolation & real Windows pipe integration
# ---------------------------------------------------------------------------


class _StubEndpoint:
    def __init__(self, name, server=True):
        self.name = name
        self.server = server
        self.sent = []
        self.incoming = queue.Queue()

    def poll(self):
        frames = []
        while True:
            try:
                frames.append(self.incoming.get_nowait())
            except queue.Empty:
                return frames

    def send(self, frame):
        self.sent.append(frame)

    def close(self):
        pass


def test_bridge_link_priority_validation_queue_full_and_16_to_1_anti_starvation():
    with pytest.raises(ValueError):
        BridgeLink("p", "order", "b", "a", max_pending=0)
    with pytest.raises(ValueError):
        BridgeLink("p", "order", "b", "a", max_pending=16, low_priority_max_pending=0)
    with pytest.raises(ValueError):
        BridgeLink("p", "order", "b", "a", max_pending=16, low_priority_max_pending=16)
    with pytest.raises(ValueError):
        BridgeLink("p", "order", "b", "a", max_pending=16, low_priority_max_pending=True)

    link = BridgeLink("p", "order", "b", "a", endpoint_factory=_StubEndpoint,
                      max_pending=64, low_priority_max_pending=8)
    with pytest.raises(ValueError):
        link.call("order.query", {}, priority="invalid")

    # Fill _outgoing_low to capacity (64) and verify low-priority call fails with QUERY_CAPACITY_EXCEEDED
    # while _queue_ack (going to _outgoing_high) still succeeds.
    ep = _StubEndpoint("p", server=True)
    link._endpoint = ep
    link._frame({"type": "hello", "protocol": 1, "role": "order", "bridge_id": "b",
                 "account_id": "a", "boot_id": "boot-1"})
    link._frame({"type": "heartbeat", "session_id": link.session_id, "boot_id": "boot-1", "ready": True})

    for i in range(64):
        link._outgoing_low.put_nowait((link.session_id, {"type": "request", "request_id": f"fill-{i}"}))

    with pytest.raises(RemoteError) as exc_info:
        link.call("order.query", {"request": {"method": "account"}}, timeout=1, priority="low")
    assert exc_info.value.status == 429
    assert exc_info.value.code == "QUERY_CAPACITY_EXCEEDED"
    assert link.health()["pending_low_requests"] == 0

    link._queue_ack("boot-1", 1)
    assert link._outgoing_high.qsize() == 1
    assert link._outgoing.qsize() == 1

    # Verify 16:1 priority scheduling: drain queues and enqueue 20 high + 3 low frames.
    while not link._outgoing_high.empty():
        link._outgoing_high.get_nowait()
    while not link._outgoing_low.empty():
        link._outgoing_low.get_nowait()
    link._high_send_streak = 0

    for i in range(20):
        link._outgoing_high.put_nowait((link.session_id, {"type": "high", "id": i}))
    for i in range(3):
        link._outgoing_low.put_nowait((link.session_id, {"type": "low", "id": i}))

    order = []
    for _ in range(23):
        lane, item = link._next_outgoing()
        assert item is not None
        order.append((lane, item[1]["id"]))
        if lane == "high":
            link._high_send_streak += 1
        else:
            link._high_send_streak = 0

    # First 16 are high, 17th is low (anti-starvation), then remaining 4 high, then remaining 2 low.
    assert [lane for lane, _ in order[:16]] == ["high"] * 16
    assert order[16] == ("low", 0)
    assert [lane for lane, _ in order[17:21]] == ["high"] * 4
    assert [lane for lane, _ in order[21:23]] == ["low", "low"]


def test_bridge_link_low_priority_pending_clears_on_timeout_and_disconnect():
    ep = _StubEndpoint("p", server=True)
    link = BridgeLink("p", "order", "b", "a", endpoint_factory=lambda *a, **kw: ep,
                      max_pending=16, low_priority_max_pending=2)
    link._endpoint = ep
    link._frame({"type": "hello", "protocol": 1, "role": "order", "bridge_id": "b",
                 "account_id": "a", "boot_id": "boot-1"})
    link._frame({"type": "heartbeat", "session_id": link.session_id, "boot_id": "boot-1", "ready": True})

    # Timeout clears pending_low_requests cleanly.
    with pytest.raises(RemoteError) as exc_info:
        link.call("order.query", {"request": {"method": "account"}}, timeout=0.04, priority="low")
    assert exc_info.value.code == "QMT_TIMEOUT"
    assert link.health()["pending_low_requests"] == 0
    assert link.health()["pending_requests"] == 0

    # Disconnect also clears pending_low_requests cleanly.
    errors = []

    def caller():
        try:
            link.call("order.query", {"request": {"method": "account"}}, timeout=2.0, priority="low")
        except RemoteError as exc:
            errors.append(exc)

    thread = threading.Thread(target=caller, daemon=True)
    thread.start()
    _wait_for(lambda: link.health()["pending_low_requests"] == 1)
    link._disconnect(RemoteError(503, "IPC_DISCONNECTED", "drop"))
    thread.join(2.0)
    assert not thread.is_alive()
    assert [e.code for e in errors] == ["IPC_DISCONNECTED"]
    assert link.health()["pending_low_requests"] == 0
    assert link.health()["pending_requests"] == 0


@unittest.skipUnless(os.name == "nt", "Windows named pipes")
class BridgeLinkPipePriorityIntegrationTests(unittest.TestCase):
    def test_real_pipe_low_priority_saturation_preserves_high_priority_and_ack(self):
        name = "qmt-prio-test-" + uuid.uuid4().hex
        link = BridgeLink(name, "order", "bridge", "account", max_pending=16, low_priority_max_pending=2)
        link.authorize = lambda: ("owner", 1)
        persisted = []
        link.on_event = lambda event, payload, boot, seq: persisted.append((event, payload, boot, seq))
        link.start()
        self.addCleanup(link.stop)

        low_gate = threading.Event()
        low_entered = threading.Event()
        low_count = [0]
        lock = threading.Lock()
        executed = []

        def execute(method, params):
            with lock:
                executed.append(method)
            if method == "order.query" and "request" in params:
                with lock:
                    low_count[0] += 1
                    if low_count[0] >= 2:
                        low_entered.set()
                # Wait briefly so external low queries pile up in BridgeLink._pending
                # without blocking the QmtRuntime single-threaded tick loop forever.
                return {"method": method, "kind": "external"}
            return {"method": method, "ok": True}

        # Use a paused-on-demand peer thread so we can hold 2 low-priority requests in-flight
        # in BridgeLink._pending while verifying 3rd low-priority fails immediately with 429,
        # and then verify high-priority + ACK still pass through and execute first!
        stop = threading.Event()
        paused = threading.Event()
        paused_ack = threading.Event()
        peer = QmtRuntime("order", "bridge", "account", name, execute)

        def run_peer():
            try:
                while not stop.is_set():
                    if paused.is_set():
                        paused_ack.set()
                    else:
                        paused_ack.clear()
                        peer.tick()
                    stop.wait(0.002)
            finally:
                peer.close()

        thread = threading.Thread(target=run_peer, daemon=True)
        thread.start()

        def cleanup_peer():
            low_gate.set()
            paused.clear()
            stop.set()
            thread.join(3)

        self.addCleanup(cleanup_peer)

        _wait_for(lambda: link.ready and peer.authority == ["owner", 1])

        # Pause peer briefly (within heartbeat_timeout=2.0s) so 2 low-priority calls stay pending.
        link.heartbeat_timeout = 10.0
        paused.set()
        self.assertTrue(paused_ack.wait(2.0))

        low_results = []

        def call_low(idx):
            try:
                res = link.call(
                    "order.query",
                    {"request": {"method": "account", "params": {"accountId": f"acc-{idx}"}}},
                    timeout=5.0,
                    priority="low",
                )
                low_results.append(("ok", res))
            except Exception as exc:
                low_results.append(("err", exc))

        t_low_1 = threading.Thread(target=call_low, args=(1,), daemon=True)
        t_low_2 = threading.Thread(target=call_low, args=(2,), daemon=True)
        t_low_1.start()
        t_low_2.start()

        _wait_for(lambda: link.health()["pending_low_requests"] == 2)
        self.assertEqual(link.health()["low_priority_max_pending"], 2)
        self.assertEqual(link.health()["pending_requests"], 2)

        # 3rd low-priority query must immediately fail with 429 QUERY_CAPACITY_EXCEEDED.
        with self.assertRaises(RemoteError) as raised:
            link.call(
                "order.query",
                {"request": {"method": "positions", "params": {"accountId": "acc-3"}}},
                timeout=5.0,
                priority="low",
            )
        self.assertEqual(raised.exception.status, 429)
        self.assertEqual(raised.exception.code, "QUERY_CAPACITY_EXCEEDED")

        # Enqueue high-priority submit, cancel_action, reconcile order.query while low slots are full.
        high_results = {}

        def call_high(key, method, params, meta=None):
            high_results[key] = link.call(method, params, timeout=5.0, metadata=meta)

        t_submit = threading.Thread(
            target=call_high,
            args=("submit", "order.submit", {"document": {"id": 1}}, {"authority": ["owner", 1]}),
            daemon=True,
        )
        t_cancel = threading.Thread(
            target=call_high,
            args=("cancel", "order.cancel_action", {"action": {"id": 2}}, {"authority": ["owner", 1]}),
            daemon=True,
        )
        t_reconcile = threading.Thread(
            target=call_high,
            args=("reconcile", "order.query", {"kind": "order"}, None),
            daemon=True,
        )
        for t in (t_submit, t_cancel, t_reconcile):
            t.start()

        _wait_for(lambda: link.health()["pending_requests"] == 5 and link.health()["pending_low_requests"] == 2)

        # Also emit a callback event from peer to verify ACK succeeds cleanly.
        peer.observe("order_callback", {"order_id": "cb-1"})

        # Resume peer -> all 3 high-priority calls, 2 low-priority calls, and callback ACK complete.
        paused.clear()
        for t in (t_submit, t_cancel, t_reconcile, t_low_1, t_low_2):
            t.join(5.0)
            self.assertFalse(t.is_alive())

        self.assertEqual(high_results["submit"]["method"], "order.submit")
        self.assertEqual(high_results["cancel"]["method"], "order.cancel_action")
        self.assertEqual(high_results["reconcile"]["method"], "order.query")
        self.assertEqual(len(low_results), 2)
        self.assertTrue(all(kind == "ok" for kind, _ in low_results))

        _wait_for(lambda: len(peer.events) == 0 and len(persisted) == 1)
        self.assertEqual(link.health()["pending_requests"], 0)
        self.assertEqual(link.health()["pending_low_requests"], 0)


# ---------------------------------------------------------------------------
# 4. Redundant IPC short-circuit & session-level capabilities cache
# ---------------------------------------------------------------------------


def _make_order_service(session_id="sess-1"):
    repo = Mock()
    repo.evidence_marker.return_value = None
    link = Mock(ready=True, execution_ready=True, session_id=session_id)
    link.call.return_value = {"passorder": True, "cancel": True}
    service = OrderService("acc-1", None, {}, link, repository=repo, local_lock=Mock())
    return service, link


def test_history_capabilities_short_circuits_without_ipc_call():
    service, link = _make_order_service()
    link.ready = False  # Even when IPC is disconnected, history_capabilities succeeds locally.
    status, payload = service.handle("history_capabilities", {}, "GET")
    assert status == 200
    assert payload == qmt_history_capabilities(service.adapter.apis)
    link.call.assert_not_called()

    with pytest.raises(OrderError) as bad_param:
        service.handle("history_capabilities", {"unexpected": "1"}, "GET")
    assert bad_param.value.status == 400
    assert bad_param.value.code == "INVALID_PARAMS"

    with pytest.raises(OrderError) as bad_verb:
        service.handle("history_capabilities", {}, "POST")
    assert bad_verb.value.status == 405
    assert bad_verb.value.code == "METHOD_NOT_ALLOWED"
    link.call.assert_not_called()


def test_capabilities_session_cache_and_low_priority_read_queries():
    service, link = _make_order_service(session_id="sess-1")

    # 1st capabilities call fetches via priority="low".
    status, payload = service.handle("capabilities", {}, "GET")
    assert status == 200
    assert payload["qmt_functions"]["passorder"] is True
    assert link.call.call_count == 1
    assert link.call.call_args.args[0] == "order.capabilities"
    assert link.call.call_args.kwargs["priority"] == "low"

    # 2nd capabilities call under same session_id reuses cache (no extra IPC).
    status, _ = service.handle("capabilities", {}, "GET")
    assert status == 200
    assert link.call.call_count == 1

    # force=True bypasses cache.
    service.adapter.refresh_capabilities(force=True)
    assert link.call.call_count == 2
    assert link.call.call_args.kwargs["priority"] == "low"

    # Changing session_id invalidates cache and refreshes with priority="low".
    link.session_id = "sess-2"
    link.call.return_value = {"passorder": True, "smart_algo_passorder": True}
    status, payload = service.handle("capabilities", {}, "GET")
    assert status == 200
    assert payload["qmt_functions"]["smart_algo_passorder"] is True
    assert link.call.call_count == 3
    assert link.call.call_args.kwargs["priority"] == "low"

    # External read-only IPC queries all pass priority="low".
    link.call.reset_mock()
    link.call.return_value = {"m_dAvailable": 10.0}
    for method, params in (
        ("account", {}),
        ("positions", {}),
        ("account_evidence_v1", {}),
        ("positions_evidence_v1", {}),
        ("get_smart_algo_param", {}),
        ("get_history_trade_detail_data", {"startDate": "20260701", "endDate": "20260702"}),
    ):
        link.call.reset_mock()
        link.call.return_value = [] if "positions" in method else {"m_dAvailable": 10.0}
        status, _ = service.handle(method, params, "GET")
        assert status == 200
        assert link.call.call_count == 1
        assert link.call.call_args.args[0] == "order.query"
        assert link.call.call_args.kwargs["priority"] == "low"

    # Internal adapter execution & reconcile calls remain high priority (default, never priority="low").
    service.adapter.authority = ("owner", 1)
    for fn in (
        lambda: service.adapter.submit({"id": "o1"}),
        lambda: service.adapter.cancel_action({"id": "c1"}),
        lambda: service.adapter.prepare_step({"id": "p1"}),
        lambda: service.adapter.query("order"),
    ):
        link.call.reset_mock()
        fn()
        assert link.call.call_count == 1
        assert link.call.call_args.kwargs.get("priority", "high") == "high"


# ---------------------------------------------------------------------------
# 5. Config validation, routing completeness, and health schema
# ---------------------------------------------------------------------------


def test_config_lane_defaults_custom_values_and_validation():
    default_cfg = Config()
    env_default = Config.from_env({"QMT_BRIDGE_TOKEN": TEST_TOKEN})
    for cfg in (default_cfg, env_default):
        assert cfg.feed_workers == 32
        assert cfg.feed_max_in_flight == 64
        assert cfg.order_command_workers == 16
        assert cfg.order_command_max_in_flight == 128
        assert cfg.order_ipc_read_workers == 8
        assert cfg.order_ipc_read_max_in_flight == 8
        assert cfg.order_db_read_workers == 8
        assert cfg.order_db_read_max_in_flight == 16

    custom = Config.from_env({
        "QMT_BRIDGE_TOKEN": TEST_TOKEN,
        "QMT_BRIDGE_FEED_WORKERS": "12",
        "QMT_BRIDGE_FEED_MAX_IN_FLIGHT": "48",
        "QMT_BRIDGE_ORDER_COMMAND_WORKERS": "8",
        "QMT_BRIDGE_ORDER_COMMAND_MAX_IN_FLIGHT": "256",
        "QMT_BRIDGE_ORDER_IPC_READ_WORKERS": "4",
        "QMT_BRIDGE_ORDER_IPC_READ_MAX_IN_FLIGHT": "64",
        "QMT_BRIDGE_ORDER_DB_READ_WORKERS": "4",
        "QMT_BRIDGE_ORDER_DB_READ_MAX_IN_FLIGHT": "32",
    })
    assert (custom.feed_workers, custom.feed_max_in_flight) == (12, 48)
    assert (custom.order_command_workers, custom.order_command_max_in_flight) == (8, 256)
    assert (custom.order_ipc_read_workers, custom.order_ipc_read_max_in_flight) == (4, 64)
    assert (custom.order_db_read_workers, custom.order_db_read_max_in_flight) == (4, 32)

    invalid_envs = [
        # Non-positive / non-integer
        {"QMT_BRIDGE_FEED_WORKERS": "0"},
        {"QMT_BRIDGE_FEED_WORKERS": "-1"},
        {"QMT_BRIDGE_FEED_WORKERS": "abc"},
        {"QMT_BRIDGE_FEED_MAX_IN_FLIGHT": "12.5"},
        # Upper bound violations
        {"QMT_BRIDGE_FEED_WORKERS": "129", "QMT_BRIDGE_FEED_MAX_IN_FLIGHT": "129"},
        {"QMT_BRIDGE_FEED_MAX_IN_FLIGHT": "129"},
        {"QMT_BRIDGE_ORDER_COMMAND_WORKERS": "129"},
        {"QMT_BRIDGE_ORDER_COMMAND_MAX_IN_FLIGHT": "513"},
        {"QMT_BRIDGE_ORDER_IPC_READ_WORKERS": "65"},
        {"QMT_BRIDGE_ORDER_IPC_READ_MAX_IN_FLIGHT": "65"},
        {"QMT_BRIDGE_ORDER_DB_READ_WORKERS": "65"},
        {"QMT_BRIDGE_ORDER_DB_READ_MAX_IN_FLIGHT": "129"},
        # max_in_flight < workers
        {"QMT_BRIDGE_FEED_WORKERS": "40", "QMT_BRIDGE_FEED_MAX_IN_FLIGHT": "32"},
        {"QMT_BRIDGE_FEED_WORKERS": "80"},  # default feed_max_in_flight=64 < 80
        {"QMT_BRIDGE_ORDER_COMMAND_WORKERS": "32", "QMT_BRIDGE_ORDER_COMMAND_MAX_IN_FLIGHT": "16"},
        {"QMT_BRIDGE_ORDER_IPC_READ_WORKERS": "12", "QMT_BRIDGE_ORDER_IPC_READ_MAX_IN_FLIGHT": "8"},
        {"QMT_BRIDGE_ORDER_DB_READ_WORKERS": "20", "QMT_BRIDGE_ORDER_DB_READ_MAX_IN_FLIGHT": "16"},
    ]
    for override in invalid_envs:
        with pytest.raises(ValueError):
            Config.from_env({"QMT_BRIDGE_TOKEN": TEST_TOKEN, **override})

    # Direct dataclass validation rejects bools, out-of-range, and max_in_flight < workers.
    with pytest.raises(ValueError):
        Config(feed_workers=True)
    with pytest.raises(ValueError):
        Config(order_ipc_read_max_in_flight=65)
    with pytest.raises(ValueError):
        Config(order_db_read_workers=16, order_db_read_max_in_flight=8)


def test_routing_completeness_and_health_shape(tmp_path):
    # Partition completeness for ORDER_METHODS and FEED_METHODS.
    order_partition = (
        {"health", "history_capabilities"}
        | ORDER_COMMAND_METHODS
        | ORDER_DB_READ_METHODS
        | ORDER_IPC_READ_METHODS
    )
    assert order_partition == ORDER_METHODS
    assert not (ORDER_COMMAND_METHODS & ORDER_DB_READ_METHODS)
    assert not (ORDER_COMMAND_METHODS & ORDER_IPC_READ_METHODS)
    assert not (ORDER_DB_READ_METHODS & ORDER_IPC_READ_METHODS)
    assert not (CONTROL_METHODS & (ORDER_COMMAND_METHODS | ORDER_DB_READ_METHODS | ORDER_IPC_READ_METHODS | FEED_LANE_METHODS))
    assert (FEED_LANE_METHODS | {"get_download_status"}) == FEED_METHODS

    cfg = Config(bridge_id="test_route_health", token=TEST_TOKEN, log_directory=str(tmp_path))
    executors = BridgeExecutors(cfg)
    try:
        for method in ("health", "get_download_status", "history_capabilities"):
            assert executors.lane_for(method, "GET") == "control"
        for method in ORDER_COMMAND_METHODS:
            assert executors.lane_for(method, "POST") == "order_command"
            assert executors.lane_for(method, "GET") == "control"
        for method in ORDER_DB_READ_METHODS:
            assert executors.lane_for(method, "GET") == "order_db_read"
            assert executors.lane_for(method, "POST") == "control"
        for method in ORDER_IPC_READ_METHODS:
            assert executors.lane_for(method, "GET") == "order_ipc_read"
        for method in ("account", "positions", "get_smart_algo_param"):
            assert executors.lane_for(method, "POST") == "order_ipc_read"
        for method in ("account_evidence_v1", "positions_evidence_v1", "capabilities", "get_history_trade_detail_data"):
            assert executors.lane_for(method, "POST") == "control"
        for method in FEED_LANE_METHODS:
            verb = "POST" if method == "download_history_data" else "GET"
            assert executors.lane_for(method, verb) == "feed"
        assert executors.lane_for("download_history_data", "GET") == "control"
        assert executors.lane_for("nonexistent_method", "GET") == "control"
    finally:
        executors.shutdown(wait=True)

    host = BridgeHost(cfg)
    try:
        health = host.health()
        assert set(health["executors"].keys()) == {
            "order_command",
            "order_ipc_read",
            "order_db_read",
            "feed",
        }
        for lane_metrics in health["executors"].values():
            assert set(lane_metrics.keys()) == {"max_workers", "capacity", "active", "queued", "rejected"}
        assert health["order"]["pending_low_requests"] == 0
        assert health["order"]["low_priority_max_pending"] == 8
        assert health["feed"]["pending_low_requests"] == 0
        assert health["feed"]["low_priority_max_pending"] is None
    finally:
        host.executors.shutdown(wait=True)


# ---------------------------------------------------------------------------
# 6. CR Round 1 regressions (P0-1, P1-1, P1-2, P2-1..P2-4)
# ---------------------------------------------------------------------------


def test_bounded_lane_scale_up_thread_start_failure_no_split_brain():
    async def scenario():
        # Subcase A: 2 workers / 2 capacity; worker-1 is alive and busy when task-2 triggers
        # worker-2 creation which fails. Task-2 must NOT tear slot/active state; it runs on worker-1.
        lane = BoundedLane("test_scale", workers=2, capacity=2, error_code="QUEUE_FULL", error_message="full")
        t1_entered = threading.Event()
        t1_release = threading.Event()
        t2_executed = threading.Event()
        orig_start = threading.Thread.start
        fail_next = [False]

        def flaky_start(self):
            if fail_next[0] and self.name.startswith("ipc-lane-test_scale_"):
                fail_next[0] = False
                raise RuntimeError("simulated OS thread start failure")
            return orig_start(self)

        def work_1():
            t1_entered.set()
            t1_release.wait(5.0)
            return "r1"

        def work_2():
            t2_executed.set()
            return "r2"

        try:
            with patch.object(threading.Thread, "start", flaky_start):
                task1 = asyncio.create_task(lane.run(work_1))
                deadline = time.monotonic() + 3.0
                while not t1_entered.is_set():
                    assert time.monotonic() < deadline
                    await asyncio.sleep(0.005)

                # Worker-1 is alive & busy; fail worker-2 scale-up.
                fail_next[0] = True
                task2 = asyncio.create_task(lane.run(work_2))
                while lane.health()["queued"] < 1:
                    assert time.monotonic() < deadline
                    await asyncio.sleep(0.005)

                # Both slots remain strictly accounted for (no premature release / split-brain).
                h = lane.health()
                assert h["active"] == 1
                assert h["queued"] == 1
                assert lane._slots._value == 0

                with pytest.raises(RemoteError) as full_exc:
                    await lane.run(lambda: "overflow")
                assert full_exc.value.status == 429

                t1_release.set()
                r1, r2 = await asyncio.gather(task1, task2)
                assert (r1, r2) == ("r1", "r2")
                assert t2_executed.is_set()
                assert lane.health()["active"] == 0
                assert lane.health()["queued"] == 0
                assert lane._slots._value == 2
        finally:
            t1_release.set()
            lane.shutdown(wait=True)

        # Subcase B: 0 workers alive and Thread.start fails -> call raises, fn NEVER runs, slot returned.
        lane2 = BoundedLane("test_zero", workers=2, capacity=2, error_code="QUEUE_FULL", error_message="full")
        ran_after_fail = threading.Event()

        def always_fail(self):
            if self.name.startswith("ipc-lane-test_zero_"):
                raise RuntimeError("no threads available")
            return orig_start(self)

        try:
            with patch.object(threading.Thread, "start", always_fail):
                with pytest.raises(RuntimeError, match="no threads available"):
                    await lane2.run(ran_after_fail.set)
            assert not ran_after_fail.is_set()
            assert lane2.health()["active"] == 0
            assert lane2.health()["queued"] == 0
            assert len(lane2._queue) == 0
            assert lane2._slots._value == 2
        finally:
            lane2.shutdown(wait=True)

    asyncio.run(scenario())


def test_bounded_lane_repeated_queued_cancellations_drop_queue_and_payload_refs():
    class _Payload:
        def __init__(self, idx):
            self.blob = bytearray(4096)
            self.idx = idx

    async def scenario():
        lane = BoundedLane("test_cancel_mem", workers=1, capacity=2, error_code="QUEUE_FULL", error_message="full")
        entered = threading.Event()
        release = threading.Event()

        def blocker():
            entered.set()
            release.wait(5.0)
            return "blocker-done"

        weak_refs = []
        try:
            t1 = asyncio.create_task(lane.run(blocker))
            deadline = time.monotonic() + 3.0
            while not entered.is_set():
                assert time.monotonic() < deadline
                await asyncio.sleep(0.005)

            for i in range(100):
                payload = _Payload(i)
                weak_refs.append(weakref.ref(payload))
                queued_task = asyncio.create_task(lane.run(lambda p: p.idx, payload))
                del payload
                while lane.health()["queued"] < 1:
                    assert time.monotonic() < deadline
                    await asyncio.sleep(0.001)
                queued_task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await queued_task
                del queued_task

            assert len(lane._queue) == 0
            assert lane.health()["queued"] == 0
            assert lane.health()["active"] == 1
            assert lane._slots._value == 1

            gc.collect()
            assert all(ref() is None for ref in weak_refs)

            # Lane still cleanly executes subsequent work after 100 queued cancellations.
            t_after = asyncio.create_task(lane.run(lambda: "ok"))
            release.set()
            assert await t1 == "blocker-done"
            assert await t_after == "ok"
            assert lane.health()["active"] == 0
            assert lane.health()["queued"] == 0
            assert len(lane._queue) == 0
        finally:
            release.set()
            lane.shutdown(wait=True)

    asyncio.run(scenario())


def test_capabilities_late_session_no_overwrite_single_flight_and_disconnect():
    # 1) Late S1 response must NOT overwrite newer S2 response.
    service, link = _make_order_service(session_id="S1")
    s1_entered = threading.Event()
    s1_release = threading.Event()

    def slow_then_fast(method, params, timeout=10, priority="high"):
        assert method == "order.capabilities"
        assert priority == "low"
        if link.session_id == "S1" and not s1_entered.is_set():
            s1_entered.set()
            s1_release.wait(5.0)
            return {"passorder": True}
        return {"passorder": False}

    link.call.side_effect = slow_then_fast

    s1_result = {}

    def run_s1():
        s1_result["resp"] = service.handle("capabilities", {}, "GET")

    t_s1 = threading.Thread(target=run_s1, daemon=True)
    t_s1.start()
    assert s1_entered.wait(2.0)

    # Reconnect to S2 and finish S2 capabilities refresh while S1 is still in flight.
    link.session_id = "S2"
    status_s2, payload_s2 = service.handle("capabilities", {}, "GET")
    assert status_s2 == 200
    assert payload_s2["qmt_functions"]["passorder"] is False

    # Now let stale S1 return {"passorder": True}; it MUST be discarded.
    s1_release.set()
    t_s1.join(3.0)
    assert not t_s1.is_alive()
    assert service.adapter.apis == {"passorder": False}
    assert service.adapter._caps_session_id == "S2"
    assert s1_result["resp"][1]["qmt_functions"]["passorder"] is False

    # 2) Same-session concurrent first fetches coalesce via single-flight (only 1 IPC call).
    link.call.reset_mock()
    link.session_id = "S3"
    sf_entered = threading.Event()
    sf_release = threading.Event()
    call_count = [0]

    def single_flight_call(method, params, timeout=10, priority="high"):
        call_count[0] += 1
        sf_entered.set()
        sf_release.wait(5.0)
        return {"passorder": True, "cancel": True}

    link.call.side_effect = single_flight_call
    results = []
    threads = [
        threading.Thread(target=lambda: results.append(service.handle("capabilities", {}, "GET")), daemon=True)
        for _ in range(5)
    ]
    for t in threads:
        t.start()
    assert sf_entered.wait(2.0)
    # Wait briefly so follower threads enter single-flight wait before leader completes.
    time.sleep(0.05)
    sf_release.set()
    for t in threads:
        t.join(3.0)
        assert not t.is_alive()
    assert call_count[0] == 1
    assert len(results) == 5
    assert all(status == 200 and body["qmt_functions"]["passorder"] is True for status, body in results)

    # 3) Disconnect clears/hides stale cached capabilities.
    link.call.reset_mock()
    link.ready = False
    link.session_id = None
    status_disc, payload_disc = service.handle("capabilities", {}, "GET")
    assert status_disc == 200
    link.call.assert_not_called()
    assert payload_disc["qmt_functions"]["passorder"] is False
    assert all(not path["function_available"] for path in payload_disc["paths"])


def test_wrapped_and_subclassed_bridge_host_handle_does_not_double_acquire_command_slots(tmp_path):
    class SubBridgeHost(BridgeHost):
        def handle(self, method, params, verb):
            return super().handle(method, params, verb)

    async def scenario():
        for use_subclass in (True, False):
            cfg = Config(
                bridge_id="test_wrap_" + ("sub" if use_subclass else "inst"),
                token=TEST_TOKEN,
                log_directory=str(tmp_path),
                order_command_workers=1,
                order_command_max_in_flight=1,
            )
            host = SubBridgeHost(cfg) if use_subclass else BridgeHost(cfg)
            host.lifecycle = "RUNNING"
            host.order.handle = lambda method, params, verb: (202, {"method": method})
            if not use_subclass:
                orig_handle = host.handle
                host.handle = lambda method, params, verb: orig_handle(method, params, verb)
            app = create_app(cfg, host)
            transport = httpx.ASGITransport(app=app)
            try:
                async with httpx.AsyncClient(transport=transport, base_url="http://test", headers=AUTH_HEADERS) as client:
                    resp = await client.post("/submit_order", json={"client_order_id": "wrap-1"})
                    assert resp.status_code == 202
                    assert host.command_slots._value == 1
            finally:
                host.executors.shutdown(wait=True)

    asyncio.run(scenario())


def test_bridge_host_stop_drains_db_pool_after_executors_shutdown(tmp_path):
    cfg = Config(
        bridge_id="test_stop_pool",
        token=TEST_TOKEN,
        log_directory=str(tmp_path),
        order_db_read_workers=1,
        order_db_read_max_in_flight=1,
    )
    host = BridgeHost(cfg)
    host.lifecycle = "RUNNING"
    events = []
    db_entered = threading.Event()
    db_release = threading.Event()

    class _FakeRepo:
        def __init__(self):
            self.closed_conns = 0
            self.pooled = []

        def _close_pool(self):
            events.append("close_pool")
            self.closed_conns += len(self.pooled)
            self.pooled.clear()

    fake_repo = _FakeRepo()
    host.order.runtime.repo = fake_repo
    host.order.stop = lambda: (events.append("order_stop"), host.order.runtime.stopped_event.set())
    host.feed_link.stop = lambda: events.append("feed_link_stop")
    host.order_link.stop = lambda: events.append("order_link_stop")
    host.logger.request_stop = lambda: None
    host.logger.join = lambda _t: True

    def slow_db_read():
        db_entered.set()
        db_release.wait(5.0)
        # Simulate an in-flight HTTP DB thread returning a connection to the pool late.
        fake_repo.pooled.append(object())
        events.append("db_thread_finished")
        return 200, {"orders": []}

    async def trigger_and_stop():
        task = asyncio.create_task(host.executors.order_db_read.run(slow_db_read))
        deadline = time.monotonic() + 3.0
        while not db_entered.is_set():
            assert time.monotonic() < deadline
            await asyncio.sleep(0.005)

        stop_thread = threading.Thread(target=host.stop, daemon=True)
        stop_thread.start()
        _wait_for(lambda: "order_stop" in events)
        db_release.set()
        await task
        stop_thread.join(3.0)
        assert not stop_thread.is_alive()

    asyncio.run(trigger_and_stop())
    assert fake_repo.pooled == []
    assert fake_repo.closed_conns == 1
    assert events.index("db_thread_finished") < events.index("close_pool")
    assert host.lifecycle == "STOPPED"


def test_config_positional_args_backward_compatible():
    cfg = Config(
        "0.0.0.0",
        9999,
        "bridge-pos",
        "000123",
        TEST_TOKEN,
        None,
        15,
        180,
        20,
        "DEBUG",
        "custom/logs",
        {"submit_batch_size": 5},
    )
    assert cfg.host == "0.0.0.0"
    assert cfg.port == 9999
    assert cfg.bridge_id == "bridge-pos"
    assert cfg.account_id == "000123"
    assert cfg.token == TEST_TOKEN
    assert cfg.pg_config is None
    assert cfg.request_timeout == 15
    assert cfg.download_timeout == 180
    assert cfg.timeout_keep_alive == 20
    assert cfg.log_level == "DEBUG"
    assert cfg.log_directory == "custom/logs"
    assert cfg.settings == {"submit_batch_size": 5}
    assert (cfg.feed_workers, cfg.feed_max_in_flight) == (32, 64)
    assert (cfg.order_command_workers, cfg.order_command_max_in_flight) == (16, 128)
    assert (cfg.order_ipc_read_workers, cfg.order_ipc_read_max_in_flight) == (8, 8)
    assert (cfg.order_db_read_workers, cfg.order_db_read_max_in_flight) == (8, 16)


def test_bridge_link_run_pump_prioritizes_high_and_ack_with_16_to_1_anti_starvation():
    class _PumpStubEndpoint:
        def __init__(self):
            self.incoming = queue.Queue()
            self.sent = []
            self.lock = threading.Lock()
            self.hold_poll = threading.Event()
            self.in_hold = threading.Event()
            self.release_hold = threading.Event()

        def poll(self):
            if self.hold_poll.is_set() and not self.release_hold.is_set():
                self.in_hold.set()
                self.release_hold.wait(5.0)
            frames = []
            while True:
                try:
                    frames.append(self.incoming.get_nowait())
                except queue.Empty:
                    return frames

        def send(self, frame):
            with self.lock:
                self.sent.append(frame)

        def close(self):
            self.release_hold.set()

    ep = _PumpStubEndpoint()
    link = BridgeLink(
        "pump-prio",
        "order",
        "bridge",
        "acc",
        endpoint_factory=lambda *a, **kw: ep,
        max_pending=64,
        low_priority_max_pending=8,
    )
    link.start()
    try:
        ep.incoming.put({
            "type": "hello",
            "protocol": 1,
            "role": "order",
            "bridge_id": "bridge",
            "account_id": "acc",
            "boot_id": "boot-1",
        })
        _wait_for(lambda: link.session_id is not None)
        ep.incoming.put({
            "type": "heartbeat",
            "session_id": link.session_id,
            "boot_id": "boot-1",
            "ready": True,
        })
        _wait_for(lambda: link.ready)

        # Hold the real _run() pump inside poll() so we can stage low, high, and ACK frames
        # simultaneously before the next real pump send cycle.
        ep.hold_poll.set()
        assert ep.in_hold.wait(2.0)

        with ep.lock:
            ep.sent.clear()

        # Enqueue 4 low-priority requests FIRST, then 19 high-priority requests + 1 ACK.
        # Real _run() must still send high/ACK ahead of low, with 1 low interleaved after 16 high!
        deadline = time.monotonic() + 10.0
        with link._lock:
            for i in range(4):
                rid = f"low-{i}"
                link._pending[rid] = {"done": threading.Event(), "deadline": deadline,
                                      "result": None, "error": None, "priority": "low"}
                link._pending_low += 1
                link._outgoing_low.put_nowait((link.session_id, {
                    "type": "request", "session_id": link.session_id, "request_id": rid,
                    "method": "order.query", "params": {"i": i},
                }))
            for i in range(19):
                rid = f"high-{i}"
                link._pending[rid] = {"done": threading.Event(), "deadline": deadline,
                                      "result": None, "error": None, "priority": "high"}
                link._outgoing_high.put_nowait((link.session_id, {
                    "type": "request", "session_id": link.session_id, "request_id": rid,
                    "method": "order.submit", "params": {"i": i},
                }))
        link._queue_ack("boot-1", 99)

        # Release _run() and wait until all 24 staged frames are actually sent by _run().
        ep.release_hold.set()
        _wait_for(lambda: len(ep.sent) >= 24)

        with ep.lock:
            sent = list(ep.sent[:24])

        tags = [
            "ack" if f["type"] == "ack" else ("low" if f["request_id"].startswith("low-") else "high")
            for f in sent
        ]
        # First 16 sent frames must all be high priority (no low frame before 16 high frames).
        assert tags[:16] == ["high"] * 16
        # 17th frame must be low-0 (16:1 anti-starvation).
        assert sent[16]["request_id"] == "low-0"
        # Next 4 frames finish remaining 3 high requests + the ACK (all ahead of low-1..low-3).
        assert tags[17:21] == ["high", "high", "high", "ack"]
        # Final 3 frames are the remaining low-priority queries.
        assert [f["request_id"] for f in sent[21:24]] == ["low-1", "low-2", "low-3"]
    finally:
        ep.release_hold.set()
        link.stop()


# ---------------------------------------------------------------------------
# 7. CR Round 2 regressions (P0, P1-1, P1-2, P1-3, P2)
# ---------------------------------------------------------------------------


def test_bounded_lane_same_turn_cancel_prevents_worker_pickup():
    async def scenario():
        lane = BoundedLane("test_sync_cancel", workers=1, capacity=2, error_code="COMMAND_CAPACITY_EXCEEDED",
                           error_message="full")
        first_entered = threading.Event()
        release_first = threading.Event()
        first_finished = threading.Event()
        executed = []

        def submit_first():
            executed.append("order-1")
            first_entered.set()
            release_first.wait(5.0)
            first_finished.set()
            return "order-1"

        def submit_second():
            executed.append("order-2")
            return "order-2"

        try:
            task1 = asyncio.create_task(lane.run(submit_first))
            deadline = time.monotonic() + 3.0
            while not first_entered.is_set():
                assert time.monotonic() < deadline
                await asyncio.sleep(0.005)

            task2 = asyncio.create_task(lane.run(submit_second))
            while lane.health()["queued"] < 1:
                assert time.monotonic() < deadline
                await asyncio.sleep(0.005)

            # Same event-loop turn (NO await between cancel and releasing worker):
            # _LaneFuture.cancel() must synchronously remove task2 from _queue under _cond
            # before worker-1 finishes order-1 and checks _queue!
            task2.cancel()
            release_first.set()
            assert first_finished.wait(3.0)
            # Wait synchronously for worker-1 to loop back to idle before yielding to event loop.
            _wait_for(lambda: lane._idle_workers == 1 and lane.health()["active"] == 0)

            assert executed == ["order-1"]
            assert await task1 == "order-1"
            with pytest.raises(asyncio.CancelledError):
                await task2
            assert len(lane._queue) == 0
            assert lane.health()["active"] == 0
            assert lane.health()["queued"] == 0
            assert lane._slots._value == 2
        finally:
            release_first.set()
            lane.shutdown(wait=True)

    asyncio.run(scenario())


def test_bounded_lane_thread_constructor_failure_does_not_leak_or_hang_shutdown():
    async def scenario():
        lane = BoundedLane("test_ctor_fail", workers=2, capacity=2, error_code="QUEUE_FULL", error_message="full")
        ran = threading.Event()

        def failing_thread(*args, **kwargs):
            raise RuntimeError("thread ctor boom")

        with patch("service.ipc_bridge.executors.threading.Thread", side_effect=failing_thread):
            with pytest.raises(RuntimeError, match="thread ctor boom"):
                await lane.run(ran.set)

        assert not ran.is_set()
        assert lane.health()["active"] == 0
        assert lane.health()["queued"] == 0
        assert lane._alive_workers == 0
        assert lane._starting_workers == 0
        assert lane._slots._value == 2

        # shutdown(wait=True) must return immediately without hanging.
        started = time.monotonic()
        lane.shutdown(wait=True)
        assert time.monotonic() - started < 1.0

    asyncio.run(scenario())


def test_bounded_lane_idle_worker_releases_previous_response_value():
    class _LargeResponse:
        def __init__(self):
            self.data = bytearray(16384)

    async def scenario():
        lane = BoundedLane("test_idle_gc", workers=1, capacity=2, error_code="QUEUE_FULL", error_message="full")
        try:
            resp = await lane.run(_LargeResponse)
            ref = weakref.ref(resp)
            del resp
            # Yield once so Task.__wakeup releases the completed future, and wait for idle worker.
            await asyncio.sleep(0)
            _wait_for(lambda: lane._idle_workers == 1 and lane.health()["active"] == 0)
            gc.collect()
            assert ref() is None
        finally:
            lane.shutdown(wait=True)

    asyncio.run(scenario())


def test_capabilities_lock_pause_malformed_result_and_waiter_timeout():
    # 1) Thread paused before acquiring _caps_lock when link transitions ready=False -> S2 ready=True
    # must NOT wipe S2's cached capabilities.
    service, link = _make_order_service(session_id=None)
    link.ready = False
    adapter = service.adapter

    paused_result = {}
    adapter._caps_lock.acquire()
    try:
        thread = threading.Thread(target=lambda: paused_result.setdefault("apis", adapter.apis), daemon=True)
        thread.start()
        time.sleep(0.03)
        # While thread is waiting on _caps_lock, reconnect to S2 and populate S2 cache.
        link.ready = True
        link.session_id = "S2"
        adapter._apis = {"passorder": True}
        adapter._caps_session_id = "S2"
    finally:
        adapter._caps_lock.release()
    thread.join(2.0)
    assert not thread.is_alive()
    assert paused_result["apis"] == {"passorder": True}
    assert adapter.apis == {"passorder": True}
    assert adapter._caps_session_id == "S2"

    # 2) Malformed non-dict order.capabilities result cleans _caps_inflight and wakes followers with 500.
    service2, link2 = _make_order_service(session_id="S-bad")
    bad_entered = threading.Event()
    bad_release = threading.Event()

    def malformed_call(method, params, timeout=10, priority="high"):
        bad_entered.set()
        bad_release.wait(5.0)
        return ["not-a-dict"]

    link2.call.side_effect = malformed_call
    errors = []

    def call_caps():
        try:
            service2.handle("capabilities", {}, "GET")
        except Exception as exc:
            errors.append(exc)

    threads = [threading.Thread(target=call_caps, daemon=True) for _ in range(3)]
    for t in threads:
        t.start()
    assert bad_entered.wait(2.0)
    time.sleep(0.05)
    bad_release.set()
    for t in threads:
        t.join(3.0)
        assert not t.is_alive()
    assert len(errors) == 3
    assert all(isinstance(e, OrderError) and e.status == 500 and e.code == "INVALID_QMT_RESULT" for e in errors)
    assert service2.adapter._caps_inflight == {}

    # 3) Follower waiting on slow leader times out with explicit 504 QMT_TIMEOUT (never silent 200).
    service3, link3 = _make_order_service(session_id="S-slow")
    service3.adapter.timeout = 0.05  # follower wait budget = timeout + 1.0 = 1.05s
    slow_entered = threading.Event()
    slow_release = threading.Event()

    def slow_call(method, params, timeout=10, priority="high"):
        slow_entered.set()
        slow_release.wait(5.0)
        return {"passorder": True}

    link3.call.side_effect = slow_call
    leader_done = threading.Event()
    leader = threading.Thread(
        target=lambda: (service3.handle("capabilities", {}, "GET"), leader_done.set()),
        daemon=True,
    )
    leader.start()
    assert slow_entered.wait(2.0)
    try:
        with pytest.raises(OrderError) as timeout_exc:
            service3.handle("capabilities", {}, "GET")
        assert timeout_exc.value.status == 504
        assert timeout_exc.value.code == "QMT_TIMEOUT"
    finally:
        slow_release.set()
        leader.join(3.0)
    assert leader_done.is_set()
    assert service3.adapter._caps_inflight == {}


def test_bounded_lane_shutdown_wait_from_worker_thread_raises_runtime_error():
    async def scenario():
        lane = BoundedLane("test_self_shutdown", workers=1, capacity=2, error_code="QUEUE_FULL", error_message="full")
        try:
            with pytest.raises(RuntimeError, match="cannot call shutdown\\(wait=True\\) from a worker thread"):
                await lane.run(lane.shutdown, True)
        finally:
            lane.shutdown(wait=True)

    asyncio.run(scenario())

