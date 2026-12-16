"""Item 67 regression tests: FEED account-free handshake, legacy compatibility, ORDER strictness, and account/positions routing."""
import os
import tempfile
import threading
import time
import unittest
import uuid

from fastapi.testclient import TestClient
import pytest

from service.ipc_bridge.app import BridgeHost, ORDER_METHODS, create_app
from service.ipc_bridge.config import Config
from service.ipc_bridge.executors import (
    BridgeExecutors,
    FEED_LANE_METHODS,
    ORDER_IPC_READ_METHODS,
)
from service.ipc_bridge.feed.requests import FEED_METHODS
from service.ipc_bridge.feed.service import FeedService
from service.ipc_bridge.ipc_protocol.feed_contracts import FeedError
from service.ipc_bridge.ipc_protocol.order_queries import METHODS as ORDER_QUERIES
from service.ipc_bridge.ipc_protocol.winpipe import PipeEndpoint
from service.ipc_bridge.qmt_runtime.executor import QmtRuntime
from service.ipc_bridge.qmt_runtime.feed import api as qmt_feed_api
from service.ipc_bridge.transport.pipe.client import (
    BridgeLink,
    MAX_FEED_ECHO_ACCOUNT_ID_LEN,
    RemoteError,
)


TEST_TOKEN = "test-item67-feed-no-account-token-0123456789ab"
AUTH_HEADERS = {"Authorization": f"Bearer {TEST_TOKEN}"}
ACCOUNT_POSITION_METHODS = (
    "account",
    "positions",
    "account_evidence_v1",
    "positions_evidence_v1",
)


class _DummyEndpoint:
    def __init__(self, name="pipe", server=True):
        self.name = name
        self.server = server
        self.sent = []
        self.closed = False

    def poll(self):
        return []

    def send(self, frame):
        self.sent.append(frame)

    def close(self):
        self.closed = True


def _wait_for(predicate, timeout=4.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.005)
    raise AssertionError("condition did not become true within timeout")


# ---------------------------------------------------------------------------
# 1. BridgeLink FEED handshake (account-free + legacy echo + identity checks)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "hello_extra, expected_welcome_account",
    [
        ({}, None),
        ({"account_id": None}, None),
        ({"account_id": ""}, ""),
        ({"account_id": "99999999"}, "99999999"),
        ({"account_id": "66027616"}, "66027616"),
        ({"account_id": "a" * MAX_FEED_ECHO_ACCOUNT_ID_LEN}, "a" * MAX_FEED_ECHO_ACCOUNT_ID_LEN),
        ({"account_id": "a" * (MAX_FEED_ECHO_ACCOUNT_ID_LEN + 1)}, None),
        ({"account_id": "a" * 1024}, None),
        ({"account_id": 12345}, None),
        ({"account_id": True}, None),
        ({"account_id": ["66027616"]}, None),
        ({"account_id": {"id": "66027616"}}, None),
    ],
)
def test_bridge_link_feed_accepts_any_or_missing_account_id(hello_extra, expected_welcome_account):
    ep = _DummyEndpoint()
    link = BridgeLink("pipe-feed", "feed", "staging", None, endpoint_factory=lambda *a, **kw: ep)
    link._endpoint = ep
    assert link.account_id is None

    hello = {
        "type": "hello",
        "protocol": 1,
        "role": "feed",
        "bridge_id": "staging",
        "boot_id": "boot-feed-1",
        **hello_extra,
    }
    link._frame(hello)
    assert link.session_id is not None
    assert len(ep.sent) == 1
    welcome = ep.sent[0]
    assert welcome["type"] == "welcome"
    assert welcome["protocol"] == 1
    assert welcome["role"] == "feed"
    assert welcome["bridge_id"] == "staging"
    assert welcome["account_id"] == expected_welcome_account
    assert welcome["session_id"] == link.session_id


@pytest.mark.parametrize(
    "bad_fields",
    [
        {"bridge_id": "wrong-bridge"},
        {"role": "order"},
        {"role": "unknown"},
        {"protocol": 2},
        {"protocol": None},
        {"boot_id": ""},
        {"boot_id": None},
    ],
)
def test_bridge_link_feed_still_rejects_wrong_bridge_role_protocol_or_boot(bad_fields):
    ep = _DummyEndpoint()
    link = BridgeLink("pipe-feed", "feed", "staging", None, endpoint_factory=lambda *a, **kw: ep)
    link._endpoint = ep
    hello = {
        "type": "hello",
        "protocol": 1,
        "role": "feed",
        "bridge_id": "staging",
        "boot_id": "boot-feed-1",
    }
    hello.update(bad_fields)
    with pytest.raises(RemoteError) as exc_info:
        link._frame(hello)
    assert exc_info.value.code == "IPC_IDENTITY_MISMATCH"
    assert link.session_id is None
    assert ep.sent == []


# ---------------------------------------------------------------------------
# 2. BridgeLink ORDER strict account_id enforcement (zero regression)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("bad_account", [None, "", "   ", 66027616])
def test_bridge_link_order_rejects_invalid_account_id_at_init(bad_account):
    with pytest.raises(ValueError):
        BridgeLink("pipe-order", "order", "staging", bad_account)


@pytest.mark.parametrize(
    "hello_extra",
    [
        {},
        {"account_id": None},
        {"account_id": ""},
        {"account_id": "   "},
        {"account_id": "99999999"},
        {"account_id": 66027616},
    ],
)
def test_bridge_link_order_strictly_rejects_missing_empty_or_mismatched_account_id(hello_extra):
    ep = _DummyEndpoint()
    link = BridgeLink("pipe-order", "order", "staging", "66027616", endpoint_factory=lambda *a, **kw: ep)
    link._endpoint = ep
    hello = {
        "type": "hello",
        "protocol": 1,
        "role": "order",
        "bridge_id": "staging",
        "boot_id": "boot-order-1",
        **hello_extra,
    }
    with pytest.raises(RemoteError) as exc_info:
        link._frame(hello)
    assert exc_info.value.code == "IPC_IDENTITY_MISMATCH"
    assert link.session_id is None
    assert ep.sent == []


def test_bridge_link_order_accepts_exact_matching_account_id():
    ep = _DummyEndpoint()
    link = BridgeLink("pipe-order", "order", "staging", "66027616", endpoint_factory=lambda *a, **kw: ep)
    link._endpoint = ep
    link._frame({
        "type": "hello",
        "protocol": 1,
        "role": "order",
        "bridge_id": "staging",
        "account_id": "66027616",
        "boot_id": "boot-order-1",
    })
    assert link.session_id is not None
    assert ep.sent[0]["account_id"] == "66027616"


# ---------------------------------------------------------------------------
# 3. Account & Positions routing anti-regression protection
# ---------------------------------------------------------------------------


def test_feed_and_order_methods_disjoint_and_account_positions_order_only():
    assert FEED_METHODS.isdisjoint(ORDER_METHODS)
    assert FEED_LANE_METHODS.isdisjoint(ORDER_METHODS)

    executors = BridgeExecutors(Config(token=TEST_TOKEN))
    try:
        for method in ACCOUNT_POSITION_METHODS:
            assert method in ORDER_QUERIES
            assert method in ORDER_METHODS
            assert method in ORDER_IPC_READ_METHODS
            assert method not in FEED_METHODS
            assert method not in FEED_LANE_METHODS
            assert executors.lane_for(method, "GET") == "order_ipc_read"
            assert executors.lane_for(method, "GET") != "feed"
    finally:
        executors.shutdown(wait=True)

    # FeedService must reject account/positions methods with 404 without invoking IPC.
    feed_calls = []
    feed_service = FeedService(lambda *a, **kw: feed_calls.append((a, kw)) or {})
    try:
        for method in ACCOUNT_POSITION_METHODS:
            for verb in ("GET", "POST"):
                status, payload = feed_service.handle(method, {}, verb)
                assert status == 404
                assert payload["error"]["code"] == "METHOD_NOT_FOUND"
    finally:
        feed_service.close()
        feed_service._worker.join(2)
    assert feed_calls == []

    # QMT feed dispatcher must also reject account/positions methods with 404.
    for method in ACCOUNT_POSITION_METHODS:
        with pytest.raises(FeedError) as exc_info:
            qmt_feed_api.dispatch_request(None, {"method": method, "params": {}})
        assert exc_info.value.status == 404
        assert exc_info.value.code == "METHOD_NOT_FOUND"


# ---------------------------------------------------------------------------
# 4. Real Windows named-pipe integration: legacy feed, new feed, order strictness,
#    and split-link account/positions routing
# ---------------------------------------------------------------------------


class _LegacyFeedPeer:
    """Replicates pre-Item-67 ipc_feed QmtRuntime handshake (sends account_id & checks welcome.account_id)."""

    def __init__(self, pipe_name, bridge_id, account_id, execute):
        self.pipe_name = pipe_name
        self.bridge_id = bridge_id
        self.account_id = account_id
        self.execute = execute
        self.boot_id = str(uuid.uuid4())
        self.endpoint = None
        self.session_id = None
        self.hello_sent = False
        self.next_heartbeat = 0.0
        self.welcome_error = None
        self.welcome_frame = None

    def tick(self):
        if self.endpoint is None:
            self.endpoint = PipeEndpoint(self.pipe_name, server=False)
        frames = self.endpoint.poll()
        if not self.endpoint.connected:
            return
        if not self.hello_sent:
            self.endpoint.send({
                "type": "hello",
                "protocol": 1,
                "role": "feed",
                "bridge_id": self.bridge_id,
                "account_id": self.account_id,
                "boot_id": self.boot_id,
                "session_id": None,
                "capabilities": {"protocol": 1, "callbacks": False},
            })
            self.hello_sent = True
        for frame in frames:
            kind = frame.get("type")
            if kind == "welcome":
                # Exact legacy QmtRuntime._frame validation:
                if (
                    frame.get("protocol") != 1
                    or frame.get("role") != "feed"
                    or frame.get("bridge_id") != self.bridge_id
                    or frame.get("account_id") != self.account_id
                    or not isinstance(frame.get("session_id"), str)
                ):
                    self.welcome_error = "INVALID_WELCOME"
                    raise RuntimeError("INVALID_WELCOME")
                self.welcome_frame = frame
                self.session_id = frame["session_id"]
            elif kind == "request" and frame.get("session_id") == self.session_id:
                payload = self.execute(frame["method"], frame.get("params", {}))
                self.endpoint.send({
                    "type": "result",
                    "boot_id": self.boot_id,
                    "session_id": self.session_id,
                    "request_id": frame["request_id"],
                    "status": 200,
                    "payload": payload,
                })
        if self.session_id and time.monotonic() >= self.next_heartbeat:
            self.endpoint.send({
                "type": "heartbeat",
                "boot_id": self.boot_id,
                "session_id": self.session_id,
                "ready": True,
                "authority_ready": False,
                "qmt_ms": 1.0,
                "gap": False,
                "seen_count": 0,
                "capabilities": {"protocol": 1, "callbacks": False},
            })
            self.next_heartbeat = time.monotonic() + 0.1
        self.endpoint.flush_writes()

    def close(self):
        if self.endpoint is not None:
            self.endpoint.close()
            self.endpoint = None


@unittest.skipUnless(os.name == "nt", "Windows named pipes")
class FeedNoAccountPipeIntegrationTests(unittest.TestCase):
    def _run_peer_thread(self, peer):
        stop = threading.Event()

        def loop():
            try:
                while not stop.is_set():
                    try:
                        peer.tick()
                    except Exception:
                        pass
                    stop.wait(0.002)
            finally:
                peer.close()

        thread = threading.Thread(target=loop, daemon=True)
        thread.start()

        def cleanup():
            stop.set()
            thread.join(3)

        self.addCleanup(cleanup)
        return stop, thread

    def test_legacy_ipc_feed_with_any_account_handshakes_with_new_bridge(self):
        for legacy_account in ("66027616", "99990001"):
            with self.subTest(legacy_account=legacy_account):
                pipe_name = "qmt-legacy-feed-" + uuid.uuid4().hex
                link = BridgeLink(pipe_name, "feed", "bridge-compat", None)
                link.start()
                try:
                    peer = _LegacyFeedPeer(
                        pipe_name,
                        "bridge-compat",
                        legacy_account,
                        lambda m, p: {"method": m, "legacy": True},
                    )
                    stop, thread = self._run_peer_thread(peer)
                    _wait_for(lambda: link.ready)
                    self.assertIsNone(peer.welcome_error)
                    self.assertEqual(peer.welcome_frame["account_id"], legacy_account)
                    res = link.call("get_sector_list", {}, timeout=3.0)
                    self.assertEqual(res, {"method": "get_sector_list", "legacy": True})
                    stop.set()
                    thread.join(3)
                finally:
                    link.stop()

    def test_order_pipe_rejects_mismatched_account_id_end_to_end(self):
        pipe_name = "qmt-order-strict-" + uuid.uuid4().hex
        link = BridgeLink(pipe_name, "order", "bridge-strict", "66027616")
        link.start()
        self.addCleanup(link.stop)

        calls = []
        wrong_peer = QmtRuntime(
            "order", "bridge-strict", "99999999", pipe_name,
            lambda m, p: calls.append((m, p)) or {},
        )
        self._run_peer_thread(wrong_peer)
        _wait_for(lambda: link.last_error == "IPC_IDENTITY_MISMATCH")
        self.assertFalse(link.ready)
        self.assertEqual(calls, [])

    def test_split_link_account_and_positions_only_route_to_order_link(self):
        with tempfile.TemporaryDirectory() as directory:
            cfg = Config(
                bridge_id="item67_" + uuid.uuid4().hex[:12],
                account_id="66027616",
                token=TEST_TOKEN,
                log_directory=directory,
            )
            host = BridgeHost(cfg)
            self.assertIsNone(host.feed_link.account_id)
            self.assertEqual(host.order_link.account_id, "66027616")

            order_calls = []
            feed_calls = []

            def order_exec(method, params):
                order_calls.append((method, params))
                if method == "order.capabilities":
                    return {"passorder": True}
                if method == "order.query":
                    req = params["request"]
                    qmethod = req["method"]
                    if qmethod == "account":
                        return {"m_strAccountID": "66027616", "m_dAvailable": 1000.0, "m_dBalance": 2000.0}
                    if qmethod == "positions":
                        return [{"m_strInstrumentID": "600000", "m_nVolume": 100}]
                raise AssertionError(f"unexpected order method: {method}")

            def feed_exec(method, params):
                feed_calls.append((method, params))
                return [["沪深300"], []]

            with TestClient(create_app(cfg, host), headers=AUTH_HEADERS) as client:
                # Phase 1: ONLY order_link connected; feed_link disconnected.
                order_peer = QmtRuntime("order", cfg.bridge_id, cfg.account_id, cfg.pipe_name("order"), order_exec)
                order_stop, order_thread = self._run_peer_thread(order_peer)
                _wait_for(lambda: host.order_link.ready)
                self.assertFalse(host.feed_link.ready)

                self.assertEqual(client.get("/account").status_code, 200)
                self.assertEqual(client.post("/account", json={}).status_code, 200)
                self.assertEqual(client.get("/positions").status_code, 200)
                self.assertEqual(client.post("/positions", json={}).status_code, 200)
                self.assertEqual(client.get("/account_evidence_v1").status_code, 200)
                self.assertEqual(client.get("/positions_evidence_v1").status_code, 200)
                self.assertEqual(len(order_calls), 6)
                self.assertEqual(feed_calls, [])

                # Feed route fails when only order_link is connected.
                r_feed_down = client.get("/get_sector_list")
                self.assertEqual(r_feed_down.status_code, 503)
                self.assertEqual(r_feed_down.json()["error"]["code"], "EXECUTOR_NOT_READY")

                # Disconnect order_link; connect ONLY feed_link (without account_id!).
                order_stop.set()
                order_thread.join(3)
                _wait_for(lambda: not host.order_link.ready)

                feed_peer = QmtRuntime("feed", cfg.bridge_id, None, cfg.pipe_name("feed"), feed_exec)
                feed_stop, feed_thread = self._run_peer_thread(feed_peer)
                _wait_for(lambda: host.feed_link.ready)
                self.assertFalse(host.order_link.ready)

                # Feed route works with account-free feed peer.
                r_feed_ok = client.get("/get_sector_list")
                self.assertEqual(r_feed_ok.status_code, 200)
                self.assertEqual(r_feed_ok.json(), [["沪深300"], []])
                self.assertEqual(len(feed_calls), 1)

                # Health and metrics remain clean when feed_link.account_id is None.
                r_health = client.get("/health")
                self.assertEqual(r_health.status_code, 200)
                self.assertTrue(r_health.json()["feed"]["ready"])
                self.assertFalse(r_health.json()["order"]["ready"])
                self.assertEqual(client.get("/metrics").status_code, 200)

                # Account & positions (GET and POST) MUST fail with 503 and NEVER route to feed_link!
                for verb, path in (
                    ("GET", "/account"),
                    ("POST", "/account"),
                    ("GET", "/positions"),
                    ("POST", "/positions"),
                    ("GET", "/account_evidence_v1"),
                    ("GET", "/positions_evidence_v1"),
                ):
                    resp = client.post(path, json={}) if verb == "POST" else client.get(path)
                    self.assertEqual(resp.status_code, 503, f"{verb} {path} must fail when order_link is disconnected")
                    self.assertEqual(resp.json()["error"]["code"], "EXECUTOR_NOT_READY")
                self.assertEqual(len(feed_calls), 1, "account/positions must never touch feed_link")

                feed_stop.set()
                feed_thread.join(3)


if __name__ == "__main__":
    unittest.main()
