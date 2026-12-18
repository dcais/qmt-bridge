"""Unit and real-pipe integration tests for event-driven IPC wakeup & write flushing."""
import ast
import ctypes
import os
from pathlib import Path
import queue
import random
import statistics
import subprocess
import sys
import threading
import time
import unittest
from unittest.mock import patch
import uuid

from service.ipc_bridge.ipc_protocol import winpipe
from service.ipc_bridge.ipc_protocol.winpipe import (
    PipeDisconnected,
    PipeEndpoint,
    PipeWakeEvent,
    wait_handles,
)
from service.ipc_bridge.qmt_runtime.executor import QmtRuntime
from service.ipc_bridge.transport.pipe import client as pipe_client
from service.ipc_bridge.transport.pipe.client import BridgeLink, RemoteError
from tools import build_ipc_strategies as builder


ROOT = Path(__file__).resolve().parents[1]


def _wait_for(predicate, timeout=4.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.002)
    raise AssertionError("condition did not become true within timeout")


class _EventDrivenPeer:
    """Real PipeEndpoint peer using QmtRuntime + WaitForMultipleObjects for immediate reply."""

    def __init__(self, name, role="feed", bridge_id="bridge", account_id="account", execute=None):
        self.calls = []
        self._custom_execute = execute
        self.runtime = QmtRuntime(role, bridge_id, account_id, name, self._execute)
        self._stop = threading.Event()
        self._wake = PipeWakeEvent() if os.name == "nt" else None
        self._commands = queue.Queue()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _execute(self, method, params):
        self.calls.append((method, params))
        if self._custom_execute is not None:
            return self._custom_execute(method, params)
        return {"method": method, "params": params}

    def run_command(self, fn):
        self._commands.put(fn)
        if self._wake is not None:
            self._wake.set()

    def observe(self, event, payload):
        self.runtime.observe(event, payload)
        if self._wake is not None:
            self._wake.set()

    def _run(self):
        try:
            while not self._stop.is_set():
                while True:
                    try:
                        cmd = self._commands.get_nowait()
                    except queue.Empty:
                        break
                    cmd()
                self.runtime.tick()
                ep = self.runtime.endpoint
                if ep is None or not ep.connected:
                    self._stop.wait(0.002)
                    continue
                if ep.needs_pump():
                    continue
                if self._wake is not None:
                    self._wake.reset()
                    if self._stop.is_set() or not self._commands.empty():
                        continue
                    handles = [self._wake.handle] + ep.pending_wait_handles()
                    wait_handles(handles, 20)
                else:
                    self._stop.wait(0.002)
        finally:
            try:
                self.runtime.close()
            finally:
                if self._wake is not None:
                    self._wake.close()

    def close(self):
        self._stop.set()
        if self._wake is not None:
            self._wake.set()
        self._thread.join(3.0)
        if self._thread.is_alive():
            raise AssertionError("event-driven peer did not stop")


class _PeriodicTickPeer:
    """Real PipeEndpoint peer simulating QMT schedule_run (~15.6ms Windows tick)."""

    def __init__(self, name, interval_s=0.015, role="order", bridge_id="bridge", account_id="account"):
        self.interval_s = interval_s
        self.calls = []
        self.runtime = QmtRuntime(role, bridge_id, account_id, name, self._execute)
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _execute(self, method, params):
        self.calls.append((method, params))
        return {"method": method, "ok": True}

    def _run(self):
        try:
            while not self._stop.is_set():
                self.runtime.tick()
                self._stop.wait(self.interval_s)
        finally:
            self.runtime.close()

    def close(self):
        self._stop.set()
        self._thread.join(3.0)
        if self._thread.is_alive():
            raise AssertionError("periodic tick peer did not stop")


class _LegacyFakeEndpoint:
    """Minimal legacy fake endpoint without flush_writes/pending_wait_handles/needs_pump."""

    def __init__(self, name, server=True):
        self.name = name
        self.server = server
        self.connected = True
        self.closed = False
        self.incoming = queue.Queue()
        self.sent = []
        self.sent_event = threading.Event()

    def poll(self):
        frames = []
        while True:
            try:
                frames.append(self.incoming.get_nowait())
            except queue.Empty:
                return frames

    def send(self, frame):
        self.sent.append(frame)
        self.sent_event.set()

    def close(self):
        self.closed = True
        self.connected = False


class _BudgetSpyEndpoint:
    """Fake endpoint recording flush_writes(max_steps=...) calls."""

    def __init__(self, name, server=False):
        self.name = name
        self.server = server
        self.connected = True
        self.closed = False
        self.frames = []
        self.sent = []
        self.flush_calls = []

    def poll(self):
        frames, self.frames = self.frames, []
        return frames

    def send(self, frame):
        self.sent.append(frame)

    def flush_writes(self, max_steps=16):
        self.flush_calls.append(max_steps)
        return bool(self.sent)

    def close(self):
        self.closed = True
        self.connected = False


class _CountingPipeEndpoint(PipeEndpoint):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.poll_count = 0
        self.flush_count = 0

    def poll(self):
        self.poll_count += 1
        return super().poll()

    def flush_writes(self, max_steps=16):
        self.flush_count += 1
        return super().flush_writes(max_steps=max_steps)


# ---------------------------------------------------------------------------
# 1. Deterministic Winpipe & QmtRuntime Primitives + Fault/Budget Contracts
# ---------------------------------------------------------------------------


@unittest.skipUnless(os.name == "nt", "Windows named pipes")
class WinpipePrimitivesTests(unittest.TestCase):
    def test_wait_handles_timeout_bounds_and_non_finite_rejection(self):
        seen_timeouts = []

        def fake_wait_multi(count, array, wait_all, timeout):
            seen_timeouts.append((count, wait_all, timeout, ctypes.wintypes.DWORD(timeout).value))
            return winpipe._WAIT_TIMEOUT

        ev = PipeWakeEvent()
        try:
            with patch.object(winpipe, "_wait_multi", side_effect=fake_wait_multi):
                # Reject non-finite and bool/non-numeric timeouts even when handles is empty.
                for bad in (True, False, None, "10", float("nan"), float("inf"), float("-inf")):
                    with self.assertRaises(ValueError, msg=f"timeout={bad!r} should raise ValueError"):
                        wait_handles([ev.handle], bad)
                    with self.assertRaises(ValueError, msg=f"empty handles timeout={bad!r} should raise ValueError"):
                        wait_handles([], bad)

                cases = [
                    (-1, 0),
                    (-100.5, 0),
                    (0, 0),
                    (0.0, 0),
                    (15, 15),
                    (15.9, 15),
                    (0xFFFFFFFE, 0xFFFFFFFE),
                    (0xFFFFFFFF, 0xFFFFFFFE),  # Must NEVER pass INFINITE (0xFFFFFFFF)
                    (2 ** 32, 0xFFFFFFFE),     # Must NEVER wrap around to 0
                    (2 ** 33 - 1, 0xFFFFFFFE), # Must NEVER wrap around to INFINITE
                    (1e30, 0xFFFFFFFE),
                ]
                for raw, expected in cases:
                    seen_timeouts.clear()
                    self.assertIsNone(wait_handles([ev.handle], raw))
                    self.assertEqual(len(seen_timeouts), 1)
                    _, wait_all, passed, dword_val = seen_timeouts[0]
                    self.assertFalse(wait_all)
                    self.assertEqual(passed, expected, f"raw={raw!r}")
                    self.assertEqual(dword_val, expected, f"raw={raw!r}")
                    self.assertNotEqual(dword_val, 0xFFFFFFFF)
        finally:
            ev.close()

    def test_flush_writes_does_not_steal_inbound_and_handles_only_pending_ops(self):
        name = "qmt-flush-unit-" + uuid.uuid4().hex
        server = PipeEndpoint(name, server=True)
        client = PipeEndpoint(name)
        try:
            # Before poll, server needs pump to arm ConnectNamedPipe and has no pending handles.
            self.assertTrue(server.needs_pump())
            self.assertEqual(server.pending_wait_handles(), [])

            self.assertEqual(server.poll(), [])
            self.assertFalse(server.connected)
            self.assertTrue(server.connect_op.pending)
            self.assertFalse(server.needs_pump())
            self.assertEqual(server.pending_wait_handles(), [server.connect_op.ov.hEvent])

            # Client connects; server connect_op.ov.hEvent must signal immediately.
            self.assertEqual(client.poll(), [])
            self.assertTrue(client.connected)
            idx = wait_handles(server.pending_wait_handles(), 500)
            self.assertEqual(idx, 0)

            # Server completes connection and arms read_op.
            self.assertEqual(server.poll(), [])
            self.assertTrue(server.connected)
            self.assertFalse(server.connect_op.pending)
            self.assertTrue(server.read_op.pending)
            self.assertFalse(server.write_op.pending)
            self.assertFalse(server.needs_pump())
            # connect_op.ov.hEvent is still signaled (manual-reset), so it MUST NOT be returned!
            self.assertEqual(server.pending_wait_handles(), [server.read_op.ov.hEvent])

            # Client sends an inbound frame into the pipe while server sends an outbound frame
            # and calls flush_writes(). Server must NOT steal/drop the inbound frame.
            client.send({"from": "client", "seq": 1})
            self.assertTrue(client.flush_writes())
            self.assertEqual(wait_handles([server.read_op.ov.hEvent], 500), 0)

            server.send({"from": "server", "seq": 1})
            self.assertTrue(server.flush_writes())
            self.assertEqual(server.queued_bytes, 0)

            # Client immediately receives server's flushed frame.
            self.assertEqual(client.poll(), [{"from": "server", "seq": 1}])
            # Server's next poll still delivers the client's untouched inbound frame.
            self.assertEqual(server.poll(), [{"from": "client", "seq": 1}])
            self.assertTrue(server.read_op.pending)
            self.assertEqual(server.pending_wait_handles(), [server.read_op.ov.hEvent])

            # Closing peer causes flush_writes on server to close and raise PipeDisconnected.
            client.close()
            server.send({"after": "close"})
            with self.assertRaises(PipeDisconnected):
                server.flush_writes()
            self.assertTrue(server.closed)
            self.assertEqual(server.pending_wait_handles(), [])
            self.assertFalse(server.needs_pump())
            with self.assertRaises(PipeDisconnected):
                server.flush_writes()
        finally:
            server.close()
            client.close()

    def test_large_write_exposes_write_op_wait_handle_and_completes_on_peer_read(self):
        name = "qmt-large-write-" + uuid.uuid4().hex
        server = PipeEndpoint(name, server=True)
        client = PipeEndpoint(name)
        try:
            server.poll()
            client.poll()
            server.poll()
            self.assertTrue(server.connected and client.connected)

            payload = {"blob": "x" * 512000}
            server.send(payload)
            server.flush_writes(max_steps=16)
            self.assertTrue(server.write_op.pending)
            handles = server.pending_wait_handles()
            self.assertIn(server.read_op.ov.hEvent, handles)
            self.assertIn(server.write_op.ov.hEvent, handles)

            received = []
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline and not received:
                received.extend(client.poll())
                if server.write_op.pending:
                    wait_handles([server.write_op.ov.hEvent], 50)
                server.flush_writes(max_steps=16)
            self.assertEqual(received, [payload])
            self.assertEqual(server.queued_bytes, 0)
            self.assertFalse(server.write_op.pending)
            self.assertEqual(server.pending_wait_handles(), [server.read_op.ov.hEvent])
        finally:
            server.close()
            client.close()

    def test_qmt_runtime_tick_tail_flush_never_steals_or_drops_inbound_frames(self):
        name = "qmt-tail-flush-nosteal-" + uuid.uuid4().hex
        server = PipeEndpoint(name, server=True)
        executed = []
        second_sent = []

        def execute(method, params):
            executed.append((method, params))
            if method == "first":
                # While QmtRuntime is inside execute() for request 1, push request 2 into the pipe.
                server.send({
                    "type": "request",
                    "session_id": "sess-1",
                    "request_id": "req-2",
                    "method": "second",
                    "params": {"n": 2},
                    "expires_at": time.time() + 10.0,
                })
                server.flush_writes()
                second_sent.append(True)
            return {"handled": method}

        runtime = QmtRuntime("feed", "bridge", "account", name, execute)
        try:
            server.poll()
            # Tick 1: client connects and immediately flushes hello!
            runtime.tick()
            self.assertTrue(runtime.endpoint.connected)
            self.assertEqual(runtime.endpoint.queued_bytes, 0)

            _wait_for(lambda: wait_handles(server.pending_wait_handles(), 100) is not None, timeout=2.0)
            frames = server.poll()
            self.assertTrue(any(f.get("type") == "hello" for f in frames))

            # Server sends welcome + request 1.
            server.send({
                "type": "welcome",
                "protocol": 1,
                "role": "feed",
                "bridge_id": "bridge",
                "account_id": "account",
                "session_id": "sess-1",
            })
            server.send({
                "type": "request",
                "session_id": "sess-1",
                "request_id": "req-1",
                "method": "first",
                "params": {"n": 1},
                "expires_at": time.time() + 10.0,
            })
            server.flush_writes()

            _wait_for(lambda: wait_handles(runtime.endpoint.pending_wait_handles(), 50) is not None
                      or runtime.endpoint.needs_pump(), timeout=2.0)
            runtime.tick()

            # Request 1 executed, request 2 was sent during execute() and MUST NOT have been read/executed yet.
            self.assertEqual(second_sent, [True])
            self.assertEqual(executed, [("first", {"n": 1})])
            # Result 1 MUST already be flushed out to the pipe at the end of tick 1!
            self.assertEqual(runtime.endpoint.queued_bytes, 0)
            _wait_for(lambda: wait_handles(server.pending_wait_handles(), 100) is not None, timeout=2.0)
            tick1_replies = server.poll()
            res1 = [f for f in tick1_replies if f.get("type") == "result" and f.get("request_id") == "req-1"]
            self.assertEqual(len(res1), 1)
            self.assertEqual(res1[0]["payload"], {"handled": "first"})

            # Tick 2 picks up request 2 untouched (never stolen or dropped by tick 1 tail flush!).
            runtime.tick()
            self.assertEqual(executed, [("first", {"n": 1}), ("second", {"n": 2})])
            self.assertEqual(runtime.endpoint.queued_bytes, 0)
            _wait_for(lambda: wait_handles(server.pending_wait_handles(), 100) is not None, timeout=2.0)
            tick2_replies = server.poll()
            res2 = [f for f in tick2_replies if f.get("type") == "result" and f.get("request_id") == "req-2"]
            self.assertEqual(len(res2), 1)
            self.assertEqual(res2[0]["payload"], {"handled": "second"})
        finally:
            runtime.close()
            server.close()

    @staticmethod
    def _build_qmt_error_close_watchdog_script(fault_hook_extra=""):
        """Build child script verifying normal nonblocking tick and fault close drain.

        Callbacks ONLY record facts (never assert inside callbacks, because
        QmtRuntime.tick() catches Exception and calls disconnect()). Every
        assertion runs at child top level AFTER rt.tick() returns.
        """
        extra = ""
        if fault_hook_extra:
            extra = "\n".join("            " + line for line in fault_hook_extra.splitlines()) + "\n"
        return (
            "import ctypes, time, uuid\n"
            "from unittest.mock import patch\n"
            "from service.ipc_bridge.ipc_protocol import winpipe\n"
            "from service.ipc_bridge.ipc_protocol.winpipe import PipeEndpoint, wait_handles\n"
            "from service.ipc_bridge.qmt_runtime.executor import QmtRuntime\n"
            "name = 'qmt-watchdog-' + uuid.uuid4().hex\n"
            "server = PipeEndpoint(name, server=True)\n"
            "rt = QmtRuntime('feed', 'bridge', 'account', name, lambda m, p: {'ok': m})\n"
            "real_result = winpipe._result\n"
            "real_cancel = winpipe._cancel\n"
            "real_write = winpipe._write\n"
            "real_wait_multi = winpipe._wait_multi\n"
            "real_sleep = time.sleep\n"
            "try:\n"
            "    server.poll()\n"
            "    rt.tick()\n"
            "    assert wait_handles(server.pending_wait_handles(), 1000) is not None\n"
            "    server.poll()\n"
            "    server.send({'type': 'welcome', 'protocol': 1, 'role': 'feed', 'bridge_id': 'bridge', 'account_id': 'account', 'session_id': 's1'})\n"
            "    server.send({'type': 'request', 'session_id': 's1', 'request_id': 'r-ok', 'method': 'ping', 'params': {}, 'expires_at': time.time() + 10.0})\n"
            "    server.flush_writes()\n"
            "    assert wait_handles(rt.endpoint.pending_wait_handles(), 1000) is not None\n"
            "    normal_facts = {'results': [], 'wait_multi': 0, 'sleep': 0}\n"
            "    def spy_normal_result(h, o, c, bw):\n"
            "        normal_facts['results'].append(bool(bw))\n"
            "        return real_result(h, o, c, bw)\n"
            "    def spy_wait_multi(*a, **kw):\n"
            "        normal_facts['wait_multi'] += 1\n"
            "        return real_wait_multi(*a, **kw)\n"
            "    def spy_sleep(*a, **kw):\n"
            "        normal_facts['sleep'] += 1\n"
            "        return real_sleep(*a, **kw)\n"
            "    with patch.object(winpipe, '_result', side_effect=spy_normal_result), \\\n"
            "         patch.object(winpipe, '_wait_multi', side_effect=spy_wait_multi), \\\n"
            "         patch('time.sleep', side_effect=spy_sleep):\n"
            "        rt.tick()\n"
            "    assert normal_facts['results'], 'normal tick produced empty GetOverlappedResult trace'\n"
            "    assert all(bw is False for bw in normal_facts['results']), normal_facts\n"
            "    assert normal_facts['wait_multi'] == 0, normal_facts\n"
            "    assert normal_facts['sleep'] == 0, normal_facts\n"
            "    assert rt.endpoint.connected and rt.endpoint.read_op.pending\n"
            "    assert wait_handles(server.pending_wait_handles(), 1000) is not None\n"
            "    assert any(f.get('request_id') == 'r-ok' for f in server.poll())\n"
            "    server.send({'type': 'request', 'session_id': 's1', 'request_id': 'r-fail', 'method': 'ping2', 'params': {}, 'expires_at': time.time() + 10.0})\n"
            "    server.flush_writes()\n"
            "    assert wait_handles(rt.endpoint.pending_wait_handles(), 1000) is not None\n"
            "    ep = rt.endpoint\n"
            "    read_ov_addr = ctypes.addressof(ep.read_op.ov)\n"
            "    fault_facts = {'injected_error': None, 'write_calls': 0, 'read_pending_at_fault': None, 'wait_multi': 0, 'trace': []}\n"
            "    def fail_once(h, b, s, c, o):\n"
            "        if h == ep.handle and fault_facts['write_calls'] == 0:\n"
            "            fault_facts['write_calls'] += 1\n"
            "            fault_facts['read_pending_at_fault'] = bool(ep.read_op.pending)\n"
            "            fault_facts['trace'].append(('write_fail', 109, bool(ep.read_op.pending)))\n"
            + extra +
            "            ctypes.set_last_error(109)\n"
            "            fault_facts['injected_error'] = 109\n"
            "            return False\n"
            "        return real_write(h, b, s, c, o)\n"
            "    def trace_cancel(h, o):\n"
            "        if h == ep.handle:\n"
            "            fault_facts['trace'].append(('cancel', ctypes.addressof(o._obj) == read_ov_addr))\n"
            "        return real_cancel(h, o)\n"
            "    def trace_result(h, o, c, bw):\n"
            "        if h == ep.handle:\n"
            "            fault_facts['trace'].append(('result', bool(bw), ctypes.addressof(o._obj) == read_ov_addr))\n"
            "        return real_result(h, o, c, bw)\n"
            "    def spy_fault_wait(*a, **kw):\n"
            "        fault_facts['wait_multi'] += 1\n"
            "        return real_wait_multi(*a, **kw)\n"
            "    t0 = time.perf_counter()\n"
            "    with patch.object(winpipe, '_write', side_effect=fail_once), \\\n"
            "         patch.object(winpipe, '_cancel', side_effect=trace_cancel), \\\n"
            "         patch.object(winpipe, '_result', side_effect=trace_result), \\\n"
            "         patch.object(winpipe, '_wait_multi', side_effect=spy_fault_wait):\n"
            "        rt.tick()\n"
            "    elapsed_ms = (time.perf_counter() - t0) * 1000.0\n"
            "    assert fault_facts['write_calls'] == 1, fault_facts\n"
            "    assert fault_facts['injected_error'] == 109, fault_facts\n"
            "    assert fault_facts['read_pending_at_fault'] is True, fault_facts\n"
            "    assert fault_facts['wait_multi'] == 0, fault_facts\n"
            "    assert elapsed_ms < 100.0, f'error close drain took {elapsed_ms:.2f}ms'\n"
            "    assert ep.closed and ep.ops == [] and rt.endpoint is None and rt.session_id is None\n"
            "    cancel_idx = [i for i, item in enumerate(fault_facts['trace']) if item == ('cancel', True)]\n"
            "    wait_true_idx = [i for i, item in enumerate(fault_facts['trace']) if item == ('result', True, True)]\n"
            "    assert cancel_idx, fault_facts['trace']\n"
            "    assert wait_true_idx, fault_facts['trace']\n"
            "    assert min(wait_true_idx) > min(cancel_idx), fault_facts['trace']\n"
            "finally:\n"
            "    rt.close()\n"
            "    server.close()\n"
        )

    def test_qmt_runtime_normal_tick_is_strictly_nonblocking(self):
        name = "qmt-normal-nonblock-" + uuid.uuid4().hex
        server = PipeEndpoint(name, server=True)
        runtime = QmtRuntime("feed", "bridge", "account", name, lambda m, p: {"ok": m})
        real_result = winpipe._result
        try:
            server.poll()
            runtime.tick()
            _wait_for(lambda: wait_handles(server.pending_wait_handles(), 100) is not None, timeout=2.0)
            server.poll()
            server.send({
                "type": "welcome", "protocol": 1, "role": "feed",
                "bridge_id": "bridge", "account_id": "account", "session_id": "sess-1",
            })
            server.send({
                "type": "request", "session_id": "sess-1", "request_id": "req-ok",
                "method": "ping", "params": {}, "expires_at": time.time() + 10.0,
            })
            server.flush_writes()
            _wait_for(lambda: wait_handles(runtime.endpoint.pending_wait_handles(), 50) is not None, timeout=2.0)

            normal_events = []

            def spy_result(handle, ov, count, bwait):
                normal_events.append(bool(bwait))
                return real_result(handle, ov, count, bwait)

            def forbid_wait(*args, **kwargs):
                raise AssertionError("QmtRuntime normal tick must never call WaitForMultipleObjects")

            def forbid_sleep(*args, **kwargs):
                raise AssertionError("QmtRuntime normal tick must never call time.sleep")

            with patch.object(winpipe, "_result", side_effect=spy_result), \
                 patch.object(winpipe, "_wait_multi", side_effect=forbid_wait), \
                 patch("time.sleep", side_effect=forbid_sleep):
                runtime.tick()

            self.assertTrue(normal_events, "expected non-empty GetOverlappedResult trace on normal tick")
            self.assertTrue(all(bwait is False for bwait in normal_events))
            self.assertTrue(runtime.endpoint.connected)
            self.assertTrue(runtime.endpoint.read_op.pending)
        finally:
            runtime.close()
            server.close()

    def test_qmt_runtime_error_close_drain_subprocess_watchdog(self):
        # Run ALL QMT WriteFile-failure close-drain assertions inside a timeout-bounded child process,
        # with zero assertions inside callbacks so QmtRuntime.tick() can never swallow a failure.
        script = self._build_qmt_error_close_watchdog_script()
        proc = subprocess.run(
            [sys.executable, "-B", "-c", script],
            cwd=str(ROOT),
            capture_output=True,
            text=True,
            timeout=5.0,
        )
        self.assertEqual(proc.returncode, 0, f"watchdog child failed:\nstdout={proc.stdout}\nstderr={proc.stderr}")

    def test_pipe_wake_event_concurrent_set_and_close_is_thread_safe(self):
        for _ in range(10):
            ev = PipeWakeEvent()
            errors = []
            stop = threading.Event()

            def setter():
                try:
                    while not stop.is_set():
                        ev.set()
                except Exception as exc:
                    errors.append(exc)

            threads = [threading.Thread(target=setter, daemon=True) for _ in range(4)]
            for t in threads:
                t.start()
            time.sleep(0.005)
            ev.close()
            ev.close()  # idempotent
            time.sleep(0.005)
            stop.set()
            for t in threads:
                t.join(2.0)
                self.assertFalse(t.is_alive())
            self.assertEqual(errors, [])


# ---------------------------------------------------------------------------
# 2. Deterministic BridgeLink Lifecycle, Barrier Wakeup & Race Tests
# ---------------------------------------------------------------------------


@unittest.skipUnless(os.name == "nt", "Windows named pipes")
class BridgeLinkLifecycleAndWakeupTests(unittest.TestCase):
    def test_start_first_thread_failure_preserves_error_cleans_resources_and_stop_is_idempotent(self):
        name = "qmt-fail-t1-" + uuid.uuid4().hex
        created = []
        orig_factory = PipeEndpoint

        def factory(pipe_name, server=False):
            ep = orig_factory(pipe_name, server=server)
            created.append(ep)
            return ep

        link = BridgeLink(name, "feed", "bridge", "account", endpoint_factory=factory)
        real_start = threading.Thread.start

        def fail_owner(thread_self):
            if thread_self.name == "ipc-feed":
                raise RuntimeError("first-thread-boom")
            return real_start(thread_self)

        with patch.object(threading.Thread, "start", autospec=True, side_effect=fail_owner):
            with self.assertRaisesRegex(RuntimeError, "first-thread-boom"):
                link.start()

        self.assertIsNone(link._thread)
        self.assertIsNone(link._event_thread)
        self.assertIsNone(link._endpoint)
        self.assertIsNone(link._wake_event)
        self.assertEqual(len(created), 1)
        self.assertTrue(created[0].closed)
        # Repeated stop() after failed start must succeed cleanly.
        link.stop()
        link.stop()

    def test_start_second_thread_failure_preserves_error_stops_owner_and_stop_is_idempotent(self):
        name = "qmt-fail-t2-" + uuid.uuid4().hex
        created = []
        started_owners = []

        def factory(pipe_name, server=False):
            ep = PipeEndpoint(pipe_name, server=server)
            created.append(ep)
            return ep

        link = BridgeLink(name, "feed", "bridge", "account", endpoint_factory=factory)
        real_start = threading.Thread.start

        def fail_events(thread_self):
            if thread_self.name == "ipc-feed":
                started_owners.append(thread_self)
                return real_start(thread_self)
            if thread_self.name == "ipc-events-feed":
                raise RuntimeError("second-thread-boom")
            return real_start(thread_self)

        with patch.object(threading.Thread, "start", autospec=True, side_effect=fail_events):
            with self.assertRaisesRegex(RuntimeError, "second-thread-boom"):
                link.start()

        self.assertEqual(len(started_owners), 1)
        self.assertFalse(started_owners[0].is_alive())
        self.assertIsNone(link._event_thread)
        self.assertIsNone(link._endpoint)
        self.assertIsNone(link._wake_event)
        self.assertEqual(len(created), 1)
        self.assertTrue(created[0].closed)
        # Repeated stop() must never raise "cannot join thread before it is started".
        link.stop()
        link.stop()

    def test_on_late_result_runs_unlocked_and_reentrant_stop_races_without_deadlock(self):
        # Verify on_late_result runs OUTSIDE self._lock AND concurrent external stop() +
        # re-entrant link.stop() inside on_late_result finish well under 1.0s (no deadlock,
        # no 3s join timeout) in both orderings: external-first and callback-first.
        for order in ("external_first", "callback_first"):
            endpoints = []

            def factory(pipe_name, server=True):
                ep = _LegacyFakeEndpoint(pipe_name, server=server)
                endpoints.append(ep)
                return ep

            link = BridgeLink(f"late-stop-{order}", "feed", "bridge", "account", endpoint_factory=factory)
            cb_entered = threading.Event()
            ext_entered_stop = threading.Event()
            cb_finished_stop = threading.Event()
            lock_owned_in_cb = []
            cb_elapsed = []
            ext_elapsed = []

            orig_stop_locked = link._stop_locked

            def spy_stop_locked():
                res = orig_stop_locked()
                if threading.current_thread() is not link._thread:
                    ext_entered_stop.set()
                return res

            link._stop_locked = spy_stop_locked

            def on_late(frame):
                lock_owned_in_cb.append(link._lock._is_owned())
                cb_entered.set()
                if order == "external_first":
                    # Wait until external thread has acquired/released _stop_locked and entered join().
                    self.assertTrue(ext_entered_stop.wait(1.0))
                t0 = time.perf_counter()
                link.stop()
                cb_elapsed.append(time.perf_counter() - t0)
                cb_finished_stop.set()

            link.on_late_result = on_late
            link.start()
            try:
                ep = endpoints[0]
                ep.incoming.put({
                    "type": "hello", "protocol": 1, "role": "feed",
                    "bridge_id": "bridge", "account_id": "account", "boot_id": "boot-late",
                })
                _wait_for(lambda: link.session_id is not None, timeout=2.0)
                ep.incoming.put({
                    "type": "result", "session_id": link.session_id, "boot_id": "boot-late",
                    "request_id": "unknown-late-req", "status": 200, "payload": {"late": True},
                })
                self.assertTrue(cb_entered.wait(2.0), f"order={order}: on_late_result was not called")

                def external_stop():
                    if order == "callback_first":
                        self.assertTrue(cb_finished_stop.wait(1.0))
                    t0 = time.perf_counter()
                    link.stop()
                    ext_elapsed.append(time.perf_counter() - t0)

                ext = threading.Thread(target=external_stop, name="external-stop", daemon=True)
                ext.start()
                ext.join(1.5)
                self.assertFalse(ext.is_alive(), f"order={order}: external stop() deadlocked")
                self.assertFalse(link._thread.is_alive(), f"order={order}: owner thread did not exit")
                self.assertFalse(link._event_thread.is_alive(), f"order={order}: event thread did not exit")
                self.assertEqual(lock_owned_in_cb, [False], f"order={order}: _lock must NOT be held in on_late_result")
                self.assertLess(cb_elapsed[0], 1.0, f"order={order}: callback stop() took {cb_elapsed[0]:.3f}s")
                self.assertLess(ext_elapsed[0], 1.0, f"order={order}: external stop() took {ext_elapsed[0]:.3f}s (3s join stall?)")
                self.assertIsNone(link._endpoint)
                self.assertIsNone(link._wake_event)
            finally:
                link.stop()

    def test_concurrent_start_stop_serialization_no_orphan_threads(self):
        for i in range(6):
            name = f"qmt-conc-life-{i}-" + uuid.uuid4().hex
            link = BridgeLink(name, "feed", "bridge", "account")
            barrier = threading.Barrier(2)
            errors = []

            def run_start():
                try:
                    barrier.wait(2.0)
                    link.start()
                except Exception as exc:
                    errors.append(exc)

            def run_stop():
                try:
                    barrier.wait(2.0)
                    link.stop()
                except Exception as exc:
                    errors.append(exc)

            t1 = threading.Thread(target=run_start, daemon=True)
            t2 = threading.Thread(target=run_stop, daemon=True)
            t1.start()
            t2.start()
            t1.join(3.0)
            t2.join(3.0)
            link.stop()
            self.assertEqual(errors, [])
            self.assertIsNone(link._endpoint)
            self.assertIsNone(link._wake_event)
            if link._thread is not None:
                self.assertFalse(link._thread.is_alive())
            if link._event_thread is not None:
                self.assertFalse(link._event_thread.is_alive())

    def test_stop_vs_call_registration_race_returns_ipc_stopping_with_zero_residual(self):
        # Race 1: stop() completes between outer ready check and inner lock registration.
        name = "qmt-stop-call-race-" + uuid.uuid4().hex
        link = BridgeLink(name, "feed", "bridge", "account")
        link.start()
        peer = None
        try:
            peer = _EventDrivenPeer(name, role="feed")
            _wait_for(lambda: link.ready)

            entered_window = threading.Event()
            stop_finished = threading.Event()
            real_uuid4 = pipe_client.uuid.uuid4
            hook_armed = [True]

            def paused_uuid4():
                val = real_uuid4()
                if hook_armed[0]:
                    hook_armed[0] = False
                    entered_window.set()
                    self.assertTrue(stop_finished.wait(3.0))
                return val

            caught = []

            def invoke_call():
                try:
                    link.call("feed.stop_race", {}, timeout=5.0)
                except Exception as exc:
                    caught.append(exc)

            with patch.object(pipe_client.uuid, "uuid4", side_effect=paused_uuid4):
                caller = threading.Thread(target=invoke_call, daemon=True)
                t0 = time.perf_counter()
                caller.start()
                self.assertTrue(entered_window.wait(2.0))
                link.stop()
                stop_finished.set()
                caller.join(2.0)
                elapsed = time.perf_counter() - t0

            self.assertFalse(caller.is_alive())
            self.assertLess(elapsed, 1.0, "call should fail immediately on stop, not wait for 5s timeout")
            self.assertEqual(len(caught), 1)
            self.assertIsInstance(caught[0], RemoteError)
            self.assertEqual(caught[0].code, "IPC_STOPPING")
            self.assertEqual(len(link._pending), 0)
            self.assertEqual(link._pending_low, 0)
            self.assertTrue(link._outgoing_high.empty())
            self.assertTrue(link._outgoing_low.empty())
        finally:
            if peer is not None:
                peer.close()
            link.stop()

        # Race 2: disconnect clears session between outer ready check and inner lock registration.
        link2 = BridgeLink("fake-disconn-race", "feed", "bridge", "account", endpoint_factory=_LegacyFakeEndpoint)
        link2._endpoint = _LegacyFakeEndpoint("fake-disconn-race", server=True)
        link2._frame({
            "type": "hello", "protocol": 1, "role": "feed",
            "bridge_id": "bridge", "account_id": "account", "boot_id": "boot-race-2",
        })
        link2._frame({
            "type": "heartbeat", "session_id": link2.session_id,
            "boot_id": "boot-race-2", "ready": True,
        })
        entered_window2 = threading.Event()
        disconn_done = threading.Event()
        real_uuid4_2 = pipe_client.uuid.uuid4
        armed2 = [True]

        def paused_uuid4_2():
            val = real_uuid4_2()
            if armed2[0]:
                armed2[0] = False
                entered_window2.set()
                self.assertTrue(disconn_done.wait(3.0))
            return val

        caught2 = []

        def invoke_call2():
            try:
                link2.call("feed.disconn_race", {}, timeout=5.0)
            except Exception as exc:
                caught2.append(exc)

        with patch.object(pipe_client.uuid, "uuid4", side_effect=paused_uuid4_2):
            caller2 = threading.Thread(target=invoke_call2, daemon=True)
            caller2.start()
            self.assertTrue(entered_window2.wait(2.0))
            link2._disconnect(PipeDisconnected("dropped"))
            disconn_done.set()
            caller2.join(2.0)

        self.assertEqual(len(caught2), 1)
        self.assertIsInstance(caught2[0], RemoteError)
        self.assertEqual(caught2[0].code, "EXECUTOR_NOT_READY")
        self.assertEqual(len(link2._pending), 0)
        self.assertTrue(link2._outgoing_high.empty())
        self.assertTrue(link2._outgoing_low.empty())

    def test_stop_preempts_first_native_writefile_after_send_zero_writes_and_zero_peer_exec(self):
        # Deterministically reproduce CR Round 2 P0 Appendix A across:
        # 1) pause immediately after PipeEndpoint.send() (both yield_after_write=False and True)
        # 2) pause inside PipeEndpoint._io() right before the write-gate lock (testing the inner
        #    mutual-exclusion boundary in winpipe._io directly for both flush_writes and poll).
        for mode in ("after_send_no_yield", "after_send_yield", "inside_flush_pre_gate"):
            name = f"qmt-p0-stop-{mode}-" + uuid.uuid4().hex
            created = []
            queued_ev = threading.Event()
            release_owner = threading.Event()
            native_writes_after_queue = []
            write_op_pending_at_queue = []
            armed = [False]

            class _GatedPipeEndpoint(PipeEndpoint):
                def send(self, message):
                    super().send(message)
                    if message.get("method") == "order.submit" and not armed[0]:
                        armed[0] = True
                        write_op_pending_at_queue.append(bool(self.write_op.pending))
                        if mode.startswith("after_send"):
                            queued_ev.set()
                            if not release_owner.wait(5.0):
                                raise AssertionError("release_owner timed out")

                def flush_writes(self, max_steps=16):
                    if mode == "inside_flush_pre_gate" and armed[0] and not queued_ev.is_set():
                        queued_ev.set()
                        if not release_owner.wait(5.0):
                            raise AssertionError("release_owner timed out")
                    return super().flush_writes(max_steps=max_steps)

            def factory(pipe_name, server=False):
                ep = _GatedPipeEndpoint(pipe_name, server=server)
                created.append(ep)
                return ep

            link = BridgeLink(name, "order", "bridge", "account", endpoint_factory=factory)
            link.authorize = lambda: ("owner", 1)
            link.start()
            peer = None
            real_write = winpipe._write
            try:
                peer = _EventDrivenPeer(name, role="order")
                _wait_for(lambda: link.ready and peer.runtime.authority == ["owner", 1], timeout=4.0)
                ep = created[0]

                def spy_write(handle, buf, size, count, ov):
                    if handle == ep.handle and armed[0]:
                        native_writes_after_queue.append((link._stop.is_set(), len(link._pending)))
                    res = real_write(handle, buf, size, count, ov)
                    if handle == ep.handle and armed[0] and mode == "after_send_yield":
                        time.sleep(0.02)
                    return res

                caller_err = []

                def invoke_submit():
                    try:
                        link.call(
                            "order.submit",
                            {"fake": True},
                            metadata={"authority": ["owner", 1]},
                            timeout=5.0,
                        )
                    except Exception as exc:
                        caller_err.append(exc)

                with patch.object(winpipe, "_write", side_effect=spy_write):
                    caller = threading.Thread(target=invoke_submit, daemon=True)
                    caller.start()
                    self.assertTrue(queued_ev.wait(3.0), f"mode={mode}: owner did not reach pause point")
                    self.assertEqual(write_op_pending_at_queue, [False])

                    # Concurrent stop() wins while write_op.pending == False: caller gets IPC_STOPPING.
                    stopper = threading.Thread(target=link.stop, daemon=True)
                    stopper.start()
                    caller.join(3.0)
                    self.assertFalse(caller.is_alive())
                    self.assertEqual(len(caller_err), 1)
                    self.assertIsInstance(caller_err[0], RemoteError)
                    self.assertEqual(caller_err[0].code, "IPC_STOPPING")
                    self.assertEqual(len(link._pending), 0)

                    # Release owner; write gate must abort first WriteFile (0 native writes, 0 peer calls).
                    release_owner.set()
                    stopper.join(3.0)
                    self.assertFalse(stopper.is_alive())

                # Also verify direct poll() cannot initiate a WriteFile once _stop is set.
                self.assertEqual(native_writes_after_queue, [], f"mode={mode}: unexpected WriteFile after stop")
                self.assertEqual(peer.calls, [], f"mode={mode}: peer executed stopped order.submit")
                self.assertTrue(ep.closed)
                self.assertIsNone(link._endpoint)
                self.assertIsNone(link._wake_event)
                self.assertTrue(link._outgoing_high.empty())
                self.assertTrue(link._outgoing_low.empty())
            finally:
                release_owner.set()
                if peer is not None:
                    peer.close()
                link.stop()

    def test_first_native_writefile_wins_before_stop_no_deadlock_and_clean_exit(self):
        # Reverse ordering: owner completes first native WriteFile under the write gate BEFORE
        # stop() runs, then pauses outside the lock while stop() executes. Must exit cleanly with
        # zero deadlock, exactly 1 native WriteFile, and clean resource shutdown.
        name = "qmt-p0-write-wins-" + uuid.uuid4().hex
        created = []
        write_done = threading.Event()
        release_after_write = threading.Event()
        submit_queued = [False]
        write_count = [0]

        class _TrackSendEndpoint(PipeEndpoint):
            def send(self, message):
                if message.get("method") == "order.submit":
                    submit_queued[0] = True
                return super().send(message)

        def factory(pipe_name, server=False):
            ep = _TrackSendEndpoint(pipe_name, server=server)
            created.append(ep)
            return ep

        link = BridgeLink(name, "order", "bridge", "account", endpoint_factory=factory)
        link.authorize = lambda: ("owner", 1)
        link.start()
        peer = None
        real_write = winpipe._write
        try:
            peer = _EventDrivenPeer(name, role="order")
            _wait_for(lambda: link.ready and peer.runtime.authority == ["owner", 1], timeout=4.0)
            ep = created[0]

            # Intercept right after flush_writes returns (outside _lock!) to run stop() deterministically.
            orig_flush = ep.flush_writes

            def spy_write(handle, buf, size, count, ov):
                if handle == ep.handle and submit_queued[0]:
                    write_count[0] += 1
                return real_write(handle, buf, size, count, ov)

            def pause_after_flush(max_steps=16):
                res = orig_flush(max_steps=max_steps)
                if submit_queued[0] and write_count[0] >= 1 and not write_done.is_set():
                    write_done.set()
                    if not release_after_write.wait(5.0):
                        raise AssertionError("release_after_write timed out")
                return res

            ep.flush_writes = pause_after_flush
            caller_outcome = []

            def invoke_submit():
                try:
                    res = link.call(
                        "order.submit",
                        {"fake": True},
                        metadata={"authority": ["owner", 1]},
                        timeout=5.0,
                    )
                    caller_outcome.append(("ok", res))
                except RemoteError as exc:
                    caller_outcome.append(("err", exc.code))

            with patch.object(winpipe, "_write", side_effect=spy_write):
                caller = threading.Thread(target=invoke_submit, daemon=True)
                caller.start()
                self.assertTrue(write_done.wait(3.0))
                stopper = threading.Thread(target=link.stop, daemon=True)
                stopper.start()
                # Caller receives IPC_STOPPING (or already received ok) and exits cleanly; no deadlock.
                caller.join(3.0)
                self.assertFalse(caller.is_alive())
                release_after_write.set()
                stopper.join(3.0)
                self.assertFalse(stopper.is_alive())

            self.assertEqual(write_count[0], 1)
            self.assertEqual(len(caller_outcome), 1)
            self.assertIn(caller_outcome[0][0], ("ok", "err"))
            if caller_outcome[0][0] == "err":
                self.assertEqual(caller_outcome[0][1], "IPC_STOPPING")
            self.assertTrue(ep.closed)
            self.assertIsNone(link._endpoint)
            self.assertIsNone(link._wake_event)
            self.assertEqual(len(link._pending), 0)
        finally:
            release_after_write.set()
            if peer is not None:
                peer.close()
            link.stop()

    def test_stop_during_pending_partial_write_cancels_cleanly_without_deadlock_or_residual(self):
        # When a large write is already in-flight in the kernel (write_op.pending == True),
        # concurrent stop() must cancel & drain cleanly with zero deadlock, zero new WriteFile
        # after _stop, and zero handle/queue/pending residual.
        name = "qmt-p0-pending-write-" + uuid.uuid4().hex
        created = []
        pending_reached = threading.Event()
        writes_after_stop = []

        def factory(pipe_name, server=False):
            ep = PipeEndpoint(pipe_name, server=server)
            created.append(ep)
            return ep

        link = BridgeLink(name, "order", "bridge", "account", endpoint_factory=factory)
        link.start()
        # Use a raw client PipeEndpoint that connects, completes handshake, and then stops reading
        # so the 64KB kernel pipe buffer fills and forces write_op.pending == True deterministically.
        client = PipeEndpoint(name)
        real_write = winpipe._write
        try:
            _wait_for(lambda: created and created[0].connect_op.pending, timeout=2.0)
            client.poll()
            client.send({
                "type": "hello", "protocol": 1, "role": "order",
                "bridge_id": "bridge", "account_id": "account", "boot_id": "boot-pending-w",
            })
            client.flush_writes()
            _wait_for(lambda: link.session_id is not None, timeout=2.0)
            welcome = []
            _wait_for(lambda: (welcome.extend(client.poll()) or any(f.get("type") == "welcome" for f in welcome)), timeout=2.0)
            client.send({
                "type": "heartbeat", "session_id": link.session_id,
                "boot_id": "boot-pending-w", "ready": True,
            })
            client.flush_writes()
            _wait_for(lambda: link.ready, timeout=2.0)
            ep = created[0]

            def spy_write(handle, buf, size, count, ov):
                if handle == ep.handle and link._stop.is_set():
                    writes_after_stop.append(True)
                ok = real_write(handle, buf, size, count, ov)
                if handle == ep.handle and not ok and ctypes.get_last_error() == 997:
                    pending_reached.set()
                return ok

            caller_err = []

            def send_large():
                try:
                    link.call("order.query", {"blob": "Z" * 512000}, timeout=5.0)
                except Exception as exc:
                    caller_err.append(exc)

            with patch.object(winpipe, "_write", side_effect=spy_write):
                caller = threading.Thread(target=send_large, daemon=True)
                caller.start()
                self.assertTrue(pending_reached.wait(3.0), "expected kernel ERROR_IO_PENDING on large write")
                t0 = time.perf_counter()
                link.stop()
                stop_elapsed = time.perf_counter() - t0
                caller.join(3.0)

            self.assertLess(stop_elapsed, 1.0)
            self.assertFalse(caller.is_alive())
            self.assertEqual(len(caller_err), 1)
            self.assertIsInstance(caller_err[0], RemoteError)
            self.assertEqual(caller_err[0].code, "IPC_STOPPING")
            self.assertEqual(writes_after_stop, [])
            self.assertTrue(ep.closed)
            self.assertEqual(ep.ops, [])
            self.assertIsNone(link._endpoint)
            self.assertIsNone(link._wake_event)
            self.assertEqual(len(link._pending), 0)
            self.assertTrue(link._outgoing_high.empty())
            self.assertTrue(link._outgoing_low.empty())
        finally:
            client.close()
            link.stop()

    def test_real_ack_and_queue_full_dirty_ack_trigger_immediate_wakeup(self):
        name = "qmt-real-ack-" + uuid.uuid4().hex
        link = BridgeLink(name, "order", "bridge", "account")
        link.start()
        peer = None
        try:
            peer = _EventDrivenPeer(name, role="order")
            _wait_for(lambda: link.ready)
            boot_id = link.boot_id
            session_id = link.session_id
            self.assertTrue(boot_id and session_id)

            # Part A: Deterministic kernel event probe for normal ACK and isolated same-seq dirty ACK
            # (_ack_sent == _acked so ONLY self._ack_dirty makes _has_pending_ack() True).
            probe = BridgeLink("probe-ack", "order", "bridge", "account", endpoint_factory=_LegacyFakeEndpoint)
            probe._endpoint = _LegacyFakeEndpoint("probe-ack", server=True)
            probe._wake_event = PipeWakeEvent()
            try:
                probe._frame({
                    "type": "hello", "protocol": 1, "role": "order",
                    "bridge_id": "bridge", "account_id": "account", "boot_id": "boot-real",
                })
                probe._clear_wake()
                self.assertIsNone(wait_handles([probe._wake_event.handle], 0))

                # Normal _queue_ack() puts ACK in _outgoing_high and immediately signals PipeWakeEvent.
                probe._acked["boot-real"] = 1
                probe._queue_ack("boot-real", 1)
                self.assertEqual(probe._ack_sent.get("boot-real"), 1)
                self.assertFalse(probe._ack_dirty)
                self.assertFalse(probe._has_pending_ack())
                self.assertEqual(probe._outgoing_high.qsize(), 1)
                self.assertEqual(wait_handles([probe._wake_event.handle], 0), 0)

                # Isolate _ack_dirty strictly: _ack_sent == _acked == 1 (same-seq duplicate ACK retry).
                # Before queue.Full, _has_pending_ack() is False.
                while not probe._outgoing_high.full():
                    probe._outgoing_high.put_nowait((probe.session_id, {"type": "noop"}))
                probe._clear_wake()
                self.assertIsNone(wait_handles([probe._wake_event.handle], 0))
                self.assertFalse(probe._has_pending_ack())
                probe._queue_ack("boot-real", 1)
                self.assertTrue(probe._ack_dirty)
                self.assertEqual(probe._ack_sent.get("boot-real"), probe._acked.get("boot-real"))
                self.assertTrue(probe._has_pending_ack())
                self.assertEqual(wait_handles([probe._wake_event.handle], 0), 0)
            finally:
                probe._wake_event.close()
                probe._wake_event = None

            # Part B: Race-free end-to-end real pipe delivery of normal ACK and queue.Full -> _ack_dirty retry.
            # Deterministically inject a single queue.Full on seq=2 ACK and pause owner retry until the
            # dirty state is recorded (zero scheduling race even under sys.setswitchinterval(1e-5)).
            persisted = []
            ack_observations = []
            dirty_observed = threading.Event()
            injected_full = [False]
            orig_put_nowait = link._outgoing_high.put_nowait
            orig_queue_ack = link._queue_ack
            orig_has_pending_ack = link._has_pending_ack

            def inject_full_once_put(item):
                _sess, frame = item
                if (not dirty_observed.is_set() and frame.get("type") == "ack"
                        and frame.get("boot_id") == boot_id and frame.get("seq") == 2):
                    injected_full[0] = True
                    raise queue.Full
                return orig_put_nowait(item)

            def gated_has_pending_ack():
                if injected_full[0] and not dirty_observed.is_set():
                    dirty_observed.wait(2.0)
                return orig_has_pending_ack()

            def spy_queue_ack(b, s):
                orig_queue_ack(b, s)
                dirty_now = bool(link._ack_dirty)
                ack_observations.append((b, s, dirty_now))
                if b == boot_id and s == 2 and dirty_now:
                    dirty_observed.set()

            link._outgoing_high.put_nowait = inject_full_once_put
            link._has_pending_ack = gated_has_pending_ack
            link._queue_ack = spy_queue_ack
            link.on_event = lambda ev, payload, boot, seq: persisted.append((ev, seq))

            peer.observe("order_callback", {"seq_test": 1})
            _wait_for(lambda: len(persisted) == 1 and len(peer.runtime.events) == 0, timeout=3.0)
            self.assertIn((boot_id, 1, False), ack_observations)

            peer.observe("order_callback", {"seq_test": 2})
            _wait_for(lambda: len(persisted) == 2 and len(peer.runtime.events) == 0, timeout=3.0)
            self.assertTrue(injected_full[0])
            self.assertTrue(dirty_observed.is_set())
            self.assertIn((boot_id, 2, True), ack_observations)
            self.assertIn((boot_id, 2, False), ack_observations)
            self.assertFalse(link._ack_dirty)
            self.assertEqual(link._ack_sent.get(boot_id), 2)
        finally:
            if peer is not None:
                peer.close()
            link.stop()

    def test_deterministic_barrier_no_lost_wakeup_before_and_after_recheck(self):
        # Deterministic verification of both lost-wakeup windows using REAL production entrypoints:
        # - high/low requests go through BridgeLink.call()
        # - normal ACK goes through BridgeLink._queue_ack()
        # - dirty ACK isolates _ack_dirty with _ack_sent == _acked (so deleting _ack_dirty fails!)
        # - stop goes through BridgeLink.stop() -> _stop_locked()
        class _IdleWaitEndpoint:
            def __init__(self):
                self.ev = PipeWakeEvent()
                self.closed = False

            def pending_wait_handles(self):
                return [self.ev.handle]

            def needs_pump(self):
                return False

            def close(self):
                self.closed = True
                self.ev.close()

        def make_probe_link():
            ep = _IdleWaitEndpoint()
            link = BridgeLink("barrier-pipe", "order", "bridge", "account", endpoint_factory=lambda *a, **kw: ep)
            link._endpoint = ep
            link._wake_event = PipeWakeEvent()
            link.boot_id = "boot-barrier"
            link.session_id = "sess-barrier"
            link.peer_ready = True
            link.last_heartbeat = time.monotonic()
            return link, ep

        def run_real_producer(link, kind, owner_thread=None, join_entered=None):
            """Trigger the REAL production entrypoint and return a cleanup callback."""
            if kind in ("high", "low"):
                caller_waiting = threading.Event()
                real_event_cls = threading.Event
                caller_ref = [None]

                class _TrackedEvent:
                    def __init__(self):
                        self._ev = real_event_cls()

                    def is_set(self):
                        return self._ev.is_set()

                    def set(self):
                        self._ev.set()

                    def clear(self):
                        self._ev.clear()

                    def wait(self, timeout=None):
                        # Only fire when called on the caller thread inside link.call()
                        # (ignoring Thread._started.wait() on the spawner thread), so call()
                        # has definitely finished put_nowait AND its post-lock _signal_wake().
                        if threading.current_thread() is caller_ref[0]:
                            caller_waiting.set()
                        return self._ev.wait(timeout)

                def invoke():
                    try:
                        link.call("order.query", {}, timeout=2.0, priority=kind)
                    except RemoteError:
                        pass

                with patch.object(pipe_client.threading, "Event", _TrackedEvent):
                    t = threading.Thread(target=invoke, daemon=True)
                    caller_ref[0] = t
                    t.start()
                    self.assertTrue(caller_waiting.wait(2.0), f"real call({kind}) did not reach wait()")

                def cleanup():
                    link._fail_pending("IPC_STOPPING", "cleanup")
                    t.join(2.0)
                    self.assertFalse(t.is_alive())

                return cleanup

            if kind == "ack":
                link._acked[link.boot_id] = 1
                link._queue_ack(link.boot_id, 1)
                return lambda: None

            if kind == "ack_dirty":
                # Isolate _ack_dirty strictly: _ack_sent == _acked == 2 so _ack_sent < acked is FALSE!
                link._acked[link.boot_id] = 2
                link._ack_sent[link.boot_id] = 2
                self.assertFalse(link._has_pending_ack())
                while not link._outgoing_high.full():
                    link._outgoing_high.put_nowait((link.session_id, {"type": "pad"}))
                link._queue_ack(link.boot_id, 2)
                self.assertTrue(link._ack_dirty)
                # Empty padding so ONLY _ack_dirty=True keeps work pending.
                while not link._outgoing_high.empty():
                    link._outgoing_high.get_nowait()
                return lambda: None

            if kind == "stop":
                self.assertIsNotNone(owner_thread)
                self.assertIsNotNone(join_entered)
                t = threading.Thread(target=link.stop, daemon=True)
                t.start()
                # Wait until _stop_locked() has completed _stop.set(), _fail_pending(), and _signal_wake()
                # and reached owner_thread.join(3) (while _wake_event is still open and owned by owner_thread).
                self.assertTrue(join_entered.wait(2.0), "real stop() did not reach owner_thread.join()")

                def cleanup():
                    t.join(3.0)
                    self.assertFalse(t.is_alive())

                return cleanup

            raise AssertionError(kind)

        producers = ("high", "low", "ack", "ack_dirty", "stop")

        # Barrier A: Real producer fires RIGHT AFTER _clear_wake() and BEFORE the second check.
        # _wait_for_activity() MUST skip native wait_handles completely (0 calls).
        for kind in producers:
            link, ep = make_probe_link()
            wait_calls = []
            errors = []
            join_entered = threading.Event()
            cleanup_holder = [lambda: None]

            def owner_body():
                try:
                    real_clear = link._clear_wake

                    def clear_then_produce():
                        real_clear()
                        cleanup_holder[0] = run_real_producer(link, kind, owner_thread, join_entered)

                    with patch.object(link, "_clear_wake", side_effect=clear_then_produce), \
                         patch.object(pipe_client, "wait_handles", side_effect=lambda h, t: wait_calls.append((h, t))):
                        link._wait_for_activity()
                except Exception as exc:
                    errors.append(exc)

            owner_thread = threading.Thread(target=owner_body, daemon=True)
            real_join = owner_thread.join

            def spy_join(timeout=None):
                join_entered.set()
                return real_join(timeout)

            owner_thread.join = spy_join
            link._thread = owner_thread
            try:
                owner_thread.start()
                real_join(3.0)
                self.assertFalse(owner_thread.is_alive())
                cleanup_holder[0]()
                self.assertEqual(errors, [])
                self.assertEqual(wait_calls, [], f"Barrier A ({kind}) must skip wait_handles completely")
            finally:
                if link._wake_event is not None:
                    link._wake_event.close()
                ep.close()

        # Barrier B: Real producer fires RIGHT AFTER the second check, immediately before native wait_handles.
        # Probing native winpipe.wait_handles(handles, 0) MUST immediately return index 0 (zero lost wakeup).
        for kind in producers:
            link, ep = make_probe_link()
            probe_results = []
            errors = []
            join_entered = threading.Event()
            cleanup_holder = [lambda: None]

            def owner_body_b():
                try:
                    def intercept_wait(handles, timeout_ms):
                        cleanup_holder[0] = run_real_producer(link, kind, owner_thread, join_entered)
                        idx = wait_handles(handles, 0)
                        probe_results.append((idx, timeout_ms))
                        return idx

                    with patch.object(pipe_client, "wait_handles", side_effect=intercept_wait):
                        link._wait_for_activity()
                except Exception as exc:
                    errors.append(exc)

            owner_thread = threading.Thread(target=owner_body_b, daemon=True)
            real_join = owner_thread.join

            def spy_join_b(timeout=None):
                join_entered.set()
                return real_join(timeout)

            owner_thread.join = spy_join_b
            link._thread = owner_thread
            try:
                owner_thread.start()
                real_join(3.0)
                self.assertFalse(owner_thread.is_alive())
                cleanup_holder[0]()
                self.assertEqual(errors, [])
                self.assertEqual(len(probe_results), 1, f"Barrier B ({kind}) should reach native wait once")
                self.assertEqual(
                    probe_results[0][0],
                    0,
                    f"Barrier B ({kind}) lost wakeup: expected index 0, got {probe_results[0][0]!r}",
                )
            finally:
                if link._wake_event is not None:
                    link._wake_event.close()
                ep.close()

    def test_no_busy_spin_when_idle_unconnected_and_connected(self):
        name = "qmt-nospin-" + uuid.uuid4().hex
        created = []

        def factory(pipe_name, server=False):
            ep = _CountingPipeEndpoint(pipe_name, server=server)
            created.append(ep)
            return ep

        link = BridgeLink(name, "feed", "bridge", "account", endpoint_factory=factory)
        link.start()
        peer = None
        try:
            # 1. Idle unconnected server waiting for client.
            _wait_for(lambda: created and created[0].poll_count >= 1)
            time.sleep(0.03)
            unconnected_start = created[0].poll_count
            time.sleep(0.20)
            unconnected_delta = created[0].poll_count - unconnected_start
            self.assertLessEqual(
                unconnected_delta,
                10,
                f"unconnected pipe spun {unconnected_delta} iterations in 200ms",
            )

            # 2. Idle connected server.
            peer = _EventDrivenPeer(name, role="feed")
            _wait_for(lambda: link.ready)
            time.sleep(0.05)
            connected_start = created[0].poll_count
            time.sleep(0.20)
            connected_delta = created[0].poll_count - connected_start
            self.assertLessEqual(
                connected_delta,
                10,
                f"connected idle pipe spun {connected_delta} iterations in 200ms",
            )
        finally:
            if peer is not None:
                peer.close()
            link.stop()

    def test_concurrent_mixed_priority_large_frames_and_callbacks_stress(self):
        name = "qmt-stress-" + uuid.uuid4().hex
        link = BridgeLink(name, "order", "bridge", "account", max_pending=64, low_priority_max_pending=32)
        persisted = []
        persisted_lock = threading.Lock()

        def on_event(event, payload, boot, seq):
            with persisted_lock:
                persisted.append((event, payload["idx"], seq))

        link.on_event = on_event
        link.start()
        peer = None
        try:
            def execute(method, params):
                return {"method": method, "idx": params["idx"], "size": len(params.get("blob", ""))}

            peer = _EventDrivenPeer(name, role="order", execute=execute)
            _wait_for(lambda: link.ready)

            errors = []
            results = []
            res_lock = threading.Lock()

            def worker(tid):
                try:
                    for i in range(15):
                        prio = "high" if (tid + i) % 2 == 0 else "low"
                        blob = ("A" * 160000) if (i % 5 == 0) else ("b" * 128)
                        out = link.call(
                            "order.query",
                            {"idx": (tid, i), "blob": blob},
                            timeout=5.0,
                            priority=prio,
                        )
                        if out["idx"] != [tid, i] or out["size"] != len(blob):
                            raise AssertionError(f"mismatched reply: {out}")
                        with res_lock:
                            results.append((tid, i))
                except Exception as exc:
                    errors.append(exc)

            threads = [threading.Thread(target=worker, args=(t,), daemon=True) for t in range(6)]
            for t in threads:
                t.start()

            for idx in range(25):
                peer.observe("order_callback", {"idx": idx})
                if idx % 5 == 0:
                    time.sleep(0.002)

            for t in threads:
                t.join(10.0)
                self.assertFalse(t.is_alive(), "worker thread hung (possible lost wakeup)")

            self.assertEqual(errors, [])
            self.assertEqual(len(results), 90)
            _wait_for(lambda: len(peer.runtime.events) == 0 and len(persisted) == 25, timeout=5.0)
            self.assertEqual([seq for _, _, seq in persisted], list(range(1, 26)))
            self.assertEqual(link.health()["pending_requests"], 0)
            self.assertEqual(link.health()["pending_low_requests"], 0)
        finally:
            if peer is not None:
                peer.close()
            link.stop()

    def test_rapid_stop_race_real_ack_and_expected_error_codes(self):
        expected_codes = {"IPC_STOPPING", "EXECUTOR_NOT_READY", "IPC_DISCONNECTED"}
        ack_hits = 0

        for round_idx in range(8):
            rname = f"qmt-rapid-stop-{round_idx}-" + uuid.uuid4().hex
            rlink = BridgeLink(rname, "feed", "bridge", "account")
            rlink.start()
            wake_ref = rlink._wake_event
            self.assertIsNotNone(wake_ref)
            rpeer = _EventDrivenPeer(rname, role="feed") if round_idx % 2 == 0 else None
            if rpeer is not None:
                _wait_for(lambda: rlink.ready, timeout=3.0)
                real_boot = rlink.boot_id
                self.assertIsNotNone(real_boot)
                # Exercise real ACK path with matching boot_id and valid session_id before stop race.
                rlink._queue_ack(real_boot, round_idx + 1)
                if rlink._ack_sent.get(real_boot, 0) >= round_idx + 1:
                    ack_hits += 1

            stop_callers = threading.Event()
            unexpected = []
            seen_codes = set()

            def caller_loop():
                while not stop_callers.is_set():
                    try:
                        rlink.call("feed.race", {}, timeout=0.5)
                    except RemoteError as exc:
                        seen_codes.add(exc.code)
                        if exc.code not in expected_codes:
                            unexpected.append(exc)
                    except Exception as exc:
                        unexpected.append(exc)
                    boot = rlink.boot_id
                    if boot:
                        rlink._queue_ack(boot, round_idx + 2)

            caller = threading.Thread(target=caller_loop, daemon=True)
            caller.start()
            time.sleep(0.005)
            rlink.stop()
            stop_callers.set()
            caller.join(2.0)
            if rpeer is not None:
                rpeer.close()
            self.assertFalse(caller.is_alive())
            self.assertFalse(rlink._thread.is_alive())
            self.assertFalse(rlink._event_thread.is_alive())
            self.assertTrue(wake_ref._closed)
            self.assertEqual(unexpected, [])
            self.assertEqual(len(rlink._pending), 0)
            self.assertEqual(rlink._pending_low, 0)
            self.assertTrue(rlink._outgoing_high.empty())
            self.assertTrue(rlink._outgoing_low.empty())
            self.assertTrue(seen_codes.issubset(expected_codes))

        self.assertGreaterEqual(ack_hits, 4)


# ---------------------------------------------------------------------------
# 3. Separated Real-Pipe Latency Regression Guards (Host-Scheduling Aware)
# ---------------------------------------------------------------------------


@unittest.skipUnless(os.name == "nt", "Windows named pipes")
class LatencyGuardIntegrationTests(unittest.TestCase):
    @staticmethod
    def _percentiles(values):
        ordered = sorted(values)
        p50 = statistics.median(ordered)
        p95 = ordered[min(len(ordered) - 1, int(len(ordered) * 0.95))]
        mean = statistics.mean(ordered)
        return mean, p50, p95

    def test_immediate_peer_roundtrip_latency_regression_guard(self):
        name = "qmt-lat-imm-" + uuid.uuid4().hex
        link = BridgeLink(name, "feed", "bridge", "account")
        link.start()
        peer = None
        try:
            peer = _EventDrivenPeer(name, role="feed")
            _wait_for(lambda: link.ready)
            for i in range(5):
                self.assertEqual(link.call("feed.ping", {"i": i}, timeout=2.0)["params"]["i"], i)

            latencies_ms = []
            for i in range(50):
                t0 = time.perf_counter()
                res = link.call("feed.ping", {"i": i}, timeout=2.0)
                latencies_ms.append((time.perf_counter() - t0) * 1000.0)
                self.assertEqual(res["params"]["i"], i)

            mean_ms, p50_ms, p95_ms = self._percentiles(latencies_ms)
            # Pre-opt Bridge polling overhead was ~31.2ms; guard against regression while tolerating jitter.
            self.assertLess(p50_ms, 5.0, f"immediate peer p50={p50_ms:.3f}ms mean={mean_ms:.3f}ms p95={p95_ms:.3f}ms")
            self.assertLess(mean_ms, 10.0, f"immediate peer mean={mean_ms:.3f}ms p50={p50_ms:.3f}ms p95={p95_ms:.3f}ms")
        finally:
            if peer is not None:
                peer.close()
            link.stop()

    def test_periodic_15ms_qmt_runtime_roundtrip_latency_regression_guard(self):
        name = "qmt-lat-tick-" + uuid.uuid4().hex
        link = BridgeLink(name, "order", "bridge", "account", low_priority_max_pending=16)
        link.start()
        peer = None
        try:
            peer = _PeriodicTickPeer(name, interval_s=0.015, role="order")
            _wait_for(lambda: link.ready)
            self.assertTrue(link.call("order.query", {"kind": "order"}, priority="low")["ok"])

            rng = random.Random(42)
            latencies_ms = []
            for i in range(30):
                time.sleep(rng.uniform(0.001, 0.019))
                t0 = time.perf_counter()
                res = link.call("order.query", {"idx": i}, timeout=2.0, priority="low")
                latencies_ms.append((time.perf_counter() - t0) * 1000.0)
                self.assertTrue(res["ok"])

            mean_ms, p50_ms, p95_ms = self._percentiles(latencies_ms)
            # Pre-opt staging baseline was ~55.7ms; optimized theoretical mean is ~8-11ms.
            self.assertLess(
                mean_ms,
                18.0,
                f"15ms tick peer mean={mean_ms:.3f}ms p50={p50_ms:.3f}ms p95={p95_ms:.3f}ms",
            )
            self.assertLess(
                p50_ms,
                18.0,
                f"15ms tick peer p50={p50_ms:.3f}ms mean={mean_ms:.3f}ms p95={p95_ms:.3f}ms",
            )
        finally:
            if peer is not None:
                peer.close()
            link.stop()

    def test_post_reconnect_roundtrip_latency_regression_guard(self):
        name = "qmt-reconn-lat-" + uuid.uuid4().hex
        link = BridgeLink(name, "feed", "bridge", "account")
        link.start()
        peer = None
        try:
            peer = _EventDrivenPeer(name, role="feed")
            _wait_for(lambda: link.ready)
            first_session = link.session_id
            peer.run_command(peer.runtime.disconnect)
            _wait_for(lambda: link.ready and link.session_id != first_session, timeout=4.0)

            latencies_ms = []
            for i in range(20):
                t0 = time.perf_counter()
                res = link.call("feed.after_reconn", {"i": i}, timeout=2.0)
                latencies_ms.append((time.perf_counter() - t0) * 1000.0)
                self.assertEqual(res["params"]["i"], i)

            mean_ms, p50_ms, p95_ms = self._percentiles(latencies_ms)
            self.assertLess(p50_ms, 5.0, f"post-reconn p50={p50_ms:.3f}ms mean={mean_ms:.3f}ms p95={p95_ms:.3f}ms")
            self.assertLess(mean_ms, 10.0, f"post-reconn mean={mean_ms:.3f}ms p50={p50_ms:.3f}ms p95={p95_ms:.3f}ms")
        finally:
            if peer is not None:
                peer.close()
            link.stop()
            self.assertIsNone(link._wake_event)
            self.assertFalse(link._thread.is_alive())


# ---------------------------------------------------------------------------
# 4. Budget Guard, Legacy FakeEndpoint Compatibility & Python 3.6 Static Audit
# ---------------------------------------------------------------------------


class CompatibilityAndStaticSafetyTests(unittest.TestCase):
    def test_qmt_runtime_tail_flush_respects_tick_budget(self):
        now = [0.0]

        def execute(method, params):
            if method == "slow":
                # Consume beyond the 50ms budget before returning.
                now[0] += 0.055
            else:
                now[0] += 0.005
            return {"method": method}

        with patch("service.ipc_bridge.qmt_runtime.executor.console_log"):
            rt = QmtRuntime(
                "feed", "bridge", "account", "budget-pipe", execute,
                endpoint_factory=_BudgetSpyEndpoint, clock=lambda: now[0], budget_ms=50,
            )
            # Tick 1: early hello flush within budget -> max_steps=16.
            rt.tick()
            ep = rt.endpoint
            self.assertEqual(ep.flush_calls, [16])

            # Tick 2: welcome + fast request within budget -> max_steps=16.
            ep.frames.append({
                "type": "welcome", "protocol": 1, "role": "feed",
                "bridge_id": "bridge", "account_id": "account", "session_id": "s1",
            })
            ep.frames.append({
                "type": "request", "session_id": "s1", "request_id": "r-fast",
                "method": "fast", "params": {}, "expires_at": time.time() + 10.0,
            })
            rt.tick()
            self.assertEqual(ep.flush_calls, [16, 16])

            # Tick 3: slow request exhausts 50ms budget (55ms) -> tail flush bounded to max_steps=1.
            ep.frames.append({
                "type": "request", "session_id": "s1", "request_id": "r-slow",
                "method": "slow", "params": {}, "expires_at": time.time() + 10.0,
            })
            rt.tick()
            self.assertEqual(ep.flush_calls, [16, 16, 1])
            self.assertTrue(any(f.get("request_id") == "r-slow" and f.get("status") == 200 for f in ep.sent))
            rt.close()

    def test_legacy_fake_endpoint_without_flush_or_wait_handles_works(self):
        endpoints = []

        def factory(name, server=True):
            ep = _LegacyFakeEndpoint(name, server=server)
            endpoints.append(ep)
            return ep

        link = BridgeLink("legacy-pipe", "order", "bridge", "acc", endpoint_factory=factory)
        persisted = []
        link.on_event = lambda ev, payload, boot, seq: persisted.append((ev, seq))
        link.start()
        try:
            self.assertIsNone(link._wake_event)
            ep = endpoints[0]
            ep.incoming.put({
                "type": "hello",
                "protocol": 1,
                "role": "order",
                "bridge_id": "bridge",
                "account_id": "acc",
                "boot_id": "boot-legacy",
            })
            _wait_for(lambda: link.session_id is not None)
            ep.incoming.put({
                "type": "heartbeat",
                "session_id": link.session_id,
                "boot_id": "boot-legacy",
                "ready": True,
            })
            _wait_for(lambda: link.ready)

            def responder():
                deadline = time.monotonic() + 2.0
                while time.monotonic() < deadline:
                    for frame in list(ep.sent):
                        if frame.get("type") == "request":
                            ep.incoming.put({
                                "type": "result",
                                "session_id": link.session_id,
                                "boot_id": "boot-legacy",
                                "request_id": frame["request_id"],
                                "status": 200,
                                "payload": {"legacy": True},
                            })
                            return
                    ep.sent_event.wait(0.02)
                    ep.sent_event.clear()

            t = threading.Thread(target=responder, daemon=True)
            t.start()
            self.assertEqual(link.call("order.query", {}, timeout=2.0), {"legacy": True})
            t.join(2.0)

            ep.incoming.put({
                "type": "event",
                "session_id": link.session_id,
                "boot_id": "boot-legacy",
                "seq": 1,
                "event": "order",
                "payload": {},
            })
            _wait_for(lambda: any(f.get("type") == "ack" and f.get("seq") == 1 for f in ep.sent))
            self.assertEqual(persisted, [("order", 1)])
        finally:
            link.stop()

        rt = QmtRuntime("feed", "b", "a", "legacy-pipe", lambda m, p: {"m": m},
                        endpoint_factory=_LegacyFakeEndpoint)
        rt.tick()
        self.assertTrue(any(f.get("type") == "hello" for f in rt.endpoint.sent))
        rt.endpoint.incoming.put({
            "type": "welcome",
            "protocol": 1,
            "role": "feed",
            "bridge_id": "b",
            "account_id": "a",
            "session_id": "s1",
        })
        rt.endpoint.incoming.put({
            "type": "request",
            "session_id": "s1",
            "request_id": "r1",
            "method": "ping",
            "params": {},
            "expires_at": time.time() + 10.0,
        })
        rt.tick()
        self.assertTrue(any(f.get("type") == "result" and f.get("request_id") == "r1" for f in rt.endpoint.sent))
        rt.close()

    def test_python36_ast_and_strategy_parity(self):
        for rel in (
            "service/ipc_bridge/ipc_protocol/winpipe.py",
            "service/ipc_bridge/qmt_runtime/executor.py",
            "service/ipc_bridge/qmt_runtime/unified_scheduler.py",
            "service/ipc_bridge/qmt_runtime/unified_executor.py",
            "service/ipc_bridge/qmt_runtime/unified/entrypoint.py",
        ):
            src = (ROOT / rel).read_text(encoding="utf-8")
            ast.parse(src, filename=rel, feature_version=(3, 6))

        for role in ("feed", "order", "unified"):
            path = ROOT / "strategies" / f"ipc_{role}.py"
            text = path.read_bytes().decode("gbk")
            tree = ast.parse(text, filename=path.name, feature_version=(3, 6))
            builder.audit(text, path.name)
            expected = builder.render(role).decode("gbk")
            self.assertEqual(builder.normalized(text), builder.normalized(expected))

            # Static sanity check: QmtRuntime / UnifiedQmtRuntime do not directly invoke event-wait primitives.
            # (Runtime nonblocking & error-close drain semantics are dynamically verified above.)
            runtime_cls_names = ("QmtRuntime", "UnifiedQmtRuntime") if role == "unified" else ("QmtRuntime",)
            for cls_name in runtime_cls_names:
                qmt_cls = next(
                    node for node in tree.body
                    if isinstance(node, ast.ClassDef) and node.name == cls_name
                )
                for node in ast.walk(qmt_cls):
                    if isinstance(node, ast.Name):
                        self.assertNotIn(node.id, ("wait_handles", "PipeWakeEvent", "_wait_multi"))


if __name__ == "__main__":
    unittest.main()
