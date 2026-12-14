"""External pipe owner. HTTP/DB callers never touch pipe handles directly."""
import math
import queue
import threading
import time
import uuid

from service.ipc_bridge.ipc_protocol.winpipe import PipeEndpoint


class RemoteError(Exception):
    def __init__(self, status, code, message):
        super().__init__(message)
        self.status, self.code, self.message = status, code, message


class BridgeLink:
    def __init__(self, name, role, bridge_id, account_id, *, endpoint_factory=PipeEndpoint,
                 logger=None, heartbeat_timeout=2.0,
                 max_pending=128, low_priority_max_pending=None, metrics=None):
        if type(max_pending) is not int or max_pending < 1:
            raise ValueError("max_pending must be a positive integer")
        if low_priority_max_pending is not None:
            if type(low_priority_max_pending) is not int or not (1 <= low_priority_max_pending < max_pending):
                raise ValueError("low_priority_max_pending must satisfy 1 <= low_priority_max_pending < max_pending")
        self.name, self.role = name, role
        self.bridge_id, self.account_id = bridge_id, account_id
        self.endpoint_factory = endpoint_factory
        self.logger = logger or (lambda *args, **kwargs: None)
        self.metrics = metrics
        self.heartbeat_timeout = heartbeat_timeout
        self.max_pending = max_pending
        self.low_priority_max_pending = low_priority_max_pending
        self.instance_id = uuid.uuid4().hex
        self.session_id = self.boot_id = None
        self.capabilities = {}
        self.last_heartbeat = 0
        self.peer_ready = False
        self.peer_qmt_ms = None
        self.peer_authority_ready = None
        self.last_error = None
        self.peer_seen_count = None
        self.gap = False
        self.peer_gap = False
        self._gap_pending = None
        self._next_gap_retry = 0
        self.authorize = lambda: None
        self.on_event = None
        self.on_gap = None
        self.on_late_result = None
        self._lock = threading.RLock()
        self._pending = {}
        self._pending_low = 0
        self._outgoing_high = queue.Queue(256)
        self._outgoing_low = queue.Queue(64)
        self._outgoing = self._outgoing_high
        self._high_send_streak = 0
        self._events = queue.Queue(4096)
        self._event_seen = set()
        self._acked = {}
        self._ack_sent = {}
        self._ack_dirty = False
        self._stop = threading.Event()
        self._thread = self._event_thread = None
        self._endpoint = None
        self._ever_connected = False

    @property
    def ready(self):
        with self._lock:
            return bool(self.session_id and self.peer_ready and not self._stop.is_set()
                        and time.monotonic() - self.last_heartbeat < self.heartbeat_timeout)

    def health(self):
        with self._lock:
            return dict(connected=self.session_id is not None, ready=self.ready,
                        execution_ready=self.execution_ready,
                        role=self.role, boot_id=self.boot_id, session_id=self.session_id,
                        heartbeat_age_seconds=(round(time.monotonic() - self.last_heartbeat, 3)
                                               if self.last_heartbeat else None),
                        pending_requests=len(self._pending), pending_events=self._events.qsize(),
                        pending_low_requests=self._pending_low,
                        low_priority_max_pending=self.low_priority_max_pending,
                        error_code=self.last_error, seen_count=self.peer_seen_count,
                        logging={"sink": "console", "file_logging": False})

    @property
    def execution_ready(self):
        return self.ready and not self.peer_gap and self._gap_pending is None

    def metrics_snapshot(self):
        with self._lock:
            return dict(
                connected=self.session_id is not None,
                ready=self.ready,
                execution_ready=self.execution_ready,
                role=self.role,
                heartbeat_age_seconds=(
                    max(0.0, time.monotonic() - self.last_heartbeat)
                    if self.last_heartbeat else None
                ),
                queues={
                    "pending": len(self._pending),
                    "pending_low": self._pending_low,
                    "outgoing_high": self._outgoing_high.qsize(),
                    "outgoing_low": self._outgoing_low.qsize(),
                    "events": self._events.qsize(),
                },
                peer_qmt_ms=self.peer_qmt_ms,
                peer_authority_ready=self.peer_authority_ready,
                seen_count=self.peer_seen_count,
            )

    def _record_call_metric(self, priority, outcome, duration_seconds):
        metrics = self.metrics
        if metrics is not None:
            try:
                metrics.record_ipc_call(self.role, priority, outcome, duration_seconds)
            except Exception:
                pass

    def start(self):
        if self._thread is not None:
            return
        # Fail startup synchronously on duplicate owner or ACL failure.
        self._endpoint = self.endpoint_factory(self.name, server=True)
        self._thread = threading.Thread(target=self._run, name="ipc-" + self.role, daemon=True)
        self._event_thread = threading.Thread(target=self._event_loop,
                                             name="ipc-events-" + self.role, daemon=True)
        self._thread.start()
        self._event_thread.start()

    def stop(self):
        self._stop.set()
        self._fail_pending("IPC_STOPPING", "IPC bridge is stopping")
        if self._thread is not None:
            self._thread.join(3)
        if self._event_thread is not None:
            self._event_thread.join(3)

    def call(self, method, params, timeout=10, metadata=None, priority="high"):
        if priority not in ("high", "low"):
            raise ValueError("priority must be 'high' or 'low'")
        started = time.monotonic()
        outcome = "error"
        try:
            if not self.ready:
                outcome = "not_ready"
                raise RemoteError(503, "EXECUTOR_NOT_READY", self.role + " IPC is not ready")
            if self._gap_pending and method in ("order.submit", "order.cancel_action", "order.prepare_step"):
                outcome = "not_ready"
                raise RemoteError(503, "EXECUTOR_NOT_READY", "IPC gap has not been recorded")
            timeout = float(timeout)
            if timeout <= 0:
                outcome = "timeout"
                raise RemoteError(504, "QMT_TIMEOUT", "QMT request deadline expired")
            metadata = dict(metadata or {})
            request_id = metadata.pop("request_id", None) or uuid.uuid4().hex
            pending = {"done": threading.Event(), "deadline": time.monotonic() + timeout,
                       "result": None, "error": None, "priority": priority}
            with self._lock:
                if priority == "low" and self.low_priority_max_pending is not None:
                    if self._pending_low >= self.low_priority_max_pending:
                        outcome = "queue_full"
                        raise RemoteError(429, "QUERY_CAPACITY_EXCEEDED", "read-only IPC query capacity reached")
                if len(self._pending) >= self.max_pending or request_id in self._pending:
                    outcome = "queue_full"
                    raise RemoteError(429, "QUEUE_FULL", "IPC request capacity reached")
                session = self.session_id
                frame = dict(metadata, type="request", session_id=session, request_id=request_id,
                             method=method, params=params, expires_at=time.time() + timeout)
                self._pending[request_id] = pending
                if priority == "low":
                    self._pending_low += 1
                outgoing = self._outgoing_low if priority == "low" else self._outgoing_high
                try:
                    outgoing.put_nowait((session, frame))
                except queue.Full:
                    self._pending.pop(request_id, None)
                    if priority == "low":
                        self._pending_low -= 1
                        outcome = "queue_full"
                        raise RemoteError(429, "QUERY_CAPACITY_EXCEEDED", "read-only IPC outgoing queue is full") from None
                    outcome = "queue_full"
                    raise RemoteError(429, "QUEUE_FULL", "IPC outgoing queue is full") from None
            try:
                if not pending["done"].wait(timeout):
                    outcome = "timeout"
                    raise RemoteError(504, "QMT_TIMEOUT", "QMT did not finish in time; execution may have occurred")
                if pending["error"] is not None:
                    err_code = getattr(pending["error"], "code", None)
                    if err_code in ("IPC_DISCONNECTED", "IPC_STOPPING"):
                        outcome = "disconnected"
                    elif err_code == "QMT_TIMEOUT":
                        outcome = "timeout"
                    else:
                        outcome = "error"
                    raise pending["error"]
                outcome = "ok"
                return pending["result"]
            finally:
                with self._lock:
                    removed = self._pending.pop(request_id, None)
                    if removed is not None and removed.get("priority") == "low":
                        self._pending_low -= 1
        finally:
            self._record_call_metric(priority, outcome, max(0.0, time.monotonic() - started))

    def _fail_pending(self, code, message):
        with self._lock:
            for pending in self._pending.values():
                if not pending["done"].is_set():
                    pending["error"] = RemoteError(503, code, message)
                    pending["done"].set()

    def _mark_gap(self, reason, *, _retry=False):
        self.gap = True
        if not _retry and self.metrics is not None:
            try:
                self.metrics.record_ipc_gap(self.role, reason)
            except Exception:
                pass
        if self.on_gap is not None:
            self._gap_pending = reason
            try:
                self.on_gap(reason)
            except Exception:
                self.last_error = "GAP_PERSISTENCE_UNAVAILABLE"
                self._next_gap_retry = time.monotonic() + .1
            else:
                self._gap_pending = None

    def _disconnect(self, exc):
        was_connected = self.session_id is not None
        had_endpoint = self._endpoint is not None
        reason = getattr(exc, "code", type(exc).__name__)
        with self._lock:
            self.session_id = None
            self.peer_ready = False
            self.peer_qmt_ms = None
            self.peer_authority_ready = None
            self.last_heartbeat = 0
            self.last_error = reason
        if (was_connected or had_endpoint) and self.metrics is not None:
            try:
                self.metrics.record_ipc_disconnect(self.role, reason)
            except Exception:
                pass
        self._high_send_streak = 0
        self._fail_pending("IPC_DISCONNECTED", "IPC disconnected; execution may have occurred")
        if self._endpoint is not None:
            self._endpoint.close()
        self._endpoint = None
        if was_connected:
            self._mark_gap("IPC_DISCONNECTED")
        self.logger("WARNING", "IPC disconnected", role=self.role, error_code=self.last_error)

    def _frame(self, frame):
        kind = frame.get("type")
        if kind == "hello":
            if (self.session_id is not None or frame.get("protocol") != 1
                    or frame.get("role") != self.role or frame.get("bridge_id") != self.bridge_id
                    or frame.get("account_id") != self.account_id
                    or not isinstance(frame.get("boot_id"), str) or not frame["boot_id"]):
                raise RemoteError(503, "IPC_IDENTITY_MISMATCH", "IPC peer identity mismatch")
            if self._ever_connected:
                self._mark_gap("IPC_SESSION_CHANGED")
            self._ever_connected = True
            self.boot_id = frame["boot_id"]
            self.peer_gap = False
            self.peer_seen_count = None
            self.peer_qmt_ms = None
            self.peer_authority_ready = None
            self._ack_sent.pop(self.boot_id, None)
            self._ack_dirty = False
            if len(self._acked) > 16:
                for stale in list(self._acked):
                    if stale != self.boot_id and len(self._acked) > 16:
                        self._acked.pop(stale, None)
                        self._ack_sent.pop(stale, None)
            self.session_id = uuid.uuid4().hex
            self.capabilities = frame.get("capabilities", {})
            self._endpoint.send(dict(type="welcome", protocol=1, role=self.role,
                bridge_id=self.bridge_id, account_id=self.account_id,
                bridge_instance_id=self.instance_id, session_id=self.session_id))
            return
        if (not self.session_id or frame.get("session_id") != self.session_id
                or frame.get("boot_id") != self.boot_id):
            return
        if kind == "heartbeat":
            with self._lock:
                self.last_heartbeat = time.monotonic()
                self.peer_ready = frame.get("ready") is True
                self.peer_gap = frame.get("gap") is True
                if "seen_count" in frame:
                    self.peer_seen_count = frame.get("seen_count")
                if "authority_ready" in frame:
                    self.peer_authority_ready = frame.get("authority_ready") is True
                qmt_ms = frame.get("qmt_ms")
                if (
                    isinstance(qmt_ms, (int, float))
                    and not isinstance(qmt_ms, bool)
                    and math.isfinite(qmt_ms)
                    and qmt_ms >= 0
                ):
                    self.peer_qmt_ms = float(qmt_ms)
                self.capabilities = frame.get("capabilities", self.capabilities)
                self.last_error = None
            if frame.get("gap") and not self.gap:
                self._mark_gap("QMT_EVENT_GAP")
        elif kind == "authority_challenge":
            grant = self.authorize() if not self._gap_pending else None
            if grant is not None:
                authority = grant.get("authority") if isinstance(grant, dict) else grant
                remaining = grant.get("remaining_seconds", 0) if isinstance(grant, dict) else .5
                self._endpoint.send(dict(type="authority_grant", session_id=self.session_id,
                    challenge_id=frame.get("challenge_id"), authority=list(authority),
                    remaining_seconds=remaining))
        elif kind == "result":
            with self._lock:
                pending = self._pending.get(frame.get("request_id"))
                if pending is not None and not pending["done"].is_set():
                    status = frame.get("status", 500)
                    if status >= 400:
                        error = frame.get("error") or frame
                        pending["error"] = RemoteError(status, error.get("code", "QMT_ERROR"),
                                                       error.get("message", "QMT request failed"))
                    else:
                        pending["result"] = frame.get("payload")
                    pending["done"].set()
                elif self.on_late_result is not None:
                    self.on_late_result(frame)
        elif kind == "event":
            seq = frame.get("seq")
            if not isinstance(seq, int) or isinstance(seq, bool) or seq < 1:
                raise RemoteError(503, "IPC_INVALID_EVENT", "invalid callback sequence")
            key = (self.boot_id, seq)
            acked = self._acked.get(self.boot_id, 0)
            if seq <= acked:
                self._queue_ack(self.boot_id, acked)
            elif key not in self._event_seen:
                self._event_seen.add(key)
                try:
                    self._events.put_nowait(frame)
                except queue.Full:
                    self._event_seen.discard(key)
                    self._mark_gap("IPC_EVENT_QUEUE_FULL")
                    raise RemoteError(503, "IPC_EVENT_QUEUE_FULL", "callback queue full")
        elif kind == "event_gap":
            if not self.gap:
                self._mark_gap("QMT_EVENT_GAP")

    def _queue_ack(self, boot_id, seq):
        session = self.session_id
        if session and boot_id == self.boot_id:
            try:
                self._outgoing_high.put_nowait((session, dict(type="ack", session_id=session,
                                                            boot_id=boot_id, seq=seq)))
            except queue.Full:
                # The peer retains the event. Retry its ACK on the next pump.
                self._ack_dirty = True
            else:
                self._ack_sent[boot_id] = max(self._ack_sent.get(boot_id, 0), seq)
                self._ack_dirty = False

    def _event_loop(self):
        while not self._stop.is_set():
            try:
                frame = self._events.get(timeout=.1)
            except queue.Empty:
                continue
            while not self._stop.is_set():
                try:
                    if self.on_event is None:
                        raise RuntimeError("event persistence is not configured")
                    self.on_event(frame["event"], frame["payload"], frame["boot_id"], frame["seq"])
                    boot, seq = frame["boot_id"], frame["seq"]
                    previous = self._acked.get(boot)
                    if previous is not None and seq != previous + 1:
                        self._mark_gap("IPC_EVENT_SEQUENCE_GAP")
                    self._acked[boot] = seq
                    self._event_seen.discard((boot, seq))
                    self._queue_ack(boot, seq)
                    break
                except Exception as exc:
                    self.last_error = getattr(exc, "code", "EVENT_PERSISTENCE_UNAVAILABLE")
                    self._stop.wait(.1)

    def _next_outgoing(self):
        if self._high_send_streak >= 16:
            try:
                return "low", self._outgoing_low.get_nowait()
            except queue.Empty:
                pass
        try:
            return "high", self._outgoing_high.get_nowait()
        except queue.Empty:
            pass
        try:
            return "low", self._outgoing_low.get_nowait()
        except queue.Empty:
            return None, None

    def _run(self):
        next_open = 0
        try:
            while not self._stop.is_set():
                try:
                    if self._gap_pending and time.monotonic() >= self._next_gap_retry:
                        self._mark_gap(self._gap_pending, _retry=True)
                    if self._endpoint is None:
                        if time.monotonic() < next_open:
                            self._stop.wait(.02)
                            continue
                        self._endpoint = self.endpoint_factory(self.name, server=True)
                    for frame in self._endpoint.poll():
                        self._frame(frame)
                    for _ in range(32):
                        lane, item = self._next_outgoing()
                        if item is None:
                            break
                        session, frame = item
                        if not session or session != self.session_id:
                            continue
                        if frame.get("type") == "request":
                            with self._lock:
                                p = self._pending.get(frame["request_id"])
                                if p is None or p["done"].is_set() or time.monotonic() >= p["deadline"]:
                                    continue
                        self._endpoint.send(frame)
                        if lane == "high":
                            self._high_send_streak += 1
                        else:
                            self._high_send_streak = 0
                    # ACKs are cumulative; send only on advance, reconnect, or prior queue-full retry.
                    acked = self._acked.get(self.boot_id, 0)
                    if acked and self.session_id and (self._ack_dirty or self._ack_sent.get(self.boot_id, 0) < acked):
                        self._queue_ack(self.boot_id, acked)
                except Exception as exc:
                    self._disconnect(exc)
                    next_open = time.monotonic() + .1
                self._stop.wait(.005)
        finally:
            if self._endpoint is not None:
                self._endpoint.close()
            self.session_id = None
            self.peer_ready = False
