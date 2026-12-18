"""External pipe owner. HTTP/DB callers never touch pipe handles directly."""
import math
import os
import queue
import re
import threading
import time
import uuid

from service.ipc_bridge.ipc_protocol.winpipe import PipeEndpoint, PipeWakeEvent, wait_handles


MAX_FEED_ECHO_ACCOUNT_ID_LEN = 128
_WORKER_ID_PATTERN = re.compile(r"^[A-Za-z0-9_-]{1,32}$")
_UNIFIED_PRIORITIES = ("p1", "p2", "p3", "p4")
_UNIFIED_FAIRNESS_PRIORITIES = ("p2", "p3", "p4")
_UNIFIED_SLICE_METHODS = (
    "get_full_tick",
    "get_market_data_ex",
    "get_instrument_details",
    "get_divid_factors_batch",
    "get_weights_in_index",
)


def _nonneg_finite(value):
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
        and value >= 0
    )


def _sanitize_unified_scheduler(raw):
    if not isinstance(raw, dict):
        return None
    sanitized = {}
    for key in ("queue_depth", "head_age_seconds", "dispatched"):
        mapping = raw.get(key)
        if isinstance(mapping, dict):
            clean = {}
            for tier in _UNIFIED_PRIORITIES:
                val = mapping.get(tier)
                if _nonneg_finite(val):
                    clean[tier] = float(val)
            sanitized[key] = clean
    preemptions = raw.get("preemptions")
    if _nonneg_finite(preemptions):
        sanitized["preemptions"] = float(preemptions)
    grants = raw.get("fairness_grants")
    if isinstance(grants, dict):
        clean_grants = {}
        for tier in _UNIFIED_FAIRNESS_PRIORITIES:
            val = grants.get(tier)
            if _nonneg_finite(val):
                clean_grants[tier] = float(val)
        sanitized["fairness_grants"] = clean_grants
    yields = raw.get("slice_yields")
    if isinstance(yields, dict):
        clean_yields = {}
        for method in _UNIFIED_SLICE_METHODS:
            val = yields.get(method)
            if _nonneg_finite(val):
                clean_yields[method] = float(val)
        sanitized["slice_yields"] = clean_yields
    wait_map = raw.get("queue_wait_seconds")
    if isinstance(wait_map, dict):
        clean_wait = {}
        for tier in _UNIFIED_PRIORITIES:
            entry = wait_map.get(tier)
            if not isinstance(entry, dict):
                continue
            buckets = entry.get("buckets")
            total_sum = entry.get("sum")
            if (
                isinstance(buckets, list)
                and len(buckets) == 7
                and _nonneg_finite(total_sum)
                and all(_nonneg_finite(b) for b in buckets)
            ):
                nums = [float(b) for b in buckets]
                if all(nums[i] <= nums[i + 1] for i in range(6)):
                    clean_wait[tier] = {"buckets": nums, "sum": float(total_sum)}
        sanitized["queue_wait_seconds"] = clean_wait
    return sanitized


class RemoteError(Exception):
    def __init__(self, status, code, message):
        super().__init__(message)
        self.status, self.code, self.message = status, code, message


class BridgeLink:
    def __init__(self, name, role, bridge_id, account_id=None, *, endpoint_factory=PipeEndpoint,
                 logger=None, heartbeat_timeout=2.0,
                 max_pending=128, low_priority_max_pending=None, metrics=None,
                 expected_mode="legacy", expected_worker_id=None):
        if role not in ("feed", "order"):
            raise ValueError("role must be 'feed' or 'order'")
        if role == "order" and (not isinstance(account_id, str) or not account_id.strip()):
            raise ValueError("account_id must be a nonempty string for order role")
        if type(max_pending) is not int or max_pending < 1:
            raise ValueError("max_pending must be a positive integer")
        if low_priority_max_pending is not None:
            if type(low_priority_max_pending) is not int or not (1 <= low_priority_max_pending < max_pending):
                raise ValueError("low_priority_max_pending must satisfy 1 <= low_priority_max_pending < max_pending")
        if expected_mode not in ("legacy", "unified"):
            raise ValueError("expected_mode must be 'legacy' or 'unified'")
        if expected_mode == "unified":
            if not isinstance(expected_worker_id, str) or not _WORKER_ID_PATTERN.fullmatch(expected_worker_id):
                raise ValueError("expected_worker_id must be a valid worker_id when expected_mode='unified'")
        elif expected_worker_id is not None:
            raise ValueError("expected_worker_id must be None when expected_mode='legacy'")
        self.name, self.role = name, role
        self.bridge_id = bridge_id
        self.account_id = None if role == "feed" else account_id
        self.expected_mode = expected_mode
        self.expected_worker_id = expected_worker_id
        self.endpoint_factory = endpoint_factory
        self.logger = logger or (lambda *args, **kwargs: None)
        self.metrics = metrics
        self.heartbeat_timeout = heartbeat_timeout
        self.max_pending = max_pending
        self.low_priority_max_pending = low_priority_max_pending
        self.instance_id = uuid.uuid4().hex
        self.session_id = self.boot_id = None
        self.capabilities = {}
        self.peer_unified_scheduler = None
        self._session_identity = None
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
        self._lifecycle_lock = threading.Lock()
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
        self._wake = threading.Event()
        self._wake_event = None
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

    def peer_identity(self):
        """Return thread-safe active session identity tuple for topology calculation."""
        with self._lock:
            if self.session_id is None:
                return (False, None, None, None)
            ident = self._session_identity
            if ident is not None:
                return (True, ident[0], ident[1], ident[2])
            caps = self.capabilities if isinstance(self.capabilities, dict) else {}
            if caps.get("mode") == "unified":
                return (True, "unified", caps.get("worker_id"), caps.get("unified_id"))
            return (True, "legacy", None, None)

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
                capabilities=dict(self.capabilities) if isinstance(self.capabilities, dict) else {},
                unified_scheduler=self.peer_unified_scheduler,
            )

    def _record_call_metric(self, priority, outcome, duration_seconds):
        metrics = self.metrics
        if metrics is not None:
            try:
                metrics.record_ipc_call(self.role, priority, outcome, duration_seconds)
            except Exception:
                pass

    def _signal_wake(self):
        self._wake.set()
        wake_event = self._wake_event
        if wake_event is not None:
            try:
                wake_event.set()
            except OSError:
                pass

    def _clear_wake(self):
        self._wake.clear()
        wake_event = self._wake_event
        if wake_event is not None:
            wake_event.reset()

    def _attach_write_gate(self, endpoint):
        setter = getattr(endpoint, "set_write_gate", None)
        if callable(setter):
            setter(self._lock, self._stop.is_set)

    def start(self):
        failed_owner = None
        try:
            with self._lifecycle_lock:
                if self._thread is not None or self._stop.is_set():
                    return
                # Fail startup synchronously on duplicate owner or ACL failure.
                endpoint = self.endpoint_factory(self.name, server=True)
                wake_event = None
                owner_started = False
                try:
                    self._attach_write_gate(endpoint)
                    if os.name == "nt" and callable(getattr(endpoint, "pending_wait_handles", None)):
                        wake_event = PipeWakeEvent()
                    self._endpoint = endpoint
                    self._wake_event = wake_event
                    owner_thread = threading.Thread(target=self._run, name="ipc-" + self.role, daemon=True)
                    event_thread = threading.Thread(target=self._event_loop,
                                                    name="ipc-events-" + self.role, daemon=True)
                    owner_thread.start()
                    owner_started = True
                    self._thread = owner_thread
                    event_thread.start()
                    self._event_thread = event_thread
                except Exception:
                    try:
                        if owner_started:
                            failed_owner, _ = self._stop_locked()
                        else:
                            self._thread = None
                            self._event_thread = None
                            self._wake_event = None
                            self._endpoint = None
                            try:
                                if wake_event is not None:
                                    wake_event.close()
                            finally:
                                endpoint.close()
                    except Exception:
                        pass
                    raise
        except Exception:
            if failed_owner is not None:
                try:
                    self._join_threads(failed_owner, None)
                    with self._lifecycle_lock:
                        self._cleanup_stopped_locked()
                except Exception:
                    pass
            raise

    def _stop_locked(self):
        with self._lock:
            self._stop.set()
            self._fail_pending("IPC_STOPPING", "IPC bridge is stopping")
        self._signal_wake()
        return self._thread, self._event_thread

    def _join_threads(self, owner_thread, event_thread):
        current = threading.current_thread()
        for thread in (owner_thread, event_thread):
            if thread is not None and thread.ident is not None and thread is not current:
                thread.join(3)

    def _cleanup_stopped_locked(self):
        if self._thread is None or not self._thread.is_alive():
            endpoint = self._endpoint
            self._endpoint = None
            try:
                if endpoint is not None:
                    endpoint.close()
            finally:
                wake_event = self._wake_event
                self._wake_event = None
                if wake_event is not None:
                    wake_event.close()
            for q in (self._outgoing_high, self._outgoing_low):
                while True:
                    try:
                        q.get_nowait()
                    except queue.Empty:
                        break

    def stop(self):
        current = threading.current_thread()
        with self._lifecycle_lock:
            owner_thread, event_thread = self._stop_locked()
        # Re-entrant stop() from an internal worker thread (e.g., on_late_result / on_event)
        # signals shutdown and returns immediately so the thread can unwind without waiting
        # on sibling threads or deadlocking against an external stop()'s join().
        if current is owner_thread or current is event_thread:
            return
        self._join_threads(owner_thread, event_thread)
        with self._lifecycle_lock:
            self._cleanup_stopped_locked()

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
                if self._stop.is_set():
                    outcome = "disconnected"
                    raise RemoteError(503, "IPC_STOPPING", "IPC bridge is stopping")
                if not self.ready:
                    outcome = "not_ready"
                    raise RemoteError(503, "EXECUTOR_NOT_READY", self.role + " IPC is not ready")
                if self._gap_pending and method in ("order.submit", "order.cancel_action", "order.prepare_step"):
                    outcome = "not_ready"
                    raise RemoteError(503, "EXECUTOR_NOT_READY", "IPC gap has not been recorded")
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
            self._signal_wake()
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
            self.capabilities = {}
            self.peer_unified_scheduler = None
            self._session_identity = None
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
            if self.role == "feed":
                account_ok = True
                peer_account = frame.get("account_id")
                welcome_account = (
                    peer_account
                    if isinstance(peer_account, str) and len(peer_account) <= MAX_FEED_ECHO_ACCOUNT_ID_LEN
                    else None
                )
            else:
                peer_account = frame.get("account_id")
                account_ok = (
                    isinstance(self.account_id, str)
                    and bool(self.account_id.strip())
                    and isinstance(peer_account, str)
                    and bool(peer_account.strip())
                    and peer_account == self.account_id
                )
                welcome_account = self.account_id
            if (self.session_id is not None or frame.get("protocol") != 1
                    or frame.get("role") != self.role or frame.get("bridge_id") != self.bridge_id
                    or not account_ok
                    or not isinstance(frame.get("boot_id"), str) or not frame["boot_id"]):
                raise RemoteError(503, "IPC_IDENTITY_MISMATCH", "IPC peer identity mismatch")
            raw_caps = frame.get("capabilities")
            if raw_caps is None:
                caps = {}
            elif isinstance(raw_caps, dict):
                caps = dict(raw_caps)
            else:
                raise RemoteError(503, "IPC_IDENTITY_MISMATCH", "IPC peer identity mismatch")
            if self.expected_mode == "legacy":
                if (
                    frame.get("worker_id") is not None
                    or caps.get("mode") == "unified"
                    or caps.get("worker_id") is not None
                ):
                    raise RemoteError(503, "IPC_IDENTITY_MISMATCH", "IPC peer identity mismatch")
                frozen_identity = ("legacy", None, None, None)
            else:
                unified_id = caps.get("unified_id")
                order_enabled = caps.get("order_enabled")
                if (
                    caps.get("mode") != "unified"
                    or frame.get("worker_id") != self.expected_worker_id
                    or caps.get("worker_id") != self.expected_worker_id
                    or not isinstance(unified_id, str)
                    or not (1 <= len(unified_id) <= 64)
                    or type(order_enabled) is not bool
                    or (self.role == "order" and order_enabled is not True)
                ):
                    raise RemoteError(503, "IPC_IDENTITY_MISMATCH", "IPC peer identity mismatch")
                frozen_identity = ("unified", self.expected_worker_id, unified_id, order_enabled)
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
            with self._lock:
                self.session_id = uuid.uuid4().hex
                self.capabilities = caps
                self.peer_unified_scheduler = None
                self._session_identity = frozen_identity
            welcome = dict(type="welcome", protocol=1, role=self.role,
                bridge_id=self.bridge_id, account_id=welcome_account,
                bridge_instance_id=self.instance_id, session_id=self.session_id)
            if self.expected_mode == "unified":
                welcome["target_mode"] = "unified"
                welcome["worker_id"] = self.expected_worker_id
            self._endpoint.send(welcome)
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
                hb_caps = frame.get("capabilities")
                ident = self._session_identity
                # v3-Nit-4: protect frozen handshake identity against malformed/tampered heartbeats.
                if isinstance(hb_caps, dict):
                    if ident is not None and ident[0] == "unified":
                        if (
                            hb_caps.get("mode") == "unified"
                            and hb_caps.get("worker_id") == ident[1]
                            and hb_caps.get("unified_id") == ident[2]
                            and hb_caps.get("order_enabled") is ident[3]
                        ):
                            self.capabilities = dict(hb_caps)
                    elif ident is not None and ident[0] == "legacy":
                        if hb_caps.get("mode") != "unified" and hb_caps.get("worker_id") is None:
                            self.capabilities = dict(hb_caps)
                    else:
                        self.capabilities = dict(hb_caps)
                if ident is not None and ident[0] == "unified" and "unified_scheduler" in frame:
                    parsed_sched = _sanitize_unified_scheduler(frame.get("unified_scheduler"))
                    if parsed_sched is not None:
                        self.peer_unified_scheduler = parsed_sched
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
            late_cb = None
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
                else:
                    late_cb = self.on_late_result
            if late_cb is not None:
                late_cb(frame)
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
                self._signal_wake()
            else:
                self._ack_sent[boot_id] = max(self._ack_sent.get(boot_id, 0), seq)
                self._ack_dirty = False
                self._signal_wake()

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

    def _has_pending_ack(self):
        acked = self._acked.get(self.boot_id, 0)
        return bool(acked and self.session_id
                    and (self._ack_dirty or self._ack_sent.get(self.boot_id, 0) < acked))

    def _has_immediate_work(self):
        if not self._outgoing_high.empty() or not self._outgoing_low.empty():
            return True
        if self._has_pending_ack():
            return True
        endpoint = self._endpoint
        if endpoint is not None:
            needs_pump = getattr(endpoint, "needs_pump", None)
            if callable(needs_pump) and needs_pump():
                return True
        return False

    def _wait_timeout(self, max_timeout):
        timeout = max_timeout
        if self._gap_pending:
            timeout = min(timeout, max(0.0, self._next_gap_retry - time.monotonic()))
        return timeout

    def _wait_for_activity(self):
        if self._stop.is_set() or self._has_immediate_work():
            return
        self._clear_wake()
        # Re-check after clearing wake state to prevent lost wakeups.
        if self._stop.is_set() or self._has_immediate_work():
            return
        endpoint = self._endpoint
        wake_event = self._wake_event
        pending_handles_fn = getattr(endpoint, "pending_wait_handles", None) if endpoint is not None else None
        if wake_event is not None and callable(pending_handles_fn):
            timeout = self._wait_timeout(0.05)
            if timeout <= 0:
                return
            wake_handle = wake_event.handle
            if wake_handle:
                handles = [wake_handle]
                handles.extend(pending_handles_fn())
                timeout_ms = max(1, int(math.ceil(timeout * 1000.0)))
                wait_handles(handles, timeout_ms)
                return
        timeout = self._wait_timeout(0.005)
        if timeout > 0:
            self._wake.wait(timeout)

    def _run(self):
        next_open = 0
        try:
            while not self._stop.is_set():
                try:
                    if self._gap_pending and time.monotonic() >= self._next_gap_retry:
                        self._mark_gap(self._gap_pending, _retry=True)
                    if self._endpoint is None:
                        remaining = next_open - time.monotonic()
                        if remaining > 0:
                            wait_time = min(remaining, 0.05)
                            if self._gap_pending:
                                wait_time = min(wait_time, max(0.0, self._next_gap_retry - time.monotonic()))
                            if wait_time > 0:
                                self._stop.wait(wait_time)
                            continue
                        self._endpoint = self.endpoint_factory(self.name, server=True)
                        self._attach_write_gate(self._endpoint)
                    for frame in self._endpoint.poll():
                        self._frame(frame)
                    if self._stop.is_set():
                        break
                    # ACKs are cumulative; send only on advance, reconnect, or prior queue-full retry.
                    if self._has_pending_ack():
                        self._queue_ack(self.boot_id, self._acked.get(self.boot_id, 0))
                    for _ in range(32):
                        if self._stop.is_set():
                            break
                        lane, item = self._next_outgoing()
                        if item is None:
                            break
                        session, frame = item
                        if not session or session != self.session_id:
                            continue
                        if frame.get("type") == "request":
                            with self._lock:
                                if self._stop.is_set():
                                    break
                                p = self._pending.get(frame["request_id"])
                                if p is None or p["done"].is_set() or time.monotonic() >= p["deadline"]:
                                    continue
                        if self._stop.is_set():
                            break
                        self._endpoint.send(frame)
                        if lane == "high":
                            self._high_send_streak += 1
                        else:
                            self._high_send_streak = 0
                    if self._stop.is_set():
                        break
                    flush_writes = getattr(self._endpoint, "flush_writes", None)
                    if callable(flush_writes):
                        flush_writes()
                    self._wait_for_activity()
                except Exception as exc:
                    self._disconnect(exc)
                    next_open = time.monotonic() + .1
        finally:
            try:
                if self._endpoint is not None:
                    self._endpoint.close()
                    self._endpoint = None
            finally:
                wake_event = self._wake_event
                self._wake_event = None
                if wake_event is not None:
                    wake_event.close()
                self.session_id = None
                self.peer_ready = False
