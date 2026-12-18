# -*- coding: utf-8 -*-
"""Dual-pipe unified QMT runtime with bounded fair scheduling (Python 3.6 / GBK compatible)."""
import collections
import math
import os
import re
import threading
import time
import uuid

from service.ipc_bridge.ipc_protocol.winpipe import LocalNamedMutex, PipeEndpoint, normalize_pipe_key
from .executor import (
    DEFAULT_QMT_AUTHORITY_LEASE_CAP_SECONDS,
    DEFAULT_QMT_CHALLENGE_INTERVAL_SECONDS,
    DEFAULT_QMT_CHALLENGE_TIMEOUT_SECONDS,
    DEFAULT_QMT_MAX_PENDING_CHALLENGES,
    DeferredResult,
    MAX_QMT_AUTHORITY_LEASE_CAP_SECONDS,
    _positive_bounded_seconds,
    console_log,
)
from .unified_scheduler import BoundedFairScheduler


DEFAULT_UNIFIED_WORKER_ID = 'u1'
DEFAULT_UNIFIED_CONFLICT_GRACE_SECONDS = 1.0
DEFAULT_UNIFIED_UNROUTED_RETRY_INTERVAL = 0.25
_BRIDGE_ID_PATTERN = re.compile(r'^[A-Za-z0-9_-]{1,64}$')
_WORKER_ID_PATTERN = re.compile(r'^[A-Za-z0-9_-]{1,32}$')
_ORDER_WRITE_METHODS = ('order.submit', 'order.prepare_step', 'order.cancel_action')


class ChannelState(object):
    """Independent per-pipe protocol, lease, dedup, and callback state."""

    def __init__(self, role, bridge_id, worker_id, unified_id, boot_id,
                 account_id, pipe_name, execute, order_enabled,
                 event_limit=4096, request_limit=100000,
                 seen_grace_seconds=60.0,
                 authority_lease_cap_seconds=DEFAULT_QMT_AUTHORITY_LEASE_CAP_SECONDS,
                 challenge_timeout_seconds=DEFAULT_QMT_CHALLENGE_TIMEOUT_SECONDS,
                 challenge_interval_seconds=DEFAULT_QMT_CHALLENGE_INTERVAL_SECONDS,
                 max_pending_challenges=DEFAULT_QMT_MAX_PENDING_CHALLENGES):
        self.role = role
        self.bridge_id = bridge_id
        self.worker_id = worker_id
        self.unified_id = unified_id
        self.boot_id = boot_id
        self.account_id = None if role == 'feed' else account_id
        self.pipe_name = pipe_name
        self.execute = execute
        self.order_enabled = bool(order_enabled)
        self.event_limit = event_limit
        self.request_limit = request_limit
        self.seen_grace_seconds = float(seen_grace_seconds)
        self.authority_lease_cap_seconds = authority_lease_cap_seconds
        self.challenge_timeout_seconds = challenge_timeout_seconds
        self.challenge_interval_seconds = challenge_interval_seconds
        self.max_pending_challenges = max_pending_challenges

        self.endpoint = None
        self.session_id = None
        self.hello_sent = False
        self.closed = False
        self.gap = False
        self.seq = 0
        self.events = collections.deque()
        self.sent_seq = 0
        self.seen = set()
        self._seen_expiries = collections.OrderedDict()
        self.pending_ids = set()
        self.request_context = {}

        self.authority = None
        self.authority_until = 0.0
        self._authority_challenge_seq = 0
        self.challenge_id = None
        self.challenge_started = 0.0
        self.challenge_until = 0.0
        self._challenge_seq = 0
        self._pending_challenges = collections.OrderedDict()
        self.next_challenge = 0.0
        self.next_heartbeat = 0.0

        self.window_max_qmt_ms = 0.0
        self.next_connect_at = 0.0
        self.busy_since = None
        self.connected_since = None
        self.conflict_halted = False
        self.peer_conflict = None

        self.guard = threading.Lock()
        # Full identity dictionary reused across both hello and heartbeat frames (v3-Nit-4).
        self.capabilities = {
            'protocol': 1,
            'callbacks': role == 'order',
            'mode': 'unified',
            'worker_id': worker_id,
            'unified_id': unified_id,
            'order_enabled': bool(order_enabled),
        }

    def send(self, value):
        value.setdefault('boot_id', self.boot_id)
        value.setdefault('session_id', self.session_id)
        self.endpoint.send(value)

    def flush_writes(self, max_steps=16):
        if self.closed or self.endpoint is None or not self.endpoint.connected:
            return
        flush = getattr(self.endpoint, 'flush_writes', None)
        if callable(flush):
            flush(max_steps=max_steps)

    def disconnect(self):
        if self.endpoint is not None:
            self.endpoint.close()
        self.endpoint = None
        self.session_id = None
        self.hello_sent = False
        self.authority = None
        self.authority_until = 0.0
        self._authority_challenge_seq = 0
        self.challenge_id = None
        self.challenge_started = 0.0
        self.challenge_until = 0.0
        self._pending_challenges.clear()
        self.pending_ids.clear()
        self.sent_seq = 0
        self.next_heartbeat = 0.0
        self.next_challenge = 0.0
        self.window_max_qmt_ms = 0.0
        self.next_connect_at = 0.0
        self.busy_since = None
        self.connected_since = None

    def observe(self, event, payload):
        with self.guard:
            self.seq += 1
            if len(self.events) >= self.event_limit:
                self.gap = True
                return
            self.events.append({
                'type': 'event',
                'seq': self.seq,
                'event': event,
                'payload': payload,
            })

    def prune_seen(self, wall_now):
        while self._seen_expiries:
            oldest_id = next(iter(self._seen_expiries))
            if self._seen_expiries[oldest_id] > wall_now:
                break
            del self._seen_expiries[oldest_id]
            self.seen.discard(oldest_id)
        if len(self.seen) >= self.request_limit:
            expired = [ident for ident, prune_at in self._seen_expiries.items() if prune_at <= wall_now]
            for ident in expired:
                del self._seen_expiries[ident]
                self.seen.discard(ident)

    def sync_latest_challenge(self):
        if self._pending_challenges:
            latest_id = next(reversed(self._pending_challenges))
            started, expires, _ = self._pending_challenges[latest_id]
            self.challenge_id = latest_id
            self.challenge_started = started
            self.challenge_until = expires
        else:
            self.challenge_id = None
            self.challenge_started = 0.0
            self.challenge_until = 0.0

    def prune_challenges(self, now):
        while self._pending_challenges:
            oldest_id = next(iter(self._pending_challenges))
            if self._pending_challenges[oldest_id][1] > now:
                break
            del self._pending_challenges[oldest_id]
        if len(self._pending_challenges) >= self.max_pending_challenges:
            expired = [cid for cid, entry in self._pending_challenges.items() if entry[1] <= now]
            for cid in expired:
                del self._pending_challenges[cid]
        if self.challenge_id is not None and self.challenge_id not in self._pending_challenges:
            self.sync_latest_challenge()

    def issue_challenge(self, now):
        self.prune_challenges(now)
        while len(self._pending_challenges) >= self.max_pending_challenges:
            self._pending_challenges.popitem(last=False)
        self._challenge_seq += 1
        challenge_id = str(uuid.uuid4())
        expires = now + self.challenge_timeout_seconds
        self._pending_challenges[challenge_id] = (now, expires, self._challenge_seq)
        self.challenge_id = challenge_id
        self.challenge_started = now
        self.challenge_until = expires
        self.next_challenge = now + self.challenge_interval_seconds
        self.send({'type': 'authority_challenge', 'challenge_id': challenge_id})


class UnifiedQmtRuntime(object):
    """Single-timer dual-pipe QMT runtime with P0-P4 bounded fair scheduling."""

    def __init__(self, bridge_id, worker_id, account_id, order_pipe_name, feed_pipe_name,
                 order_execute, feed_execute, order_enabled=True,
                 endpoint_factory=PipeEndpoint, clock=time.monotonic, wall_clock=time.time,
                 event_limit=4096, request_limit=100000, budget_ms=50,
                 feed_tick_budget_ms=35, order_max_queued=1024, feed_max_queued=1024,
                 allow_unified_download=False, seen_grace_seconds=60.0,
                 authority_lease_cap_seconds=DEFAULT_QMT_AUTHORITY_LEASE_CAP_SECONDS,
                 challenge_timeout_seconds=DEFAULT_QMT_CHALLENGE_TIMEOUT_SECONDS,
                 challenge_interval_seconds=DEFAULT_QMT_CHALLENGE_INTERVAL_SECONDS,
                 max_pending_challenges=DEFAULT_QMT_MAX_PENDING_CHALLENGES,
                 conflict_grace_seconds=DEFAULT_UNIFIED_CONFLICT_GRACE_SECONDS,
                 unrouted_retry_interval=DEFAULT_UNIFIED_UNROUTED_RETRY_INTERVAL):
        if not isinstance(bridge_id, str) or not _BRIDGE_ID_PATTERN.match(bridge_id):
            raise ValueError('invalid bridge_id')
        if not isinstance(worker_id, str) or not _WORKER_ID_PATTERN.match(worker_id):
            raise ValueError('invalid worker_id')
        if type(order_enabled) is not bool:
            raise ValueError('order_enabled must be a boolean')
        if type(allow_unified_download) is not bool:
            raise ValueError('allow_unified_download must be a boolean')
        if order_enabled:
            if not isinstance(account_id, str) or not account_id.strip():
                raise ValueError('account_id must be nonempty string when order_enabled is True')
            if not callable(order_execute):
                raise ValueError('order_execute must be callable when order_enabled is True')
            order_key = normalize_pipe_key(order_pipe_name)
        else:
            order_key = None
        if not callable(feed_execute):
            raise ValueError('feed_execute must be callable')
        feed_key = normalize_pipe_key(feed_pipe_name)
        if order_enabled and order_key == feed_key:
            raise ValueError('order_pipe_name and feed_pipe_name must differ')

        lease_cap = _positive_bounded_seconds(
            authority_lease_cap_seconds,
            'authority_lease_cap_seconds',
            MAX_QMT_AUTHORITY_LEASE_CAP_SECONDS,
        )
        challenge_timeout = _positive_bounded_seconds(
            challenge_timeout_seconds,
            'challenge_timeout_seconds',
            MAX_QMT_AUTHORITY_LEASE_CAP_SECONDS,
        )
        challenge_interval = _positive_bounded_seconds(
            challenge_interval_seconds,
            'challenge_interval_seconds',
            MAX_QMT_AUTHORITY_LEASE_CAP_SECONDS,
        )
        if type(max_pending_challenges) is not int or max_pending_challenges < 1:
            raise ValueError('max_pending_challenges must be a positive integer')
        if isinstance(budget_ms, bool) or not isinstance(budget_ms, (int, float)) or not math.isfinite(budget_ms) or budget_ms <= 0:
            raise ValueError('budget_ms must be a positive finite number')
        if isinstance(feed_tick_budget_ms, bool) or not isinstance(feed_tick_budget_ms, (int, float)) or not math.isfinite(feed_tick_budget_ms) or feed_tick_budget_ms <= 0:
            raise ValueError('feed_tick_budget_ms must be a positive finite number')
        if type(order_max_queued) is not int or order_max_queued < 1:
            raise ValueError('order_max_queued must be a positive integer')
        if type(feed_max_queued) is not int or feed_max_queued < 1:
            raise ValueError('feed_max_queued must be a positive integer')
        conflict_grace = _positive_bounded_seconds(
            conflict_grace_seconds, 'conflict_grace_seconds', MAX_QMT_AUTHORITY_LEASE_CAP_SECONDS
        )
        retry_interval = _positive_bounded_seconds(
            unrouted_retry_interval, 'unrouted_retry_interval', MAX_QMT_AUTHORITY_LEASE_CAP_SECONDS
        )

        self.bridge_id = bridge_id
        self.worker_id = worker_id
        self.order_enabled = order_enabled
        self.account_id = account_id if order_enabled else None
        self.endpoint_factory = endpoint_factory
        self.clock = clock
        self.wall_clock = wall_clock
        self.budget = float(budget_ms) / 1000.0
        self.allow_unified_download = allow_unified_download
        self.conflict_grace_seconds = conflict_grace
        self.unrouted_retry_interval = retry_interval
        self.boot_id = str(uuid.uuid4())
        self.unified_id = str(uuid.uuid4())
        self._closed = False
        self.tick_guard = threading.Lock()
        self._last_order_exec_ms = 0.0
        self._last_feed_exec_ms = 0.0

        self.scheduler = BoundedFairScheduler(
            schedule_budget_ms=budget_ms,
            feed_tick_budget_ms=feed_tick_budget_ms,
            order_max_queued=order_max_queued,
            feed_max_queued=feed_max_queued,
            allow_unified_download=allow_unified_download,
        )

        if order_enabled:
            self.order_ch = ChannelState(
                role='order',
                bridge_id=bridge_id,
                worker_id=worker_id,
                unified_id=self.unified_id,
                boot_id=self.boot_id,
                account_id=account_id,
                pipe_name=order_pipe_name,
                execute=order_execute,
                order_enabled=True,
                event_limit=event_limit,
                request_limit=request_limit,
                seen_grace_seconds=seen_grace_seconds,
                authority_lease_cap_seconds=lease_cap,
                challenge_timeout_seconds=challenge_timeout,
                challenge_interval_seconds=challenge_interval,
                max_pending_challenges=max_pending_challenges,
            )
        else:
            self.order_ch = None

        self.feed_ch = ChannelState(
            role='feed',
            bridge_id=bridge_id,
            worker_id=worker_id,
            unified_id=self.unified_id,
            boot_id=self.boot_id,
            account_id=None,
            pipe_name=feed_pipe_name,
            execute=feed_execute,
            order_enabled=order_enabled,
            event_limit=event_limit,
            request_limit=request_limit,
            seen_grace_seconds=seen_grace_seconds,
            authority_lease_cap_seconds=lease_cap,
            challenge_timeout_seconds=challenge_timeout,
            challenge_interval_seconds=challenge_interval,
            max_pending_challenges=max_pending_challenges,
        )

        # v3-Nit-2 / R2-Nit-2: acquire LocalNamedMutex after all parameter validations succeed,
        # ordered by normalize_pipe_key, releasing already-acquired locks on any failure.
        self._mutexes = []
        if os.name == 'nt' and endpoint_factory is PipeEndpoint:
            pipe_names = (
                [feed_pipe_name]
                if not order_enabled
                else sorted([feed_pipe_name, order_pipe_name], key=normalize_pipe_key)
            )
            try:
                for name in pipe_names:
                    self._mutexes.append(LocalNamedMutex(name))
            except Exception:
                self._release_mutexes()
                raise

    # --- Delegation API compatible with entrypoint.py callbacks (P0-1) ---

    def observe(self, event, payload):
        if self.order_ch is not None:
            self.order_ch.observe(event, payload)

    @property
    def gap(self):
        if self.order_ch is None:
            return False
        with self.order_ch.guard:
            return self.order_ch.gap

    @gap.setter
    def gap(self, value):
        if self.order_ch is not None:
            with self.order_ch.guard:
                self.order_ch.gap = bool(value)

    @property
    def closed(self):
        return self._closed

    @closed.setter
    def closed(self, value):
        flag = bool(value)
        self._closed = flag
        if self.order_ch is not None:
            self.order_ch.closed = flag
        self.feed_ch.closed = flag

    @property
    def request_context(self):
        return self.order_ch.request_context if self.order_ch is not None else {}

    def _release_mutexes(self):
        mutexes = self._mutexes
        self._mutexes = []
        for mutex in mutexes:
            try:
                mutex.close()
            except Exception:
                pass

    def _disconnect_channel(self, ch):
        if ch is None:
            return
        ch.disconnect()
        self.scheduler.clear_channel(ch.role)

    def _shutdown_closed(self):
        """R2-Nit-2: terminal cleanup disconnecting channels and releasing LocalNamedMutex."""
        try:
            if self.order_ch is not None:
                self._disconnect_channel(self.order_ch)
            self._disconnect_channel(self.feed_ch)
        finally:
            self._release_mutexes()

    def close(self):
        self.closed = True
        if self.tick_guard.acquire(False):
            try:
                self._shutdown_closed()
            finally:
                self.tick_guard.release()

    def tick(self):
        if self.closed or not self.tick_guard.acquire(False):
            return
        try:
            if not self.closed:
                self._tick()
        finally:
            try:
                if self.closed:
                    self._shutdown_closed()
            finally:
                self.tick_guard.release()
            if self.closed and self.tick_guard.acquire(False):
                try:
                    self._shutdown_closed()
                finally:
                    self.tick_guard.release()

    def _log_result(self, result, method, started):
        failed = result.get('status', 500) >= 400
        console_log(
            'ERROR' if failed else 'INFO',
            'IPC request failed' if failed else 'IPC request finished',
            request_id=result['request_id'],
            method=method,
            code=result.get('code'),
            elapsed_ms=(self.clock() - started) * 1000.0,
        )

    def _send_and_flush_safe(self, ch, frame, max_steps=4):
        if ch is None or self.closed or ch.endpoint is None or not ch.endpoint.connected:
            return
        try:
            ch.send(frame)
            if max_steps > 0:
                ch.flush_writes(max_steps=max_steps)
        except Exception as exc:
            print('IPC unified {0} send disconnected: {1}: {2}'.format(ch.role, type(exc).__name__, exc))
            self._disconnect_channel(ch)

    def _flush_channel_safe(self, ch, max_steps=16):
        if ch is None or self.closed or ch.endpoint is None or not ch.endpoint.connected:
            return
        try:
            ch.flush_writes(max_steps=max_steps)
        except Exception as exc:
            print('IPC unified {0} flush disconnected: {1}: {2}'.format(ch.role, type(exc).__name__, exc))
            self._disconnect_channel(ch)

    def _poll_channel_safe(self, ch, now):
        if ch is None or self.closed or ch.conflict_halted:
            return
        try:
            if ch.endpoint is None:
                if now < ch.next_connect_at:
                    return
                ch.endpoint = self.endpoint_factory(ch.pipe_name, server=False)
            elif not ch.endpoint.connected and now < ch.next_connect_at:
                return
            frames = ch.endpoint.poll()
        except Exception as exc:
            print('IPC unified {0} disconnected: {1}: {2}'.format(ch.role, type(exc).__name__, exc))
            self._disconnect_channel(ch)
            return

        if self.closed:
            return
        if not ch.endpoint.connected:
            err = getattr(ch.endpoint, 'last_connect_error', 0)
            # v3-Nit-3: busy_since tracks strictly continuous ERROR_PIPE_BUSY(231);
            # any non-231 error resets busy_since; 250ms backoff applies only to ERROR_FILE_NOT_FOUND(2).
            if err == 231:
                if ch.busy_since is None:
                    ch.busy_since = now
                ch.next_connect_at = 0.0
            else:
                ch.busy_since = None
                if err == 2:
                    ch.next_connect_at = now + self.unrouted_retry_interval
                else:
                    ch.next_connect_at = 0.0
            return

        ch.busy_since = None
        ch.next_connect_at = 0.0

        try:
            if not ch.hello_sent:
                hello = {
                    'type': 'hello',
                    'protocol': 1,
                    'role': ch.role,
                    'bridge_id': ch.bridge_id,
                    'worker_id': ch.worker_id,
                    'capabilities': dict(ch.capabilities),
                }
                if ch.role != 'feed':
                    hello['account_id'] = ch.account_id
                ch.send(hello)
                ch.hello_sent = True
            if len(frames) > 4096:
                raise RuntimeError('INBOX_OVERFLOW')
            for frame in frames:
                if self.closed:
                    return
                self._handle_inbound_frame(ch, frame, now)
        except Exception as exc:
            print('IPC unified {0} protocol error: {1}: {2}'.format(ch.role, type(exc).__name__, exc))
            self._disconnect_channel(ch)

    def _handle_inbound_frame(self, ch, frame, now):
        kind = frame.get('type')
        if kind == 'welcome':
            account_ok = True
            if ch.role != 'feed':
                peer_account = frame.get('account_id')
                account_ok = (
                    isinstance(ch.account_id, str) and bool(ch.account_id.strip()) and
                    isinstance(peer_account, str) and bool(peer_account.strip()) and
                    peer_account == ch.account_id
                )
            worker_ok = (
                isinstance(frame.get('worker_id'), str) and
                frame.get('worker_id') == ch.worker_id
            )
            if (frame.get('protocol') != 1 or
                    frame.get('role') != ch.role or
                    frame.get('bridge_id') != ch.bridge_id or
                    not worker_ok or
                    not account_ok or
                    not isinstance(frame.get('session_id'), str) or
                    not frame.get('session_id')):
                raise RuntimeError('INVALID_WELCOME')
            if ch.session_id is not None:
                raise RuntimeError('DUPLICATE_WELCOME')
            ch.session_id = frame['session_id']
            ch.connected_since = now
            return

        if not ch.session_id or frame.get('session_id') != ch.session_id:
            return

        if kind == 'authority_grant' and ch.role == 'order':
            ch.prune_challenges(now)
            challenge_id = frame.get('challenge_id')
            grant = frame.get('authority')
            remaining = frame.get('remaining_seconds')
            if (not isinstance(challenge_id, str) or not challenge_id or
                    challenge_id not in ch._pending_challenges):
                return
            started, expires, seq = ch._pending_challenges.pop(challenge_id)
            if challenge_id == ch.challenge_id:
                ch.sync_latest_challenge()
            if (now >= expires or
                    not isinstance(grant, list) or len(grant) != 2 or
                    not isinstance(grant[0], str) or not grant[0] or
                    type(grant[1]) is not int or grant[1] < 1 or
                    isinstance(remaining, bool) or not isinstance(remaining, (int, float)) or
                    not math.isfinite(remaining) or remaining <= 0):
                return
            effective_remaining = min(float(remaining), ch.authority_lease_cap_seconds)
            deadline = started + effective_remaining
            if now >= deadline:
                return
            if ch.authority == grant:
                if deadline > ch.authority_until:
                    ch.authority_until = deadline
                if seq > ch._authority_challenge_seq:
                    ch._authority_challenge_seq = seq
            elif seq >= ch._authority_challenge_seq:
                ch.authority = grant
                ch.authority_until = deadline
                ch._authority_challenge_seq = seq
        elif kind == 'ack' and ch.role == 'order' and frame.get('boot_id') == ch.boot_id:
            seq = frame.get('seq')
            if isinstance(seq, int) and not isinstance(seq, bool) and seq <= ch.sent_seq:
                with ch.guard:
                    while ch.events and ch.events[0]['seq'] <= seq:
                        ch.events.popleft()
        elif kind == 'request':
            self._admit_request(ch, frame, now)

    def _admit_request(self, ch, frame, now):
        request_id = frame.get('request_id')
        if not isinstance(request_id, str) or not request_id:
            return
        method = frame.get('method')
        params = frame.get('params', {})
        if request_id in ch.pending_ids:
            self._send_immediate_error(ch, request_id, method, 503, 'DUPLICATE_REQUEST', 'DUPLICATE_REQUEST', now)
            return
        expires_at = frame.get('expires_at')
        if (isinstance(expires_at, bool) or not isinstance(expires_at, (int, float)) or
                not math.isfinite(expires_at)):
            self._send_immediate_error(ch, request_id, method, 503, 'REQUEST_EXPIRED', 'REQUEST_EXPIRED', now)
            return
        if not isinstance(method, str) or not isinstance(params, dict):
            self._send_immediate_error(ch, request_id, method, 503, 'INVALID_REQUEST', 'INVALID_REQUEST', now)
            return
        if ch.role == 'feed' and method == 'download_history_data' and not self.allow_unified_download:
            self._send_immediate_error(
                ch, request_id, method, 503,
                'DOWNLOAD_DISABLED_IN_UNIFIED',
                'download_history_data is disabled in IPC_UNIFIED',
                now,
            )
            return
        if self.scheduler.channel_full(ch.role):
            code = 'REQUEST_CAPACITY_EXHAUSTED' if ch.role == 'order' else 'QUEUE_FULL'
            self._send_immediate_error(ch, request_id, method, 503, code, code, now)
            return
        ch.pending_ids.add(request_id)
        self.scheduler.enqueue(
            ch.role, ch.session_id, request_id, method, params, frame, float(expires_at), now
        )

    def _send_immediate_error(self, ch, request_id, method, status, code, message, started):
        result = {
            'type': 'result',
            'request_id': request_id,
            'status': status,
            'code': code,
            'message': message,
        }
        self._log_result(result, method, started)
        ch.send(result)

    def _check_peer_conflict(self, now):
        if self.order_ch is not None and self.order_ch.busy_since is not None:
            if (now - self.order_ch.busy_since) >= self.conflict_grace_seconds:
                console_log('ERROR', 'UNIFIED_PEER_CONFLICT', code='UNIFIED_PEER_CONFLICT',
                            stage='order_pipe_busy')
                self.closed = True
                return
        if (not self.feed_ch.conflict_halted and self.feed_ch.busy_since is not None and
                (now - self.feed_ch.busy_since) >= self.conflict_grace_seconds):
            order_stable = (
                self.order_ch is not None and
                self.order_ch.session_id is not None and
                self.order_ch.connected_since is not None and
                (now - self.order_ch.connected_since) >= self.conflict_grace_seconds
            )
            if order_stable:
                console_log('ERROR', 'UNIFIED_PEER_CONFLICT', code='UNIFIED_PEER_CONFLICT',
                            stage='feed_pipe_busy')
                self.feed_ch.conflict_halted = True
                self.feed_ch.peer_conflict = 'feed_pipe_busy'
                self.order_ch.capabilities['peer_conflict'] = 'feed_pipe_busy'
                self._disconnect_channel(self.feed_ch)
            else:
                console_log('ERROR', 'UNIFIED_PEER_CONFLICT', code='UNIFIED_PEER_CONFLICT',
                            stage='feed_pipe_busy_halt')
                self.closed = True

    def _evict_expired(self, wall_now):
        # R2-Nit-1 & v3-Nit-4: pure wall-clock eviction; always discard pending_ids,
        # only send 503 REQUEST_EXPIRED when session_id still matches active channel session.
        evicted = self.scheduler.evict_expired_heads(wall_now)
        for work in evicted:
            ch = self.order_ch if work.channel == 'order' else self.feed_ch
            if ch is None:
                continue
            ch.pending_ids.discard(work.request_id)
            if ch.session_id is not None and ch.session_id == work.session_id:
                result = {
                    'type': 'result',
                    'request_id': work.request_id,
                    'status': 503,
                    'code': 'REQUEST_EXPIRED',
                    'message': 'REQUEST_EXPIRED',
                }
                self._log_result(result, work.method, work.enqueued_at)
                self._send_and_flush_safe(ch, result, max_steps=2)

    def _execute_work_unit(self, ch, work):
        result = {'type': 'result', 'request_id': work.request_id}
        try:
            if work.deferred is not None:
                if self.wall_clock() >= work.expires_at:
                    raise RuntimeError('REQUEST_EXPIRED')
                if self.closed:
                    raise RuntimeError('STRATEGY_STOPPED')
                ch.request_context = {'request_id': work.request_id, 'method': work.method}
                done, payload = work.deferred.step()
                if not done:
                    return False, None
                result.update(status=200, payload=payload)
            else:
                console_log('INFO', 'IPC request started',
                            request_id=work.request_id, method=work.method, elapsed_ms=0)
                # P0-2: strict Phase 3 gating order:
                # 1. wall-clock expires_at (never writes seen on expiry)
                wall_now = self.wall_clock()
                if wall_now >= work.expires_at:
                    raise RuntimeError('REQUEST_EXPIRED')
                # 2. order write dedup seen table
                if ch.role == 'order' and work.method in _ORDER_WRITE_METHODS:
                    ch.prune_seen(wall_now)
                    if work.request_id in ch.seen:
                        raise RuntimeError('DUPLICATE_REQUEST')
                    if len(ch.seen) >= ch.request_limit:
                        raise RuntimeError('REQUEST_CAPACITY_EXHAUSTED')
                    ch.seen.add(work.request_id)
                    ch._seen_expiries[work.request_id] = work.expires_at + ch.seen_grace_seconds
                # 3. live gap / authority / authority_until gate
                if ch.role == 'order' and work.method in _ORDER_WRITE_METHODS:
                    with ch.guard:
                        gap_now = ch.gap
                    if (gap_now or ch.authority is None or
                            self.clock() >= ch.authority_until or
                            work.frame.get('authority') != ch.authority):
                        raise RuntimeError('AUTHORITY_UNAVAILABLE')
                if self.closed:
                    raise RuntimeError('STRATEGY_STOPPED')
                ch.request_context = {'request_id': work.request_id, 'method': work.method}
                payload = ch.execute(work.method, work.params)
                if isinstance(payload, DeferredResult):
                    if self.wall_clock() >= work.expires_at:
                        raise RuntimeError('REQUEST_EXPIRED')
                    done, step_payload = payload.step()
                    if not done:
                        work.deferred = payload
                        return False, None
                    payload = step_payload
                result.update(status=200, payload=payload)
        except Exception as exc:
            # P2-2: deterministic REQUEST_EXPIRED code extraction for RuntimeError / FeedError / OrderError.
            code = getattr(exc, 'code', str(exc) if isinstance(exc, RuntimeError) else 'QMT_ERROR')
            result.update(
                status=getattr(exc, 'status', 503),
                code=code,
                message=str(exc),
            )
        self._log_result(result, work.method, work.enqueued_at)
        return True, result

    def _pump_order_challenge_and_events(self, now, min_events=32, flush_steps=8):
        ch = self.order_ch
        if ch is None or self.closed or not ch.session_id:
            return
        try:
            if now >= ch.next_challenge:
                ch.issue_challenge(now)
            with ch.guard:
                pending = []
                for event in ch.events:
                    if event['seq'] > ch.sent_seq:
                        pending.append(dict(event))
                        if len(pending) >= min_events:
                            break
            for event in pending:
                ch.send(event)
                ch.sent_seq = event['seq']
            if flush_steps > 0:
                ch.flush_writes(max_steps=flush_steps)
        except Exception as exc:
            print('IPC unified order pump disconnected: {0}: {1}'.format(type(exc).__name__, exc))
            self._disconnect_channel(ch)

    def _pump_heartbeats(self, now):
        sched_snap = None
        for ch in (self.order_ch, self.feed_ch):
            if ch is None or self.closed or not ch.session_id:
                continue
            if now < ch.next_heartbeat:
                continue
            if sched_snap is None:
                sched_snap = self.scheduler.snapshot(now)
            try:
                if ch.role == 'order':
                    with ch.guard:
                        ch_gap = ch.gap
                        ch_seq = ch.seq
                    authority_ready = (
                        ch.authority is not None and
                        now < ch.authority_until and
                        not ch_gap
                    )
                else:
                    ch_gap = False
                    ch_seq = 0
                    authority_ready = False
                ch.send({
                    'type': 'heartbeat',
                    'ready': True,
                    'authority_ready': authority_ready,
                    'qmt_ms': ch.window_max_qmt_ms,
                    'gap': ch_gap,
                    'seen_count': len(ch.seen),
                    'capabilities': dict(ch.capabilities),
                    'unified_scheduler': sched_snap,
                })
                # R2-Nit-3: reset per-channel 250ms peak tick window after sending heartbeat.
                ch.window_max_qmt_ms = 0.0
                if ch.role == 'order' and ch_gap:
                    ch.send({'type': 'event_gap', 'seq': ch_seq})
                ch.next_heartbeat = now + 0.25
            except Exception as exc:
                print('IPC unified {0} heartbeat disconnected: {1}: {2}'.format(
                    ch.role, type(exc).__name__, exc))
                self._disconnect_channel(ch)

    def _tick(self):
        started = self.clock()

        # Phase 1: independent nonblocking poll + P0 inbound consumption.
        if self.order_ch is not None:
            self._poll_channel_safe(self.order_ch, started)
        self._poll_channel_safe(self.feed_ch, started)
        if self.closed:
            return

        # Terminal conflict check strictly for continuous ERROR_PIPE_BUSY(231) > 1.0s.
        self._check_peer_conflict(started)
        if self.closed:
            return

        # Phase 2: P0 authority challenge + callback event flush.
        if self.order_ch is not None:
            self._pump_order_challenge_and_events(started, min_events=32, flush_steps=8)

        # Phase 3: priority + bounded fair work loop.
        units_run = 0
        order_exec_ms = 0.0
        feed_exec_ms = 0.0
        while not self.closed:
            mono_now = self.clock()
            elapsed = mono_now - started
            if units_run > 0 and elapsed >= self.budget:
                break

            if units_run > 0 and self.order_ch is not None:
                self._poll_channel_safe(self.order_ch, mono_now)
                if self.closed:
                    return

            self._evict_expired(self.wall_clock())

            work = self.scheduler.pick_next(mono_now, elapsed, is_first_unit=(units_run == 0))
            if work is None:
                break

            ch = self.order_ch if work.channel == 'order' else self.feed_ch
            if ch is None or ch.session_id != work.session_id:
                if ch is not None:
                    ch.pending_ids.discard(work.request_id)
                continue

            t0 = self.clock()
            finished, result_frame = self._execute_work_unit(ch, work)
            dt_ms = (self.clock() - t0) * 1000.0
            if work.channel == 'order':
                order_exec_ms += dt_ms
            else:
                feed_exec_ms += dt_ms
            units_run += 1
            self.scheduler.on_unit_executed(work, finished=finished, now=self.clock())

            if finished:
                ch.pending_ids.discard(work.request_id)
                if result_frame is not None:
                    self._send_and_flush_safe(ch, result_frame, max_steps=4)

        if self.closed:
            return

        # Phase 4: tail P0 absorb + guaranteed 8 events + 250ms peak heartbeat + 4/2 step flush.
        if self.order_ch is not None:
            self._poll_channel_safe(self.order_ch, self.clock())
            if self.closed:
                return

        within_budget = (self.clock() - started) < self.budget
        if self.order_ch is not None:
            self._pump_order_challenge_and_events(
                self.clock(),
                min_events=32 if within_budget else 8,
                flush_steps=0,
            )

        tick_elapsed_ms = (self.clock() - started) * 1000.0
        self._last_order_exec_ms = order_exec_ms
        self._last_feed_exec_ms = feed_exec_ms
        for ch in (self.order_ch, self.feed_ch):
            if ch is not None and tick_elapsed_ms > ch.window_max_qmt_ms:
                ch.window_max_qmt_ms = tick_elapsed_ms
        self._pump_heartbeats(self.clock())

        if self.order_ch is not None:
            self._flush_channel_safe(self.order_ch, max_steps=16 if within_budget else 4)
        self._flush_channel_safe(self.feed_ch, max_steps=16 if within_budget else 2)
