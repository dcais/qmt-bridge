# -*- coding: utf-8 -*-
"""QMT-only in-memory IPC executor; no persistence or worker threads."""
import collections
import json
import os
import time
import math
import uuid
import threading

from service.ipc_bridge.ipc_protocol.winpipe import LocalNamedMutex, PipeEndpoint


DEFAULT_QMT_AUTHORITY_LEASE_CAP_SECONDS = 30.0
MAX_QMT_AUTHORITY_LEASE_CAP_SECONDS = 300.0
DEFAULT_QMT_CHALLENGE_TIMEOUT_SECONDS = 5.0
DEFAULT_QMT_CHALLENGE_INTERVAL_SECONDS = 0.25
DEFAULT_QMT_MAX_PENDING_CHALLENGES = 32


def _positive_bounded_seconds(value, name, maximum):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(name + ' must be a positive finite number')
    result = float(value)
    if not math.isfinite(result) or result <= 0 or result > maximum:
        raise ValueError(name + ' is outside its valid range')
    return result


def console_log(level, message, **fields):
    """Bounded metadata only; never serialize request/response or native objects."""
    allowed = ('request_id', 'method', 'elapsed_ms', 'code', 'qmt_method', 'qmt_call_id',
               'return_type', 'return_count', 'error_code', 'error_type', 'stage',
               'attempt_id', 'order_id', 'client_order_id')
    try:
        record = {'level': str(level)[:16], 'message': str(message)[:128]}
        for key in allowed:
            value = fields.get(key)
            if type(value) is str:
                record[key] = value[:256]
            elif type(value) in (int, bool):
                record[key] = value
            elif type(value) is float and math.isfinite(value):
                record[key] = round(value, 3)
        print(json.dumps(record, ensure_ascii=True, allow_nan=False))
    except Exception:
        pass


class DeferredResult(object):
    def __init__(self, step):
        self.step = step


class QmtRuntime(object):
    def __init__(self, role, bridge_id, account_id, pipe_name, execute,
                 endpoint_factory=PipeEndpoint, clock=time.monotonic,
                 event_limit=4096, request_limit=100000, budget_ms=50,
                 seen_grace_seconds=60.0,
                 authority_lease_cap_seconds=DEFAULT_QMT_AUTHORITY_LEASE_CAP_SECONDS,
                 challenge_timeout_seconds=DEFAULT_QMT_CHALLENGE_TIMEOUT_SECONDS,
                 challenge_interval_seconds=DEFAULT_QMT_CHALLENGE_INTERVAL_SECONDS,
                 max_pending_challenges=DEFAULT_QMT_MAX_PENDING_CHALLENGES):
        if role not in ('feed', 'order'):
            raise ValueError('invalid role')
        if role == 'order' and (not isinstance(account_id, str) or not account_id.strip()):
            raise ValueError('account_id must be nonempty string for order role')
        self.authority_lease_cap_seconds = _positive_bounded_seconds(
            authority_lease_cap_seconds,
            'authority_lease_cap_seconds',
            MAX_QMT_AUTHORITY_LEASE_CAP_SECONDS,
        )
        self.challenge_timeout_seconds = _positive_bounded_seconds(
            challenge_timeout_seconds,
            'challenge_timeout_seconds',
            MAX_QMT_AUTHORITY_LEASE_CAP_SECONDS,
        )
        self.challenge_interval_seconds = _positive_bounded_seconds(
            challenge_interval_seconds,
            'challenge_interval_seconds',
            MAX_QMT_AUTHORITY_LEASE_CAP_SECONDS,
        )
        if type(max_pending_challenges) is not int or max_pending_challenges < 1:
            raise ValueError('max_pending_challenges must be a positive integer')
        self.max_pending_challenges = max_pending_challenges
        self.role, self.bridge_id = role, bridge_id
        self.account_id = None if role == 'feed' else account_id
        self.pipe_name, self.execute = pipe_name, execute
        self.endpoint_factory, self.clock = endpoint_factory, clock
        self.event_limit, self.request_limit = event_limit, request_limit
        self.seen_grace_seconds = float(seen_grace_seconds)
        self.budget = budget_ms / 1000.0
        self.boot_id = str(uuid.uuid4())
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
        self.inbox = collections.deque()
        self.jobs = collections.deque()
        self.authority = None
        self.authority_until = 0.0
        self._authority_challenge_seq = 0
        self.challenge_id = None
        self.challenge_until = 0.0
        self.challenge_started = 0.0
        self._challenge_seq = 0
        self._pending_challenges = collections.OrderedDict()
        self.next_challenge = 0.0
        self.next_heartbeat = 0.0
        self.guard = threading.Lock()
        self.tick_guard = threading.Lock()
        self.capabilities = {'protocol': 1, 'callbacks': role == 'order'}
        self._mutex = None
        if os.name == 'nt' and endpoint_factory is PipeEndpoint:
            self._mutex = LocalNamedMutex(pipe_name)

    def _send(self, value):
        value.setdefault('boot_id', self.boot_id)
        value.setdefault('session_id', self.session_id)
        self.endpoint.send(value)

    def _flush_writes(self, max_steps=16):
        """Advance outbound writes nonblockingly without reading inbound frames.

        Normal QMT hot paths never wait on handles, sleep, or call
        GetOverlappedResult(..., True). Only on pipe error/disconnect does
        PipeEndpoint.close() drain CancelIoEx synchronously for local pipes so
        kernel-owned OVERLAPPED/buffer memory is released safely without UAF.
        """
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
        self.inbox.clear()
        self.jobs.clear()
        self.pending_ids.clear()
        self.sent_seq = 0
        self.next_heartbeat = self.next_challenge = 0.0

    def _sync_latest_challenge(self):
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

    def _prune_challenges(self, now):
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
            self._sync_latest_challenge()

    def _issue_challenge(self, now):
        self._prune_challenges(now)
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
        self._send({'type': 'authority_challenge', 'challenge_id': challenge_id})

    def _release_mutex(self):
        mutex = self._mutex
        self._mutex = None
        if mutex is not None:
            mutex.close()

    def _shutdown_closed(self):
        try:
            self.disconnect()
        finally:
            self._release_mutex()

    def close(self):
        self.closed = True
        if self.tick_guard.acquire(False):
            try:
                self._shutdown_closed()
            finally:
                self.tick_guard.release()
        # An active tick owns native OVERLAPPED memory until its finally block.

    def observe(self, event, payload):
        with self.guard:
            self.seq += 1
            if len(self.events) >= self.event_limit:
                self.gap = True
                return
            self.events.append({'type': 'event', 'seq': self.seq,
                                'event': event, 'payload': payload})

    def _prune_seen(self, now=None):
        now = time.time() if now is None else now
        while self._seen_expiries:
            oldest_id = next(iter(self._seen_expiries))
            if self._seen_expiries[oldest_id] > now:
                break
            del self._seen_expiries[oldest_id]
            self.seen.discard(oldest_id)
        if len(self.seen) >= self.request_limit:
            expired = [ident for ident, prune_at in self._seen_expiries.items() if prune_at <= now]
            for ident in expired:
                del self._seen_expiries[ident]
                self.seen.discard(ident)

    def _request(self, frame):
        request_id = frame.get('request_id')
        if not isinstance(request_id, str) or not request_id:
            return
        result = {'type': 'result', 'request_id': request_id}
        started = self.clock()
        method = frame.get('method')
        console_log('INFO', 'IPC request started', request_id=request_id, method=method, elapsed_ms=0)
        try:
            if request_id in self.pending_ids:
                raise RuntimeError('DUPLICATE_REQUEST')
            expires_at = frame.get('expires_at')
            if isinstance(expires_at, bool) or not isinstance(expires_at, (int, float)) or time.time() >= expires_at:
                raise RuntimeError('REQUEST_EXPIRED')
            if method in ('order.submit', 'order.prepare_step', 'order.cancel_action'):
                self._prune_seen()
                if request_id in self.seen:
                    raise RuntimeError('DUPLICATE_REQUEST')
                if len(self.seen) >= self.request_limit:
                    raise RuntimeError('REQUEST_CAPACITY_EXHAUSTED')
                self.seen.add(request_id)
                self._seen_expiries[request_id] = expires_at + self.seen_grace_seconds
            method, params = frame.get('method'), frame.get('params', {})
            if not isinstance(method, str) or not isinstance(params, dict):
                raise RuntimeError('INVALID_REQUEST')
            if method in ('order.submit', 'order.prepare_step', 'order.cancel_action'):
                if (self.gap or self.authority is None or
                        self.clock() >= self.authority_until or
                        frame.get('authority') != self.authority):
                    raise RuntimeError('AUTHORITY_UNAVAILABLE')
            if self.closed:
                raise RuntimeError('STRATEGY_STOPPED')
            self.request_context = {'request_id': request_id, 'method': method}
            payload = self.execute(method, params)
            if isinstance(payload, DeferredResult):
                if len(self.jobs) >= 128:
                    raise RuntimeError('BATCH_CAPACITY_EXHAUSTED')
                self.pending_ids.add(request_id)
                self.jobs.append((result, payload, frame['expires_at'], method, started))
                return
            result.update(status=200, payload=payload)
        except Exception as exc:
            code = getattr(exc, 'code', str(exc) if isinstance(exc, RuntimeError) else 'QMT_ERROR')
            result.update(status=getattr(exc, 'status', 503), code=code,
                          message=str(exc))
        self._log_result(result, method, started)
        self._send(result)

    def _log_result(self, result, method, started):
        failed = result.get('status', 500) >= 400
        console_log('ERROR' if failed else 'INFO',
                    'IPC request failed' if failed else 'IPC request finished',
                    request_id=result['request_id'], method=method, code=result.get('code'),
                    elapsed_ms=(self.clock() - started) * 1000)

    def _step_job(self):
        if self.closed or not self.jobs:
            return
        result, job, deadline, method, started = self.jobs.popleft()
        try:
            if time.time() >= deadline:
                raise RuntimeError('REQUEST_EXPIRED')
            done, payload = job.step()
            if not done:
                self.jobs.append((result, job, deadline, method, started))
                return
            result.update(status=200, payload=payload)
        except Exception as exc:
            result.update(status=getattr(exc, 'status', 503),
                          code=getattr(exc, 'code', 'QMT_ERROR'), message=str(exc))
        self.pending_ids.discard(result['request_id'])
        self._log_result(result, method, started)
        self._send(result)

    def _frame(self, frame):
        kind = frame.get('type')
        if kind == 'welcome':
            account_ok = True
            if self.role != 'feed':
                peer_account = frame.get('account_id')
                account_ok = (isinstance(self.account_id, str) and bool(self.account_id.strip()) and
                              isinstance(peer_account, str) and bool(peer_account.strip()) and
                              peer_account == self.account_id)
            if (frame.get('protocol') != 1 or frame.get('role') != self.role or
                    frame.get('bridge_id') != self.bridge_id or
                    not account_ok or
                    not isinstance(frame.get('session_id'), str) or not frame.get('session_id')):
                raise RuntimeError('INVALID_WELCOME')
            if self.session_id is not None:
                raise RuntimeError('DUPLICATE_WELCOME')
            self.session_id = frame['session_id']
            return
        if not self.session_id or frame.get('session_id') != self.session_id:
            return
        if kind == 'authority_grant':
            now = self.clock()
            self._prune_challenges(now)
            challenge_id = frame.get('challenge_id')
            grant = frame.get('authority')
            remaining = frame.get('remaining_seconds')
            if (not isinstance(challenge_id, str) or not challenge_id or
                    challenge_id not in self._pending_challenges):
                return
            started, expires, seq = self._pending_challenges.pop(challenge_id)
            if challenge_id == self.challenge_id:
                self._sync_latest_challenge()
            if (now >= expires or
                    not isinstance(grant, list) or len(grant) != 2 or
                    not isinstance(grant[0], str) or not grant[0] or
                    type(grant[1]) is not int or grant[1] < 1 or
                    isinstance(remaining, bool) or not isinstance(remaining, (int, float)) or
                    not math.isfinite(remaining) or remaining <= 0):
                return
            effective_remaining = min(float(remaining), self.authority_lease_cap_seconds)
            deadline = started + effective_remaining
            if now >= deadline:
                return
            if self.authority == grant:
                if deadline > self.authority_until:
                    self.authority_until = deadline
                if seq > self._authority_challenge_seq:
                    self._authority_challenge_seq = seq
            elif seq >= self._authority_challenge_seq:
                self.authority = grant
                self.authority_until = deadline
                self._authority_challenge_seq = seq
        elif kind == 'ack' and frame.get('boot_id') == self.boot_id:
            seq = frame.get('seq')
            if isinstance(seq, int) and not isinstance(seq, bool) and seq <= self.sent_seq:
                with self.guard:
                    while self.events and self.events[0]['seq'] <= seq:
                        self.events.popleft()
        elif kind == 'request':
            self._request(frame)

    def tick(self):
        if self.closed or not self.tick_guard.acquire(False):
            return
        try:
            if not self.closed:
                self._tick()
        except Exception as exc:
            print('IPC disconnected: {0}: {1}'.format(type(exc).__name__, exc))
            self.disconnect()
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

    def _tick(self):
        started = self.clock()
        if self.endpoint is None:
            self.endpoint = self.endpoint_factory(self.pipe_name, server=False)
        frames = self.endpoint.poll()
        if self.closed or not self.endpoint.connected:
            return
        if not self.hello_sent:
            hello = {'type': 'hello', 'protocol': 1, 'role': self.role,
                     'bridge_id': self.bridge_id, 'capabilities': self.capabilities}
            if self.role != 'feed':
                hello['account_id'] = self.account_id
            self._send(hello)
            self.hello_sent = True
        if len(self.inbox) + len(frames) > 4096:
            raise RuntimeError('INBOX_OVERFLOW')
        self.inbox.extend(frames)
        while not self.closed and self.inbox and self.clock() - started < self.budget:
            self._frame(self.inbox.popleft())
        if self.closed:
            return
        if not self.session_id:
            self._flush_writes(max_steps=16 if self.clock() - started < self.budget else 1)
            return
        if self.clock() - started < self.budget:
            self._step_job()
        now = self.clock()
        if self.role == 'order' and now >= self.next_challenge:
            self._issue_challenge(now)
        if now >= self.next_heartbeat:
            self._send({'type': 'heartbeat', 'ready': True, 'authority_ready': self.authority is not None and now < self.authority_until and not self.gap, 'qmt_ms': (self.clock() - started) * 1000,
                        'gap': self.gap, 'seen_count': len(self.seen), 'capabilities': self.capabilities})
            if self.gap:
                self._send({'type': 'event_gap', 'seq': self.seq})
            self.next_heartbeat = now + 0.25
        with self.guard:
            pending = []
            for event in self.events:
                if event['seq'] > self.sent_seq:
                    pending.append(dict(event))
                    if len(pending) == 64:
                        break
        for event in pending:
            if self.clock() - started >= self.budget:
                break
            self._send(event)
            self.sent_seq = event['seq']
        # Within tick budget flush up to 16 chunks; if budget is already spent,
        # do a single bounded nonblocking WriteFile step and defer the rest.
        self._flush_writes(max_steps=16 if self.clock() - started < self.budget else 1)
