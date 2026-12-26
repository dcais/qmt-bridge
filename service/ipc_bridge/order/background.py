# -*- coding: utf-8 -*-
"""ORDER 后台事务与短期授权；Last modified: 2026-10-11。

队列只承载普通快照。容量令牌覆盖排队、QMT 在途和待持久结果整个生命期。
"""
import datetime as dt
import math
import queue
import threading
import time
import uuid

from service.ipc_bridge.ipc_protocol.order_common import OrderError, copy_json, iso_datetime, parse_timestamp, qmt_exception_details, utc_now
from .state import pending_cancellations, recompute_order, observation_identifiers, restore_terminal_reconciliation


DEFAULT_AUTHORITY_LEASE_SECONDS = 10.0
DEFAULT_AUTHORITY_CHECK_INTERVAL_SECONDS = 1.0
MAX_AUTHORITY_LEASE_SECONDS = 300.0


def validate_authority_lease_settings(lease_seconds, check_interval_seconds):
    """Validate authority lease duration and renewal check interval (fail-closed)."""
    specs = (
        (lease_seconds, "QMT_BRIDGE_AUTHORITY_LEASE_SECONDS"),
        (check_interval_seconds, "QMT_BRIDGE_AUTHORITY_CHECK_INTERVAL_SECONDS"),
    )
    parsed = []
    for raw, env_name in specs:
        if isinstance(raw, bool) or not isinstance(raw, (int, float)):
            raise ValueError(env_name + " must be a positive finite number")
        val = float(raw)
        if not math.isfinite(val) or val <= 0:
            raise ValueError(env_name + " must be a positive finite number")
        if val > MAX_AUTHORITY_LEASE_SECONDS:
            raise ValueError(f"{env_name} must be <= {MAX_AUTHORITY_LEASE_SECONDS:g}")
        parsed.append(val)
    lease, interval = parsed
    if lease < interval * 2.0:
        raise ValueError(
            "QMT_BRIDGE_AUTHORITY_LEASE_SECONDS must be >= 2 * "
            "QMT_BRIDGE_AUTHORITY_CHECK_INTERVAL_SECONDS"
        )
    return lease, interval


def resolve_authority_lease_settings(settings):
    """Read and validate authority lease settings from a runtime settings dict."""
    mapping = settings if isinstance(settings, dict) else {}
    return validate_authority_lease_settings(
        mapping.get("authority_lease_seconds", DEFAULT_AUTHORITY_LEASE_SECONDS),
        mapping.get(
            "authority_check_interval_seconds",
            DEFAULT_AUTHORITY_CHECK_INTERVAL_SECONDS,
        ),
    )


def _background_current_day_covered(document, day):
    """按提交时间核对当日覆盖；委托、成交缺日期或已有旧事实时保留缺口。"""
    facts = [row for field in ('qmt_tasks', 'qmt_orders', 'fills')
             for row in document.get(field, [])]
    if document['submission_status'] in ('QUEUED', 'CANCELLED_LOCAL', 'EXPIRED', 'REJECTED') and not facts:
        return True
    attempts = [row for row in document.get('attempts', [])
                if row.get('kind') == 'SUBMIT' and row.get('status') != 'ABORTED_NO_CALL']
    stamps = [row.get('created_at') for row in attempts] or [document.get('created_at')]
    zone = dt.timezone(dt.timedelta(hours=8))
    try:
        if any(parse_timestamp(stamp).astimezone(zone).date() != day for stamp in stamps):
            return False
    except OrderError:
        return False
    # CTaskDetail 在本机不带交易日，以持久提交时间为界；委托和成交仍须明确日期。
    dated = [row for field in ('qmt_orders', 'fills') for row in document.get(field, [])]
    if any(not row.get('trading_day') for row in dated):
        return False
    return all(not row.get('trading_day') or str(row['trading_day']).replace('-', '') == day.strftime('%Y%m%d')
               for row in facts)


class OrderBackground(object):
    def __init__(self, runtime, on_authority_lost=None, metrics=None):
        self.r = runtime
        resolve_authority_lease_settings(getattr(runtime, 'settings', None))
        self.on_authority_lost = on_authority_lost
        self.metrics = metrics if metrics is not None else getattr(runtime, 'metrics', None)
        self.queues = {kind: queue.Queue(128) for kind in ('cancel', 'submit', 'prepare', 'query')}
        self.results = queue.Queue(128)
        self.capacity = threading.BoundedSemaphore(128)
        self.grant = None
        self.db_ready = False
        self._persistence_busy = False
        self.persistence_error = None
        self.authority_error = None
        self.schema_ready = threading.Event()
        self.authority_stop = threading.Event()
        self.authority_done = threading.Event()
        self.started = False
        self.stopped = False
        self.pending = set()
        self.consumed = set()
        self.fact_generation = 0
        self.overflows = 0
        self.rotation = 0
        self.sample = {}
        self.sampled_at = None
        self.tick_ms = 0
        self.qmt_ms = 0
        self.round = None
        self.next_round = 0
        self.last_fast_reconcile_at = None
        self.fast_reconcile_requested = False
        self.immediate_reconcile_requested = False
        self._schedule_lock = threading.Lock()
        self.last_reconcile_attempt_at = None
        self.last_reconcile_finished_at = None
        self.next_reconcile_at = None
        self.last_reconcile_error = None
        self.cursors = {'submit': None, 'cancel': None}
        self.last_sample = 0
        self.gap_cursor = None
        self.gap_stamp = None
        self.gap_generation = -1
        self.handled_gap_generation = 0
        self.db_thread = None
        self.idle = threading.Event()
        self.idle.set()
        self.wake_event = threading.Event()
        self.replay_needed = threading.Event()
        self.replay_needed.set()
        self.logged_versions = {}
        self.busy = False

    def wake(self, replay=False):
        if replay:
            self.replay_needed.set()
        self.wake_event.set()

    @staticmethod
    def _needs_fast_reconcile(doc):
        return isinstance(doc, dict) and doc.get('reconcile_pending') is True and (
            doc.get('submission_status') == 'CONFIRMED'
            or doc.get('execution_status') in ('FILLED', 'CANCELLED', 'PARTIALLY_CANCELLED', 'REJECTED')
            or doc.get('sync_status') == 'INCOMPLETE'
        )

    def request_immediate_reconcile(self, replay=False):
        with self._schedule_lock:
            if self.round is not None:
                self.immediate_reconcile_requested = True
                self.fast_reconcile_requested = True
            else:
                self.next_round = 0
                self.next_reconcile_at = None
        self.wake(replay=replay)

    def _schedule_fast_reconcile(self, doc):
        r = self.r
        if not self._needs_fast_reconcile(doc):
            return
        delay = max(0.0, float(r.settings.get('fast_reconcile_delay_seconds', 0.2)))
        cooldown = max(0.0, float(r.settings.get('fast_reconcile_cooldown_seconds', 1.0)))
        woke = False
        with self._schedule_lock:
            if self.round is not None:
                self.fast_reconcile_requested = True
                return
            now = r.clock()
            if self.last_fast_reconcile_at is None or now < self.last_fast_reconcile_at:
                earliest = now + delay
            else:
                earliest = max(now + delay, self.last_fast_reconcile_at + cooldown)
            if earliest < self.next_round:
                self.next_round = earliest
                self.next_reconcile_at = iso_datetime(utc_now() + dt.timedelta(seconds=max(0.0, earliest - now)))
                woke = True
        if woke:
            self.wake()

    def _log(self, level, message, **fields):
        try:
            self.r.logger(level, message, **fields)
        except Exception:
            pass

    def start(self):
        if self.started or self.r.repo is None:
            if self.r.stop_event.is_set() and self.r.repo is None:
                self.stopped = self.r.stopped = True
                self.r.stopped_event.set()
            return
        self.started = True
        self.r.stopped = False
        self.db_thread = threading.Thread(target=self._work, name='order-database', daemon=True)
        self.db_thread.start()

    def authorized(self, directive=None, require_database=True):
        grant = self.grant
        return bool(grant and (not require_database or (self.db_ready and self.sample.get('ready', True))) and not self.r.stop_event.is_set()
                    and self.r.clock() < grant[2]
                    and (directive is None or directive.get('authority') == grant[:2]))

    def _record_authority_check(self, outcome, duration_seconds):
        metrics = self.metrics if self.metrics is not None else getattr(self.r, 'metrics', None)
        if metrics is not None:
            try:
                metrics.record_authority_check(outcome, duration_seconds)
            except Exception:
                pass

    def _authority(self):
        r = self.r
        identity = None
        consecutive_timeouts = 0
        max_check_timeouts = max(1, int(r.settings.get('authority_check_max_timeouts', 15)))
        try:
            try:
                lease_seconds, check_interval_seconds = resolve_authority_lease_settings(r.settings)
            except ValueError:
                r.last_error = 'INVALID_AUTHORITY_CONFIG'
                self.authority_error = 'INVALID_AUTHORITY_CONFIG'
                self._log(
                    'ERROR',
                    'Invalid order authority lease configuration',
                    error_code='INVALID_AUTHORITY_CONFIG',
                )
                raise
            while not self.authority_stop.is_set():
                if not self.schema_ready.wait(.05):
                    continue
                try:
                    if identity is None:
                        result = r.repo.acquire_executor(r.instance_id, r.host_id)
                        identity = (r.instance_id, result['epoch'])
                    # 发放期限从检查开始算；阻塞 SQL 不得延长旧授权。
                    began = r.clock()
                    check_started = time.monotonic()
                    try:
                        r.repo.check_executor()
                    except Exception as check_exc:
                        check_code = getattr(check_exc, 'code', 'EXECUTOR_LOCK_LOST')
                        self._record_authority_check(
                            'timeout' if check_code == 'EXECUTOR_CHECK_TIMEOUT' else 'error',
                            max(0.0, time.monotonic() - check_started),
                        )
                        raise
                    self._record_authority_check('ok', max(0.0, time.monotonic() - check_started))
                    consecutive_timeouts = 0
                    if r.last_error == 'EXECUTOR_CHECK_TIMEOUT':
                        r.last_error = None
                        self._log('INFO', 'Order authority check recovered')
                    self.grant = identity + (began + lease_seconds,)
                except Exception as exc:
                    self.grant = None
                    code = getattr(exc, 'code', 'EXECUTOR_LOCK_LOST')
                    if code == 'EXECUTOR_CHECK_TIMEOUT' and consecutive_timeouts < max_check_timeouts:
                        consecutive_timeouts += 1
                        r.last_error = 'EXECUTOR_CHECK_TIMEOUT'
                        self._log(
                            'WARNING',
                            'Order authority check timed out; retrying on open session',
                            attempt=consecutive_timeouts,
                            max_attempts=max_check_timeouts,
                        )
                        self.authority_stop.wait(min(1.0, 0.25 * consecutive_timeouts))
                        continue
                    terminal_code = 'EXECUTOR_LOCK_LOST' if code == 'EXECUTOR_CHECK_TIMEOUT' else code
                    r.last_error = terminal_code
                    self.authority_error = terminal_code
                    self._log('ERROR', 'Order authority lost', error_code=terminal_code)
                    break
                self.authority_stop.wait(check_interval_seconds)
        finally:
            self.grant = None
            try:
                r.repo.close()
            except Exception:
                r.last_error = 'PERSISTENCE_CLOSE_ERROR'
                self.authority_error = r.last_error
            finally:
                self.authority_done.set()
            if (
                self.authority_error is not None
                and not self.authority_stop.is_set()
                and callable(self.on_authority_lost)
            ):
                try:
                    self.on_authority_lost(self.authority_error)
                except Exception:
                    pass

    def _enqueue(self, kind, **data):
        if not self.capacity.acquire(False):
            return False
        data.update(kind=kind, token=uuid.uuid4().hex,
                    authority=self.grant[:2] if self.grant else None)
        try:
            self.queues[kind].put_nowait(data)
            return True
        except queue.Full:
            self.capacity.release()
            return False

    def tick(self, deadline=None, budget=None, max_actions=None):
        r = self.r
        began = r.clock()
        r.last_tick = began
        if r.repo is None or r.stop_event.is_set() or not r.tick_lock.acquire(False):
            return 0
        try:
            if self.busy or r.stop_event.is_set():
                return 0
            self.busy = True
            self.idle.clear()
        finally:
            r.tick_lock.release()
        if deadline is None:
            deadline = began + r.settings['schedule_budget_ms'] / 1000.0
        budget = budget if budget is not None else {'submit': 0, 'cancel': 0}
        count = 0
        try:
            empty = 0
            kinds = ('cancel', 'submit', 'prepare', 'query')
            while r.clock() < deadline and (max_actions is None or count < max_actions):
                kind = kinds[self.rotation]
                self.rotation = (self.rotation + 1) % len(kinds)
                if kind != 'query' and (self._persistence_busy or not self.db_ready):
                    empty += 1
                    if empty >= 4:
                        break
                    continue
                if kind in ('cancel', 'submit') and budget.get(kind, 0) >= r.settings[kind + '_batch_size']:
                    empty += 1
                    if empty >= 4:
                        break
                    continue
                try:
                    directive = self.queues[kind].get_nowait()
                except queue.Empty:
                    empty += 1
                    if empty >= 4:
                        break
                    continue
                empty = 0
                result = dict(directive, status='ABORTED_NO_CALL')
                token = directive['token']
                if token in self.consumed:
                    # 指令去重由 attempt 生命周期控制；重复令牌不产生第二个结果。
                    continue
                self.consumed.add(token)
                call_start = r.clock()
                # 一次调度指令内可能有多个 QMT 调用；用持久尝试/轮次串联，不泄露到下一笔。
                document = directive.get('document') or {}
                action = directive.get('action') or {}
                previous_log_context = getattr(r.adapter, 'log_context', {})
                previous_authority = getattr(r.adapter, 'authority', None)
                r.adapter.authority = directive.get('authority')
                r.adapter.log_context = dict(
                    order_id=document.get('order_id'), client_order_id=document.get('client_order_id'),
                    cancel_request_id=action.get('cancel_request_id'),
                    attempt_id=token if kind in ('submit', 'cancel') else None,
                    directive_id=token, round_id=directive.get('round_id'), stage=kind,
                    query_kind=directive.get('query_kind'))
                try:
                    if not r.stop_event.is_set() and (kind == 'query' or self.authorized(directive, require_database=False)):
                        if kind != 'query' and (self._persistence_busy or not self.db_ready):
                            self.consumed.discard(token)
                            self.queues[kind].put_nowait(directive)
                            break
                        if kind == 'submit':
                            document = directive['document']
                            expired = False
                            try:
                                if document.get('request'):
                                    r._runtime_smart_window(document['request'])
                                expired = bool(document.get('submit_before') and utc_now() >= parse_timestamp(document['submit_before']))
                            except Exception:
                                expired = True
                            if expired:
                                result.update(status='ABORTED_NO_CALL', error={'code': 'ORDER_EXPIRED', 'message': 'Order expired before QMT call'})
                                self.results.put_nowait(result)
                                self.wake()
                                count += 1
                                continue
                            budget[kind] = budget.get(kind, 0) + 1
                            result['value'] = r.adapter.snapshot(r.adapter.submit(directive['document']))
                        elif kind == 'cancel':
                            budget[kind] = budget.get(kind, 0) + 1
                            result['value'] = r.adapter.cancel_action(directive['action'])
                        elif kind == 'prepare':
                            result['value'] = r.adapter.prepare_step(directive['document'], directive['stage'])
                        else:
                            result['value'] = r.adapter.query(directive['query_kind'])
                        result['status'] = 'RETURNED'
                except Exception as exc:
                    if kind == 'query':
                        result.update(status='UNKNOWN', error=qmt_exception_details(exc))
                    else:
                        result.update(status='UNKNOWN', error={'code': getattr(exc, 'code', 'QMT_ERROR'),
                                      'message': str(exc)[:4096], 'type': type(exc).__name__})
                finally:
                    r.adapter.log_context = previous_log_context
                    r.adapter.authority = previous_authority
                self.qmt_ms = (r.clock() - call_start) * 1000
                # 预留令牌保证队列不会满，QMT 线程从不等待消费者。
                self.results.put_nowait(result)
                self.wake()
                count += 1
            return count
        finally:
            self.tick_ms = (r.clock() - began) * 1000
            self.busy = False
            self.idle.set()

    def _work(self):
        r = self.r
        authority = threading.Thread(target=self._authority, name='order-authority', daemon=True)
        authority.start()
        retained = None
        initialized = False
        recovery_cursor = None
        setup_done = False
        recovery_done = False
        startup_gap_cursor = None
        startup_stamp = iso_datetime()
        try:
            while True:
                if r.stop_event.is_set():
                    # 仅后台等待已进入的 QMT 调用；本机锁继续持有。
                    with r.admission_lock:
                        pass
                    self.idle.wait()
                    external = getattr(r, 'external_idle', None)
                    if external is not None:
                        external.wait()
                    for source in self.queues.values():
                        while True:
                            try:
                                self.results.put_nowait(dict(source.get_nowait(), status='ABORTED_NO_CALL'))
                            except queue.Empty:
                                break
                    if retained is None and self.results.empty() and r.observations.empty():
                        break
                try:
                    if not initialized and not r.stop_event.is_set():
                        if not setup_done:
                            if r.local_lock:
                                r.local_lock.acquire()
                            self.sample = r.repo.check_schema()
                            r.repo.ensure_account_runtime()
                            self.schema_ready.set()
                            setup_done = True
                        if self.grant is None:
                            r.stop_event.wait(.02)
                            continue
                        if not recovery_done:
                            page = r.repo.recover(limit=r.settings['reconcile_batch_size'],
                                                  cursor=recovery_cursor, authority=self.grant[:2])
                            recovery_cursor = page['next_cursor']
                            if page['has_more']:
                                continue
                            recovery_done = True
                        gap = r.repo.mark_reconcile_gap(startup_stamp, limit=r.settings['reconcile_batch_size'],
                                                        cursor=startup_gap_cursor, startup=True)
                        startup_gap_cursor = gap['next_cursor']
                        if gap['has_more']:
                            continue
                        initialized = r.initialized = True
                        self.db_ready = not r.stop_event.is_set() and bool(self.sample.get('ready', True))
                        self._log('INFO', 'Order executor recovering', account_id=r.account_id, schema_version=self.sample.get('schema_version'))
                    if retained is None:
                        try:
                            retained = ('result', self.results.get_nowait())
                        except queue.Empty:
                            try:
                                retained = ('observation', r.observations.get_nowait())
                            except queue.Empty:
                                pass
                    if retained:
                        self._persistence_busy = True
                        try:
                            if retained[0] == 'result':
                                self._merge(retained[1])
                                self.capacity.release()
                                self.consumed.discard(retained[1]['token'])
                            else:
                                document = r.repo.ingest_observation(retained[1][0], retained[1][1], 'callback')
                                self._schedule_fast_reconcile(document)
                                if document and self.logged_versions.get(document['order_id']) != document.get('version'):
                                    self.logged_versions[document['order_id']] = document.get('version')
                                    if len(self.logged_versions) > 1024:
                                        self.logged_versions.pop(next(iter(self.logged_versions)))
                                    identifiers = observation_identifiers(retained[1][0], retained[1][1])
                                    self._log('INFO', 'QMT callback recorded', order_id=document['order_id'],
                                              client_order_id=document.get('client_order_id'), order_version=document.get('version'),
                                              qmt_order_id=identifiers.get('qmt_order_id'), qmt_task_id=identifiers.get('qmt_task_id'))
                        except _ContinueMerge:
                            self._persistence_busy = False
                            raise
                        except BaseException:
                            # Mark db_ready=False BEFORE releasing _persistence_busy so tick()
                            # and authorized() fail closed with zero race window.
                            self.db_ready = False
                            self._persistence_busy = False
                            raise
                        was_result = retained[0] == 'result'
                        ack = retained[1][2] if retained[0] == 'observation' and len(retained[1]) > 2 else None
                        retained = None
                        if self.persistence_error is None:
                            self.db_ready = initialized and not r.stop_event.is_set() and bool(self.sample.get('ready', True))
                        elif r.stop_event.is_set():
                            self.db_ready = False
                        self._persistence_busy = False
                        if ack is not None:
                            ack.set()  # ACK only after ingest_observation committed.
                        if was_result and self.persistence_error is None:
                            continue
                    if not r.stop_event.is_set() and initialized:
                        self.wake_event.clear()
                        self._service()
                    if r.stop_event.is_set() or not self.results.empty() or not r.observations.empty():
                        continue
                    if self.round is not None or self.gap_stamp is not None:
                        self.wake_event.wait(.005)
                    else:
                        now = r.clock()
                        next_due = self.next_round if self.next_round > now else now + .25
                        next_health = self.last_sample + 1.0 if self.last_sample else now
                        wait_s = min(.25, max(.01, min(next_due, next_health) - now))
                        self.wake_event.wait(wait_s)
                except _ContinueMerge:
                    if r.stop_event.is_set():
                        self.db_ready = False
                    elif self.persistence_error is None:
                        self.db_ready = initialized and not r.stop_event.is_set() and bool(self.sample.get('ready', True))
                        try:
                            self._service()
                        except Exception as exc:
                            self.db_ready = False
                            r.last_error = getattr(exc, 'code', 'PERSISTENCE_UNAVAILABLE')
                            self.persistence_error = r.last_error
                    continue
                except Exception as exc:
                    self.db_ready = False
                    code = getattr(exc, 'code', 'PERSISTENCE_UNAVAILABLE')
                    if r.last_error != code:
                        self._log('ERROR', 'Order persistence suspended', error_code=code)
                    r.last_error = code
                    self.persistence_error = code
                    # retained 不移除；提交结果不明可幂等重写结果，认领异常则没有指令。
                    time.sleep(.05)
        finally:
            self.db_ready = False
            self._persistence_busy = False
            self.authority_stop.set()
            self.authority_done.wait()
            if r.local_lock:
                r.local_lock.release()
            r.initialized = r.recovery_complete = False
            self.stopped = r.stopped = True
            r.stopped_event.set()

    def _service(self):
        """每个有界归并批次后提供一次后台派发/对账服务机会。"""
        r = self.r
        if self.replay_needed.is_set():
            self.replay_needed.clear()
            try:
                r.repo.replay_pending_observations(limit=r.settings['reconcile_batch_size'])
            except Exception:
                self.replay_needed.set()
                raise
        if (r.observation_gap or self.fact_generation != self.handled_gap_generation) and self.gap_stamp is None:
            self.gap_stamp = iso_datetime()
            self.gap_generation = self.fact_generation
        if self.gap_stamp is not None:
            gap = r.repo.mark_reconcile_gap(self.gap_stamp, limit=r.settings['reconcile_batch_size'], cursor=self.gap_cursor)
            self.gap_cursor = gap['next_cursor']
            if not gap['has_more']:
                self.gap_stamp = None
                self.handled_gap_generation = self.gap_generation
                r.observation_gap = self.handled_gap_generation != self.fact_generation
            else:
                return
        self._reconcile_step()
        if r.recovery_complete and self.authorized():
            self._dispatch()
        if self.persistence_error is not None or r.clock() - self.last_sample >= 1:
            self.sample = r.repo.health()
            self.persistence_error = None
            self.db_ready = not r.stop_event.is_set() and bool(self.sample.get('ready', True))
            self.sampled_at = iso_datetime()
            self.last_sample = r.clock()

    def _dispatch(self):
        r = self.r
        # 同时只认领一笔提交；预取/准备不把整批订单变成 SUBMITTING。
        if not any(key[0] == 'submit' for key in self.pending):
            rows = r.repo.queued_orders(limit=r.settings['submit_batch_size'], cursor=self.cursors['submit'])
            self.cursors['submit'] = rows[-1]['order_id'] if rows else None
            for document in rows:
                key = ('submit', document['order_id'])
                if key in self.pending:
                    continue
                try:
                    r._runtime_smart_window(document['request'])
                except Exception as exc:
                    def reject(row):
                        if row['submission_status'] == 'QUEUED':
                            row.update(submission_status='EXPIRED', error={'code': exc.code, 'message': exc.message})
                            recompute_order(row)
                    r.repo.update_order(document['order_id'], 'ORDER_EXPIRED', reject)
                    continue
                stage = document.get('preparation_stage', 'RESOLVE')
                if not document.get('preparation_complete'):
                    if self._enqueue('prepare', document=document, stage=stage, pending_key=key):
                        self.pending.add(key)
                    break
                if not self.capacity.acquire(False):
                    break
                try:
                    grant = self.grant
                    claimed, prepared = r.repo.claim_submission(document['order_id'], authority=grant[:2])
                    if claimed:
                        self.pending.add(key)
                        attempt = prepared['attempts'][-1]
                        self.queues['submit'].put_nowait(dict(kind='submit', token=attempt['attempt_id'],
                            authority=grant[:2], document=prepared, pending_key=key))
                    else:
                        self.capacity.release()
                except Exception:
                    self.capacity.release()
                    raise
                break
        rows = r.repo.cancellation_orders(limit=r.settings['cancel_batch_size'], cursor=self.cursors['cancel'])
        self.cursors['cancel'] = rows[-1]['order_id'] if rows else None
        for document in rows:
            key = ('cancel', document['order_id'])
            if key in self.pending:
                continue
            actions = pending_cancellations(document)
            if not actions or not self.capacity.acquire(False):
                continue
            try:
                grant = self.grant
                action = dict(actions[0], cancel_request_id=document['active_cancel_request_id'])
                claimed, prepared = r.repo.claim_cancel(document['order_id'], action, authority=grant[:2])
                if claimed:
                    action = prepared['attempts'][-1]
                    self.pending.add(key)
                    self.queues['cancel'].put_nowait(dict(kind='cancel', token=action['attempt_id'],
                        authority=grant[:2], document=prepared, action=action, pending_key=key))
                else:
                    self.capacity.release()
            except Exception:
                self.capacity.release()
                raise

    def _merge(self, result):
        r = self.r
        kind = result['kind']
        if kind == 'query':
            if result['status'] == 'RETURNED':
                # 每批共用事务；提交后才推进游标，结果不明时按原始哈希幂等重试。
                index = result.get('merge_index', 0)
                values = result['value']
                batch = values[index:index + r.settings['reconcile_batch_size']]
                if batch:
                    r.repo.ingest_observations(result['query_kind'], batch, 'query')
                    index += len(batch)
                    result['merge_index'] = index
                if index < len(values):
                    raise _ContinueMerge()
            else:
                self.round['complete'] = False
                error = result.get('error') or {}
                summary = {key: error[key] for key in ('code', 'message', 'type', 'phase', 'field', 'object_type')
                           if key in error}
                summary.setdefault('code', result['status'])
                self.last_reconcile_error = summary
                self._log('ERROR', 'QMT reconciliation incomplete', account_id=r.account_id,
                          kind=result['query_kind'], query_kind=result['query_kind'],
                          round_id=result.get('round_id') or self.round['id'],
                          query_scope='CURRENT_DAY',
                          error_code=summary['code'],
                          error_message=error.get('message'), error_type=error.get('type'),
                          error_phase=error.get('phase'), error_field=error.get('field'),
                          object_type=error.get('object_type'),
                          return_type=error.get('return_type'), return_count=error.get('return_count'),
                          row_index=error.get('row_index'), return_snapshot=error.get('return_snapshot'),
                          traceback=error.get('traceback'))
                self.round['live_complete'] = False
            self.round['waiting'] = False
            self.round['stage'] += 1
            if self.round['stage'] == len(self.round['queries']):
                self.round['query_finished_at'] = iso_datetime()
            return
        doc = result['document']
        status = result['status']
        def update(row):
            if kind == 'prepare':
                if row['submission_status'] != 'QUEUED':
                    return
                if status == 'RETURNED':
                    value = result['value']
                    row.update(copy_json(value['updates']))
                    row['preparation_stage'] = value['stage']
                    row['preparation_complete'] = value['stage'] is None
                    if value['stage'] is None and row.get('order_type') == 'BASKET':
                        row['basket_state'] = 'VERIFIED'
                elif status == 'UNKNOWN':
                    row.update(submission_status='REJECTED', error=result.get('error'))
                    recompute_order(row)
                return
            for attempt in row['attempts']:
                if attempt.get('attempt_id') == result['token']:
                    attempt.update(status=status, returned_at=iso_datetime(), return_value=result.get('value'), error=result.get('error'))
            if kind == 'submit' and status != 'RETURNED':
                # 认领后不回 QUEUED；无调用证明也保守留给恢复/对账。
                if row['submission_status'] == 'SUBMITTING':
                    if status == 'ABORTED_NO_CALL' and (result.get('error') or {}).get('code') == 'ORDER_EXPIRED':
                        row.update(submission_status='EXPIRED', error=result['error'])
                    else:
                        row.update(submission_status='UNKNOWN', execution_status='UNKNOWN')
            if kind == 'cancel' and status == 'RETURNED' and result.get('value') is not True:
                for attempt in row['attempts']:
                    if attempt.get('attempt_id') == result['token']:
                        attempt['status'] = 'REJECTED'
            recompute_order(row)
            if self._needs_fast_reconcile(row):
                row['fact_version'] = int(row.get('fact_version', 0)) + 1
                row['reconcile_due_at'] = '1970-01-01T00:00:00+00:00'
                row['reconcile_priority'] = True
        updated = r.repo.update_order(doc['order_id'], kind.upper() + '_CALL_' + status, update)
        self.pending.discard(result['pending_key'])
        self._schedule_fast_reconcile(updated)
        self._log('INFO' if status == 'RETURNED' else 'WARNING', 'QMT execution stage persisted',
                  stage=kind, outcome=status, order_id=doc['order_id'], client_order_id=doc.get('client_order_id'),
                  attempt_id=result['token'], cancel_request_id=(result.get('action') or {}).get('cancel_request_id'),
                  error_code=(result.get('error') or {}).get('code'))

    def _reconcile_step(self):
        r = self.r
        interval = r.settings['reconcile_interval_seconds']
        if self.round is None:
            if r.clock() < self.next_round:
                return
            self.round = dict(id=uuid.uuid4().hex, stage=0, waiting=False, complete=True,
                              generation=self.fact_generation, cursor=None, frozen=False,
                              live_complete=True, frozen_count=0)
            self.replay_needed.set()
            self.last_reconcile_attempt_at = iso_datetime()
            self.next_reconcile_at = None
        current = self.round
        if not current['frozen']:
            batch = r.repo.begin_reconcile_batch(limit=r.settings['reconcile_batch_size'],
                                                 round_id=current['id'], cursor=current['cursor'],
                                                 interval_seconds=interval)
            current['frozen_count'] = current.get('frozen_count', 0) + len(batch['orders'])
            # begin 返回的逐单尝试已经落库；只在此时发异步诊断日志。
            for document in batch['orders']:
                self._log('INFO', 'RECONCILE_ATTEMPT', account_id=r.account_id,
                          order_id=document['order_id'], client_order_id=document.get('client_order_id'),
                          round_id=current['id'], version=document.get('version'),
                          fact_version=document.get('reconcile_round_fact_version'),
                          last_reconcile_attempt_at=document.get('last_reconcile_attempt_at'),
                          reconcile_due_at=document.get('reconcile_due_at'))
            current['cursor'] = batch['next_cursor']
            if batch['has_more']:
                return
            current['frozen'] = True
            current['cursor'] = None
            today = utc_now().astimezone(dt.timezone(dt.timedelta(hours=8))).date()
            earliest = r.repo.reconcile_history_start()
            current['query_day'] = today
            # get_trade_detail_data 不接受日期范围；旧单只影响历史覆盖标记。
            current['history_complete'] = not earliest or parse_timestamp(earliest).astimezone(
                dt.timezone(dt.timedelta(hours=8))).date() >= today
            current['queries'] = ['task', 'order', 'deal']
        if current['waiting']:
            return
        if current['stage'] < len(current['queries']):
            kind = current['queries'][current['stage']]
            if self._enqueue('query', query_kind=kind, round_id=current['id']):
                current['waiting'] = True
            return
        # 覆盖日期以 QMT 三份快照读完时为准；后续数据库分页不改变同一份快照的日期。
        current.setdefault('query_finished_at', iso_datetime())
        if current.get('frozen_count', 1) == 0:
            batch = {'orders': [], 'next_cursor': None, 'has_more': False}
        else:
            batch = r.repo.reconcile_round_batch(current['id'], limit=r.settings['reconcile_batch_size'],
                                                 cursor=current['cursor'])
        stamp = iso_datetime()
        today = parse_timestamp(current['query_finished_at']).astimezone(dt.timezone(dt.timedelta(hours=8))).date()
        # 查询跨越上海零点时，本轮三份快照可能来自不同日期，不能宣告完整。
        same_day = current['query_day'] == today
        complete = current['complete'] and current['generation'] == self.fact_generation and same_day
        for document in batch['orders']:
            if document['submission_status'] == 'SUBMITTING':
                attempts = [a for a in document['attempts'] if a.get('kind') == 'SUBMIT']
                started = attempts[-1].get('created_at', document['updated_at']) if attempts else document['updated_at']
                if (parse_timestamp(stamp) - parse_timestamp(started)).total_seconds() >= r.confirmation_timeout:
                    def unknown(row):
                        if row['submission_status'] == 'SUBMITTING':
                            row.update(submission_status='UNKNOWN', execution_status='UNKNOWN',
                                       error={'code': 'SUBMISSION_OUTCOME_UNKNOWN', 'message': 'QMT acknowledgement is not yet associated'})
                    document = r.repo.update_order(document['order_id'], 'SUBMISSION_UNKNOWN', unknown)
            covered = _background_current_day_covered(document, current['query_day'])
            if not covered:
                current['history_complete'] = False
            # CURRENT_DAY cannot re-query history. A durable unchanged closure is a
            # separate basis, checked again under the repository lock.
            retained = not covered and restore_terminal_reconciliation(copy_json(document))
            order_complete = (complete and covered) or retained
            finish_options = {'restore_terminal': True} if retained else {}
            order_interval = interval
            if not covered and not retained:
                streak = int(document.get('reconcile_history_gap_count', 0))
                order_interval = min(max(interval * (2 ** min(streak + 1, 10)), 300), 21600)
                finish_options['history_gap'] = True
            checkpoint_applied = r.repo.finish_reconcile(
                document['order_id'], document.get('reconcile_round_fact_version', -1),
                order_complete, stamp, interval_seconds=order_interval, **finish_options)
            # False 表示查询期间事实已更新，旧快照未写入；不得记录为对账完成。
            outcome = ('STALE_FACT_VERSION' if not checkpoint_applied else
                       'RETAINED_TERMINAL' if retained else 'COMPLETE' if order_complete else 'INCOMPLETE')
            self._log('INFO', 'RECONCILE_FINISHED', account_id=r.account_id,
                      order_id=document['order_id'], client_order_id=document.get('client_order_id'),
                      round_id=current['id'], source_version=document.get('version'),
                      fact_version=document.get('reconcile_round_fact_version'),
                      checkpoint_applied=bool(checkpoint_applied),
                      complete=bool(order_complete) if checkpoint_applied else None,
                      query_scope='CURRENT_DAY', query_day=current['query_day'].isoformat(),
                      coverage_gap=None if covered else 'HISTORY_NOT_COVERED',
                      reconciliation_basis='PERSISTED_TERMINAL_CHECKPOINT' if retained else 'CURRENT_DAY_QUERY',
                      action_required='HISTORICAL_EVIDENCE_REVIEW' if not covered and not retained else None,
                      outcome=outcome)
        current['cursor'] = batch['next_cursor']
        if batch['has_more']:
            return
        if current['live_complete'] and same_day and current['generation'] == self.fact_generation:
            r.recovery_complete = True
        if complete:
            r.last_reconciled_at = stamp
            self.last_reconcile_error = None
        r.history_coverage_complete = complete and current['history_complete']
        with self._schedule_lock:
            self.round = None
            self.last_reconcile_finished_at = stamp
            now = r.clock()
            self.last_fast_reconcile_at = now
            if self.immediate_reconcile_requested:
                self.immediate_reconcile_requested = False
                self.fast_reconcile_requested = False
                self.next_round = 0
                self.next_reconcile_at = None
            elif self.fast_reconcile_requested:
                self.fast_reconcile_requested = False
                delay = max(0.0, float(r.settings.get('fast_reconcile_delay_seconds', 0.2)))
                cooldown = max(0.0, float(r.settings.get('fast_reconcile_cooldown_seconds', 1.0)))
                wait_s = min(interval, max(delay, cooldown))
                self.next_round = now + wait_s
                self.next_reconcile_at = iso_datetime(utc_now() + dt.timedelta(seconds=wait_s))
            else:
                self.next_round = now + interval
                self.next_reconcile_at = iso_datetime(utc_now() + dt.timedelta(seconds=interval))

    def health(self):
        r = self.r
        grant = self.grant
        alive = r.last_tick is not None and r.clock() - r.last_tick < 5
        return dict(http_running=not r.stop_event.is_set(), database_available=self.db_ready and self.sample.get('ready', True),
                    trading_configured=r.repo is not None, scheduler_alive=alive,
                    recovery_complete=r.recovery_complete, history_coverage_complete=r.history_coverage_complete,
                    reconcile_query_scope='CURRENT_DAY', history_query_available=False,
                    accepting_orders=bool(self.authorized() and r.recovery_complete and alive),
                    executor_owned=bool(grant and r.clock() < grant[2]), schema_version=self.sample.get('schema_version'),
                    unknown_order_count=self.sample.get('unknown_order_count'), pending_count=self.sample.get('pending_count'),
                    account_id=r.account_id, last_reconciled_at=r.last_reconciled_at,
                    last_reconcile_attempt_at=self.last_reconcile_attempt_at,
                    last_reconcile_finished_at=self.last_reconcile_finished_at,
                    next_reconcile_at=self.next_reconcile_at,
                    last_reconcile_error=self.last_reconcile_error,
                    error_code=self.authority_error or self.persistence_error,
                    last_error=r.last_error,
                    observation_gap=r.observation_gap, sampled_at=self.sampled_at,
                    lifecycle=('STOPPED' if self.stopped else 'STOPPING' if r.stop_event.is_set() else 'RUNNING' if r.recovery_complete else 'RECOVERING' if r.initialized else 'STARTING'),
                    state='STOPPED' if self.stopped else ('STOPPING' if r.stop_event.is_set() else 'RUNNING'),
                    queues=dict([(k, v.qsize()) for k, v in self.queues.items()] + [('results', self.results.qsize()), ('observations', r.observations.qsize())]),
                    overflow_count=self.overflows, tick_ms=self.tick_ms, qmt_ms=self.qmt_ms,
                    authority_remaining_ms=max(0, (grant[2] - r.clock()) * 1000) if grant else 0)


class _ContinueMerge(Exception):
    """保留快照游标并向其他后台工作让出，不丢弃未合并记录。"""
