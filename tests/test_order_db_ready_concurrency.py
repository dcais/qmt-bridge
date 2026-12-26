# -*- coding: utf-8 -*-
"""Regression tests for concurrent db_ready / authorized() lifecycle (Item 232 Track B1)."""
import datetime as dt
import threading
import time
import unittest
from unittest.mock import Mock

from service.ipc_bridge.ipc_protocol.order_common import OrderError, utc_now
from service.ipc_bridge.order.service import OrderService


def _sample_submit_request(client_order_id, account_id='test'):
    return {
        'client_order_id': client_order_id,
        'account_id': account_id,
        'order_type': 'SINGLE',
        'symbol': '600000.SH',
        'side': 'BUY',
        'sizing_type': 'QUANTITY',
        'quantity': 100,
        'price_type': 'LIMIT',
        'limit_price': '10.50',
        'execution': {'type': 'DIRECT'},
    }


class OrderDbReadyConcurrencyTests(unittest.TestCase):
    def _make_service(self, settings=None):
        repo = Mock()
        repo.check_schema.return_value = {'ready': True, 'schema_version': 3}
        repo.acquire_executor.return_value = {'epoch': 7}
        repo.check_executor.return_value = True
        repo.recover.return_value = {'next_cursor': None, 'has_more': False}
        repo.health.return_value = {'ready': True}
        repo.mark_reconcile_gap.return_value = {'next_cursor': None, 'has_more': False}
        repo.queued_orders.return_value = []
        repo.cancellation_orders.return_value = []
        repo.reconcile_history_start.return_value = None
        repo.begin_reconcile_batch.return_value = {'orders': [], 'next_cursor': None, 'has_more': False}
        repo.reconcile_round_batch.return_value = {'orders': [], 'next_cursor': None, 'has_more': False}
        repo.ingest_observation.return_value = None
        repo.ingest_observations.return_value = 0
        repo.update_order.return_value = {}
        repo.get_order.side_effect = OrderError(404, 'ORDER_NOT_FOUND', 'missing')
        repo.accept_order.side_effect = lambda req: (
            True,
            {'order_id': 'ord-' + req['client_order_id'], 'client_order_id': req['client_order_id']},
        )
        link = Mock(ready=True, execution_ready=True)
        link.call.return_value = []
        merged_settings = {
            # Keep periodic renewal well outside short concurrency test windows to avoid
            # spurious grant-tuple identity swap flakes in OrderService.authorize_lease().
            'authority_lease_seconds': 30.0,
            'authority_check_interval_seconds': 10.0,
        }
        if settings:
            merged_settings.update(settings)
        service = OrderService('test', None, merged_settings, link, repository=repo, local_lock=Mock())
        self.addCleanup(self._cleanup, service)
        return service

    def _cleanup(self, service):
        if service.runtime.background.started or service.worker is not None:
            service.stop()
            self.assertTrue(service.runtime.stopped_event.wait(3))

    def _wait(self, predicate, timeout=3.0):
        deadline = time.monotonic() + timeout
        while not predicate() and time.monotonic() < deadline:
            time.sleep(0.005)
        self.assertTrue(predicate())

    def test_pre_initialization_fail_closed(self):
        """Before initialization completes, db_ready and authorized() MUST stay False (503)."""
        service = self._make_service()
        runtime = service.runtime
        bg = runtime.background

        # Before start() at all.
        self.assertFalse(bg.db_ready)
        self.assertFalse(bg.authorized())
        self.assertIsNone(service.authorize_lease())
        self.assertFalse(service.health()['database_available'])
        with self.assertRaises(OrderError) as exc_before:
            service.handle('submit_order', _sample_submit_request('pre-start'), 'POST')
        self.assertEqual(exc_before.exception.status, 503)
        self.assertEqual(exc_before.exception.code, 'EXECUTOR_NOT_READY')

        # Block inside recover() AFTER grant is already acquired, to prove grant alone
        # cannot unlock db_ready / authorized() before startup initialization finishes.
        recover_entered = threading.Event()
        recover_release = threading.Event()
        self.addCleanup(recover_release.set)

        def slow_recover(**kwargs):
            recover_entered.set()
            recover_release.wait(3)
            return {'next_cursor': None, 'has_more': False}

        runtime.repo.recover.side_effect = slow_recover
        runtime.initialize()
        self.assertTrue(recover_entered.wait(2))
        self.assertIsNotNone(bg.grant)
        self.assertFalse(runtime.initialized)
        self.assertFalse(bg.db_ready)
        self.assertFalse(bg.authorized())
        self.assertIsNone(service.authorize_lease())
        self.assertFalse(service.health()['database_available'])
        with self.assertRaises(OrderError) as exc_init:
            service.handle('submit_order', _sample_submit_request('mid-init'), 'POST')
        self.assertEqual(exc_init.exception.status, 503)
        self.assertEqual(exc_init.exception.code, 'EXECUTOR_NOT_READY')

        # Once initialization completes, db_ready and authorized() become True.
        recover_release.set()
        self._wait(lambda: runtime.initialized and bg.db_ready and bg.authorized())
        runtime.recovery_complete = True
        status, doc = service.handle('submit_order', _sample_submit_request('post-init'), 'POST')
        self.assertEqual(status, 202)
        self.assertEqual(doc['client_order_id'], 'post-init')

    def test_concurrent_submit_order_and_authorized_zero_503_during_slow_merge(self):
        """Normal _merge() (30-50ms) MUST keep db_ready=True & authorized()=True with zero 503s."""
        service = self._make_service()
        runtime = service.runtime
        bg = runtime.background

        merge_count = 4
        in_merge = threading.Event()
        all_merges_done = threading.Event()
        overlap_samples = 0
        overlap_lock = threading.Lock()
        active_merges = {'count': 0, 'completed': 0}

        def slow_update_order(*args, **kwargs):
            with overlap_lock:
                active_merges['count'] += 1
            in_merge.set()
            self.assertTrue(bg._persistence_busy)
            self.assertTrue(bg.db_ready)
            time.sleep(0.04)
            with overlap_lock:
                active_merges['count'] -= 1
                active_merges['completed'] += 1
                if active_merges['completed'] >= merge_count:
                    all_merges_done.set()
            return {}

        runtime.repo.update_order.side_effect = slow_update_order
        runtime.initialize()
        self._wait(lambda: runtime.initialized and bg.authorized())
        runtime.recovery_complete = True

        stop_polling = threading.Event()
        auth_failures = []
        lease_failures = []
        health_failures = []
        submit_errors = []
        submit_statuses = []

        def poll_authority():
            nonlocal overlap_samples
            while not stop_polling.is_set():
                inside = active_merges['count'] > 0
                ok = bg.authorized()
                lease = service.authorize_lease()
                db_avail = service.health()['database_available']
                if not ok:
                    auth_failures.append((inside, bg.db_ready, bg._persistence_busy))
                if lease is None:
                    lease_failures.append((inside, bg.db_ready))
                if not db_avail:
                    health_failures.append((inside, bg.db_ready))
                if inside:
                    with overlap_lock:
                        overlap_samples += 1

        def batch_submit(worker_idx):
            self.assertTrue(in_merge.wait(2))
            for i in range(10):
                cid = f'merge-batch-{worker_idx}-{i}'
                try:
                    status, _ = service.handle('submit_order', _sample_submit_request(cid), 'POST')
                    submit_statuses.append(status)
                except Exception as exc:
                    submit_errors.append((cid, exc))
                time.sleep(0.002)

        poller = threading.Thread(target=poll_authority, daemon=True)
        submitters = [threading.Thread(target=batch_submit, args=(w,), daemon=True) for w in range(3)]
        poller.start()
        for t in submitters:
            t.start()

        # Enqueue multiple submit results to trigger back-to-back _merge() writes (~160ms total).
        for idx in range(merge_count):
            self.assertTrue(bg.capacity.acquire(False))
            bg.results.put_nowait({
                'kind': 'submit',
                'token': f'tok-{idx}',
                'status': 'RETURNED',
                'value': 'qmt-1',
                'document': {'order_id': f'ord-{idx}', 'client_order_id': f'cid-{idx}'},
                'pending_key': ('submit', f'ord-{idx}'),
            })
        bg.wake()

        self.assertTrue(all_merges_done.wait(3))
        for t in submitters:
            t.join(3)
        stop_polling.set()
        poller.join(2)

        self.assertGreater(overlap_samples, 50, 'must prove concurrent reads overlapped with _merge()')
        self.assertEqual(auth_failures, [], f'spurious authorized()==False during _merge(): {auth_failures[:5]}')
        self.assertEqual(lease_failures, [], f'spurious authorize_lease()==None during _merge(): {lease_failures[:5]}')
        self.assertEqual(health_failures, [], f'spurious database_available==False during _merge(): {health_failures[:5]}')
        self.assertEqual(submit_errors, [], f'spurious POST /submit_order errors during _merge(): {submit_errors[:5]}')
        self.assertEqual(len(submit_statuses), 30)
        self.assertTrue(all(code == 202 for code in submit_statuses))
        self._wait(lambda: not bg._persistence_busy)
        self.assertTrue(bg.db_ready)

    def test_concurrent_submit_order_and_authorized_zero_503_during_slow_ingest_observation(self):
        """Normal ingest_observation() (30-50ms) MUST keep db_ready=True & authorized()=True with zero 503s."""
        service = self._make_service()
        runtime = service.runtime
        bg = runtime.background

        cb_count = 4
        in_ingest = threading.Event()
        overlap_samples = 0
        overlap_lock = threading.Lock()
        active_ingests = {'count': 0}

        def slow_ingest(kind, payload, source):
            with overlap_lock:
                active_ingests['count'] += 1
            in_ingest.set()
            self.assertTrue(bg._persistence_busy)
            self.assertTrue(bg.db_ready)
            time.sleep(0.04)
            with overlap_lock:
                active_ingests['count'] -= 1
            return {'order_id': 'ord-cb', 'client_order_id': 'cid-cb', 'version': payload['seq']}

        runtime.repo.ingest_observation.side_effect = slow_ingest
        runtime.initialize()
        self._wait(lambda: runtime.initialized and bg.authorized())
        runtime.recovery_complete = True

        stop_polling = threading.Event()
        auth_failures = []
        submit_errors = []
        submit_statuses = []

        def poll_authority():
            nonlocal overlap_samples
            while not stop_polling.is_set():
                inside = active_ingests['count'] > 0
                if not bg.authorized():
                    auth_failures.append((inside, bg.db_ready, bg._persistence_busy))
                if inside:
                    with overlap_lock:
                        overlap_samples += 1

        def batch_submit(worker_idx):
            self.assertTrue(in_ingest.wait(2))
            for i in range(10):
                cid = f'obs-batch-{worker_idx}-{i}'
                try:
                    status, _ = service.handle('submit_order', _sample_submit_request(cid), 'POST')
                    submit_statuses.append(status)
                except Exception as exc:
                    submit_errors.append((cid, exc))
                time.sleep(0.002)

        poller = threading.Thread(target=poll_authority, daemon=True)
        submitters = [threading.Thread(target=batch_submit, args=(w,), daemon=True) for w in range(3)]
        poller.start()
        for t in submitters:
            t.start()

        for seq in range(1, cb_count + 1):
            service.observe_remote('order', {'seq': seq}, boot_id='boot-1', seq=seq)

        for t in submitters:
            t.join(3)
        stop_polling.set()
        poller.join(2)

        self.assertGreater(overlap_samples, 50, 'must prove concurrent reads overlapped with ingest_observation()')
        self.assertEqual(auth_failures, [], f'spurious authorized()==False during ingest_observation(): {auth_failures[:5]}')
        self.assertEqual(submit_errors, [], f'spurious POST /submit_order errors during ingest_observation(): {submit_errors[:5]}')
        self.assertEqual(len(submit_statuses), 30)
        self.assertTrue(all(code == 202 for code in submit_statuses))
        self._wait(lambda: not bg._persistence_busy)
        self.assertTrue(bg.db_ready)

    def test_merge_db_exception_strict_fail_closed_across_retained_retries_until_recovery(self):
        """DB exception in _merge() MUST flip db_ready=False immediately and keep it False across all failing retries."""
        service = self._make_service()
        runtime = service.runtime
        bg = runtime.background

        attempts = {'n': 0}
        attempt1_failed = threading.Event()
        attempt3_entered = threading.Event()
        allow_recovery = threading.Event()
        recovered_commit = threading.Event()
        observed_db_ready_during_retries = []
        self.addCleanup(allow_recovery.set)

        def flaky_update(*args, **kwargs):
            attempts['n'] += 1
            n = attempts['n']
            if n == 1:
                try:
                    raise RuntimeError('pg write failure #1')
                finally:
                    attempt1_failed.set()
            # On retry attempts >= 2 while still unrecovered, db_ready MUST already be False.
            observed_db_ready_during_retries.append((n, bg.db_ready, bg.authorized()))
            if n < 3 or not allow_recovery.is_set():
                if n >= 3:
                    attempt3_entered.set()
                raise RuntimeError(f'pg write failure #{n}')
            recovered_commit.set()
            return {}

        runtime.repo.update_order.side_effect = flaky_update
        runtime.initialize()
        self._wait(lambda: runtime.initialized and bg.authorized())
        runtime.recovery_complete = True

        self.assertTrue(bg.capacity.acquire(False))
        bg.results.put_nowait({
            'kind': 'submit',
            'token': 'tok-fail',
            'status': 'RETURNED',
            'value': 'qmt-fail',
            'document': {'order_id': 'ord-fail', 'client_order_id': 'cid-fail'},
            'pending_key': ('submit', 'ord-fail'),
        })
        bg.wake()

        self.assertTrue(attempt1_failed.wait(2))
        self._wait(lambda: not bg.db_ready and not bg.authorized())

        # Continuously sample while retained retries keep failing (through at least attempt #3).
        spurious_true_while_failing = []
        stop_sampler = threading.Event()

        def sample_while_failing():
            while not stop_sampler.is_set():
                if bg.db_ready or bg.authorized() or service.authorize_lease() is not None:
                    spurious_true_while_failing.append((attempts['n'], bg.db_ready, bg.authorized()))
                time.sleep(0.001)

        sampler = threading.Thread(target=sample_while_failing, daemon=True)
        sampler.start()
        try:
            self.assertTrue(attempt3_entered.wait(3))
            # POST /submit_order MUST fail closed with 503 EXECUTOR_NOT_READY.
            with self.assertRaises(OrderError) as exc:
                service.handle('submit_order', _sample_submit_request('blocked-while-failed'), 'POST')
            self.assertEqual(exc.exception.status, 503)
            self.assertEqual(exc.exception.code, 'EXECUTOR_NOT_READY')
            self.assertFalse(service.health()['database_available'])
            self.assertFalse(service.health()['accepting_orders'])
            time.sleep(0.08)
        finally:
            stop_sampler.set()
            sampler.join(2)

        self.assertEqual(
            spurious_true_while_failing,
            [],
            f'db_ready/authorized() must NEVER become True while retained retry is failing: {spurious_true_while_failing[:5]}',
        )
        self.assertTrue(observed_db_ready_during_retries)
        for attempt_no, ready_val, auth_val in observed_db_ready_during_retries:
            self.assertFalse(ready_val, f'db_ready leaked True on retry attempt #{attempt_no}')
            self.assertFalse(auth_val, f'authorized() leaked True on retry attempt #{attempt_no}')

        # Now allow DB recovery; retained commits and authority recovers cleanly.
        allow_recovery.set()
        self.assertTrue(recovered_commit.wait(3))
        self._wait(lambda: bg.db_ready and bg.authorized() and bg.persistence_error is None)
        status, doc = service.handle('submit_order', _sample_submit_request('accepted-after-recovery'), 'POST')
        self.assertEqual(status, 202)
        self.assertEqual(doc['client_order_id'], 'accepted-after-recovery')

    def test_ingest_observation_db_exception_strict_fail_closed_across_retained_retries_until_recovery(self):
        """DB exception in ingest_observation() MUST flip db_ready=False, hold ACK, and stay False until recovery."""
        service = self._make_service()
        runtime = service.runtime
        bg = runtime.background

        attempts = {'n': 0}
        attempt1_failed = threading.Event()
        attempt3_entered = threading.Event()
        allow_recovery = threading.Event()
        acknowledged = threading.Event()
        observed_db_ready_during_retries = []
        self.addCleanup(allow_recovery.set)

        def flaky_ingest(*args, **kwargs):
            attempts['n'] += 1
            n = attempts['n']
            if n == 1:
                try:
                    raise RuntimeError('pg callback write failure #1')
                finally:
                    attempt1_failed.set()
            observed_db_ready_during_retries.append((n, bg.db_ready, bg.authorized()))
            if n < 3 or not allow_recovery.is_set():
                if n >= 3:
                    attempt3_entered.set()
                raise RuntimeError(f'pg callback write failure #{n}')
            return {'order_id': 'ord-cb-ok', 'client_order_id': 'cid-cb-ok', 'version': 2}

        runtime.repo.ingest_observation.side_effect = flaky_ingest
        runtime.initialize()
        self._wait(lambda: runtime.initialized and bg.authorized())
        runtime.recovery_complete = True

        cb_thread = threading.Thread(
            target=lambda: (service.observe_remote('order', {'id': 'cb-1'}, 'boot-1', 1), acknowledged.set()),
            daemon=True,
        )
        cb_thread.start()

        self.assertTrue(attempt1_failed.wait(2))
        self._wait(lambda: not bg.db_ready and not bg.authorized())

        spurious_true_while_failing = []
        stop_sampler = threading.Event()

        def sample_while_failing():
            while not stop_sampler.is_set():
                if bg.db_ready or bg.authorized() or service.authorize_lease() is not None:
                    spurious_true_while_failing.append((attempts['n'], bg.db_ready, bg.authorized()))
                time.sleep(0.001)

        sampler = threading.Thread(target=sample_while_failing, daemon=True)
        sampler.start()
        try:
            self.assertTrue(attempt3_entered.wait(3))
            self.assertFalse(acknowledged.is_set(), 'callback ACK must not fire before DB commit succeeds')
            with self.assertRaises(OrderError) as exc:
                service.handle('submit_order', _sample_submit_request('blocked-on-cb-failure'), 'POST')
            self.assertEqual(exc.exception.status, 503)
            self.assertEqual(exc.exception.code, 'EXECUTOR_NOT_READY')
            time.sleep(0.08)
        finally:
            stop_sampler.set()
            sampler.join(2)

        self.assertEqual(spurious_true_while_failing, [])
        self.assertTrue(observed_db_ready_during_retries)
        for attempt_no, ready_val, auth_val in observed_db_ready_during_retries:
            self.assertFalse(ready_val, f'db_ready leaked True on callback retry #{attempt_no}')
            self.assertFalse(auth_val, f'authorized() leaked True on callback retry #{attempt_no}')

        allow_recovery.set()
        self.assertTrue(acknowledged.wait(3))
        cb_thread.join(2)
        # observe_remote() ACKs transaction commit; full db_ready / authorized() recovery
        # completes once the immediately following _service() health check succeeds.
        self._wait(lambda: bg.db_ready and bg.authorized() and bg.persistence_error is None)
        status, doc = service.handle('submit_order', _sample_submit_request('accepted-after-cb-recovery'), 'POST')
        self.assertEqual(status, 202)
        self.assertEqual(doc['client_order_id'], 'accepted-after-cb-recovery')

    def test_continue_merge_healthy_stays_ready_and_failed_stays_fail_closed_until_complete(self):
        """Multi-batch query _ContinueMerge stays ready when healthy, and stays fail-closed until full recovery on error."""
        service = self._make_service(settings={'reconcile_batch_size': 2})
        runtime = service.runtime
        bg = runtime.background

        # Part A: healthy multi-batch query keeps db_ready=True & authorized()=True throughout.
        batch_states = []
        healthy_done = threading.Event()

        def healthy_ingest(kind, batch, source):
            batch_states.append((len(batch), bg.db_ready, bg.authorized()))
            time.sleep(0.015)
            if len(batch_states) == 3:
                healthy_done.set()
            return len(batch)

        runtime.repo.ingest_observations.side_effect = healthy_ingest
        # Prevent periodic reconcile from creating a competing round while injecting synthetic query results.
        bg.next_round = runtime.clock() + 300.0
        runtime.initialize()
        self._wait(lambda: runtime.initialized and bg.authorized())
        runtime.recovery_complete = True

        today = utc_now().astimezone(dt.timezone(dt.timedelta(hours=8))).date()
        bg.round = {'id': 'r1', 'stage': 0, 'queries': ['order'], 'waiting': True,
                    'query_day': today, 'history_complete': True,
                    'complete': True, 'live_complete': True, 'generation': 0, 'frozen': True, 'cursor': None}
        self.assertTrue(bg.capacity.acquire(False))
        bg.results.put_nowait({
            'kind': 'query',
            'query_kind': 'order',
            'token': 'q-healthy',
            'status': 'RETURNED',
            'value': [{'id': i} for i in range(6)],
            'round_id': 'r1',
        })
        bg.wake()
        self.assertTrue(healthy_done.wait(3))
        self._wait(lambda: bg.round is None)
        bg.next_round = runtime.clock() + 300.0
        self.assertEqual(len(batch_states), 3)
        self.assertTrue(all(ready and auth for _, ready, auth in batch_states))

        # Part B: failure on batch 2 keeps db_ready=False across batch 2 retry AND _ContinueMerge before batch 3.
        fail_batch_states = []
        batch2_failed_once = {'done': False}
        batch3_gate = threading.Event()
        batch3_entered = threading.Event()
        all_failed_query_done = threading.Event()
        self.addCleanup(batch3_gate.set)

        def flaky_batch_ingest(kind, batch, source):
            first_id = batch[0]['id']
            fail_batch_states.append((first_id, bg.db_ready, bg.authorized()))
            if first_id == 2 and not batch2_failed_once['done']:
                batch2_failed_once['done'] = True
                raise RuntimeError('pg transient failure on batch 2')
            if first_id == 4:
                batch3_entered.set()
                batch3_gate.wait(3)
                all_failed_query_done.set()
            return len(batch)

        runtime.repo.ingest_observations.side_effect = flaky_batch_ingest
        bg.round = {'id': 'r2', 'stage': 0, 'queries': ['order'], 'waiting': True,
                    'query_day': today, 'history_complete': True,
                    'complete': True, 'live_complete': True, 'generation': 0, 'frozen': True, 'cursor': None}
        self.assertTrue(bg.capacity.acquire(False))
        bg.results.put_nowait({
            'kind': 'query',
            'query_kind': 'order',
            'token': 'q-flaky',
            'status': 'RETURNED',
            'value': [{'id': i} for i in range(6)],
            'round_id': 'r2',
        })
        bg.wake()

        self.assertTrue(batch3_entered.wait(3))
        # While batch 3 of the previously failed retained query is still in flight,
        # db_ready and authorized() MUST still be False (no premature recovery on _ContinueMerge).
        self.assertFalse(bg.db_ready)
        self.assertFalse(bg.authorized())
        batch3_gate.set()
        self.assertTrue(all_failed_query_done.wait(3))
        self._wait(lambda: bg.db_ready and bg.authorized() and bg.persistence_error is None)

        # Verify sequence: batch 0 healthy -> batch 2 first attempt healthy then fails ->
        # batch 2 retry fail-closed -> batch 4 fail-closed until full completion.
        self.assertEqual(fail_batch_states[0], (0, True, True))
        self.assertEqual(fail_batch_states[1], (2, True, True))
        self.assertEqual(fail_batch_states[2], (2, False, False))
        self.assertEqual(fail_batch_states[3], (4, False, False))

    def test_blocked_persistence_still_pauses_tick_without_rejecting_http_submit(self):
        """In-flight SQL backpressure pauses QMT tick() side-effects while HTTP submit_order stays 202."""
        service = self._make_service()
        runtime = service.runtime
        bg = runtime.background

        entered = threading.Event()
        release = threading.Event()
        self.addCleanup(release.set)

        def blocked_update(*args, **kwargs):
            entered.set()
            release.wait(3)
            return {}

        runtime.repo.update_order.side_effect = blocked_update
        runtime.initialize()
        self._wait(lambda: runtime.initialized and bg.authorized())
        runtime.recovery_complete = True

        # Trigger first QMT submit via tick() so its result enters blocked _merge().
        bg._enqueue('submit', document={'order_id': 'a'}, pending_key=('submit', 'a'))
        while bg.queues['submit'].qsize() > 0:
            runtime.tick(max_actions=1)
        self.assertTrue(entered.wait(2))
        submits_before = sum(1 for c in service.link.call.call_args_list if c.args and c.args[0] == 'order.submit')
        self.assertEqual(submits_before, 1)

        # 1) QMT side-effect tick() is paused without consuming queued directive 'b'.
        bg._enqueue('submit', document={'order_id': 'b'}, pending_key=('submit', 'b'))
        runtime.tick()
        submits_during = sum(1 for c in service.link.call.call_args_list if c.args and c.args[0] == 'order.submit')
        self.assertEqual(submits_during, 1)
        self.assertEqual(bg.queues['submit'].qsize(), 1)

        # 2) Concurrent HTTP POST /submit_order is NOT rejected with spurious 503.
        self.assertTrue(bg.db_ready)
        self.assertTrue(bg.authorized())
        status, doc = service.handle('submit_order', _sample_submit_request('http-during-blocked-merge'), 'POST')
        self.assertEqual(status, 202)
        self.assertEqual(doc['client_order_id'], 'http-during-blocked-merge')

        release.set()
        self._wait(lambda: not bg._persistence_busy)
        # Once in-flight persistence finishes, tick() resumes and dispatches 'b'.
        runtime.tick()
        self.assertEqual(bg.queues['submit'].qsize(), 0)
        submits_after = sum(1 for c in service.link.call.call_args_list if c.args and c.args[0] == 'order.submit')
        self.assertEqual(submits_after, 2)

    def _assert_recovery_stays_fail_closed_when_health_fails(self, mode):
        service = self._make_service()
        runtime = service.runtime
        bg = runtime.background

        write_attempts = {'n': 0}
        first_write_failed = threading.Event()
        retry_succeeded = threading.Event()
        health_entered = threading.Event()
        health_release = threading.Event()
        health_failed_once = threading.Event()
        allow_health_ok = threading.Event()
        self.addCleanup(health_release.set)
        self.addCleanup(allow_health_ok.set)

        def flaky_write(*args, **kwargs):
            write_attempts['n'] += 1
            if write_attempts['n'] == 1:
                try:
                    raise RuntimeError(f'transient {mode} failure')
                finally:
                    first_write_failed.set()
            retry_succeeded.set()
            if mode == 'observation':
                return {'order_id': 'ord-cb-r1', 'client_order_id': 'cid-cb-r1', 'version': 2}
            return {}

        health_calls = {'n': 0}

        def flaky_health():
            # Only gate health checks triggered during recovery (after first write failed).
            if not first_write_failed.is_set():
                return {'ready': True}
            health_calls['n'] += 1
            if health_calls['n'] == 1:
                health_entered.set()
                health_release.wait(3)
            if not allow_health_ok.is_set():
                try:
                    raise RuntimeError('health probe still failing')
                finally:
                    health_failed_once.set()
            return {'ready': True}

        if mode == 'merge':
            runtime.repo.update_order.side_effect = flaky_write
        else:
            runtime.repo.ingest_observation.side_effect = flaky_write
        runtime.repo.health.side_effect = flaky_health

        dispatch_during_recovery = []
        original_dispatch = bg._dispatch

        def tracked_dispatch():
            if first_write_failed.is_set() and not allow_health_ok.is_set():
                dispatch_during_recovery.append((bg.db_ready, bg.persistence_error))
            return original_dispatch()

        bg._dispatch = tracked_dispatch

        runtime.initialize()
        self._wait(lambda: runtime.initialized and bg.authorized())
        runtime.recovery_complete = True

        # Trigger initial write failure.
        cb_ack = threading.Event()
        cb_thread = None
        if mode == 'merge':
            self.assertTrue(bg.capacity.acquire(False))
            bg.results.put_nowait({
                'kind': 'submit',
                'token': 'tok-health-fail',
                'status': 'RETURNED',
                'value': 'qmt-hf',
                'document': {'order_id': 'ord-hf', 'client_order_id': 'cid-hf'},
                'pending_key': ('submit', 'ord-hf'),
            })
            bg.wake()
        else:
            cb_thread = threading.Thread(
                target=lambda: (service.observe_remote('order', {'id': 'cb-hf'}, 'boot-1', 1), cb_ack.set()),
                daemon=True,
            )
            cb_thread.start()

        self.assertTrue(first_write_failed.wait(2))
        self._wait(lambda: not bg.db_ready and bg.persistence_error is not None)

        bounces = []
        contradictions = []
        stop_sampler = threading.Event()

        def sample_recovery_window():
            while not stop_sampler.is_set():
                h = service.health()
                if bg.db_ready or bg.authorized() or h['database_available']:
                    bounces.append((bg.db_ready, bg.authorized(), bg.persistence_error, h['database_available'], h['error_code']))
                if h['database_available'] and h['error_code'] is not None:
                    contradictions.append((h['database_available'], h['error_code']))
                time.sleep(0.0005)

        sampler = threading.Thread(target=sample_recovery_window, daemon=True)
        sampler.start()
        try:
            self.assertTrue(retry_succeeded.wait(3))
            if cb_thread is not None:
                self.assertTrue(cb_ack.wait(3))
                cb_thread.join(2)
            self.assertTrue(health_entered.wait(3))

            # While repo.health() is still running after retained succeeded, submit_order MUST be 503.
            with self.assertRaises(OrderError) as exc_during:
                service.handle('submit_order', _sample_submit_request(f'premature-during-{mode}'), 'POST')
            self.assertEqual(exc_during.exception.status, 503)
            self.assertEqual(exc_during.exception.code, 'EXECUTOR_NOT_READY')

            # Let repo.health() fail; submit_order MUST remain 503 with zero db_ready bounce.
            health_release.set()
            self.assertTrue(health_failed_once.wait(3))
            time.sleep(0.08)
            with self.assertRaises(OrderError) as exc_after:
                service.handle('submit_order', _sample_submit_request(f'premature-after-{mode}'), 'POST')
            self.assertEqual(exc_after.exception.status, 503)
            self.assertEqual(exc_after.exception.code, 'EXECUTOR_NOT_READY')
        finally:
            stop_sampler.set()
            sampler.join(2)

        self.assertEqual(bounces, [], f'db_ready/authorized() bounced True before health succeeded: {bounces[:5]}')
        self.assertEqual(contradictions, [], f'/health exposed contradictory state: {contradictions[:5]}')
        self.assertEqual(dispatch_during_recovery, [], f'_dispatch() ran before health succeeded: {dispatch_during_recovery}')

        # Now allow repo.health() to succeed; full recovery should complete cleanly.
        allow_health_ok.set()
        self._wait(lambda: bg.db_ready and bg.authorized() and bg.persistence_error is None)
        h_ok = service.health()
        self.assertTrue(h_ok['database_available'])
        self.assertIsNone(h_ok['error_code'])
        status, doc = service.handle('submit_order', _sample_submit_request(f'recovered-{mode}'), 'POST')
        self.assertEqual(status, 202)
        self.assertEqual(doc['client_order_id'], f'recovered-{mode}')

    def test_recovery_after_retained_retry_stays_fail_closed_when_health_fails(self):
        """After _merge()/ingest_observation() retry succeeds, failing repo.health() MUST NOT allow db_ready bounce, 202, _dispatch(), or contradictory /health."""
        for mode in ('merge', 'observation'):
            with self.subTest(mode=mode):
                self._assert_recovery_stays_fail_closed_when_health_fails(mode)

    def test_recovery_after_retained_retry_stays_fail_closed_when_health_returns_not_ready(self):
        """After retained retry succeeds, repo.health() returning {'ready': False} MUST NOT allow stale-sample 202."""
        service = self._make_service()
        runtime = service.runtime
        bg = runtime.background

        write_attempts = {'n': 0}
        first_write_failed = threading.Event()
        retry_succeeded = threading.Event()
        health_entered = threading.Event()
        health_release = threading.Event()
        health_returned_false = threading.Event()
        allow_health_ready = threading.Event()
        self.addCleanup(health_release.set)
        self.addCleanup(allow_health_ready.set)

        def flaky_update(*args, **kwargs):
            write_attempts['n'] += 1
            if write_attempts['n'] == 1:
                try:
                    raise RuntimeError('transient merge failure before not-ready health')
                finally:
                    first_write_failed.set()
            retry_succeeded.set()
            return {}

        def degraded_health():
            if not first_write_failed.is_set():
                return {'ready': True}
            if not health_entered.is_set():
                health_entered.set()
                health_release.wait(3)
            if not allow_health_ready.is_set():
                health_returned_false.set()
                return {'ready': False}
            return {'ready': True}

        runtime.repo.update_order.side_effect = flaky_update
        runtime.repo.health.side_effect = degraded_health

        dispatch_while_not_ready = []
        original_dispatch = bg._dispatch

        def tracked_dispatch():
            if first_write_failed.is_set() and not allow_health_ready.is_set():
                dispatch_while_not_ready.append((bg.db_ready, dict(bg.sample)))
            return original_dispatch()

        bg._dispatch = tracked_dispatch

        runtime.initialize()
        self._wait(lambda: runtime.initialized and bg.authorized())
        runtime.recovery_complete = True
        # Confirm stale pre-outage sample is {'ready': True}.
        self.assertTrue(bg.sample.get('ready'))

        self.assertTrue(bg.capacity.acquire(False))
        bg.results.put_nowait({
            'kind': 'submit',
            'token': 'tok-health-false',
            'status': 'RETURNED',
            'value': 'qmt-hfalse',
            'document': {'order_id': 'ord-hfalse', 'client_order_id': 'cid-hfalse'},
            'pending_key': ('submit', 'ord-hfalse'),
        })
        bg.wake()

        self.assertTrue(first_write_failed.wait(2))
        self._wait(lambda: not bg.db_ready and bg.persistence_error is not None)

        bounces = []
        stop_sampler = threading.Event()

        def sample_not_ready():
            while not stop_sampler.is_set():
                h = service.health()
                if bg.db_ready or bg.authorized() or h['database_available']:
                    bounces.append((bg.db_ready, bg.authorized(), dict(bg.sample), h['database_available']))
                time.sleep(0.0005)

        sampler = threading.Thread(target=sample_not_ready, daemon=True)
        sampler.start()
        try:
            self.assertTrue(retry_succeeded.wait(3))
            self.assertTrue(health_entered.wait(3))

            # Even while bg.sample still holds stale {'ready': True} during repo.health(),
            # POST /submit_order MUST fail closed with 503 (zero stale-sample 202).
            with self.assertRaises(OrderError) as exc_stale:
                service.handle('submit_order', _sample_submit_request('stale-sample-submit'), 'POST')
            self.assertEqual(exc_stale.exception.status, 503)
            self.assertEqual(exc_stale.exception.code, 'EXECUTOR_NOT_READY')

            # Release repo.health() -> returns {'ready': False}.
            health_release.set()
            self.assertTrue(health_returned_false.wait(3))
            time.sleep(0.05)

            with self.assertRaises(OrderError) as exc_not_ready:
                service.handle('submit_order', _sample_submit_request('not-ready-submit'), 'POST')
            self.assertEqual(exc_not_ready.exception.status, 503)
            self.assertEqual(exc_not_ready.exception.code, 'EXECUTOR_NOT_READY')
            self.assertFalse(bg.db_ready)
            self.assertFalse(bg.authorized())
            self.assertFalse(service.health()['database_available'])
        finally:
            stop_sampler.set()
            sampler.join(2)

        self.assertEqual(bounces, [], f'db_ready/authorized() leaked True while health was not ready: {bounces[:5]}')
        self.assertEqual(dispatch_while_not_ready, [], f'_dispatch() ran while health was not ready: {dispatch_while_not_ready}')

        # Once health returns {'ready': True} on next sample, authority recovers cleanly.
        allow_health_ready.set()
        bg.last_sample = 0
        bg.wake()
        self._wait(lambda: bg.db_ready and bg.authorized() and service.health()['database_available'])
        status, doc = service.handle('submit_order', _sample_submit_request('recovered-after-not-ready'), 'POST')
        self.assertEqual(status, 202)
        self.assertEqual(doc['client_order_id'], 'recovered-after-not-ready')


if __name__ == '__main__':
    unittest.main()
