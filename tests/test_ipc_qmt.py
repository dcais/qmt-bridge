import importlib.util
import time
import datetime as dt
from unittest.mock import Mock, patch
import json
import io
from contextlib import redirect_stdout
import unittest
from pathlib import Path

from service.ipc_bridge.qmt_runtime.executor import QmtRuntime, DeferredResult


class Endpoint:
    def __init__(self, *args, **kwargs):
        self.connected = True
        self.frames = []
        self.sent = []
    def poll(self):
        frames, self.frames = self.frames, []
        return frames
    def send(self, frame):
        self.sent.append(frame)
    def close(self):
        self.connected = False


class QmtRuntimeTests(unittest.TestCase):
    def setUp(self):
        quiet = patch('service.ipc_bridge.qmt_runtime.executor.console_log')
        quiet.start()
        self.addCleanup(quiet.stop)
        self.now = [0.0]
        self.calls = []
        self.runtime = QmtRuntime('order', 'test', '123', 'pipe',
                                  lambda method, params: self.calls.append(method),
                                  endpoint_factory=Endpoint, clock=lambda: self.now[0], event_limit=2)
        self.runtime.tick()
        self.endpoint = self.runtime.endpoint
        self.endpoint.frames.append(dict(type='welcome', protocol=1, role='order',
                                         bridge_id='test', account_id='123', session_id='session'))
        self.runtime.tick()
    def frame(self, **frame):
        frame.setdefault('session_id', 'session')
        self.endpoint.frames.append(frame)
        self.runtime.tick()
    def request(self, ident='r', method='order.submit'):
        self.frame(type='request', request_id=ident, method=method, params={},
                   authority=['bridge', 1], expires_at=time.time()+10)
    def grant(self):
        self.frame(type='authority_grant', challenge_id=self.runtime.challenge_id,
                   authority=['bridge', 1], remaining_seconds=0.5)
    def test_no_authority_no_dispatch_and_replay_consumed(self):
        self.request()
        self.grant()
        self.request()
        self.assertEqual([], self.calls)
        self.request('new')
        self.assertEqual(['order.submit'], self.calls)
    def test_delayed_grant_does_not_extend_local_deadline(self):
        challenge = self.runtime.challenge_id
        self.now[0] = 0.51
        self.frame(type='authority_grant', challenge_id=challenge, authority=['bridge', 1], remaining_seconds=0.5)
        self.request()
        self.assertEqual([], self.calls)
    def test_prepare_fenced_queries_remain_available(self):
        self.request(method='order.prepare_step')
        self.request('query', 'order.query')
        self.assertEqual(['order.query'], self.calls)
    def test_events_ack_and_disconnect_retention(self):
        self.runtime.observe('order', {'a': 1})
        self.runtime.tick()
        self.frame(type='ack', seq=1, boot_id='wrong')
        self.assertEqual(1, len(self.runtime.events))
        self.frame(type='ack', seq=1, boot_id=self.runtime.boot_id)
        self.assertEqual(0, len(self.runtime.events))
        self.runtime.observe('deal', {})
        self.runtime.disconnect()
        self.assertEqual(2, self.runtime.events[0]['seq'])
    def test_overflow_failclosed_query_kept(self):
        self.grant()
        for _ in range(3):
            self.runtime.observe('order', {})
        self.request()
        self.request('query', 'order.query')
        self.assertTrue(self.runtime.gap)
        self.assertEqual(['order.query'], self.calls)
    def test_remaining_lease_never_extends_from_arrival(self):
        self.now[0] = 0.08
        self.frame(type='authority_grant', challenge_id=self.runtime.challenge_id,
                   authority=['bridge', 1], remaining_seconds=0.1)
        self.assertEqual(0.1, self.runtime.authority_until)
        self.now[0] = 0.11
        self.request()
        self.assertEqual([], self.calls)

    def test_authority_survives_busy_window_over_half_second_within_host_lease(self):
        challenge = self.runtime.challenge_id
        self.now[0] = 0.05
        self.frame(type='authority_grant', challenge_id=challenge,
                   authority=['bridge', 1], remaining_seconds=9.0)
        self.assertEqual(9.0, self.runtime.authority_until)

        # QMT single thread busy for 1.2s (> 0.5s) and 5.0s without new grant: still authorized.
        self.now[0] = 1.2
        self.request('busy-1')
        self.now[0] = 5.0
        self.request('busy-2')
        self.assertEqual(['order.submit', 'order.submit'], self.calls)

        # Exceeding host granted remaining_seconds fails closed with AUTHORITY_UNAVAILABLE.
        self.now[0] = 9.0
        self.request('expired-lease')
        self.assertEqual(['order.submit', 'order.submit'], self.calls)
        res = [f for f in self.endpoint.sent if f.get('request_id') == 'expired-lease'][-1]
        self.assertEqual(res['code'], 'AUTHORITY_UNAVAILABLE')

    def test_inflight_authority_grant_survives_newer_challenge_without_drop(self):
        c1 = self.runtime.challenge_id
        self.now[0] = 0.25
        self.runtime.tick()
        c2 = self.runtime.challenge_id
        self.assertNotEqual(c1, c2)
        self.now[0] = 0.50
        self.runtime.tick()
        c3 = self.runtime.challenge_id
        self.assertNotEqual(c2, c3)

        # Delayed grant for c1 arrives after c2 and c3 were issued: must match c1 instead of dropping.
        self.now[0] = 0.55
        self.frame(type='authority_grant', challenge_id=c1,
                   authority=['bridge', 1], remaining_seconds=9.0)
        self.assertEqual(['bridge', 1], self.runtime.authority)
        self.assertEqual(9.0, self.runtime.authority_until)
        self.request('after-delayed-c1')
        self.assertEqual(['order.submit'], self.calls)

        # Consumed c1 cannot be replayed to extend or alter authority.
        self.now[0] = 1.0
        self.frame(type='authority_grant', challenge_id=c1,
                   authority=['bridge', 2], remaining_seconds=9.0)
        self.assertEqual(['bridge', 1], self.runtime.authority)
        self.assertEqual(9.0, self.runtime.authority_until)

    def test_out_of_order_authority_grant_monotonic_and_epoch_switch(self):
        c1 = self.runtime.challenge_id
        self.now[0] = 0.25
        self.runtime.tick()
        c2 = self.runtime.challenge_id

        # Newer challenge c2 grant arrives first -> deadline = 0.25 + 9.5 = 9.75.
        self.now[0] = 0.30
        self.frame(type='authority_grant', challenge_id=c2,
                   authority=['bridge', 1], remaining_seconds=9.5)
        self.assertEqual(9.75, self.runtime.authority_until)

        # Older challenge c1 grant arrives second (deadline = 0.0 + 9.0 = 9.0) -> must not shrink deadline.
        self.now[0] = 0.35
        self.frame(type='authority_grant', challenge_id=c1,
                   authority=['bridge', 1], remaining_seconds=9.0)
        self.assertEqual(9.75, self.runtime.authority_until)

        # Epoch switch via newer challenge updates authority and rejects old epoch requests.
        self.now[0] = 0.50
        self.runtime.tick()
        c3 = self.runtime.challenge_id
        self.frame(type='authority_grant', challenge_id=c3,
                   authority=['bridge', 2], remaining_seconds=8.0)
        self.assertEqual(['bridge', 2], self.runtime.authority)
        self.assertEqual(8.5, self.runtime.authority_until)

        # Request carrying old epoch ['bridge', 1] fails closed; new epoch ['bridge', 2] succeeds.
        self.request('stale-epoch')
        res = [f for f in self.endpoint.sent if f.get('request_id') == 'stale-epoch'][-1]
        self.assertEqual(res['code'], 'AUTHORITY_UNAVAILABLE')
        self.frame(type='request', request_id='new-epoch', method='order.submit', params={},
                   authority=['bridge', 2], expires_at=time.time() + 10)
        self.assertEqual(['order.submit'], self.calls)

        # Out-of-order delayed grant for an earlier challenge cannot revert a newer authority epoch.
        self.now[0] = 1.0
        self.runtime.tick()
        c4 = self.runtime.challenge_id
        self.now[0] = 1.25
        self.runtime.tick()
        c5 = self.runtime.challenge_id
        self.frame(type='authority_grant', challenge_id=c5,
                   authority=['bridge', 3], remaining_seconds=8.0)
        self.assertEqual(['bridge', 3], self.runtime.authority)
        self.frame(type='authority_grant', challenge_id=c4,
                   authority=['bridge', 2], remaining_seconds=9.0)
        self.assertEqual(['bridge', 3], self.runtime.authority)
        self.assertEqual(9.25, self.runtime.authority_until)

    def test_authority_grant_fail_closed_validation_and_configurable_cap(self):
        # Invalid constructor parameters fail closed.
        for bad in (0, -1, True, False, '10', float('nan'), float('inf'), 300.1):
            with self.assertRaises(ValueError):
                QmtRuntime('order', 'test', '123', 'pipe', lambda m, p: None,
                           endpoint_factory=Endpoint, authority_lease_cap_seconds=bad)
            with self.assertRaises(ValueError):
                QmtRuntime('order', 'test', '123', 'pipe', lambda m, p: None,
                           endpoint_factory=Endpoint, challenge_timeout_seconds=bad)
            with self.assertRaises(ValueError):
                QmtRuntime('order', 'test', '123', 'pipe', lambda m, p: None,
                           endpoint_factory=Endpoint, challenge_interval_seconds=bad)
        for bad_max in (0, -1, True, 1.5, '16'):
            with self.assertRaises(ValueError):
                QmtRuntime('order', 'test', '123', 'pipe', lambda m, p: None,
                           endpoint_factory=Endpoint, max_pending_challenges=bad_max)

        # Configurable cap bounds excessive host remaining_seconds.
        rt = QmtRuntime('order', 'test', '123', 'pipe', lambda m, p: self.calls.append(m),
                        endpoint_factory=Endpoint, clock=lambda: self.now[0],
                        authority_lease_cap_seconds=8.0)
        rt.tick()
        rt.endpoint.frames.append(dict(type='welcome', protocol=1, role='order',
                                       bridge_id='test', account_id='123', session_id='s-cap'))
        rt.tick()
        c1 = rt.challenge_id
        rt.endpoint.frames.append(dict(type='authority_grant', session_id='s-cap',
                                       challenge_id=c1, authority=['bridge', 1], remaining_seconds=999.0))
        rt.tick()
        self.assertEqual(8.0, rt.authority_until)

        # Invalid remaining_seconds or malformed authority frames are rejected fail-closed.
        invalid_grants = (
            dict(authority=['bridge', 2], remaining_seconds=0),
            dict(authority=['bridge', 2], remaining_seconds=-5.0),
            dict(authority=['bridge', 2], remaining_seconds=float('nan')),
            dict(authority=['bridge', 2], remaining_seconds=float('inf')),
            dict(authority=['bridge', 2], remaining_seconds=float('-inf')),
            dict(authority=['bridge', 2], remaining_seconds=True),
            dict(authority=['bridge', 2], remaining_seconds='5'),
            dict(authority=None, remaining_seconds=5.0),
            dict(authority=['bridge'], remaining_seconds=5.0),
            dict(authority=['', 2], remaining_seconds=5.0),
            dict(authority=['bridge', 0], remaining_seconds=5.0),
            dict(authority=['bridge', True], remaining_seconds=5.0),
        )
        for index, payload in enumerate(invalid_grants, start=1):
            self.now[0] = index * 0.3
            rt.tick()
            cid = rt.challenge_id
            rt.endpoint.frames.append(dict(type='authority_grant', session_id='s-cap',
                                           challenge_id=cid, **payload))
            rt.tick()
            self.assertEqual(['bridge', 1], rt.authority)
            self.assertEqual(8.0, rt.authority_until)

    def test_pending_challenges_bounded_expired_and_cleared_on_disconnect(self):
        rt = QmtRuntime('order', 'test', '123', 'pipe', lambda m, p: self.calls.append(m),
                        endpoint_factory=Endpoint, clock=lambda: self.now[0],
                        challenge_timeout_seconds=2.0, challenge_interval_seconds=0.25,
                        max_pending_challenges=4)
        rt.tick()
        rt.endpoint.frames.append(dict(type='welcome', protocol=1, role='order',
                                       bridge_id='test', account_id='123', session_id='s-bound'))
        rt.tick()
        first_challenge = rt.challenge_id

        # Challenge expired past challenge_timeout_seconds is rejected even with large remaining_seconds.
        self.now[0] = 2.01
        rt.endpoint.frames.append(dict(type='authority_grant', session_id='s-bound',
                                       challenge_id=first_challenge,
                                       authority=['bridge', 1], remaining_seconds=9.0))
        rt.tick()
        self.assertIsNone(rt.authority)

        # Unknown / empty / non-string challenge_id is rejected.
        for bad_cid in (None, '', 123, 'unknown-challenge'):
            rt.endpoint.frames.append(dict(type='authority_grant', session_id='s-bound',
                                           challenge_id=bad_cid,
                                           authority=['bridge', 1], remaining_seconds=9.0))
            rt.tick()
        self.assertIsNone(rt.authority)

        # Issuing many unanswered challenges never exceeds max_pending_challenges.
        for step in range(50):
            self.now[0] = 3.0 + step * 0.25
            rt.tick()
            self.assertLessEqual(len(rt._pending_challenges), 4)

        # disconnect clears pending challenges and authority state.
        rt.disconnect()
        self.assertEqual(len(rt._pending_challenges), 0)
        self.assertIsNone(rt.challenge_id)
        self.assertIsNone(rt.authority)
        self.assertEqual(0.0, rt.authority_until)

    def test_close_during_execute_defers_endpoint_release_and_stops_queue(self):
        executed = []
        def execute(method, params):
            executed.append(method)
            self.runtime.close()
            self.assertTrue(self.endpoint.connected)
        self.runtime.execute = execute
        for ident in ('first', 'second'):
            self.endpoint.frames.append(dict(type='request', session_id='session',
                request_id=ident, method='order.query', params={}, expires_at=time.time()+10))
        self.runtime.tick()
        self.assertEqual(['order.query'], executed)
        self.assertFalse(self.endpoint.connected)
        self.assertIsNone(self.runtime.endpoint)
        self.runtime.tick()
        self.assertIsNone(self.runtime.endpoint)

    def test_batch_advances_once_per_tick(self):
        steps = []
        def step():
            steps.append(1)
            return len(steps) == 3, len(steps)
        self.runtime.execute = lambda method, params: DeferredResult(step)
        self.request('batch', 'feed.batch')
        self.assertEqual(1, len(steps))
        self.runtime.tick()
        self.assertEqual(2, len(steps))
        self.runtime.tick()
        self.assertEqual(3, len(steps))
        self.assertEqual(3, [x for x in self.endpoint.sent if x.get('request_id') == 'batch'][0]['payload'])

    def test_deadline_and_capacity(self):
        self.frame(type='request', request_id='expired', method='order.query', params={}, expires_at=0)
        self.runtime.request_limit = 1
        self.grant()
        self.request('first', 'order.submit')
        self.request('full', 'order.submit')
        self.request('read', 'order.query')
        self.request('read', 'order.query')
        self.assertEqual(['order.submit', 'order.query', 'order.query'], self.calls)
        self.assertEqual({'first'}, self.runtime.seen)

    def test_pending_batch_duplicate_does_not_dispatch_again(self):
        calls = []
        def execute(method, params):
            calls.append(method)
            return DeferredResult(lambda: (False, None))
        self.runtime.execute = execute
        self.request('batch', 'feed.batch')
        self.request('batch', 'feed.batch')
        self.assertEqual(['feed.batch'], calls)
        self.assertEqual({'batch'}, self.runtime.pending_ids)

    def test_feed_runtime_welcome_ignores_account_id_and_checks_identity(self):
        for welcome_extra in ({}, {'account_id': None}, {'account_id': ''}, {'account_id': 'other-acc'}):
            rt = QmtRuntime('feed', 'mkt', None, 'pipe', lambda m, p: None,
                            endpoint_factory=Endpoint, clock=lambda: self.now[0])
            rt.tick()
            hello = rt.endpoint.sent[0]
            self.assertEqual(hello['type'], 'hello')
            self.assertEqual(hello['role'], 'feed')
            self.assertEqual(hello['bridge_id'], 'mkt')
            self.assertNotIn('account_id', hello)
            rt.endpoint.frames.append(dict(type='welcome', protocol=1, role='feed',
                                           bridge_id='mkt', session_id='s1', **welcome_extra))
            rt.tick()
            self.assertEqual(rt.session_id, 's1')

        for bad_welcome in (
            dict(type='welcome', protocol=2, role='feed', bridge_id='mkt', session_id='s1'),
            dict(type='welcome', protocol=1, role='order', bridge_id='mkt', session_id='s1'),
            dict(type='welcome', protocol=1, role='feed', bridge_id='wrong', session_id='s1'),
            dict(type='welcome', protocol=1, role='feed', bridge_id='mkt', session_id=''),
        ):
            rt = QmtRuntime('feed', 'mkt', None, 'pipe', lambda m, p: None,
                            endpoint_factory=Endpoint, clock=lambda: self.now[0])
            rt.tick()
            rt.endpoint.frames.append(bad_welcome)
            rt.tick()
            self.assertIsNone(rt.session_id)

    def test_order_runtime_requires_account_id_and_strictly_validates_welcome(self):
        for bad_account in (None, '', '   ', 12345):
            with self.assertRaises(ValueError):
                QmtRuntime('order', 'test', bad_account, 'pipe', lambda m, p: None,
                           endpoint_factory=Endpoint)

        for bad_welcome in (
            dict(type='welcome', protocol=1, role='order', bridge_id='test', session_id='s1'),
            dict(type='welcome', protocol=1, role='order', bridge_id='test', account_id=None, session_id='s1'),
            dict(type='welcome', protocol=1, role='order', bridge_id='test', account_id='', session_id='s1'),
            dict(type='welcome', protocol=1, role='order', bridge_id='test', account_id='999', session_id='s1'),
        ):
            rt = QmtRuntime('order', 'test', '123', 'pipe', lambda m, p: None,
                            endpoint_factory=Endpoint, clock=lambda: self.now[0])
            rt.tick()
            self.assertEqual(rt.endpoint.sent[0]['account_id'], '123')
            rt.endpoint.frames.append(bad_welcome)
            rt.tick()
            self.assertIsNone(rt.session_id)


class EntryTests(unittest.TestCase):
    def test_console_metadata_excludes_payload_and_bounds_strings(self):
        from service.ipc_bridge.qmt_runtime.executor import console_log
        output = io.StringIO()
        with redirect_stdout(output):
            console_log('INFO', 'QMT call returned', request_id='x'*1000,
                        elapsed_ms=1.23456, payload={'secret': True},
                        qmt_parameters={'account': 'private'}, return_count=2)
        record = json.loads(output.getvalue())
        self.assertEqual(256, len(record['request_id']))
        self.assertNotIn('payload', record)
        self.assertNotIn('qmt_parameters', record)
        self.assertEqual(1.235, record['elapsed_ms'])

    def test_panel_parameter_normalization(self):
        from service.ipc_bridge.qmt_runtime import entrypoint
        from service.ipc_bridge.qmt_runtime.entrypoint import _account_id, _positive_integer, start
        self.assertEqual('66027616', _account_id(66027616.0))
        self.assertEqual('00003', _account_id(' 00003 '))
        self.assertEqual(10, _positive_integer(10.0, 'interval'))
        for value in (False, '', 1.5, 0, float('nan')):
            with self.assertRaises(ValueError):
                _account_id(value)
            with self.assertRaises(ValueError):
                _positive_integer(value, 'interval')
        with self.assertRaises(ValueError):
            start(Mock(), {'account_id': '', 'bridge_id': 'ok'}, 'order', None)
        with self.assertRaises(ValueError):
            start(Mock(), {'account_id': None, 'bridge_id': 'ok'}, 'order', None)
        for role in ('feed', 'order'):
            with self.assertRaises(ValueError):
                start(Mock(), {'account_id': '1', 'bridge_id': 'bad.name'}, role, None)

        # Feed role does not require or validate account_id, never calls set_account, and omits account from startup log.
        from types import SimpleNamespace
        for apis in (
            {'bridge_id': 'mkt'},
            {'bridge_id': 'mkt', 'account_id': ''},
            {'bridge_id': 'mkt', 'account_id': None},
            {'bridge_id': 'mkt', 'account_id': False},
            {'bridge_id': 'mkt', 'account_id': '99999999'},
        ):
            ctx = SimpleNamespace(
                set_account=Mock(),
                schedule_run=Mock(return_value='timer'),
                cancel_schedule_run=Mock(),
            )
            out = io.StringIO()
            try:
                with redirect_stdout(out):
                    start(ctx, apis, 'feed', lambda *args: (lambda m, p: None, None))
                ctx.set_account.assert_not_called()
                self.assertIsNone(entrypoint._RUNTIME.account_id)
                self.assertIn('IPC_FEED started role=FEED bridge=mkt', out.getvalue())
                self.assertNotIn('account=', out.getvalue())
                self.assertNotIn('99999999', out.getvalue())
            finally:
                entrypoint.stop(ctx)

    def test_business_deadlines_at_submit_boundary(self):
        from service.ipc_bridge.qmt_runtime.order.entrypoint import _submit_document
        from service.ipc_bridge.ipc_protocol.order_common import OrderError
        adapter = Mock()
        now = dt.datetime(2026, 10, 10, 1, 0, tzinfo=dt.timezone.utc)
        cases = [
            ({'submit_before': now.isoformat()}, 'ORDER_EXPIRED'),
            ({'request': {'execution': {'type': 'SMART', 'start_at': '2026-10-10T08:00:00+08:00',
              'end_at': '2026-10-10T09:00:00+08:00'}}}, 'SMART_WINDOW_EXPIRED'),
            ({'request': {'execution': {'type': 'SMART', 'start_at': '2026-10-11T08:00:00+08:00',
              'end_at': '2026-10-11T10:00:00+08:00'}}}, 'SMART_DATE_UNSUPPORTED')]
        for document, code in cases:
            with self.assertRaises(OrderError) as caught:
                _submit_document(adapter, document, now=now)
            self.assertEqual(code, caught.exception.code)
        adapter.submit.assert_not_called()
        document = {'request': {'execution': {'type': 'SMART', 'start_at': '2026-10-10T08:00:00+08:00',
                    'end_at': '2026-10-10T10:00:00+08:00'}}}
        _submit_document(adapter, document, now=now)
        adapter.submit.assert_called_once_with(document)

    def test_stop_signals_before_cancel_then_releases(self):
        from service.ipc_bridge.qmt_runtime import entrypoint
        runtime = QmtRuntime('feed', 'b', 'a', 'pipe', lambda *args: None,
                             endpoint_factory=Endpoint)
        runtime.tick()
        endpoint = runtime.endpoint
        class Context:
            def cancel_schedule_run(inner, timer):
                self.assertTrue(runtime.closed)
                self.assertTrue(endpoint.connected)
                self.assertEqual('timer', timer)
        entrypoint._RUNTIME, entrypoint._TIMER = runtime, 'timer'
        entrypoint.stop(Context())
        self.assertFalse(endpoint.connected)
        self.assertIsNone(entrypoint._RUNTIME)


class BundleTests(unittest.TestCase):
    def test_bundles_current_and_execute_without_source_loading(self):
        root = Path(__file__).resolve().parents[1]
        spec = importlib.util.spec_from_file_location('builder', root / 'tools/build_ipc_strategies.py')
        builder = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(builder)
        for role in ('feed', 'order', 'unified'):
            content = builder.render(role)
            self.assertEqual(builder.normalized(content.decode('gbk')),
                             builder.normalized((root / 'strategies' / ('ipc_' + role + '.py')).read_bytes().decode('gbk')))
            namespace = {}
            exec(compile(content, '<bundle>', 'exec'), namespace)
            self.assertTrue(callable(namespace['init']))
        with self.assertRaises(ValueError):
            builder.audit('import socket', 'unsafe')
        with self.assertRaises(ValueError):
            builder.audit('open("data")', 'unsafe')


if __name__ == '__main__':
    unittest.main()
