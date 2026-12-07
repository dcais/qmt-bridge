import copy
import unittest
import uuid
from service.ipc_bridge.ipc_protocol.order_common import OrderError, new_order_document, new_record_metadata, public_order
from service.ipc_bridge.order.state import (apply_observation, apply_cancel_request, cancel_response,
                                pending_cancellations, mark_reconciled, recompute_order,
                                is_order_active, observation_identifiers,
                                observation_identity_valid, reconcile_pending)


def document(algo=False, basket=False):
    request = {'client_order_id': 'client', 'account_id': 'acct', 'order_type': 'SINGLE',
               'symbol': '510300.SH', 'side': 'BUY', 'quantity': 100,
               'execution': {'type': 'SMART' if algo else 'DIRECT'}}
    if basket:
        request.update(order_type='BASKET', items=[{'item_id': 'a', 'symbol': '510300.SH', 'side': 'BUY', 'quantity': 100},
                                                 {'item_id': 'b', 'symbol': '159001.SZ', 'side': 'SELL', 'quantity': 200}])
    return new_order_document(request)


def order(oid='o1', status=50, filled=0, quantity=100, symbol='510300', side=48, market='SH'):
    return {'m_strOrderSysID': oid, 'm_nOrderStatus': status, 'm_nVolumeTotalOriginal': quantity,
            'm_nVolumeTraded': filled, 'm_strInstrumentID': symbol, 'm_nOffsetFlag': side,
            'm_strExchangeID': market, 'm_strInsertDate': '20260925'}


def deal(tid='f1', quantity=40, amount='400', oid='o1'):
    return {'m_strTradeID': tid, 'm_nVolume': quantity, 'm_dTradeAmount': amount,
            'm_strOrderSysID': oid, 'm_strInstrumentID': '510300', 'm_nOffsetFlag': 48,
            'm_strExchangeID': 'SH', 'm_strTradeDate': '20260925'}


def observe(doc, kind, raw):
    return apply_observation(doc, kind, raw, 'callback', '2026-09-25T10:00:00+00:00')


class StateTests(unittest.TestCase):
    def test_container_valued_qmt_identity_is_evidence_without_child_record(self):
        examples = (
            ('order', dict(order(), m_strExchangeID=['SH']), 'qmt_orders'),
            ('order', dict(order(), m_strInsertDate={'day': '20260925'}), 'qmt_orders'),
            ('order', dict(order(), m_nOffsetFlag=['BUY']), 'qmt_orders'),
            ('task', {'m_nTaskId': 5, 'm_eStatus': 3, 'market': ['SH']}, 'qmt_tasks'),
            ('deal', dict(deal(), m_strExchangeID=['SH']), 'fills'))
        for kind, raw, field in examples:
            with self.subTest(kind=kind, field=field, raw=raw):
                doc = document()
                self.assertFalse(observation_identity_valid(kind, raw))
                self.assertTrue(observe(doc, kind, raw))
                self.assertEqual(doc[field], [])
                self.assertEqual(doc['unassociated_evidence'][0]['reason'],
                                 'INVALID_OBSERVATION_IDENTITY')
                self.assertEqual(doc['unassociated_evidence'][0]['raw'], raw)

    def test_integer_native_qmt_identity_still_normalizes(self):
        doc = document()
        raw = order(12345)
        self.assertTrue(observation_identity_valid('order', raw))
        self.assertEqual(observation_identifiers('order', raw)['qmt_order_id'], '12345')
        observe(doc, 'order', raw)
        self.assertEqual(doc['qmt_orders'][0]['qmt_order_id'], '12345')
        self.assertFalse(doc.get('unassociated_evidence'))

    def test_new_child_records_have_stable_uuids_and_creation_times(self):
        doc = document(basket=True)
        item_ids = [item['record_id'] for item in doc['items']]
        self.assertEqual(len(set(item_ids)), 2)
        for item in doc['items']:
            self.assertEqual(str(uuid.UUID(item['record_id'])), item['record_id'])
            self.assertEqual(item['created_at'], doc['created_at'])

        task = {'m_nTaskId': 5, 'm_eStatus': 3}
        raw_order = order()
        del raw_order['m_strInsertDate']
        observe(doc, 'task', task)
        observe(doc, 'order', raw_order)
        observe(doc, 'deal', deal())
        apply_cancel_request(doc, {'cancel_request_id': 'c1'})
        initial = {field: (doc[field][0]['record_id'], doc[field][0]['created_at'])
                   for field in ('qmt_tasks', 'qmt_orders', 'fills', 'cancel_requests')}
        self.assertEqual(len(set(item_ids + [value[0] for value in initial.values()])), 6)
        for record_id, created_at in initial.values():
            self.assertEqual(str(uuid.UUID(record_id)), record_id)
            self.assertNotEqual(created_at, '2026-09-25T10:00:00+00:00')

        observe(doc, 'task', task)
        observe(doc, 'order', order())  # Complete a previously missing trading day.
        observe(doc, 'deal', deal())
        apply_cancel_request(doc, {'cancel_request_id': 'c1'})
        for field, metadata in initial.items():
            self.assertEqual((doc[field][0]['record_id'], doc[field][0]['created_at']), metadata)
        self.assertEqual(len(doc['qmt_orders']), 1)

    def test_public_responses_hide_only_new_child_metadata(self):
        doc = document()
        raw = order()
        raw['record_id'] = 'broker-provided'
        raw['created_at'] = 'broker-provided-time'
        observe(doc, 'order', raw)
        observe(doc, 'deal', deal())
        observe(doc, 'task', {'m_nTaskId': 5, 'm_eStatus': 3})
        apply_cancel_request(doc, {'cancel_request_id': 'c1'})
        original = copy.deepcopy(doc)
        result = public_order(doc)
        self.assertEqual(result['created_at'], doc['created_at'])
        for field in ('items', 'qmt_tasks', 'qmt_orders', 'fills', 'cancel_requests'):
            self.assertNotIn('record_id', result[field][0])
        for field in ('items', 'qmt_tasks', 'qmt_orders', 'fills'):
            self.assertNotIn('created_at', result[field][0])
        self.assertEqual(result['cancel_requests'][0]['created_at'], doc['cancel_requests'][0]['created_at'])
        self.assertEqual(result['qmt_orders'][0]['raw']['record_id'], 'broker-provided')
        self.assertEqual(result['qmt_orders'][0]['raw']['created_at'], 'broker-provided-time')
        cancel = cancel_response(doc, 'c1')
        self.assertNotIn('record_id', cancel)
        self.assertEqual(cancel['created_at'], doc['cancel_requests'][0]['created_at'])
        self.assertEqual(doc, original)

    def test_record_metadata_helper_assigns_new_uuid_and_time(self):
        first, second = new_record_metadata(), new_record_metadata()
        self.assertNotEqual(first['record_id'], second['record_id'])
        self.assertEqual(str(uuid.UUID(first['record_id'])), first['record_id'])
        self.assertTrue(first['created_at'].endswith('+00:00'))

    def test_reconcile_pending_enters_exits_and_reopens_on_late_fact(self):
        doc = document()
        self.assertFalse(reconcile_pending(doc))
        doc['submission_status'] = 'SUBMITTING'
        recompute_order(doc)
        self.assertTrue(doc['reconcile_pending'])
        observe(doc, 'order', order(status=56, filled=100))
        self.assertTrue(doc['reconcile_pending'])
        observe(doc, 'deal', deal(quantity=100, amount='1000'))
        mark_reconciled(doc, complete=True)
        self.assertEqual(doc['execution_status'], 'FILLED')
        self.assertFalse(doc['reconcile_pending'])
        observe(doc, 'order', order(oid='o2', status=50))
        self.assertTrue(doc['reconcile_pending'])
        self.assertTrue(doc['reconciliation_complete'] is False)
        observe(doc, 'order', order(oid='o2', status=50))
        self.assertTrue(doc['reconcile_pending'])

    def test_incomplete_reconcile_does_not_stamp_success(self):
        doc = document()
        doc['submission_status'] = 'UNKNOWN'
        mark_reconciled(doc, complete=False)
        self.assertIsNone(doc['last_reconciled_at'])
        self.assertTrue(doc['reconcile_pending'])

    def test_failed_checkpoints_preserve_confirmed_terminal_facts(self):
        cases = (('REJECTED', 57, 0), ('CANCELLED', 54, 0),
                 ('PARTIALLY_CANCELLED', 53, 40), ('FILLED', 56, 100))
        for expected, native_status, filled in cases:
            doc = document()
            if filled:
                observe(doc, 'deal', deal(quantity=filled, amount=str(filled * 10)))
            observe(doc, 'order', order(status=native_status, filled=filled))
            mark_reconciled(doc, now='2026-09-25T10:00:00+00:00')
            self.assertEqual(doc['execution_status'], expected)
            self.assertNotIn('terminal_facts_fingerprint', public_order(doc))
            for minute in ('01', '02'):
                mark_reconciled(doc, complete=False, now='2026-09-25T10:%s:00+00:00' % minute)
                self.assertEqual(doc['execution_status'], expected)
                self.assertEqual(doc['items'][0]['execution_status'], expected)
                self.assertEqual(doc['sync_status'], 'INCOMPLETE')
                self.assertFalse(doc['reconciliation_complete'])
                self.assertTrue(doc['reconcile_pending'])
                self.assertEqual(doc['last_reconciled_at'], '2026-09-25T10:00:00+00:00')
                self.assertFalse(recompute_order(doc))
                self.assertEqual(doc['execution_status'], expected)

    def test_failed_checkpoint_preserves_each_terminal_basket_item(self):
        doc = document(basket=True)
        observe(doc, 'order', order(status=54))
        observe(doc, 'order', order('o2', status=57, quantity=200,
                                    symbol='159001', side=49, market='SZ'))
        mark_reconciled(doc)
        self.assertEqual([item['execution_status'] for item in doc['items']], ['CANCELLED', 'REJECTED'])
        mark_reconciled(doc, complete=False)
        recompute_order(doc)
        self.assertEqual([item['execution_status'] for item in doc['items']], ['CANCELLED', 'REJECTED'])
        self.assertEqual(doc['execution_status'], 'CANCELLED')

    def test_failed_checkpoint_preserves_legacy_confirmed_terminal(self):
        doc = document()
        observe(doc, 'order', order(status=57))
        mark_reconciled(doc)
        doc.pop('terminal_facts_fingerprint')
        mark_reconciled(doc, complete=False)
        self.assertEqual(doc['execution_status'], 'REJECTED')
        self.assertEqual(doc['items'][0]['execution_status'], 'REJECTED')
        self.assertEqual(doc['sync_status'], 'INCOMPLETE')

    def test_failed_checkpoint_keeps_terminal_item_in_active_basket(self):
        doc = document(basket=True)
        observe(doc, 'order', order(status=54))
        observe(doc, 'order', order('o2', quantity=200,
                                    symbol='159001', side=49, market='SZ'))
        mark_reconciled(doc)
        self.assertEqual([item['execution_status'] for item in doc['items']], ['CANCELLED', 'WORKING'])
        doc.pop('terminal_facts_fingerprint')
        mark_reconciled(doc, complete=False)
        recompute_order(doc)
        self.assertEqual([item['execution_status'] for item in doc['items']], ['CANCELLED', 'WORKING'])
        self.assertEqual(doc['execution_status'], 'WORKING')
        self.assertTrue(doc['reconcile_pending'])

    def test_new_fact_after_failed_checkpoint_reopens_terminal_decision(self):
        for kind, raw, expected in (
                ('deal', deal(quantity=40), 'INCOMPLETE'),
                ('order', order('late'), 'WORKING'),
                ('error', {'message': 'late error'}, 'INCOMPLETE')):
            doc = document()
            observe(doc, 'order', order(status=54))
            mark_reconciled(doc)
            mark_reconciled(doc, complete=False)
            observe(doc, kind, raw)
            self.assertEqual(doc['execution_status'], expected)
            self.assertTrue(doc['reconcile_pending'])
            self.assertFalse(recompute_order(doc))
            self.assertEqual(doc['execution_status'], expected)
            if kind == 'deal':
                mark_reconciled(doc)
                self.assertEqual(doc['execution_status'], 'PARTIALLY_CANCELLED')

    def test_failed_checkpoint_does_not_confirm_unreconciled_terminal_child(self):
        doc = document()
        observe(doc, 'order', order(status=54))
        self.assertEqual(doc['execution_status'], 'INCOMPLETE')
        mark_reconciled(doc, complete=False)
        self.assertEqual(doc['execution_status'], 'INCOMPLETE')
        self.assertIsNone(doc['last_reconciled_at'])

    def test_late_error_before_failed_checkpoint_reopens_terminal(self):
        doc = document()
        observe(doc, 'order', order(status=54))
        mark_reconciled(doc)
        observe(doc, 'error', {'message': 'late error'})
        self.assertFalse(doc['reconciliation_complete'])
        self.assertEqual(doc['execution_status'], 'INCOMPLETE')
        mark_reconciled(doc, complete=False)
        self.assertEqual(doc['execution_status'], 'INCOMPLETE')

    def test_late_fill_identity_gap_overrides_preserved_terminal(self):
        doc = document()
        observe(doc, 'order', order(status=54))
        mark_reconciled(doc)
        mark_reconciled(doc, complete=False)
        raw = deal()
        del raw['m_strTradeID']
        observe(doc, 'deal', raw)
        self.assertEqual(doc['execution_status'], 'INCOMPLETE')
        self.assertEqual(doc['sync_status'], 'INCOMPLETE')
        self.assertTrue(doc['unassociated_evidence'])
        self.assertTrue(doc['reconcile_pending'])

    def test_failed_checkpoint_does_not_finish_running_algorithm(self):
        doc = document(algo=True)
        observe(doc, 'task', {'m_nTaskId': 5, 'm_eStatus': 3})
        observe(doc, 'order', order(status=54))
        mark_reconciled(doc)
        self.assertNotIn(doc['execution_status'], ('CANCELLED', 'PARTIALLY_CANCELLED', 'FILLED'))
        mark_reconciled(doc, complete=False)
        self.assertNotIn(doc['execution_status'], ('CANCELLED', 'PARTIALLY_CANCELLED', 'FILLED'))
        self.assertTrue(doc['reconcile_pending'])

    def test_queued_cancel_is_local_and_never_dispatches(self):
        doc = document()
        record, status = apply_cancel_request(doc, {'cancel_request_id': 'c1'})
        self.assertEqual(status, 200)
        self.assertEqual(record['status'], 'CONFIRMED')
        self.assertEqual(doc['submission_status'], 'CANCELLED_LOCAL')
        self.assertEqual(doc['execution_status'], 'NOT_STARTED')
        self.assertFalse(is_order_active(doc))
        self.assertEqual(pending_cancellations(doc), [])
        self.assertEqual(doc['cancelled_quantity'], 0)

    def test_inflight_cancel_waits_for_identity_and_coalesces(self):
        doc = document()
        doc['submission_status'] = 'SUBMITTING'
        apply_cancel_request(doc, {'cancel_request_id': 'c1'})
        record, _ = apply_cancel_request(doc, {'cancel_request_id': 'c2'})
        self.assertEqual(record['canonical_cancel_request_id'], 'c1')
        self.assertEqual(doc['cancel_status'], 'WAITING_QMT_ID')
        self.assertEqual(pending_cancellations(doc), [])
        observe(doc, 'order', order())
        self.assertEqual(pending_cancellations(doc)[0]['target_id'], 'o1')
        self.assertEqual(pending_cancellations(doc)[0]['cancel_request_id'], 'c1')

    def test_cancel_identity_conflict_and_replay(self):
        doc = document()
        apply_cancel_request(doc, {'cancel_request_id': 'c1', 'reason': 'a'})
        _, code = apply_cancel_request(doc, {'cancel_request_id': 'c1', 'reason': 'a'})
        self.assertEqual(code, 200)
        with self.assertRaises(OrderError) as caught:
            apply_cancel_request(doc, {'cancel_request_id': 'c1', 'reason': 'b'})
        self.assertEqual(caught.exception.status, 409)
        self.assertTrue(cancel_response(doc, 'c1', True)['replayed'])
        result = cancel_response(doc, 'c1')
        self.assertEqual({key: result[key] for key in ('client_order_id', 'account_id', 'submission_status', 'execution_status')},
                         {'client_order_id': 'client', 'account_id': 'acct', 'submission_status': 'CANCELLED_LOCAL', 'execution_status': 'NOT_STARTED'})

    def test_unknown_cancel_is_never_reissued_even_with_alias(self):
        doc = document()
        observe(doc, 'order', order())
        apply_cancel_request(doc, {'cancel_request_id': 'c1'})
        doc['attempts'].append({'kind': 'CANCEL_ORDER', 'target_id': 'o1', 'cancel_request_id': 'c1', 'status': 'UNKNOWN'})
        recompute_order(doc)
        apply_cancel_request(doc, {'cancel_request_id': 'c2'})
        self.assertEqual(doc['cancel_status'], 'UNKNOWN')
        self.assertEqual(pending_cancellations(doc), [])

    def test_explicit_cancel_failure_allows_new_attempt_only_new_id(self):
        doc = document()
        observe(doc, 'order', order())
        apply_cancel_request(doc, {'cancel_request_id': 'c1'})
        doc['attempts'].append({'kind': 'CANCEL_ORDER', 'target_id': 'o1', 'cancel_request_id': 'c1', 'status': 'REJECTED'})
        recompute_order(doc)
        self.assertEqual(doc['cancel_status'], 'REJECTED')
        self.assertEqual(pending_cancellations(doc), [])
        apply_cancel_request(doc, {'cancel_request_id': 'c2'})
        self.assertEqual(pending_cancellations(doc)[0]['cancel_request_id'], 'c2')

    def test_task_first_then_children_and_late_child(self):
        doc = document(algo=True)
        observe(doc, 'task', {'m_nTaskId': 5, 'm_eStatus': 3})
        observe(doc, 'order', order())
        apply_cancel_request(doc, {'cancel_request_id': 'c1'})
        self.assertEqual([a['kind'] for a in pending_cancellations(doc)], ['CANCEL_TASK'])
        observe(doc, 'task', {'m_nTaskId': 5, 'm_eStatus': 8})
        self.assertEqual([a['kind'] for a in pending_cancellations(doc)], ['CANCEL_ORDER'])
        observe(doc, 'order', order(status=54))
        self.assertNotEqual(doc['cancel_status'], 'CONFIRMED')
        mark_reconciled(doc)
        self.assertEqual(doc['cancel_status'], 'CONFIRMED')
        observe(doc, 'order', order('o2'))
        self.assertNotEqual(doc['cancel_status'], 'CONFIRMED')
        self.assertEqual(pending_cancellations(doc)[0]['target_id'], 'o2')
        self.assertTrue(is_order_active(doc))

    def test_algorithm_with_missing_task_id_never_cancels_children_first(self):
        doc = document(algo=True)
        observe(doc, 'order', order())
        apply_cancel_request(doc, {'cancel_request_id': 'c1'})
        self.assertEqual(pending_cancellations(doc), [])

    def test_task_completed_is_not_parent_filled(self):
        doc = document(algo=True)
        observe(doc, 'task', {'m_nTaskId': 5, 'm_eStatus': 7, 'm_nBusinessNum': 100})
        mark_reconciled(doc)
        self.assertEqual(doc['execution_status'], 'INCOMPLETE')
        self.assertEqual(doc['filled_quantity'], 0)
        self.assertEqual(doc['cancelled_quantity'], 0)

    def test_fills_deduplicate_and_late_fill_corrects_terminal(self):
        doc = document()
        observe(doc, 'order', order(status=54))
        mark_reconciled(doc)
        self.assertEqual(doc['execution_status'], 'CANCELLED')
        observe(doc, 'deal', deal(quantity=100, amount='1000'))
        self.assertEqual(doc['execution_status'], 'FILLED')
        self.assertFalse(observe(doc, 'deal', deal(quantity=100, amount='1000')))
        observe(doc, 'order', order(status=50))
        self.assertEqual(doc['filled_quantity'], 100)
        self.assertEqual(doc['execution_status'], 'FILLED')
        self.assertEqual(doc['qmt_orders'][0]['status'], 'FILLED')

    def test_out_of_order_partial_cancel_does_not_revive(self):
        doc = document()
        observe(doc, 'deal', deal())
        observe(doc, 'order', order(status=53, filled=40))
        observe(doc, 'order', order(status=50, filled=0))
        mark_reconciled(doc)
        self.assertEqual(doc['execution_status'], 'PARTIALLY_CANCELLED')
        self.assertEqual(doc['filled_quantity'], 40)
        self.assertEqual(doc['cancelled_quantity'], 60)
        self.assertEqual(doc['open_quantity'], 0)

    def test_same_price_quantity_different_trade_ids_are_distinct(self):
        doc = document()
        observe(doc, 'deal', deal('f1'))
        observe(doc, 'deal', deal('f2'))
        self.assertEqual(doc['filled_quantity'], 80)
        raw = deal('f1')
        raw['m_strTradeDate'] = '20260926'
        observe(doc, 'deal', raw)
        self.assertEqual(doc['filled_quantity'], 120)

    def test_missing_or_conflicting_fill_identity_retains_evidence(self):
        doc = document()
        raw = deal()
        del raw['m_strTradeID']
        observe(doc, 'deal', raw)
        observe(doc, 'deal', raw)
        self.assertEqual(len(doc['unassociated_evidence']), 1)
        self.assertEqual(doc['filled_quantity'], 0)
        observe(doc, 'deal', deal())
        observe(doc, 'deal', deal(amount='401'))
        self.assertEqual(doc['filled_amount'], '400')
        mark_reconciled(doc)
        self.assertEqual(doc['sync_status'], 'INCOMPLETE')
        self.assertEqual(doc['execution_status'], 'INCOMPLETE')

    def test_order_cumulative_volume_is_not_synthetic_fill(self):
        doc = document()
        observe(doc, 'order', order(status=56, filled=100))
        mark_reconciled(doc)
        self.assertEqual(doc['filled_quantity'], 0)
        self.assertEqual(doc['execution_status'], 'INCOMPLETE')
        self.assertEqual(doc['sync_status'], 'INCOMPLETE')
        self.assertTrue(is_order_active(doc))

    def test_basket_does_not_sum_quantities_across_symbols(self):
        doc = document(basket=True)
        observe(doc, 'deal', deal(quantity=100, amount='1000'))
        self.assertIsNone(doc['filled_quantity'])
        self.assertEqual([i['filled_quantity'] for i in doc['items']], [100, 0])
        self.assertNotEqual(doc['execution_status'], 'FILLED')

    def test_native_stock_side_uses_offset_not_direction(self):
        raw = order(side=49, market='SZ', symbol='159001')
        raw['m_nDirection'] = 48
        ids = observation_identifiers('order', raw)
        self.assertEqual(ids['side'], 'SELL')
        self.assertEqual(ids['symbol'], '159001.SZ')

    def test_recompute_and_identical_observation_are_idempotent(self):
        doc = document()
        observe(doc, 'order', order())
        self.assertFalse(observe(doc, 'order', order()))
        self.assertFalse(recompute_order(doc))
        snapshot = copy.deepcopy(doc)
        pending_cancellations(doc)
        self.assertEqual(doc, snapshot)

    def test_missing_order_day_blocks_complete_until_identity_arrives(self):
        doc = document()
        raw = order(status=54)
        del raw['m_strInsertDate']
        observe(doc, 'order', raw)
        mark_reconciled(doc)
        self.assertEqual(doc['sync_status'], 'INCOMPLETE')
        observe(doc, 'order', order(status=54))
        mark_reconciled(doc)
        self.assertEqual(doc['sync_status'], 'COMPLETE')

    def test_nonfinite_fill_amount_is_evidence_not_money(self):
        for amount in ('NaN', 'Infinity', 'invalid', '-1'):
            doc = document()
            observe(doc, 'deal', deal(amount=amount))
            self.assertEqual(doc['filled_quantity'], 0)
            self.assertEqual(doc['sync_status'], 'INCOMPLETE')

    def test_native_cancel_rejection_resolves_unknown_attempt(self):
        doc = document()
        observe(doc, 'order', order())
        apply_cancel_request(doc, {'cancel_request_id': 'c1'})
        doc['attempts'].append({'kind': 'CANCEL_ORDER', 'target_id': 'o1', 'cancel_request_id': 'c1', 'status': 'UNKNOWN'})
        raw = order()
        raw['m_nOrderSubmitStatus'] = 53
        observe(doc, 'order', raw)
        self.assertEqual(doc['cancel_status'], 'REJECTED')
        apply_cancel_request(doc, {'cancel_request_id': 'c2'})
        self.assertEqual(pending_cancellations(doc)[0]['cancel_request_id'], 'c2')

    def test_deadline_expires_only_unsubmitted_work(self):
        doc = document()
        doc['submit_before'] = '2026-09-25T10:00:00+00:00'
        recompute_order(doc, '2026-09-25T10:00:00+00:00')
        self.assertEqual(doc['submission_status'], 'EXPIRED')
        self.assertFalse(is_order_active(doc))
        _, status = apply_cancel_request(doc, {'cancel_request_id': 'expired-cancel'})
        self.assertEqual(status, 200)
        self.assertEqual(doc['cancel_status'], 'NOT_NEEDED')
        doc['submission_status'] = 'UNKNOWN'
        recompute_order(doc, '2026-09-25T11:00:00+00:00')
        self.assertEqual(doc['submission_status'], 'UNKNOWN')

    def test_confirmed_target_does_not_mask_other_target_cancel_failure(self):
        doc = document()
        observe(doc, 'order', order('o1', quantity=50))
        observe(doc, 'order', order('o2', quantity=50))
        apply_cancel_request(doc, {'cancel_request_id': 'c1'})
        doc['attempts'].extend([
            {'kind': 'CANCEL_ORDER', 'target_id': 'o1', 'cancel_request_id': 'c1', 'status': 'RETURNED'},
            {'kind': 'CANCEL_ORDER', 'target_id': 'o2', 'cancel_request_id': 'c1', 'status': 'REJECTED'}])
        observe(doc, 'order', order('o1', status=54, quantity=50))
        self.assertEqual(doc['cancel_status'], 'REJECTED')
        apply_cancel_request(doc, {'cancel_request_id': 'c2'})
        self.assertEqual([a['target_id'] for a in pending_cancellations(doc)], ['o2'])

    def test_filled_target_never_hides_live_excess_child(self):
        doc = document()
        observe(doc, 'order', order(quantity=200, filled=100))
        observe(doc, 'deal', deal(quantity=100, amount='1000'))
        apply_cancel_request(doc, {'cancel_request_id': 'c1'})
        mark_reconciled(doc)
        self.assertEqual(doc['execution_status'], 'PARTIALLY_FILLED')
        self.assertEqual(doc['open_quantity'], 100)
        self.assertEqual(doc['cancel_status'], 'REQUESTED')
        self.assertEqual(pending_cancellations(doc)[0]['target_id'], 'o1')
        self.assertTrue(is_order_active(doc))

    def test_filled_target_still_cancels_running_algorithm(self):
        doc = document(algo=True)
        observe(doc, 'task', {'m_nTaskId': 5, 'm_eStatus': 3})
        observe(doc, 'order', order(status=56, filled=100))
        observe(doc, 'deal', deal(quantity=100, amount='1000'))
        mark_reconciled(doc)
        apply_cancel_request(doc, {'cancel_request_id': 'c1'})
        self.assertNotEqual(doc['execution_status'], 'FILLED')
        self.assertEqual(pending_cancellations(doc)[0]['kind'], 'CANCEL_TASK')
        observe(doc, 'task', {'m_nTaskId': 5, 'm_eStatus': 8})
        self.assertNotEqual(doc['cancel_status'], 'NOT_NEEDED')
        mark_reconciled(doc)
        self.assertEqual(doc['cancel_status'], 'NOT_NEEDED')

    def test_aborted_cancel_can_resume_same_intent_and_alias(self):
        for algorithm in (False, True):
            doc = document(algo=algorithm)
            observe(doc, 'order', order())
            if algorithm:
                observe(doc, 'task', {'m_nTaskId': 5, 'm_eStatus': 3})
            apply_cancel_request(doc, {'cancel_request_id': 'c1'})
            action = pending_cancellations(doc)[0]
            doc['attempts'].append(dict(action, status='ABORTED_NO_CALL'))
            recompute_order(doc)
            self.assertEqual(pending_cancellations(doc), [action])
            apply_cancel_request(doc, {'cancel_request_id': 'c2'})
            self.assertEqual(pending_cancellations(doc), [action])
            # 续派一旦进入未知结果，旧ABORTED记录不能放行第三次调用。
            doc['attempts'].append(dict(action, status='UNKNOWN'))
            recompute_order(doc)
            self.assertEqual(pending_cancellations(doc), [])

    def test_direct_amount_fills_after_complete_reconciliation(self):
        doc = document()
        doc['request'].pop('quantity')
        doc['request']['amount'] = '1000'
        doc['requested_quantity'] = None
        doc['requested_amount'] = '1000'
        doc['items'][0].update(requested_quantity=None, requested_amount='1000')
        observe(doc, 'order', order(status=56, filled=100))
        observe(doc, 'deal', deal(quantity=100, amount='990'))
        self.assertEqual(doc['execution_status'], 'INCOMPLETE')
        mark_reconciled(doc)
        self.assertEqual(doc['execution_status'], 'FILLED')
        self.assertEqual(doc['filled_amount'], '990')
        self.assertFalse(is_order_active(doc))
        observe(doc, 'order', order('late', quantity=100))
        self.assertNotEqual(doc['execution_status'], 'FILLED')
        self.assertTrue(is_order_active(doc))

    def test_direct_amount_needs_stable_fills_not_only_filled_order_status(self):
        doc = document()
        doc['items'][0].update(requested_quantity=None, requested_amount='1000')
        observe(doc, 'order', order(status=56, filled=100))
        mark_reconciled(doc)
        self.assertEqual(doc['execution_status'], 'INCOMPLETE')
        self.assertTrue(is_order_active(doc))
        self.assertEqual(doc['filled_quantity'], 0)

    def test_algorithm_amount_task_completion_does_not_prove_target_filled(self):
        doc = document(algo=True)
        doc['items'][0].update(requested_quantity=None, requested_amount='1000')
        observe(doc, 'task', {'m_nTaskId': 5, 'm_eStatus': 7})
        observe(doc, 'order', order(status=56, filled=100))
        observe(doc, 'deal', deal(quantity=100, amount='990'))
        mark_reconciled(doc)
        self.assertEqual(doc['execution_status'], 'INCOMPLETE')
        self.assertFalse(is_order_active(doc))

    def test_completed_underfilled_algorithm_can_finish_without_inventing_fills(self):
        doc = document(algo=True, basket=True)
        observe(doc, 'task', {'m_nTaskId': 5, 'm_eStatus': 7})
        self.assertTrue(is_order_active(doc))
        self.assertFalse(doc['basket_cleanup_eligible'])
        mark_reconciled(doc)
        self.assertEqual(doc['execution_status'], 'INCOMPLETE')
        self.assertEqual(doc['sync_status'], 'COMPLETE')
        self.assertFalse(is_order_active(doc))
        self.assertTrue(doc['basket_cleanup_eligible'])
        self.assertEqual([item['filled_quantity'] for item in doc['items']], [0, 0])
        observe(doc, 'order', order())
        self.assertTrue(is_order_active(doc))
        self.assertFalse(doc['basket_cleanup_eligible'])

    def test_completed_task_with_missing_fill_evidence_cannot_finish_or_clean(self):
        doc = document(algo=True, basket=True)
        observe(doc, 'task', {'m_nTaskId': 5, 'm_eStatus': 7})
        observe(doc, 'order', order(status=56, filled=100))
        mark_reconciled(doc)
        self.assertEqual(doc['execution_status'], 'INCOMPLETE')
        self.assertEqual(doc['sync_status'], 'INCOMPLETE')
        self.assertTrue(is_order_active(doc))
        self.assertFalse(doc['basket_cleanup_eligible'])

    def test_filled_native_status_without_trade_volume_does_not_mask_gap(self):
        doc = document(algo=True)
        observe(doc, 'task', {'m_nTaskId': 5, 'm_eStatus': 7})
        observe(doc, 'order', order(status=56, filled=0))
        mark_reconciled(doc)
        self.assertEqual(doc['sync_status'], 'INCOMPLETE')
        self.assertTrue(is_order_active(doc))

    def test_local_unsent_terminal_sets_sync_complete_without_hiding_evidence_gaps(self):
        from order_bridge.state import recompute_order as ob_recompute

        for recompute in (recompute_order, ob_recompute):
            for status in ('EXPIRED', 'CANCELLED_LOCAL'):
                doc = document()
                doc['submission_status'] = status
                recompute(doc, '2026-09-25T10:00:00+00:00')
                self.assertTrue(doc['reconciliation_complete'])
                self.assertEqual(doc['sync_status'], 'COMPLETE')
                self.assertFalse(reconcile_pending(doc))

            gapped = document()
            gapped['submission_status'] = 'EXPIRED'
            gapped['unassociated_evidence'] = [{'raw': 'unlinked'}]
            recompute(gapped, '2026-09-25T10:00:00+00:00')
            self.assertEqual(gapped['sync_status'], 'INCOMPLETE')

            # REJECTED from SUBMITTING / error callback or active SUBMIT attempt never auto-completes.
            rejected_from_submit = document()
            rejected_from_submit['submission_status'] = 'SUBMITTING'
            rejected_from_submit['attempts'].append({'kind': 'SUBMIT', 'status': 'CALLING'})
            apply_observation(rejected_from_submit, 'error', {'m_nErrorID': -1}, 'callback')
            recompute(rejected_from_submit, '2026-09-25T10:00:00+00:00')
            self.assertEqual(rejected_from_submit['submission_status'], 'REJECTED')
            self.assertFalse(rejected_from_submit['reconciliation_complete'])
            self.assertEqual(rejected_from_submit['sync_status'], 'INCOMPLETE')

            # EXPIRED with reconcile_requested=True or failed reconciliation stays INCOMPLETE.
            req_doc = document()
            req_doc['submission_status'] = 'EXPIRED'
            req_doc['reconcile_requested'] = True
            recompute(req_doc, '2026-09-25T10:00:00+00:00')
            self.assertFalse(bool(req_doc.get('reconciliation_complete')))
            self.assertEqual(req_doc['sync_status'], 'INCOMPLETE')

            failed_reconcile = document()
            failed_reconcile['submission_status'] = 'EXPIRED'
            mark_reconciled(failed_reconcile, complete=False, now='2026-09-25T10:00:00+00:00')
            self.assertFalse(failed_reconcile['reconciliation_complete'])
            self.assertEqual(failed_reconcile['sync_status'], 'INCOMPLETE')

    def test_fast_reconcile_coalesces_at_200ms_and_enforces_1s_cooldown(self):
        import queue
        import threading
        from types import SimpleNamespace
        from order_bridge.background import OrderBackground as ObWorker
        from service.ipc_bridge.order.background import OrderBackground as IpcWorker

        for worker_cls in (IpcWorker, ObWorker):
            now_box = [0.1]
            r = SimpleNamespace(
                clock=lambda box=now_box: box[0],
                stop_event=threading.Event(),
                observations=queue.Queue(),
                admission_lock=threading.Lock(),
                logger=lambda *a, **kw: None,
                repo=None,
                settings={'reconcile_interval_seconds': 30.0, 'reconcile_batch_size': 100},
            )
            w = worker_cls(r)
            w.next_round = 30.0
            pending_doc = {'reconcile_pending': True, 'submission_status': 'CONFIRMED', 'execution_status': 'FILLED', 'sync_status': 'INCOMPLETE'}
            # Startup with last_fast_reconcile_at=None does not delay to 1.0s.
            w._schedule_fast_reconcile(pending_doc)
            self.assertAlmostEqual(w.next_round, 0.3)
            if hasattr(w, 'wake_event'):
                self.assertTrue(w.wake_event.is_set())

            now_box[0] = 100.0
            w.next_round = 130.0
            w.last_fast_reconcile_at = 50.0
            w._schedule_fast_reconcile(pending_doc)
            self.assertAlmostEqual(w.next_round, 100.2)

            # A second burst fill 50ms later coalesces into the same 100.2 round.
            now_box[0] = 100.05
            w._schedule_fast_reconcile(pending_doc)
            self.assertAlmostEqual(w.next_round, 100.2)

            # Respect 1.0s minimum cooldown after a completed round.
            w.last_fast_reconcile_at = 100.2
            w.next_round = 130.2
            now_box[0] = 100.25
            w._schedule_fast_reconcile(pending_doc)
            self.assertAlmostEqual(w.next_round, 101.2)

            # Backwards clock jump does not lock out fast reconcile.
            w.last_fast_reconcile_at = 500.0
            w.next_round = 40.0
            now_box[0] = 10.0
            w._schedule_fast_reconcile(pending_doc)
            self.assertAlmostEqual(w.next_round, 10.2)

            # Mid-round arrival defers fast follow-up until round finishes.
            w.round = {'id': 'r1'}
            w._schedule_fast_reconcile(pending_doc)
            self.assertTrue(w.fast_reconcile_requested)

            # _merge path bumps fact_version and resets reconcile_due_at so fast round picks it up.
            captured = {}

            def fake_update_order(order_id, event_type, mutator):
                row = document()
                row.update(
                    order_id=order_id,
                    submission_status='CONFIRMED',
                    fact_version=4,
                    reconcile_due_at='2099-01-01T00:00:00+00:00',
                    attempts=[{'attempt_id': 'tok-1', 'kind': 'CANCEL_ORDER', 'status': 'CALLING'}],
                )
                mutator(row)
                captured['row'] = row
                return row

            w.round = None
            w.next_round = 50.0
            w.last_fast_reconcile_at = 0.0
            r.repo = SimpleNamespace(update_order=fake_update_order)
            w.pending.add(('cancel', 'ord-1'))
            w._merge({
                'kind': 'cancel',
                'status': 'RETURNED',
                'value': True,
                'token': 'tok-1',
                'pending_key': ('cancel', 'ord-1'),
                'document': {'order_id': 'ord-1', 'client_order_id': 'client'},
            })
            self.assertEqual(captured['row']['fact_version'], 5)
            self.assertEqual(captured['row']['reconcile_due_at'], '1970-01-01T00:00:00+00:00')
            self.assertTrue(captured['row']['reconcile_priority'])
            self.assertAlmostEqual(w.next_round, 10.2)


if __name__ == '__main__':
    unittest.main()
