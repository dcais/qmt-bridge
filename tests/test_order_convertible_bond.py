# -*- coding: utf-8 -*-
"""Convertible bond (CB) contracts, unit conversion (1x/10x), state, evidence, and PG integration tests."""
import copy
import os
from pathlib import Path
import unittest
import uuid
from decimal import Decimal
from unittest.mock import Mock, patch

from order_bridge import contracts as legacy_contracts
from service.ipc_bridge.ipc_protocol import order_common
from service.ipc_bridge.ipc_protocol.order_common import (
    BROKER_UNIT_SPECS,
    CB_EXCLUDED_PREFIXES,
    CB_SUPPORTED_PREFIXES,
    OrderError,
    classify_instrument_kind,
    fingerprint,
    is_supported_cb_symbol,
    new_order_document,
    public_order,
    resolve_broker_unit_spec,
)
from service.ipc_bridge.order import contracts as ipc_contracts
from service.ipc_bridge.order import state
from service.ipc_bridge.order.evidence import evidence_sample
from service.ipc_bridge.order.repository import PostgresRepository
from service.ipc_bridge.order.runtime import OrderRuntime
from service.ipc_bridge.qmt_runtime.order.adapter import QmtAdapter
from tools import build_ipc_strategies as builder
from tools.order_schema import initialize_schema
from tools.order_terminal_repair import prove_equivalent_evidence


BRANCH_A_SH = {
    "instrument_kind": "CB",
    "external_unit": "BOND",
    "broker_submit_unit": "BOND",
    "submit_divisor": 1,
    "order_report_multiplier": 1,
    "deal_report_multiplier": 1,
    "deal_price_amount_multiplier": 1,
    "position_multiplier": 1,
}
BRANCH_B_SH = {
    "instrument_kind": "CB",
    "external_unit": "BOND",
    "broker_submit_unit": "LOT_10_BONDS",
    "submit_divisor": 10,
    "order_report_multiplier": 10,
    "deal_report_multiplier": 10,
    "deal_price_amount_multiplier": 10,
    "position_multiplier": 10,
}


def cb_payload(**overrides):
    value = {
        "client_order_id": "cb-order-1",
        "account_id": "acct-cb",
        "order_type": "SINGLE",
        "sizing_type": "QUANTITY",
        "symbol": "113050.SH",
        "side": "BUY",
        "quantity": 20,
        "price_type": "LIMIT",
        "limit_price": "118.325",
        "execution": {"type": "DIRECT"},
    }
    value.update(overrides)
    return value


class ConvertibleBondContractsTests(unittest.TestCase):
    def test_single_source_prefixes_positive_and_negative_symbols(self):
        positive = (
            "110059.SH", "111001.SH", "113050.SH", "118001.SH",
            "123018.SZ", "127015.SZ", "128039.SZ",
        )
        negative = (
            "110801.SH", "110818.SH", "118801.SH", "124001.SZ",
            "120001.SZ", "132001.SH", "204001.SH", "131810.SZ",
            "113050.SZ", "123018.SH", "110001.BJ", "123018.BJ",
        )
        for symbol in positive:
            with self.subTest(positive=symbol):
                self.assertTrue(is_supported_cb_symbol(symbol))
                self.assertEqual("CB", classify_instrument_kind(symbol))
                self.assertEqual("CB", ipc_contracts._contracts_instrument_kind(symbol))
                normalized = ipc_contracts.normalize_order(cb_payload(symbol=symbol), "acct-cb")
                self.assertEqual(symbol, normalized["symbol"])
        for symbol in negative:
            with self.subTest(negative=symbol):
                self.assertFalse(is_supported_cb_symbol(symbol))
                self.assertIsNone(classify_instrument_kind(symbol))
                with self.assertRaises(OrderError) as caught:
                    ipc_contracts.normalize_order(cb_payload(symbol=symbol), "acct-cb")
                self.assertEqual(422, caught.exception.status)
                self.assertEqual("INVALID_ORDER", caught.exception.code)
                self.assertIn("A-share/ETF/CB", str(caught.exception))

    def test_price_tick_0001_validation(self):
        for valid_price, canonical in (
            ("118", "118"),
            ("118.3", "118.3"),
            ("118.32", "118.32"),
            ("118.325", "118.325"),
            ("118.3250", "118.325"),
        ):
            with self.subTest(valid_price=valid_price):
                normalized = ipc_contracts.normalize_order(cb_payload(limit_price=valid_price), "acct-cb")
                self.assertEqual(canonical, normalized["limit_price"])
        for bad_price in ("118.3251", "118.0005", "0.0001", "100.00001"):
            with self.subTest(bad_price=bad_price), self.assertRaises(OrderError) as caught:
                ipc_contracts.normalize_order(cb_payload(limit_price=bad_price), "acct-cb")
            self.assertEqual(422, caught.exception.status)
            self.assertEqual("INVALID_ORDER", caught.exception.code)
        with self.assertRaises(OrderError) as caught:
            ipc_contracts.normalize_order(cb_payload(limit_price="0"), "acct-cb")
        self.assertEqual(400, caught.exception.status)

    def test_quantity_step_10_and_max_100000_for_both_buy_and_sell(self):
        for side in ("BUY", "SELL"):
            for valid_qty in (10, 20, 1000, 100000):
                with self.subTest(side=side, valid_qty=valid_qty):
                    normalized = ipc_contracts.normalize_order(
                        cb_payload(side=side, quantity=valid_qty), "acct-cb"
                    )
                    self.assertEqual(valid_qty, normalized["quantity"])
            for invalid_qty in (1, 5, 9, 15, 99, 100001, 100010):
                with self.subTest(side=side, invalid_qty=invalid_qty):
                    with self.assertRaises(OrderError) as caught:
                        ipc_contracts.normalize_order(
                            cb_payload(side=side, quantity=invalid_qty), "acct-cb"
                        )
                    self.assertEqual(422, caught.exception.status)
                    self.assertEqual("INVALID_ORDER", caught.exception.code)

    def test_amount_order_strict_stock_only_whitelist(self):
        for symbol in ("113050.SH", "123018.SZ", "510300.SH", "159919.SZ", "501018.SH", "161226.SZ"):
            payload = cb_payload(symbol=symbol, sizing_type="AMOUNT", amount="10000")
            payload.pop("quantity")
            with self.subTest(symbol=symbol), self.assertRaises(OrderError) as caught:
                ipc_contracts.normalize_order(payload, "acct-cb")
            self.assertEqual(422, caught.exception.status)
            self.assertIn("STOCK only", str(caught.exception))
        stock_payload = cb_payload(symbol="600000.SH", sizing_type="AMOUNT", amount="10000", limit_price="10.25")
        stock_payload.pop("quantity")
        self.assertEqual("10000", ipc_contracts.normalize_order(stock_payload, "acct-cb")["amount"])

    def test_cb_phase1_order_execution_and_price_type_gates(self):
        # Reject QUOTE
        quote_req = cb_payload(price_type="QUOTE", quote_type="LATEST")
        quote_req.pop("limit_price")
        with self.assertRaises(OrderError) as caught:
            ipc_contracts.normalize_order(quote_req, "acct-cb")
        self.assertEqual(422, caught.exception.status)

        # Reject MARKET (with and without protection_price)
        for extras in (
            {"market_type": "BEST5_IOC", "protection_price": "120.000"},
            {"market_type": "BEST5_IOC"},
        ):
            mkt_req = cb_payload(price_type="MARKET", **extras)
            mkt_req.pop("limit_price")
            with self.assertRaises(OrderError) as caught:
                ipc_contracts.normalize_order(mkt_req, "acct-cb")
            self.assertEqual(422, caught.exception.status)

        # Reject SLICED
        params = {key: 0 for key in ipc_contracts.capabilities()["executions"]["SLICED"]["required_params"]}
        params.update({"MaxOrderCount": 5, "PlaceOrderInterval": 5, "ValidTimeElapse": 60})
        sliced_req = cb_payload(execution={"type": "SLICED", "mode": "ALGO", "params": params})
        with self.assertRaises(OrderError) as caught:
            ipc_contracts.normalize_order(sliced_req, "acct-cb")
        self.assertEqual(422, caught.exception.status)

        # Reject SMART
        smart_req = cb_payload(execution={
            "type": "SMART",
            "algorithm": "VWAP",
            "start_at": "2026-12-31T10:00:00+08:00",
            "end_at": "2026-12-31T14:00:00+08:00",
            "params": {},
        })
        with self.assertRaises(OrderError) as caught:
            ipc_contracts.normalize_order(smart_req, "acct-cb")
        self.assertEqual(422, caught.exception.status)

        # Reject BASKET containing any CB symbol
        basket_req = {
            "client_order_id": "cb-basket-1",
            "account_id": "acct-cb",
            "order_type": "BASKET",
            "sizing_type": "QUANTITY",
            "items": [
                {"item_id": "s1", "symbol": "600000.SH", "side": "BUY", "quantity": 100},
                {"item_id": "cb1", "symbol": "113050.SH", "side": "BUY", "quantity": 10},
            ],
            "price_type": "QUOTE",
            "quote_type": "LATEST",
            "execution": {"type": "DIRECT"},
        }
        with self.assertRaises(OrderError) as caught:
            ipc_contracts.normalize_order(basket_req, "acct-cb")
        self.assertEqual(422, caught.exception.status)

    def test_capabilities_convertible_bond_v1_contract_and_single_source_derivation(self):
        caps = ipc_contracts.capabilities()
        self.assertEqual(
            {k: list(v) for k, v in CB_SUPPORTED_PREFIXES.items()},
            caps["supported_symbol_prefixes"]["cb"],
        )
        self.assertEqual(
            "shares (STOCK), units (ETF/LOF), or bonds (CB); broker unit conversion applied internally when required",
            caps["quantity_unit"],
        )
        cb = caps["convertible_bond_v1"]
        expected = {
            "contract_version": 1,
            "supported": True,
            "identification_mode": "PREFIX_WITH_EXCLUSIONS",
            "supported_exchanges": ["SH", "SZ"],
            "supported_prefixes": {"SH": ["110", "111", "113", "118"], "SZ": ["123", "127", "128"], "BJ": []},
            "excluded_prefixes": {"SH": ["1108", "1188"], "SZ": ["124"], "BJ": []},
            "symbol_prefixes_do_not_prove_listing": True,
            "dynamic_catalog_refresh_required": False,
            "external_quantity_unit": "BOND",
            "position_quantity_unit": "BOND",
            "fill_quantity_unit": "BOND",
            "price_tick": "0.001",
            "buy_quantity_step": 10,
            "sell_quantity_step": 10,
            "sell_odd_lot_supported": False,
            "max_single_order_quantity": 100000,
            "allowed_order_types": ["SINGLE"],
            "allowed_sizing_types": ["QUANTITY"],
            "allowed_executions": ["DIRECT"],
            "allowed_price_types": ["LIMIT"],
            "positions_evidence_normalized": True,
            "broker_unit_mapping": {
                "SH": {
                    "submit_unit": "BOND",
                    "submit_divisor": 1,
                    "order_report_multiplier": 1,
                    "deal_report_multiplier": 1,
                    "deal_price_amount_multiplier": 1,
                    "position_multiplier": 1,
                },
                "SZ": {
                    "submit_unit": "BOND",
                    "submit_divisor": 1,
                    "order_report_multiplier": 1,
                    "deal_report_multiplier": 1,
                    "deal_price_amount_multiplier": 1,
                    "position_multiplier": 1,
                },
            },
            "phase0_broker_verified": False,
        }
        self.assertEqual(expected, cb)

        # Single-source proof: patching BROKER_UNIT_SPECS dynamically updates capabilities().
        with patch.dict(BROKER_UNIT_SPECS, {("CB", "SH"): BRANCH_B_SH}):
            sh_map = ipc_contracts.capabilities()["convertible_bond_v1"]["broker_unit_mapping"]["SH"]
            self.assertEqual("LOT_10_BONDS", sh_map["submit_unit"])
            self.assertEqual(10, sh_map["submit_divisor"])
            self.assertEqual(10, sh_map["position_multiplier"])

        # Runtime GET /capabilities exposes convertible_bond_v1.
        adapter = Mock()
        adapter.available.return_value = True
        adapter.apis = {}
        runtime = OrderRuntime({}, None, "acct-cb", adapter=adapter)
        status, body = runtime.handle("capabilities", {}, "GET")
        self.assertEqual(200, status)
        self.assertEqual(expected, body["convertible_bond_v1"])

    def test_legacy_order_bridge_remains_frozen_and_rejects_cb(self):
        for symbol in ("123018.SZ", "113050.SH"):
            with self.subTest(symbol=symbol), self.assertRaises(legacy_contracts.OrderError) as caught:
                legacy_contracts.normalize_order(cb_payload(symbol=symbol), "acct-cb")
            self.assertEqual(422, caught.exception.status)
        self.assertNotIn("convertible_bond_v1", legacy_contracts.capabilities())

    def test_new_order_document_freezes_cb_metadata_without_changing_non_cb(self):
        cb_req = ipc_contracts.normalize_order(cb_payload(symbol="113050.SH"), "acct-cb")
        cb_doc = new_order_document(cb_req)
        self.assertEqual("CB", cb_doc["instrument_kind"])
        self.assertEqual("BOND", cb_doc["quantity_unit"])
        self.assertEqual(BRANCH_A_SH, cb_doc["unit_spec"])
        self.assertEqual("CB", cb_doc["items"][0]["instrument_kind"])
        self.assertEqual("BOND", cb_doc["items"][0]["quantity_unit"])
        self.assertEqual(BRANCH_A_SH, cb_doc["items"][0]["unit_spec"])
        pub = public_order(cb_doc)
        self.assertEqual("CB", pub["instrument_kind"])
        self.assertEqual("BOND", pub["quantity_unit"])
        self.assertEqual(BRANCH_A_SH, pub["unit_spec"])

        # STOCK / ETF / LOF document structure stays unchanged.
        for sym in ("600000.SH", "510300.SH", "501018.SH"):
            req = ipc_contracts.normalize_order(cb_payload(symbol=sym, quantity=100, limit_price="10.25"), "acct-cb")
            doc = new_order_document(req)
            for key in ("instrument_kind", "quantity_unit", "unit_spec"):
                self.assertNotIn(key, doc)
                self.assertNotIn(key, doc["items"][0])

    def test_resolve_broker_unit_spec_returns_copies_and_safe_defaults(self):
        spec = resolve_broker_unit_spec("113050.SH")
        spec["submit_divisor"] = 999
        self.assertEqual(1, resolve_broker_unit_spec("113050.SH")["submit_divisor"])
        self.assertEqual("SHARE", resolve_broker_unit_spec("600000.SH")["external_unit"])
        self.assertEqual("UNIT", resolve_broker_unit_spec("510300.SH")["external_unit"])
        self.assertEqual("UNIT", resolve_broker_unit_spec("501018.SH", instrument_kind="LOF")["external_unit"])
        unknown = resolve_broker_unit_spec("bad-symbol")
        self.assertEqual("UNKNOWN", unknown["instrument_kind"])
        self.assertEqual(1, unknown["submit_divisor"])
        self.assertEqual(1, unknown["position_multiplier"])


class ConvertibleBondAdapterAndStateTests(unittest.TestCase):
    def _adapter(self):
        calls = []
        ctx = object()
        adapter = QmtAdapter({"passorder": lambda *args: calls.append(args)}, ctx, "acct-cb")
        return adapter, calls, ctx

    def test_adapter_parameterized_branch_a_and_branch_b_and_indivisible_guard(self):
        for branch_name, sh_spec, expected_sh_vol, expected_sh_unit, expected_sh_mult in (
            ("branch_a_1x", BRANCH_A_SH, 20, "BOND", 1),
            ("branch_b_10x", BRANCH_B_SH, 2, "LOT_10_BONDS", 10),
        ):
            with self.subTest(branch=branch_name), patch.dict(BROKER_UNIT_SPECS, {("CB", "SH"): sh_spec}):
                adapter, calls, ctx = self._adapter()
                # SH CB BUY & SELL
                for side, op_type in (("BUY", 23), ("SELL", 24)):
                    req = ipc_contracts.normalize_order(cb_payload(symbol="113050.SH", side=side, quantity=20), "acct-cb")
                    doc = new_order_document(req)
                    step = adapter.prepare_step(doc)
                    self.assertIsNone(step["stage"])
                    frozen = step["updates"]["resolved_request"]
                    doc["resolved_request"] = frozen
                    self.assertEqual(expected_sh_vol, frozen["volume"])
                    self.assertEqual(20, frozen["requested_quantity"])
                    self.assertEqual("CB", frozen["instrument_kind"])
                    self.assertEqual("BOND", frozen["quantity_unit"])
                    self.assertEqual(expected_sh_unit, frozen["broker_quantity_unit"])
                    self.assertEqual(expected_sh_mult, frozen["broker_unit_multiplier"])
                    adapter.submit(doc)
                    self.assertEqual(11, len(calls[-1]))
                    self.assertEqual((op_type, 1101, "acct-cb", "113050.SH", 11, 118.325, expected_sh_vol), calls[-1][:7])
                    self.assertIs(ctx, calls[-1][-1])

                # SZ CB stays 1x under both branches
                sz_req = ipc_contracts.normalize_order(cb_payload(symbol="123018.SZ", quantity=20), "acct-cb")
                sz_doc = new_order_document(sz_req)
                sz_frozen = adapter.prepare_step(sz_doc)["updates"]["resolved_request"]
                self.assertEqual(20, sz_frozen["volume"])
                self.assertEqual("BOND", sz_frozen["broker_quantity_unit"])
                self.assertEqual(1, sz_frozen["broker_unit_multiplier"])

                # Defense-in-depth indivisible guard under Branch B
                if expected_sh_mult == 10:
                    before_calls = len(calls)
                    bypassed = dict(req, quantity=15)
                    with self.assertRaises(OrderError) as caught:
                        adapter.resolve(bypassed, "cb-bad")
                    self.assertEqual(422, caught.exception.status)
                    self.assertEqual("INVALID_UNIT_QUANTITY", caught.exception.code)
                    self.assertEqual(before_calls, len(calls))

        # Public resolve() forwards explicit unit_spec to _resolve_base.
        adapter, _, _ = self._adapter()
        req = ipc_contracts.normalize_order(cb_payload(symbol="113050.SH", quantity=20), "acct-cb")
        direct_b = adapter.resolve(req, "cb-resolve-b", unit_spec=BRANCH_B_SH)
        self.assertEqual(2, direct_b["volume"])
        self.assertEqual(20, direct_b["requested_quantity"])
        self.assertEqual("LOT_10_BONDS", direct_b["broker_quantity_unit"])
        self.assertEqual(10, direct_b["broker_unit_multiplier"])

    def test_state_item_unit_spec_rejects_dirty_types_fail_closed(self):
        for bad_value in (True, False, None, "10", 0, -1, 1.5):
            with self.subTest(bad_value=bad_value):
                req = ipc_contracts.normalize_order(cb_payload(symbol="113050.SH", quantity=20), "acct-cb")
                doc = new_order_document(req)
                doc["unit_spec"]["deal_report_multiplier"] = bad_value
                doc["items"][0]["unit_spec"]["deal_report_multiplier"] = bad_value
                doc["unit_spec"]["order_report_multiplier"] = bad_value
                doc["items"][0]["unit_spec"]["order_report_multiplier"] = bad_value
                resolved = state.state_item_unit_spec(doc, doc["items"][0])
                self.assertEqual(0, resolved["deal_report_multiplier"])
                self.assertEqual(0, resolved["order_report_multiplier"])
                # Fail-closed on deal and order observations without raising TypeError/ValueError.
                self.assertTrue(state.apply_observation(doc, "deal", {
                    "m_strTradeID": "dirty-t1", "m_nVolume": 2, "m_dPrice": 118.325,
                    "m_dTradeAmount": "2366.50", "m_strOrderSysID": "dirty-o1",
                    "m_strInstrumentID": "113050", "m_nOffsetFlag": 48, "m_strExchangeID": "SH",
                    "m_strTradeDate": "20261231", "m_strAccountID": "acct-cb", "m_strRemark": doc["remark"],
                }, "callback"))
                self.assertEqual([], doc["fills"])
                self.assertEqual("MISSING_FILL_ECONOMICS", doc["unassociated_evidence"][-1]["reason"])
                self.assertTrue(state.apply_observation(doc, "order", {
                    "m_strOrderSysID": "dirty-o1", "m_nOrderStatus": 56,
                    "m_nVolumeTotalOriginal": 2, "m_nVolumeTraded": 2,
                    "m_strInstrumentID": "113050", "m_nOffsetFlag": 48, "m_strExchangeID": "SH",
                    "m_strInsertDate": "20261231", "m_strAccountID": "acct-cb", "m_strRemark": doc["remark"],
                }, "callback"))
                self.assertEqual([], doc["qmt_orders"])
                self.assertEqual("INVALID_UNIT_SPEC", doc["unassociated_evidence"][-1]["reason"])

    def test_terminal_repair_prove_equivalent_evidence_1x_10x_and_mixed_specs(self):
        mixed_order10_deal1 = dict(
            BRANCH_B_SH, deal_report_multiplier=1, deal_price_amount_multiplier=1,
        )
        mixed_order1_deal10 = dict(
            BRANCH_A_SH, deal_report_multiplier=10, deal_price_amount_multiplier=10,
        )
        cases = (
            ("branch_a_1x_cent", BRANCH_A_SH, 3, 118.325, "354.975", "354.98", True, "QUERY_FILL_CALLBACK_QUERY_CENT_PRECISION"),
            ("branch_a_1x_eps", BRANCH_A_SH, 10, 118.325, "1183.2500000000002", "1183.25", False, "QUERY_FILL_AMOUNT_ABS_DELTA_LE_0_001"),
            ("branch_b_10x_cent", BRANCH_B_SH, 10, 118.3255, "1183.255", "1183.26", True, "QUERY_FILL_CALLBACK_QUERY_CENT_PRECISION"),
            ("branch_b_10x_eps", BRANCH_B_SH, 20, 118.325, "2366.5000000000005", "2366.50", False, "QUERY_FILL_AMOUNT_ABS_DELTA_LE_0_001"),
            ("mixed_o10_d1_eps", mixed_order10_deal1, 20, 118.325, "2366.5000000000005", "2366.50", False, "QUERY_FILL_AMOUNT_ABS_DELTA_LE_0_001"),
            ("mixed_o1_d10_cent", mixed_order1_deal10, 10, 118.3255, "1183.255", "1183.26", True, "QUERY_FILL_CALLBACK_QUERY_CENT_PRECISION"),
        )
        stamp = "2026-12-31T06:05:00+00:00"
        for name, sh_spec, ext_qty, price, cb_amt, q_amt, fill_precision, expected_rule in cases:
            with self.subTest(case=name), patch.dict(BROKER_UNIT_SPECS, {("CB", "SH"): sh_spec}):
                req = {
                    "client_order_id": "repair-" + name, "account_id": "acct-cb", "order_type": "SINGLE",
                    "sizing_type": "QUANTITY", "symbol": "113050.SH", "side": "BUY", "quantity": ext_qty,
                    "price_type": "LIMIT", "limit_price": "119.000", "execution": {"type": "DIRECT"},
                }
                doc = new_order_document(req)
                order_mult = sh_spec["order_report_multiplier"]
                deal_mult = sh_spec["deal_report_multiplier"]
                raw_order = {
                    "m_strOrderSysID": "rep-o1", "m_nOrderStatus": 56,
                    "m_nVolumeTotalOriginal": ext_qty // order_mult, "m_nVolumeTraded": ext_qty // order_mult,
                    "m_dTradedPrice": price, "m_dTradeAmount": float(cb_amt),
                    "m_strInstrumentID": "113050", "m_nOffsetFlag": 48, "m_strExchangeID": "SH",
                    "m_strInsertDate": "20261231", "m_strAccountID": "acct-cb", "m_strRemark": doc["remark"],
                    "m_nRef": 5001, "m_strOrderRef": "90005001", "m_nTaskId": 3,
                }
                raw_deal_cb = {
                    "m_strTradeID": "rep-t1", "m_nVolume": ext_qty // deal_mult, "m_dPrice": price,
                    "m_dTradeAmount": cb_amt, "m_strOrderSysID": "rep-o1",
                    "m_strInstrumentID": "113050", "m_nOffsetFlag": 48, "m_strExchangeID": "SH",
                    "m_strTradeDate": "20261231", "m_strAccountID": "acct-cb", "m_strRemark": doc["remark"],
                    "m_nRef": 5001, "m_strOrderRef": "90005001", "m_nTaskId": 3,
                }
                state.apply_observation(doc, "order", raw_order, "callback", observed_at="2026-12-31T06:00:00+00:00")
                state.apply_observation(doc, "deal", raw_deal_cb, "callback", observed_at="2026-12-31T06:00:00+00:00")
                state.mark_reconciled(doc, now="2026-12-31T06:01:00+00:00")
                self.assertEqual("FILLED", doc["execution_status"])

                raw_deal_q = dict(raw_deal_cb, m_dTradeAmount=q_amt, m_nRef=0, m_strOrderRef="SH_rep-o1")
                ev = {
                    "evidence_id": fingerprint({"kind": "deal", "raw": raw_deal_q, "reason": "CONFLICTING_FILL_IDENTITY"}),
                    "kind": "deal", "raw": raw_deal_q, "source": "query",
                    "reason": "CONFLICTING_FILL_IDENTITY", "observed_at": stamp,
                }
                obs = [(101, "deal", raw_deal_q, "query", stamp, True, doc["order_id"])]
                proof = prove_equivalent_evidence(doc, ev, obs, fill_precision=fill_precision)
                self.assertEqual(expected_rule, proof["rule"])
                self.assertEqual("rep-o1", proof["qmt_order_id"])

                # Also verify order derived alias proof works under 1x/10x.
                raw_order_q = dict(raw_order, m_nRef=0, m_strOrderRef="SH_rep-o1")
                ev_order = {
                    "evidence_id": fingerprint({"kind": "order", "raw": raw_order_q, "reason": "CONFLICTING_ORDER_REFERENCE"}),
                    "kind": "order", "raw": raw_order_q, "source": "query",
                    "reason": "CONFLICTING_ORDER_REFERENCE", "observed_at": stamp,
                }
                obs_order = [(102, "order", raw_order_q, "query", stamp, True, doc["order_id"])]
                order_proof = prove_equivalent_evidence(doc, ev_order, obs_order, fill_precision=fill_precision)
                self.assertEqual("QUERY_DERIVED_ORDER_REFERENCE_SAME_ECONOMICS", order_proof["rule"])

                # Non-equivalent mutations must be rejected with 409 TERMINAL_REPAIR_PROOF_FAILED.
                for bad_raw in (
                    dict(raw_deal_q, m_nVolume=(ext_qty // deal_mult) + 1),
                    dict(raw_deal_q, m_dTradeAmount="9999.99"),
                    dict(raw_deal_q, m_nVolume=True),
                ):
                    bad_ev = {
                        "evidence_id": fingerprint({"kind": "deal", "raw": bad_raw, "reason": "CONFLICTING_FILL_IDENTITY"}),
                        "kind": "deal", "raw": bad_raw, "source": "query",
                        "reason": "CONFLICTING_FILL_IDENTITY", "observed_at": stamp,
                    }
                    bad_obs = [(103, "deal", bad_raw, "query", stamp, True, doc["order_id"])]
                    with self.assertRaises(OrderError) as caught:
                        prove_equivalent_evidence(doc, bad_ev, bad_obs, fill_precision=fill_precision)
                    self.assertEqual(409, caught.exception.status)
                    self.assertEqual("TERMINAL_REPAIR_PROOF_FAILED", caught.exception.code)

    def test_state_multi_fill_rounded_avg_price_replay_and_cent_precision_1x_and_10x(self):
        for branch_name, sh_spec, mult in (
            ("branch_a_1x", BRANCH_A_SH, 1),
            ("branch_b_10x", BRANCH_B_SH, 10),
        ):
            for rounded_price, rounded_amount in (("118.326", "3549.78"), ("118.33", "3549.90")):
                with self.subTest(branch=branch_name, rounded_price=rounded_price):
                    with patch.dict(BROKER_UNIT_SPECS, {("CB", "SH"): sh_spec}):
                        req = ipc_contracts.normalize_order(
                            cb_payload(symbol="113050.SH", quantity=30, limit_price="119.000"),
                            "acct-cb",
                        )
                        doc = new_order_document(req)
                    raw_vol_total = 30 // mult
                    raw_vol_1 = 10 // mult
                    raw_vol_2 = 20 // mult
                    exact_avg = float(Decimal("3549.77") / Decimal(30))

                    order_cb = {
                        "m_strOrderSysID": "cb-o1",
                        "m_nOrderStatus": 56,
                        "m_nVolumeTotalOriginal": raw_vol_total,
                        "m_nVolumeTraded": raw_vol_total,
                        "m_dTradedPrice": exact_avg,
                        "m_dTradeAmount": 3549.77,
                        "m_strInstrumentID": "113050",
                        "m_nOffsetFlag": 48,
                        "m_strExchangeID": "SH",
                        "m_strInsertDate": "20261231",
                        "m_strAccountID": "acct-cb",
                        "m_strRemark": doc["remark"],
                        "m_nRef": 1001,
                        "m_strOrderRef": "90001",
                        "m_nTaskId": 7,
                    }
                    fill_1 = {
                        "m_strTradeID": "t-1",
                        "m_nVolume": raw_vol_1,
                        "m_dPrice": 118.325,
                        "m_dTradeAmount": "1183.2500000000002",
                        "m_strOrderSysID": "cb-o1",
                        "m_strInstrumentID": "113050",
                        "m_nOffsetFlag": 48,
                        "m_strExchangeID": "SH",
                        "m_strTradeDate": "20261231",
                        "m_strAccountID": "acct-cb",
                        "m_strRemark": doc["remark"],
                        "m_nTaskId": 7,
                    }
                    fill_2 = {
                        "m_strTradeID": "t-2",
                        "m_nVolume": raw_vol_2,
                        "m_dPrice": 118.326,
                        "m_dTradeAmount": "2366.52",
                        "m_strOrderSysID": "cb-o1",
                        "m_strInstrumentID": "113050",
                        "m_nOffsetFlag": 48,
                        "m_strExchangeID": "SH",
                        "m_strTradeDate": "20261231",
                        "m_strAccountID": "acct-cb",
                        "m_strRemark": doc["remark"],
                        "m_nTaskId": 7,
                    }
                    self.assertTrue(state.apply_observation(doc, "order", order_cb, "callback"))
                    self.assertTrue(state.apply_observation(doc, "deal", fill_1, "callback"))
                    self.assertTrue(state.apply_observation(doc, "deal", fill_2, "callback"))
                    state.mark_reconciled(doc, now="2026-12-31T06:00:00Z")
                    self.assertEqual("FILLED", doc["execution_status"])
                    self.assertEqual("COMPLETE", doc["sync_status"])
                    self.assertFalse(state.reconcile_pending(doc))
                    self.assertEqual(30, doc["filled_quantity"])
                    self.assertEqual(30, doc["qmt_orders"][0]["quantity"])
                    self.assertEqual(30, doc["qmt_orders"][0]["filled_quantity"])
                    self.assertEqual(raw_vol_total, doc["qmt_orders"][0]["raw"]["m_nVolumeTotalOriginal"])
                    self.assertEqual([10, 20], [f["quantity"] for f in doc["fills"]])
                    self.assertEqual([raw_vol_1, raw_vol_2], [f["raw_quantity"] for f in doc["fills"]])
                    self.assertEqual([mult, mult], [f["broker_unit_multiplier"] for f in doc["fills"]])

                    # Query deal replay with cent rounding must be equivalent (no CONFLICTING_FILL_IDENTITY).
                    closed = copy.deepcopy(doc)
                    self.assertFalse(state.apply_observation(
                        doc, "deal", dict(fill_1, m_dTradeAmount="1183.25"), "query"
                    ))
                    self.assertFalse(state.apply_observation(
                        doc, "deal", dict(fill_2, m_dTradeAmount="2366.52"), "query"
                    ))
                    # Query order replay with alias + rounded 3-decimal / 2-decimal avg price must be equivalent.
                    order_query_rounded = dict(
                        order_cb,
                        m_nRef=0,
                        m_strOrderRef="SH_cb-o1",
                        m_dTradedPrice=float(rounded_price),
                        m_dTradeAmount=float(rounded_amount),
                    )
                    self.assertFalse(state.apply_observation(doc, "order", order_query_rounded, "query"))
                    self.assertEqual(closed, doc)

                    # Wrong raw quantity in query order must still quarantine!
                    bad_query = dict(order_query_rounded, m_nVolumeTraded=raw_vol_total + 1)
                    self.assertTrue(state.apply_observation(doc, "order", bad_query, "query"))
                    self.assertTrue(doc["unassociated_evidence"])

    def test_resolve_missing_order_evidence_respects_10x_order_multiplier(self):
        with patch.dict(BROKER_UNIT_SPECS, {("CB", "SH"): BRANCH_B_SH}):
            req = ipc_contracts.normalize_order(cb_payload(symbol="113050.SH", quantity=30), "acct-cb")
            doc = new_order_document(req)
        early = {
            "m_strOrderSysID": "",
            "m_nOrderStatus": 52,
            "m_nVolumeTotalOriginal": 3,
            "m_nVolumeTraded": 2,
            "m_strInstrumentID": "113050",
            "m_nOffsetFlag": 48,
            "m_strExchangeID": "SH",
            "m_strInsertDate": "20261231",
            "m_strAccountID": "acct-cb",
            "m_strRemark": doc["remark"],
            "m_nRef": 7001,
            "m_strOrderRef": "90007001",
        }
        state.apply_observation(doc, "order", early, "callback")
        self.assertEqual(1, len(doc["unassociated_evidence"]))

        # Formal order with only 1 lot (10 bonds) must NOT resolve early 2-lot (20 bonds) evidence.
        formal_partial = dict(early, m_strOrderSysID="cb-o2", m_nVolumeTraded=1)
        state.apply_observation(doc, "order", formal_partial, "callback")
        self.assertEqual(10, doc["qmt_orders"][0]["filled_quantity"])
        self.assertEqual(1, len(doc["unassociated_evidence"]))

        # Formal order reaching 2 lots (20 bonds) resolves early evidence cleanly.
        formal_caught_up = dict(early, m_strOrderSysID="cb-o2", m_nVolumeTraded=2)
        state.apply_observation(doc, "order", formal_caught_up, "callback")
        self.assertEqual(20, doc["qmt_orders"][0]["filled_quantity"])
        self.assertEqual([], doc["unassociated_evidence"])
        self.assertEqual(1, len(doc["resolved_evidence"]))

    def test_partially_cancelled_and_amount_view_cent_1x_and_10x(self):
        for branch_name, sh_spec, mult in (
            ("branch_a_1x", BRANCH_A_SH, 1),
            ("branch_b_10x", BRANCH_B_SH, 10),
        ):
            with self.subTest(branch=branch_name), patch.dict(BROKER_UNIT_SPECS, {("CB", "SH"): sh_spec}):
                req = ipc_contracts.normalize_order(cb_payload(symbol="113050.SH", quantity=30), "acct-cb")
                doc = new_order_document(req)
                state.apply_observation(doc, "order", {
                    "m_strOrderSysID": "cb-pc1",
                    "m_nOrderStatus": 53,
                    "m_nVolumeTotalOriginal": 30 // mult,
                    "m_nVolumeTraded": 10 // mult,
                    "m_strInstrumentID": "113050",
                    "m_nOffsetFlag": 48,
                    "m_strExchangeID": "SH",
                    "m_strInsertDate": "20261231",
                    "m_strAccountID": "acct-cb",
                    "m_strRemark": doc["remark"],
                }, "callback")
                state.apply_observation(doc, "deal", {
                    "m_strTradeID": "cb-pc-fill",
                    "m_nVolume": 10 // mult,
                    "m_dPrice": 118.325,
                    "m_dTradeAmount": "1183.255",
                    "m_strOrderSysID": "cb-pc1",
                    "m_strInstrumentID": "113050",
                    "m_nOffsetFlag": 48,
                    "m_strExchangeID": "SH",
                    "m_strTradeDate": "20261231",
                    "m_strAccountID": "acct-cb",
                    "m_strRemark": doc["remark"],
                }, "callback")
                state.mark_reconciled(doc, now="2026-12-31T06:00:00Z")
                self.assertEqual("PARTIALLY_CANCELLED", doc["execution_status"])
                self.assertEqual("COMPLETE", doc["sync_status"])
                self.assertEqual(10, doc["filled_quantity"])
                self.assertEqual(20, doc["cancelled_quantity"])
                self.assertEqual(0, doc["open_quantity"])
                self.assertFalse(state.reconcile_pending(doc))

                # ?amount_view=cent rounds fill/order amounts without mutating stored doc or raw.
                before = copy.deepcopy(doc)
                repo = Mock()
                repo.get_order.return_value = doc
                runtime = OrderRuntime({}, None, "acct-cb", repository=repo, adapter=Mock())
                _, cent_view = runtime.handle("order", {"client_order_id": doc["client_order_id"], "amount_view": "cent"}, "GET")
                self.assertEqual("1183.26", cent_view["fills"][0]["amount"])
                self.assertEqual("1183.26", cent_view["filled_amount"])
                self.assertEqual("1183.255", cent_view["fills"][0]["raw"]["m_dTradeAmount"])
                self.assertEqual(before, doc)

    def test_positions_evidence_v1_normalized_positions_1x_and_10x(self):
        raw_positions = [
            {"m_strInstrumentID": "600000", "m_strExchangeID": "SH", "m_nVolume": 500, "m_nCanUseVolume": 500},
            {"m_strInstrumentID": "510300", "m_strExchangeID": "SSE", "m_nVolume": 1000, "m_nCanUseVolume": 1000},
            {"m_strInstrumentID": "501018", "m_strExchangeID": "SH", "m_nVolume": 200, "m_nCanUseVolume": 200},
            {"m_strInstrumentID": "113050", "m_strExchangeID": "SH", "m_nVolume": 3, "m_nCanUseVolume": 3},
            {"m_strInstrumentID": "123018", "m_strExchangeID": "SZSE", "m_nVolume": 30, "m_nCanUseVolume": 20},
            {"m_strInstrumentID": "110818", "m_strExchangeID": "SH", "m_nVolume": 10, "m_nCanUseVolume": 10},
            {"symbol": "204001.SH", "volume": 100, "can_use_volume": 0},
            {"m_strInstrumentID": "113050", "m_stockCode": "113050.SH", "m_nVolume": 3, "m_nCanUseVolume": 3},
            {"m_strInstrumentID": "830001", "m_strExchangeID": "BJSE", "m_nVolume": 100, "m_nCanUseVolume": 100},
            {"m_strInstrumentID": "113050", "m_stockCode": "600000.SH", "m_nVolume": 3, "m_nCanUseVolume": 3},
            {"m_strInstrumentID": "113050", "m_nVolume": 3, "m_nCanUseVolume": 3},
            {"m_strInstrumentID": "", "m_nVolume": True, "m_nCanUseVolume": float("nan")},
            "unexpected-non-dict",
        ]
        raw_copy = copy.deepcopy(raw_positions)

        for branch_name, sh_spec, expected_sh_vol, expected_sh_unit, expected_sh_mult in (
            ("branch_a_1x", BRANCH_A_SH, 3, "BOND", 1),
            ("branch_b_10x", BRANCH_B_SH, 30, "LOT_10_BONDS", 10),
        ):
            with self.subTest(branch=branch_name), patch.dict(BROKER_UNIT_SPECS, {("CB", "SH"): sh_spec}):
                sample = evidence_sample("positions", "acct-cb", "STOCK", raw_positions, "s", "e")
                # Raw untouched
                self.assertEqual(raw_copy, sample["raw"])
                norm = sample["normalized_positions"]
                self.assertEqual(len(raw_positions), len(norm))

                self.assertEqual({
                    "symbol": "600000.SH", "instrument_kind": "STOCK", "quantity_unit": "SHARE",
                    "volume": 500, "can_use_volume": 500, "raw_volume": 500, "raw_can_use_volume": 500,
                    "broker_quantity_unit": "SHARE", "broker_unit_multiplier": 1,
                }, norm[0])
                self.assertEqual("ETF", norm[1]["instrument_kind"])
                self.assertEqual("510300.SH", norm[1]["symbol"])
                self.assertEqual("LOF", norm[2]["instrument_kind"])
                self.assertEqual({
                    "symbol": "113050.SH", "instrument_kind": "CB", "quantity_unit": "BOND",
                    "volume": expected_sh_vol, "can_use_volume": expected_sh_vol,
                    "raw_volume": 3, "raw_can_use_volume": 3,
                    "broker_quantity_unit": expected_sh_unit, "broker_unit_multiplier": expected_sh_mult,
                }, norm[3])
                self.assertEqual({
                    "symbol": "123018.SZ", "instrument_kind": "CB", "quantity_unit": "BOND",
                    "volume": 30, "can_use_volume": 20, "raw_volume": 30, "raw_can_use_volume": 20,
                    "broker_quantity_unit": "BOND", "broker_unit_multiplier": 1,
                }, norm[4])
                # Excluded private CB & reverse repo fall back to multiplier 1.
                self.assertEqual("UNKNOWN", norm[5]["instrument_kind"])
                self.assertEqual(1, norm[5]["broker_unit_multiplier"])
                self.assertEqual("204001.SH", norm[6]["symbol"])
                self.assertEqual(1, norm[6]["broker_unit_multiplier"])
                # m_stockCode suffix fallback when m_strExchangeID is missing (same code only).
                self.assertEqual({
                    "symbol": "113050.SH", "instrument_kind": "CB", "quantity_unit": "BOND",
                    "volume": expected_sh_vol, "can_use_volume": expected_sh_vol,
                    "raw_volume": 3, "raw_can_use_volume": 3,
                    "broker_quantity_unit": expected_sh_unit, "broker_unit_multiplier": expected_sh_mult,
                }, norm[7])
                # BJSE exchange alias normalization.
                self.assertEqual({
                    "symbol": "830001.BJ", "instrument_kind": "STOCK", "quantity_unit": "SHARE",
                    "volume": 100, "can_use_volume": 100, "raw_volume": 100, "raw_can_use_volume": 100,
                    "broker_quantity_unit": "SHARE", "broker_unit_multiplier": 1,
                }, norm[8])
                # Mismatched m_stockCode or missing exchange never guesses exchange from prefix.
                self.assertEqual("113050", norm[9]["symbol"])
                self.assertEqual("UNKNOWN", norm[9]["instrument_kind"])
                self.assertEqual(1, norm[9]["broker_unit_multiplier"])
                self.assertEqual("113050", norm[10]["symbol"])
                self.assertEqual("UNKNOWN", norm[10]["instrument_kind"])
                self.assertEqual(1, norm[10]["broker_unit_multiplier"])
                # Malformed entries safely fall back to multiplier 1.
                self.assertIsNone(norm[11]["symbol"])
                self.assertIsNone(norm[11]["volume"])
                self.assertIsNone(norm[11]["can_use_volume"])
                self.assertEqual(1, norm[11]["broker_unit_multiplier"])
                self.assertIsNone(norm[12]["symbol"])
                self.assertEqual(1, norm[12]["broker_unit_multiplier"])
        # state.observation_identifiers also maps BJSE/BSE consistently to BJ.
        self.assertEqual("BJ", state.observation_identifiers("order", {"m_strExchangeID": "BJSE", "m_strInstrumentID": "830001"})["market"])
        self.assertEqual("830001.BJ", state.observation_identifiers("order", {"m_strExchangeID": "BSE", "m_strInstrumentID": "830001"})["symbol"])

    def test_generated_ipc_order_strategy_executes_cb_with_unit_conversion(self):
        namespace = {}
        exec(compile(builder.render("order"), "<generated ipc_order cb>", "exec"), namespace)
        calls = []
        ctx = object()
        adapter = namespace["QmtAdapter"]({"passorder": lambda *args: calls.append(args)}, ctx, "acct-cb")
        req = ipc_contracts.normalize_order(cb_payload(symbol="113050.SH", quantity=20), "acct-cb")
        doc = namespace["new_order_document"](req)
        self.assertEqual("CB", doc["instrument_kind"])
        self.assertEqual("BOND", doc["quantity_unit"])
        doc.update(adapter.prepare_step(doc)["updates"])
        adapter.submit(doc)
        self.assertEqual((23, 1101, "acct-cb", "113050.SH", 11, 118.325, 20), calls[-1][:7])
        self.assertIs(ctx, calls[-1][-1])


@unittest.skipUnless(os.environ.get("ORDER_TEST_PGHOST"), "ORDER_TEST_PGHOST unset: real PostgreSQL integration skipped")
class ConvertibleBondPostgresIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.config = {
            "pg_host": os.environ.get("ORDER_TEST_PGHOST", "127.0.0.1"),
            "pg_port": int(os.environ.get("ORDER_TEST_PGPORT", "5432")),
            "pg_database": os.environ.get("ORDER_TEST_PGDATABASE", "postgres"),
            "pg_user": os.environ.get("ORDER_TEST_PGUSER", "postgres"),
            "pg_password": os.environ.get("ORDER_TEST_PGPASSWORD", ""),
            "pg_schema": "qmt_cb_test_" + uuid.uuid4().hex,
            "pg_lock_timeout_ms": 5000,
            "pg_statement_timeout_ms": 10000,
        }
        self.repo = PostgresRepository(self.config, "cb-pg-account")
        initialize_schema(self.repo)
        evidence_sql = (Path(__file__).resolve().parents[1] / "sql" / "order_evidence_v1.sql").read_text(encoding="utf-8")
        self.repo.repo_run(lambda cur: cur.execute(evidence_sql.replace("qmt_order", self.repo.repo_s)))
        self.repo.ensure_account_runtime()

    def tearDown(self):
        self.repo.close()
        conn = self.repo.repo_connect()
        try:
            cur = conn.cursor()
            cur.execute("DROP SCHEMA " + self.repo.repo_s + " CASCADE")
            conn.commit()
        finally:
            conn.close()

    def test_cb_end_to_end_postgres_lifecycle_1x_and_10x(self):
        schema_info = self.repo.check_schema()
        self.assertTrue(schema_info["ready"])
        self.repo.acquire_executor("cb-inst", "cb-host")
        runtime = OrderRuntime({}, None, "cb-pg-account", repository=self.repo, adapter=Mock())

        for idx, (branch_name, sh_spec, mult) in enumerate((
            ("branch_a_1x", BRANCH_A_SH, 1),
            ("branch_b_10x", BRANCH_B_SH, 10),
        ), start=1):
            with self.subTest(branch=branch_name), patch.dict(BROKER_UNIT_SPECS, {("CB", "SH"): sh_spec}):
                req = ipc_contracts.normalize_order(
                    cb_payload(
                        client_order_id="cb-pg-" + branch_name,
                        account_id="cb-pg-account",
                        symbol="113050.SH",
                        quantity=20,
                        limit_price="118.325",
                    ),
                    "cb-pg-account",
                )
                created, doc = self.repo.accept_order(req)
                self.assertTrue(created)
                self.assertEqual("CB", doc["instrument_kind"])
                self.assertEqual(mult, doc["unit_spec"]["submit_divisor"])

                claimed, claimed_doc = self.repo.claim_submission(doc["order_id"])
                self.assertTrue(claimed)
                self.assertEqual("SUBMITTING", claimed_doc["submission_status"])

                qmt_oid = "cb-pg-oid-" + str(idx)
                raw_order = {
                    "m_strOrderSysID": qmt_oid,
                    "m_nOrderStatus": 56,
                    "m_nVolumeTotalOriginal": 20 // mult,
                    "m_nVolumeTraded": 20 // mult,
                    "m_dTradedPrice": 118.325,
                    "m_dTradeAmount": 2366.50,
                    "m_strInstrumentID": "113050",
                    "m_nOffsetFlag": 48,
                    "m_strExchangeID": "SH",
                    "m_strInsertDate": "20261231",
                    "m_strAccountID": "cb-pg-account",
                    "m_strRemark": doc["remark"],
                    "m_nRef": 9000 + idx,
                    "m_strOrderRef": "99000" + str(idx),
                }
                raw_fill = {
                    "m_strTradeID": "cb-pg-trade-" + str(idx),
                    "m_nVolume": 20 // mult,
                    "m_dPrice": 118.325,
                    "m_dTradeAmount": "2366.500",
                    "m_strOrderSysID": qmt_oid,
                    "m_strInstrumentID": "113050",
                    "m_nOffsetFlag": 48,
                    "m_strExchangeID": "SH",
                    "m_strTradeDate": "20261231",
                    "m_strAccountID": "cb-pg-account",
                    "m_strRemark": doc["remark"],
                }
                self.repo.ingest_observations("order", [raw_order], source="callback")
                self.repo.ingest_observations("deal", [raw_fill], source="callback")
                current = self.repo.get_by_id(doc["order_id"])
                self.assertTrue(self.repo.finish_reconcile(
                    current["order_id"], current["fact_version"], True, stamp="2026-12-31T06:00:00Z"
                ))
                stored = self.repo.get_by_id(doc["order_id"])
                self.assertEqual("FILLED", stored["execution_status"])
                self.assertEqual("COMPLETE", stored["sync_status"])
                self.assertFalse(stored["reconcile_pending"])
                self.assertEqual(20, stored["filled_quantity"])

                # Verify PostgreSQL generated columns fills.quantity and fills.amount.
                def read_fill_cols(cur):
                    cur.execute(
                        "SELECT quantity, amount FROM " + self.repo.repo_s + ".fills WHERE order_id=%s",
                        (doc["order_id"],),
                    )
                    return cur.fetchall()

                rows = self.repo.repo_run(read_fill_cols)
                self.assertEqual([(Decimal("20"), Decimal("2366.500"))], rows)

                # Verify evidence endpoints work cleanly on persisted CB order events.
                _, ev_full = runtime.handle("order_events_evidence_v1", {"after": 0, "limit": 100}, "GET")
                self.assertTrue(any(e["data"].get("instrument_kind") == "CB" for e in ev_full["events"]))
                _, ev_compact = runtime.handle("order_events_compact_v1", {"after": 0, "limit": 100}, "GET")
                self.assertEqual("ORDER_EVENT_DELTA_V1", ev_compact["wire_format"])

                pos_sample = evidence_sample(
                    "positions",
                    "cb-pg-account",
                    "STOCK",
                    [{"m_strInstrumentID": "113050", "m_strExchangeID": "SH",
                      "m_nVolume": 20 // mult, "m_nCanUseVolume": 20 // mult}],
                    "2026-12-31T06:00:00Z",
                    "2026-12-31T06:00:01Z",
                )
                self.assertEqual(20, pos_sample["normalized_positions"][0]["volume"])
                self.assertEqual("BOND", pos_sample["normalized_positions"][0]["quantity_unit"])


if __name__ == "__main__":
    unittest.main()
