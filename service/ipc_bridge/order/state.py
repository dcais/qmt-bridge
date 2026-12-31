# -*- coding: utf-8 -*-
"""纯订单事实归并；所有调用副作用由持久库和运行时负责。Last modified: 2026-11-03。"""
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from service.ipc_bridge.ipc_protocol.order_common import OrderError, copy_json, fingerprint, iso_datetime, new_record_metadata, parse_timestamp, utc_now


state_ORDER_STATUS = {48: 'WORKING', 49: 'WORKING', 50: 'WORKING',
                      51: 'WORKING', 52: 'PARTIALLY_FILLED', 53: 'PARTIALLY_CANCELLED',
                      54: 'CANCELLED', 55: 'PARTIALLY_FILLED', 56: 'FILLED', 57: 'REJECTED'}
state_TASK_STATUS = {0: 'UNKNOWN', 1: 'WAITING', 2: 'SUBMITTING', 3: 'RUNNING',
                     4: 'PAUSED', 5: 'CANCELLING', 6: 'CANCELLING', 7: 'COMPLETED',
                     8: 'CANCELLED', 9: 'REJECTED', 10: 'STOPPED', 11: 'DROPPED', 12: 'STOPPED'}
state_TERMINAL = {'FILLED', 'CANCELLED', 'PARTIALLY_CANCELLED', 'REJECTED'}
state_TASK_TERMINAL = {'COMPLETED', 'CANCELLED', 'REJECTED', 'STOPPED', 'DROPPED'}
state_CANCEL_ACTIVE = {'REQUESTED', 'WAITING_QMT_ID', 'PENDING', 'UNKNOWN'}


def state_value(raw, *keys):
    for key in keys:
        if raw.get(key) not in (None, ''):
            return raw[key]
    return None


def state_id(value):
    return str(value) if value not in (None, '', 0, '0', -1, '-1') else None


def state_number(raw, *keys):
    value = state_value(raw, *keys)
    try:
        return max(0, int(value or 0))
    except (ValueError, TypeError):
        return 0


def state_status(value, mapping):
    try:
        return mapping.get(int(value), 'UNKNOWN')
    except (TypeError, ValueError):
        return str(value).upper() if value else 'UNKNOWN'


def observation_identifiers(kind, raw):
    market = state_value(raw, 'market', 'm_strExchangeID')
    market = {'SSE': 'SH', 'SZSE': 'SZ', 'SHSE': 'SH', 'BSE': 'BJ', 'BJSE': 'BJ'}.get(str(market).upper(), market)
    if isinstance(market, (str, int)) and not isinstance(market, bool):
        market = str(market)
    symbol = state_value(raw, 'symbol', 'm_strInstrumentID', 'm_stockCode')
    if isinstance(symbol, (str, int)) and not isinstance(symbol, bool):
        symbol = str(symbol)
    if symbol and '.' in str(symbol):
        market = market or str(symbol).rsplit('.', 1)[1]
    elif symbol and market:
        symbol = str(symbol) + '.' + str(market)
    side = state_value(raw, 'side', 'm_nOffsetFlag')
    side_map = {48: 'BUY', 49: 'SELL', 23: 'BUY', 24: 'SELL', '48': 'BUY', '49': 'SELL',
                '23': 'BUY', '24': 'SELL'}
    side = side_map.get(side, str(side).upper() if side is not None else None) if isinstance(side, (str, int)) else side
    if side is None:
        # CTaskDetail 使用 EOperationType，其18/19与passorder的23/24不同。
        operation = raw.get('m_eOperationType')
        side = {18: 'BUY', 19: 'SELL', '18': 'BUY', '19': 'SELL'}.get(operation) if isinstance(operation, (str, int)) else None
    day = state_value(raw, 'trading_day', 'm_strTradingDay', 'm_strTradeDate', 'm_strInsertDate')
    remark = state_value(raw, 'remark', 'm_strRemark', 'userOrderId')
    account_id = state_value(raw, 'account_id', 'm_strAccountID')
    return {'remark': str(remark) if isinstance(remark, (str, int)) and not isinstance(remark, bool) else remark,
            'qmt_order_id': state_id(state_value(raw, 'qmt_order_id', 'm_strOrderSysID')),
            'qmt_task_id': state_id(state_value(raw, 'qmt_task_id', 'm_nTaskId', 'm_nTaskID')),
            'trade_id': state_id(state_value(raw, 'trade_id', 'm_strTradeID')),
            'trading_day': str(day) if day is not None else None,
            'market': market, 'symbol': symbol, 'side': side,
            'account_id': str(account_id) if isinstance(account_id, (str, int)) and not isinstance(account_id, bool) else account_id}


def observation_identity_valid(kind, raw, identifiers=None):
    """Reject container-valued QMT identities before matching or materializing records."""
    if kind not in ('order', 'task', 'deal'):
        return True
    identity_keys = (
        'remark', 'm_strRemark', 'userOrderId', 'account_id', 'm_strAccountID',
        'qmt_order_id', 'm_strOrderSysID', 'qmt_task_id', 'm_nTaskId', 'm_nTaskID',
        'trade_id', 'm_strTradeID', 'trading_day', 'm_strTradingDay',
        'm_strTradeDate', 'm_strInsertDate', 'market', 'm_strExchangeID',
        'symbol', 'm_strInstrumentID', 'm_stockCode', 'side', 'm_nOffsetFlag',
        'm_eOperationType', 'm_nRef', 'm_strOrderRef')
    for key in identity_keys:
        value = raw.get(key)
        if value is not None and (isinstance(value, bool) or not isinstance(value, (str, int))):
            return False
    ids = identifiers if identifiers is not None else observation_identifiers(kind, raw)
    return all(value is None or isinstance(value, str) for value in ids.values())


def state_item(doc, identifiers):
    candidates = [item for item in doc['items'] if item['symbol'] == identifiers.get('symbol')
                  and item['side'] == identifiers.get('side')]
    return candidates[0] if len(candidates) == 1 else None


def _state_positive_multiplier(spec, key):
    if key not in spec:
        return 1
    value = spec.get(key)
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        return 0
    return value


def state_item_unit_spec(doc, item=None):
    spec = (item or {}).get('unit_spec') or (doc or {}).get('unit_spec')
    if isinstance(spec, dict):
        return {
            'instrument_kind': spec.get('instrument_kind'),
            'external_unit': spec.get('external_unit'),
            'broker_submit_unit': spec.get('broker_submit_unit'),
            'submit_divisor': _state_positive_multiplier(spec, 'submit_divisor'),
            'order_report_multiplier': _state_positive_multiplier(spec, 'order_report_multiplier'),
            'deal_report_multiplier': _state_positive_multiplier(spec, 'deal_report_multiplier'),
            'deal_price_amount_multiplier': _state_positive_multiplier(spec, 'deal_price_amount_multiplier'),
            'position_multiplier': _state_positive_multiplier(spec, 'position_multiplier'),
        }
    return {
        'instrument_kind': (item or {}).get('instrument_kind') or (doc or {}).get('instrument_kind'),
        'external_unit': (item or {}).get('quantity_unit') or (doc or {}).get('quantity_unit'),
        'broker_submit_unit': None,
        'submit_divisor': 1,
        'order_report_multiplier': 1,
        'deal_report_multiplier': 1,
        'deal_price_amount_multiplier': 1,
        'position_multiplier': 1,
    }


def state_amount_equivalent(left, right):
    """Allow at most 0.001 yuan of absolute observation noise, without rounding entries."""
    try:
        left, right = Decimal(str(left)), Decimal(str(right))
        return (left.is_finite() and right.is_finite() and left >= 0 and right >= 0
                and abs(left - right) <= Decimal('0.001'))
    except (InvalidOperation, ValueError):
        return False


def state_nonnegative_decimal(value):
    try:
        number = Decimal(str(value))
        return number if number.is_finite() and number >= 0 else None
    except (InvalidOperation, ValueError):
        return None


def state_float_representation_equal(left, right):
    # Eight binary64 epsilons cover a short multiply/divide chain, not cash rounding.
    return abs(left - right) <= max(abs(left), abs(right), Decimal('1')) * Decimal(2) ** -49


def state_fill_cent_precision(doc, previous, raw, source):
    """Recognize a scoped STOCK callback amount and its query's cent representation."""
    known_raw = previous.get('raw') or {}
    if ({source, previous.get('source')} != {'callback', 'query'}
            or doc.get('account_type') != 'STOCK'):
        return False
    ids, known = observation_identifiers('deal', raw), observation_identifiers('deal', known_raw)
    scope = ('account_id', 'trading_day', 'market', 'trade_id', 'qmt_order_id', 'remark', 'symbol', 'side')
    if (not observation_identity_valid('deal', known_raw, known)
            or ids['market'] not in ('SH', 'SZ')
            or any(not ids[key] or ids[key] != known[key] or ids[key] != previous.get(key) for key in scope)
            or ids['account_id'] != doc.get('account_id') or ids['remark'] != doc.get('remark')
            or ids['qmt_task_id'] != known['qmt_task_id']
            or len([row for row in doc['fills'] if row['fill_key'] == previous['fill_key']]) != 1):
        return False
    item = next((entry for entry in doc.get('items', ()) if entry.get('item_id') == previous.get('item_id')), None)
    if item is None:
        item = state_item(doc, ids)
    spec = state_item_unit_spec(doc, item)
    deal_mult = Decimal(spec['deal_report_multiplier'])
    amt_mult = Decimal(spec['deal_price_amount_multiplier'])
    previous_qty = previous.get('quantity')
    if (deal_mult <= 0 or amt_mult <= 0
            or isinstance(previous_qty, bool) or not isinstance(previous_qty, int)):
        return False
    callback, query = (known_raw, raw) if source == 'query' else (raw, known_raw)
    callback_amount = state_nonnegative_decimal(state_value(callback, 'amount', 'filled_amount', 'm_dTradeAmount'))
    query_amount = state_nonnegative_decimal(state_value(query, 'amount', 'filled_amount', 'm_dTradeAmount'))
    price = state_nonnegative_decimal(callback.get('m_dPrice'))
    raw_qty = state_nonnegative_decimal(state_value(callback, 'quantity', 'filled_quantity', 'm_nVolume'))
    if (None in (callback_amount, query_amount, price, raw_qty) or price <= 0 or raw_qty <= 0
            or raw_qty != raw_qty.to_integral_value()
            or raw_qty * deal_mult != Decimal(previous_qty)
            or state_nonnegative_decimal(query.get('m_dPrice')) != price
            or state_nonnegative_decimal(state_value(query, 'quantity', 'filled_quantity', 'm_nVolume')) != raw_qty):
        return False
    try:
        return (query_amount == query_amount.quantize(Decimal('0.01'), rounding=ROUND_HALF_UP)
                and callback_amount.quantize(Decimal('0.01'), rounding=ROUND_HALF_UP) == query_amount
                and state_float_representation_equal(callback_amount, price * raw_qty * amt_mult))
    except InvalidOperation:
        return False


def state_deal_derived_alias(doc, previous, raw, source):
    """Recognize a scoped market_sysid alias on a deal when native refs already exist."""
    known_raw = previous.get('raw') or {}
    if source not in ('query', 'callback') or doc.get('account_type') != 'STOCK':
        return False
    ids, known = observation_identifiers('deal', raw), observation_identifiers('deal', known_raw)
    scope = ('account_id', 'trading_day', 'market', 'trade_id', 'qmt_order_id', 'symbol', 'side')
    if (not observation_identity_valid('deal', known_raw, known)
            or ids['market'] not in ('SH', 'SZ')
            or any(not ids[key] or ids[key] != known[key] or ids[key] != previous.get(key) for key in scope)
            or ids['account_id'] != doc.get('account_id')
            or len([row for row in doc['fills'] if row['fill_key'] == previous['fill_key']]) != 1):
        return False
    return (raw.get('m_nRef') in (None, '', 0, '0')
            and raw.get('m_strOrderRef') == ids['market'] + '_' + ids['qmt_order_id']
            and bool(state_id(known_raw.get('m_nRef')))
            and bool(state_id(known_raw.get('m_strOrderRef'))))


def state_stripped_terminal_tags(raw, known_raw):
    """Recognize post-reconnect stripped local terminal metadata tags."""
    required_keys = ('m_nTaskId', 'm_strRemark', 'm_strSource', 'm_strOrderStrategyType', 'm_strXTTrade')
    if any(key not in raw or key not in known_raw for key in required_keys):
        return False
    return (raw.get('m_nTaskId') in (-1, '-1')
            and raw.get('m_strRemark') == ''
            and raw.get('m_strSource') == ''
            and raw.get('m_strOrderStrategyType') == ''
            and raw.get('m_strXTTrade') == '其他终端')


def state_deal_stripped_terminal_metadata(doc, previous, raw, source):
    """Recognize QMT post-reconnect deal replay where local terminal tags are stripped."""
    known_raw = previous.get('raw') or {}
    if source not in ('query', 'callback') or doc.get('account_type') != 'STOCK':
        return False
    ids, known = observation_identifiers('deal', raw), observation_identifiers('deal', known_raw)
    scope = ('account_id', 'trading_day', 'market', 'trade_id', 'qmt_order_id', 'symbol', 'side')
    if (not observation_identity_valid('deal', known_raw, known)
            or ids['market'] not in ('SH', 'SZ')
            or any(not ids[key] or ids[key] != known[key] or ids[key] != previous.get(key) for key in scope)
            or ids['account_id'] != doc.get('account_id')
            or not known['remark'] or known['remark'] != doc.get('remark')
            or not known['qmt_task_id']
            or len([row for row in doc['fills'] if row['fill_key'] == previous['fill_key']]) != 1):
        return False
    return state_stripped_terminal_tags(raw, known_raw)


def state_fill_observation_equivalent(doc, previous, raw, source, amount):
    known_raw = previous.get('raw') or {}
    cent_precision = state_fill_cent_precision(doc, previous, raw, source)
    if not state_amount_equivalent(previous['amount'], amount) and not cent_precision:
        return False
    stripped_terminal = state_deal_stripped_terminal_metadata(doc, previous, raw, source)
    derived_alias = state_deal_derived_alias(doc, previous, raw, source) and (
        stripped_terminal
        or (observation_identifiers('deal', raw).get('remark') == previous.get('remark')
            and observation_identifiers('deal', raw).get('qmt_task_id') == previous.get('qmt_task_id')))
    ignored = {'m_nOrderStrategyType', 'm_dCommission', 'm_dComssion', 'm_dComission'}
    if derived_alias:
        ignored.update(('m_nRef', 'm_strOrderRef'))
    if stripped_terminal:
        ignored.update(('m_nTaskId', 'm_strRemark', 'm_strSource', 'm_strOrderStrategyType', 'm_strXTTrade'))
    amounts = {'amount', 'filled_amount', 'm_dTradeAmount'}
    float_prices = {'m_dPrice', 'm_dTradedPrice'}
    for key in set(known_raw) | set(raw):
        # Commission is retained as raw evidence, never an execution gate.
        if key in ignored:
            continue
        if key not in known_raw or key not in raw:
            return False
        left, right = known_raw[key], raw[key]
        if key in amounts:
            if state_amount_equivalent(left, right):
                continue
            if (cent_precision and state_nonnegative_decimal(left) == state_nonnegative_decimal(previous['amount'])
                    and state_nonnegative_decimal(right) == amount):
                continue
            return False
        if key in float_prices:
            left_dec, right_dec = state_nonnegative_decimal(left), state_nonnegative_decimal(right)
            if left_dec is not None and right_dec is not None and state_float_representation_equal(left_dec, right_dec):
                continue
            return False
        if fingerprint(left) != fingerprint(right):
            return False
    return True


def state_query_order_alias(raw, source):
    """Recognize zero/missing-ref market_sysid derived reference from query or callback."""
    ids = observation_identifiers('order', raw)
    return (source in ('query', 'callback') and observation_identity_valid('order', raw, ids)
            and raw.get('m_nRef') in (None, '', 0, '0')
            and ids['market'] in ('SH', 'SZ') and bool(ids['qmt_order_id'])
            and raw.get('m_strOrderRef') == ids['market'] + '_' + ids['qmt_order_id'])


def state_native_order_references(row):
    raw = row.get('raw') or {}
    if state_query_order_alias(raw, row.get('source')):
        # A query alias must never complete a pair used by MISSING_QMT_ID resolution.
        return state_id(row.get('native_ref')), state_id(row.get('native_order_ref'))
    return (state_id(row.get('native_ref') or raw.get('m_nRef')),
            state_id(row.get('native_order_ref') or raw.get('m_strOrderRef')))


def state_order_rounded_avg_price_replay(doc, row, raw, order_mult=None):
    """Prove a multi-fill FILLED order snapshot only rounded avg price and recomputed trade amount."""
    if not isinstance(row, dict) or not isinstance(raw, dict):
        return False
    if row.get('status') != 'FILLED':
        return False
    if state_status(state_value(raw, 'status', 'execution_status', 'm_nOrderStatus'),
                    state_ORDER_STATUS) != 'FILLED':
        return False
    qmt_order_id = row.get('qmt_order_id')
    trading_day = row.get('trading_day')
    market = row.get('market')
    item_id = row.get('item_id')
    if not (qmt_order_id and trading_day and market and item_id):
        return False
    if order_mult is None:
        item = next((entry for entry in doc.get('items', ()) if entry.get('item_id') == item_id), None)
        order_mult = state_item_unit_spec(doc, item)['order_report_multiplier']
    if isinstance(order_mult, bool) or not isinstance(order_mult, int) or order_mult <= 0:
        return False
    order_fills = [
        fill for fill in doc.get('fills', ())
        if fill.get('qmt_order_id') == qmt_order_id
        and fill.get('trading_day') == trading_day
        and fill.get('market') == market
        and fill.get('item_id') == item_id
    ]
    if len(order_fills) < 2:
        return False
    fill_vol = 0
    fill_amount = Decimal(0)
    for fill in order_fills:
        qty = fill.get('quantity')
        amt = state_nonnegative_decimal(fill.get('amount'))
        if isinstance(qty, bool) or not isinstance(qty, int) or qty <= 0 or amt is None:
            return False
        fill_vol += qty
        fill_amount += amt
    row_qty = row.get('quantity')
    row_filled = row.get('filled_quantity')
    incoming_vol = state_nonnegative_decimal(state_value(raw, 'filled_quantity', 'm_nVolumeTraded'))
    incoming_qty = state_nonnegative_decimal(state_value(raw, 'quantity', 'm_nVolumeTotalOriginal'))
    if (isinstance(row_qty, bool) or isinstance(row_filled, bool)
            or incoming_vol is None or incoming_qty is None
            or incoming_vol != incoming_vol.to_integral_value()
            or incoming_qty != incoming_qty.to_integral_value()
            or fill_vol <= 0
            or not (fill_vol == row_qty == row_filled
                    == int(incoming_vol) * order_mult == int(incoming_qty) * order_mult)):
        return False
    known_raw = row.get('raw')
    if not isinstance(known_raw, dict) or not known_raw:
        return False
    known_amount = state_nonnegative_decimal(known_raw.get('m_dTradeAmount'))
    known_price = state_nonnegative_decimal(known_raw.get('m_dTradedPrice'))
    incoming_amount = state_nonnegative_decimal(raw.get('m_dTradeAmount'))
    incoming_price = state_nonnegative_decimal(raw.get('m_dTradedPrice'))
    if None in (known_amount, known_price, incoming_amount, incoming_price):
        return False
    vol_dec = Decimal(fill_vol)
    exact_avg = fill_amount / vol_dec
    if (abs(known_amount - fill_amount) > Decimal('0.001')
            or not state_float_representation_equal(known_price, exact_avg)):
        return False
    try:
        rounded_3 = exact_avg.quantize(Decimal('0.001'), rounding=ROUND_HALF_UP)
        rounded_2 = exact_avg.quantize(Decimal('0.01'), rounding=ROUND_HALF_UP)
    except InvalidOperation:
        return False
    if incoming_price not in (rounded_3, rounded_2) or incoming_price == exact_avg:
        return False
    return abs(incoming_amount - incoming_price * vol_dec) <= Decimal('0.001')


def state_equivalent_query_order(doc, row, raw, source):
    """Recognize only uniquely scoped duplicate snapshots, in either arrival order."""
    known_raw = row.get('raw') or {}
    ids, known = observation_identifiers('order', raw), observation_identifiers('order', known_raw)
    incoming_alias = state_query_order_alias(raw, source)
    known_alias = state_query_order_alias(known_raw, row.get('source'))
    stripped_terminal = (
        source == 'query'
        and doc.get('account_type') == 'STOCK'
        and observation_identity_valid('order', known_raw, known)
        and ids['market'] in ('SH', 'SZ')
        and bool(known['remark']) and known['remark'] == doc.get('remark')
        and bool(known['qmt_task_id']) and known['qmt_task_id'] == row.get('qmt_task_id')
        and ids['remark'] is None
        and ids['qmt_task_id'] is None
        and state_stripped_terminal_tags(raw, known_raw)
    )
    if not incoming_alias and not stripped_terminal and not (known_alias and source == 'callback'
                                   and state_id(raw.get('m_nRef'))
                                   and state_id(raw.get('m_strOrderRef'))):
        return False
    if incoming_alias and not known_alias and not all(state_native_order_references(row)):
        return False
    scope = ('account_id', 'trading_day', 'market', 'qmt_order_id', 'symbol', 'side')
    if (not observation_identity_valid('order', known_raw, known)
            or any(not ids[key] or ids[key] != known[key] or ids[key] != row.get(key) for key in scope)
            or ids['account_id'] != doc.get('account_id')):
        return False
    if not stripped_terminal and (
        not ids['remark'] or ids['remark'] != known['remark']
        or ids['remark'] != row.get('remark') or ids['remark'] != doc.get('remark')
        or ((ids['qmt_task_id'] or known['qmt_task_id'] or row.get('qmt_task_id'))
            and not ids['qmt_task_id'] == known['qmt_task_id'] == row.get('qmt_task_id'))
    ):
        return False
    candidates = [candidate for candidate in doc['qmt_orders']
                  if candidate.get('qmt_order_id') == ids['qmt_order_id']
                  and candidate.get('trading_day') == ids['trading_day']
                  and candidate.get('market') == ids['market']]
    item = state_item(doc, ids)
    if len(candidates) != 1 or item is None or row.get('item_id') != item['item_id']:
        return False
    if (('m_bEnable' in raw and type(raw['m_bEnable']) is not bool)
            or ('m_bEnable' in known_raw and type(known_raw['m_bEnable']) is not bool)):
        return False
    # Time, channel-enable flag, and strategy-type representations are retained in the
    # observation log, never used as identity evidence. Every other raw field must agree.
    ignored = {'m_nOrderStrategyType', 'm_strInsertTime', 'm_bEnable'}
    if incoming_alias or (known_alias and source == 'callback'):
        ignored.update(('m_nRef', 'm_strOrderRef'))
    if stripped_terminal:
        ignored.update(('m_nTaskId', 'm_strRemark', 'm_strSource', 'm_strOrderStrategyType', 'm_strXTTrade'))
    amounts = {'amount', 'filled_amount', 'm_dTradeAmount'}
    float_prices = {'m_dTradedPrice', 'm_dPrice', 'm_dLimitPrice'}
    order_mult = state_item_unit_spec(doc, item)['order_report_multiplier']
    if order_mult <= 0:
        return False
    rounded_avg_replay = state_order_rounded_avg_price_replay(doc, row, raw, order_mult=order_mult)
    for key in set(raw) | set(known_raw):
        if key in ignored:
            continue
        if key in amounts:
            if state_amount_equivalent(raw.get(key), known_raw.get(key)):
                continue
            if rounded_avg_replay and key == 'm_dTradeAmount' and key in raw and key in known_raw:
                continue
            return False
        elif key in float_prices and key in raw and key in known_raw:
            left_dec, right_dec = state_nonnegative_decimal(raw.get(key)), state_nonnegative_decimal(known_raw.get(key))
            if left_dec is not None and right_dec is not None and state_float_representation_equal(left_dec, right_dec):
                continue
            if rounded_avg_replay and key == 'm_dTradedPrice':
                continue
            return False
        elif key == 'm_nOpType' and stripped_terminal and key in raw and key in known_raw:
            if raw.get(key) != known_raw.get(key) and raw.get(key) not in (2147483647, '2147483647'):
                return False
        elif raw.get(key) != known_raw.get(key):
            return False
    required = (('quantity', 'm_nVolumeTotalOriginal'), ('filled_quantity', 'm_nVolumeTraded'),
                ('status', 'execution_status', 'm_nOrderStatus'), ('m_dTradedPrice',),
                ('amount', 'filled_amount', 'm_dTradeAmount'))
    if any(state_value(raw, *keys) is None or state_value(known_raw, *keys) is None for keys in required):
        return False
    return (row.get('quantity') == state_number(raw, 'quantity', 'm_nVolumeTotalOriginal') * order_mult
            and row.get('filled_quantity') == state_number(raw, 'filled_quantity', 'm_nVolumeTraded') * order_mult
            and row.get('status') == state_status(state_value(raw, 'status', 'execution_status', 'm_nOrderStatus'),
                                                 state_ORDER_STATUS))


def state_evidence(doc, kind, raw, source, reason, observed_at):
    evidence = doc.setdefault('unassociated_evidence', [])
    if (
        (kind == 'deal' and reason == 'CONFLICTING_FILL_IDENTITY')
        or (kind == 'order' and reason == 'CONFLICTING_ORDER_REFERENCE')
    ):
        ignored = (
            {'m_nOrderStrategyType', 'm_dCommission', 'm_dComssion', 'm_dComission'}
            if kind == 'deal'
            else {'m_nOrderStrategyType'}
        )
        semantic = fingerprint({key: value for key, value in raw.items() if key not in ignored})
        for row in evidence:
            if (row.get('kind') == kind and row.get('source') == source and row.get('reason') == reason
                    and fingerprint({key: value for key, value in (row.get('raw') or {}).items()
                                     if key not in ignored}) == semantic):
                # Keep the unresolved representative and latch; the raw observation is persisted separately.
                return
    key = fingerprint({'kind': kind, 'raw': raw, 'reason': reason})
    if any(row.get('evidence_id') == key for row in doc.get('resolved_evidence', [])):
        return
    # Ignore only an explicitly adjudicated query duplicate; retain its raw observation.
    # m_nOrderStrategyType is the sole varying field in these approved snapshots.
    if kind == 'order' and source == 'query' and reason == 'CONFLICTING_ORDER_REFERENCE':
        semantic = {name: value for name, value in raw.items() if name != 'm_nOrderStrategyType'}
        for row in doc.get('resolved_evidence', []):
            resolution = row.get('resolution')
            known = row.get('raw') or {}
            if (row.get('kind') == kind and row.get('source') == source and row.get('reason') == reason
                    and isinstance(resolution, dict)
                    and resolution.get('kind') == 'MANUAL_NATIVE_REFERENCE_BINDING'
                    and resolution.get('order_id') == doc.get('order_id')
                    and resolution.get('decision_id') and resolution.get('evidence_sha256')
                    and known.get('m_strAccountID') == doc.get('account_id')
                    and known.get('m_strRemark') == doc.get('remark')
                    and {name: value for name, value in known.items() if name != 'm_nOrderStrategyType'} == semantic):
                return
    if not any(row['evidence_id'] == key for row in evidence):
        evidence.append({'evidence_id': key, 'kind': kind, 'raw': copy_json(raw),
                         'source': source, 'reason': reason, 'observed_at': observed_at})
    doc['reconciliation_complete'] = False
    doc['sync_status'] = 'INCOMPLETE'


def resolve_missing_order_evidence(doc):
    """仅以同账户、同日、同市场的双重 QMT 原生引用消解缺委托号回报。"""
    active = doc.get('unassociated_evidence', [])
    remaining = []
    changed = False
    for evidence in active:
        if evidence.get('kind') != 'order' or evidence.get('reason') != 'MISSING_QMT_ID':
            remaining.append(evidence)
            continue
        raw = evidence.get('raw') or {}
        ids = observation_identifiers('order', raw)
        scope = (ids['account_id'], ids['trading_day'], ids['market'])
        references = (state_id(raw.get('m_nRef')), state_id(raw.get('m_strOrderRef')))
        if not all(scope) or ids['account_id'] != doc.get('account_id') or not all(references):
            remaining.append(evidence)
            continue
        candidates = []
        conflict = False
        for row in doc['qmt_orders']:
            known = observation_identifiers('order', row.get('raw') or {})
            for key in ('account_id', 'trading_day', 'market', 'symbol', 'side',
                        'remark', 'qmt_task_id'):
                known[key] = known[key] or row.get(key)
            known_scope = (known['account_id'], known['trading_day'], known['market'])
            if known_scope != scope or not all(known_scope) or not row.get('qmt_order_id'):
                continue
            native = state_native_order_references(row)
            if not any(left == right for left, right in zip(references, native) if right):
                continue
            # 共享任一引用却在另一引用或业务字段上冲突时，不猜测子委托归属。
            if native != references or any(ids[key] and known[key] and ids[key] != known[key]
                                           for key in ('symbol', 'side', 'remark', 'qmt_task_id')):
                conflict = True
                continue
            candidates.append(row)
        if conflict or len(candidates) != 1:
            remaining.append(evidence)
            continue
        row = candidates[0]
        item = next((entry for entry in doc.get('items', ()) if entry.get('item_id') == row.get('item_id')), None)
        if item is None:
            item = state_item(doc, ids)
        order_mult = state_item_unit_spec(doc, item)['order_report_multiplier']
        if order_mult <= 0:
            remaining.append(evidence)
            continue
        # 旧回报可能带有查询尚未覆盖的累计成交；不能静默丢失该事实。
        cumulative = max(state_number(raw, 'm_nVolumeTraded'), state_number(raw, 'filled_quantity')) * order_mult
        if cumulative > row.get('filled_quantity', 0):
            remaining.append(evidence)
            continue
        resolved = copy_json(evidence)
        resolved['qmt_order_id'] = row['qmt_order_id']
        resolved['identity_basis'] = {'account_id': scope[0], 'trading_day': scope[1],
                                      'market': scope[2], 'm_nRef': references[0],
                                      'm_strOrderRef': references[1]}
        previous = doc.setdefault('resolved_evidence', [])
        if not any(item.get('evidence_id') == evidence.get('evidence_id') for item in previous):
            previous.append(resolved)
        changed = True
    if changed:
        doc['unassociated_evidence'] = remaining
        # 身份消解不是一次完整查询；由 mark_reconciled 明确释放对账门闩。
        doc['reconciliation_complete'] = False
    return changed


def apply_observation(doc, kind, raw, source, observed_at=None):
    before = copy_json(doc)
    stamp = observed_at or iso_datetime()
    ids = observation_identifiers(kind, raw)
    if not observation_identity_valid(kind, raw, ids):
        state_evidence(doc, kind, raw, source, 'INVALID_OBSERVATION_IDENTITY', stamp)
    elif kind == 'error':
        # 错误回调不能证明先前不确定调用未进入交易系统。
        doc['error'] = {'raw': copy_json(raw), 'source': source, 'observed_at': stamp}
        if doc['error'] != before.get('error'):
            doc['reconciliation_complete'] = False
        if doc['submission_status'] in ('QUEUED', 'SUBMITTING') and not doc['qmt_orders'] and not doc['qmt_tasks']:
            doc['submission_status'] = 'REJECTED'
    elif kind == 'deal':
        key = [ids['trading_day'], ids['market'], ids['trade_id']]
        item = state_item(doc, ids)
        if not all(key) or item is None:
            state_evidence(doc, kind, raw, source, 'MISSING_FILL_IDENTITY_OR_ITEM', stamp)
        else:
            previous = next((row for row in doc['fills'] if row['fill_key'] == key), None)
            spec = state_item_unit_spec(doc, item)
            deal_mult = spec['deal_report_multiplier']
            raw_quantity = state_number(raw, 'quantity', 'filled_quantity', 'm_nVolume')
            quantity = raw_quantity * deal_mult
            amount = state_value(raw, 'amount', 'filled_amount', 'm_dTradeAmount')
            try:
                amount = Decimal(str(amount))
                valid_amount = amount.is_finite() and amount >= 0
            except (InvalidOperation, ValueError):
                valid_amount = False
            if not valid_amount or raw_quantity <= 0 or deal_mult <= 0:
                state_evidence(doc, kind, raw, source, 'MISSING_FILL_ECONOMICS', stamp)
            elif previous is None:
                record = dict(ids, fill_key=key, item_id=item['item_id'], quantity=quantity,
                              amount=str(Decimal(str(amount))), raw=copy_json(raw), source=source, observed_at=stamp)
                if deal_mult != 1 or item.get('instrument_kind') == 'CB' or doc.get('instrument_kind') == 'CB':
                    record['raw_quantity'] = raw_quantity
                    record['quantity_unit'] = spec.get('external_unit') or 'BOND'
                    record['broker_unit_multiplier'] = deal_mult
                record.update(new_record_metadata())
                doc['fills'].append(record)
                doc['submission_status'] = 'CONFIRMED'
                doc['reconciliation_complete'] = False
            elif (previous['quantity'] != quantity or previous['item_id'] != item['item_id']
                  or any(previous.get(name) and ids.get(name) and previous[name] != ids[name]
                         for name in ('account_id', 'qmt_order_id', 'qmt_task_id', 'remark', 'symbol', 'side'))
                  or not state_fill_observation_equivalent(doc, previous, raw, source, amount)):
                state_evidence(doc, kind, raw, source, 'CONFLICTING_FILL_IDENTITY', stamp)
            else:
                # Keep the original entry and raw callback; equivalent queries are logged separately.
                return False
    elif kind in ('order', 'task'):
        id_name = 'qmt_order_id' if kind == 'order' else 'qmt_task_id'
        collection = doc['qmt_orders'] if kind == 'order' else doc['qmt_tasks']
        if not ids[id_name]:
            state_evidence(doc, kind, raw, source, 'MISSING_QMT_ID', stamp)
        else:
            # 委托号可能跨交易日复用；缺日期的已关联记录仅在唯一时补齐。
            matching = [row for row in collection if row[id_name] == ids[id_name]
                        and (not ids['trading_day'] or not row.get('trading_day') or row['trading_day'] == ids['trading_day'])
                        and (not ids['market'] or not row.get('market') or row['market'] == ids['market'])]
            if len(matching) > 1:
                state_evidence(doc, kind, raw, source, 'AMBIGUOUS_QMT_ID', stamp)
            else:
                record = matching[0] if matching else dict(ids, **new_record_metadata())
                if not matching:
                    collection.append(record)
                equivalent_query = kind == 'order' and state_equivalent_query_order(doc, record, raw, source)
                if equivalent_query and (source == 'query' or state_query_order_alias(raw, source)):
                    return False
                old_status = record.get('status', 'UNKNOWN')
                status = state_status(state_value(raw, 'status', 'execution_status', 'm_nOrderStatus') if kind == 'order'
                                      else state_value(raw, 'status', 'task_status', 'm_eStatus', 'm_nTaskStatus'),
                                      state_ORDER_STATUS if kind == 'order' else state_TASK_STATUS)
                terminal = state_TERMINAL if kind == 'order' else state_TASK_TERMINAL
                # 终态可由真实成交修正，旧的活动快照不能令已撤委托复活。
                if old_status in terminal and status not in terminal:
                    status = old_status
                if old_status == 'FILLED':
                    status = 'FILLED'
                previous_record = copy_json(record)
                record.update({key: value for key, value in ids.items() if value is not None})
                record.update(status=status, terminal=status in terminal)
                if kind == 'order':
                    # 成对保存引用，避免两个不完整快照拼出虚假的委托身份。
                    native_ref = state_id(raw.get('m_nRef'))
                    native_order_ref = state_id(raw.get('m_strOrderRef'))
                    previous_raw = previous_record.get('raw') or {}
                    previous_refs = state_native_order_references(previous_record)
                    reference_conflict = any(old and new and old != new for old, new in
                                             zip(previous_refs, (native_ref, native_order_ref)))
                    if (state_query_order_alias(previous_raw, previous_record.get('source'))
                            and native_ref and native_order_ref and not equivalent_query):
                        reference_conflict = True
                    if reference_conflict:
                        state_evidence(doc, kind, raw, source, 'CONFLICTING_ORDER_REFERENCE', stamp)
                        record.clear()
                        record.update(previous_record)
                        recompute_order(doc)
                        return doc != before
                    elif native_ref and native_order_ref:
                        record['native_ref'] = native_ref
                        record['native_order_ref'] = native_order_ref
                    item = state_item(doc, record)
                    record['item_id'] = item['item_id'] if item else None
                    order_mult = state_item_unit_spec(doc, item)['order_report_multiplier']
                    if order_mult <= 0:
                        state_evidence(doc, kind, raw, source, 'INVALID_UNIT_SPEC', stamp)
                        record.clear()
                        record.update(previous_record)
                        if not matching:
                            collection.pop()
                        recompute_order(doc)
                        return doc != before
                    record['quantity'] = max(record.get('quantity', 0),
                                             state_number(raw, 'quantity', 'm_nVolumeTotalOriginal') * order_mult)
                    record['filled_quantity'] = max(record.get('filled_quantity', 0),
                                                    state_number(raw, 'filled_quantity', 'm_nVolumeTraded') * order_mult)
                    if not item:
                        state_evidence(doc, kind, raw, source, 'MISSING_ITEM_MAPPING', stamp)
                    if str(raw.get('m_nOrderSubmitStatus')) == '53' and not record['terminal']:
                        for attempt in doc['attempts']:
                            if (attempt.get('kind') == 'CANCEL_ORDER'
                                    and str(attempt.get('target_id')) == ids['qmt_order_id']
                                    and attempt.get('cancel_request_id') == doc.get('active_cancel_request_id')):
                                attempt['status'] = 'REJECTED'
                                attempt['rejection_evidence'] = copy_json(raw)
                semantic_changed = previous_record != record
                if semantic_changed:
                    record.update(raw=copy_json(raw), source=source, observed_at=stamp)
                    doc['reconciliation_complete'] = False
                doc['submission_status'] = 'CONFIRMED'
    else:
        raise ValueError('unsupported observation kind: ' + str(kind))
    recompute_order(doc)
    return doc != before


def state_algorithm(doc):
    request = doc.get('request', {})
    return bool(doc.get('qmt_tasks') or request.get('execution', {}).get('type') in ('SLICED', 'SMART'))


def state_execution_finished(doc):
    # 未达目标可以是完整的结束事实；同步缺口则绝不能据此清理。
    if (doc.get('submission_status') != 'CONFIRMED' or not doc.get('reconciliation_complete')
            or doc.get('sync_status') != 'COMPLETE' or doc.get('unassociated_evidence')):
        return False
    tasks, orders = doc['qmt_tasks'], doc['qmt_orders']
    if not (tasks or orders) or (state_algorithm(doc) and not tasks):
        return False
    if any(not row.get('terminal') for row in tasks + orders):
        return False
    if doc.get('cancel_requested') and doc.get('cancel_status') in state_CANCEL_ACTIVE:
        return False
    return doc['execution_status'] in state_TERMINAL or doc['execution_status'] == 'INCOMPLETE'


def reconcile_pending(doc):
    """持久对账门闩：仅完整证据能使已进入 QMT 的订单退出。"""
    if doc.get('reconcile_requested') or doc.get('unassociated_evidence'):
        return True
    status = doc.get('submission_status')
    if status == 'QUEUED':
        return False
    entered = bool(doc.get('qmt_orders') or doc.get('qmt_tasks') or doc.get('fills'))
    if status in ('CANCELLED_LOCAL', 'EXPIRED', 'REJECTED') and not entered:
        return False
    if status in ('SUBMITTING', 'UNKNOWN'):
        return True
    return not state_execution_finished(doc)


def state_terminal_facts(doc):
    """记录已确认终态所依赖的事实，排除对账检查点与派生状态。"""
    derived = {'filled_quantity', 'filled_amount', 'open_quantity',
               'cancelled_quantity', 'execution_status'}
    return fingerprint({'submission_status': doc['submission_status'],
                        'request': doc.get('request'),
                        'items': [{key: value for key, value in item.items() if key not in derived}
                                  for item in doc['items']],
                        'qmt_orders': doc['qmt_orders'], 'qmt_tasks': doc['qmt_tasks'],
                        'fills': doc['fills'], 'error': doc.get('error'),
                        'unassociated_evidence': doc.get('unassociated_evidence'),
                        'resolved_evidence': doc.get('resolved_evidence')})


def state_reconciliation_facts(doc):
    """Closure evidence includes call outcomes and cancel intent, excluding derived status."""
    return fingerprint({'terminal_facts': state_terminal_facts(doc),
                        'attempts': doc.get('attempts', []),
                        'cancel_requested': doc.get('cancel_requested'),
                        'active_cancel_request_id': doc.get('active_cancel_request_id'),
                        'cancel_requests': [{key: value for key, value in row.items() if key != 'status'}
                                            for row in doc.get('cancel_requests', [])]})


def restore_terminal_reconciliation(doc):
    """Restore only an unchanged, persisted full closure; never infer historical coverage."""
    checkpoint = doc.get('terminal_reconciliation_checkpoint') or {}
    if (not checkpoint.get('reconciled_at') or doc.get('unassociated_evidence')
            or checkpoint.get('facts_fingerprint') != state_reconciliation_facts(doc)):
        return False
    candidate = copy_json(doc)
    candidate['reconciliation_complete'] = True
    candidate['reconcile_requested'] = False
    candidate['last_reconciled_at'] = checkpoint['reconciled_at']
    recompute_order(candidate)
    if candidate['execution_status'] not in state_TERMINAL or not state_execution_finished(candidate):
        return False
    doc.update(candidate)
    return True


def recompute_order(doc, now=None, reconciled=False, allow_local_complete=True):
    before = copy_json(doc)
    resolve_missing_order_evidence(doc)
    if reconciled:
        doc['reconciliation_complete'] = True
    if doc['submission_status'] == 'QUEUED' and doc.get('submit_before'):
        current = parse_timestamp(now) if isinstance(now, str) else (now or utc_now())
        if current >= parse_timestamp(doc['submit_before']):
            doc['submission_status'] = 'EXPIRED'
    identity_complete = all(row.get('trading_day') and row.get('market') and row.get('item_id')
                            for row in doc['qmt_orders'])
    complete = bool(doc.get('reconciliation_complete')) and not doc.get('unassociated_evidence') and identity_complete
    terminal_facts = state_terminal_facts(doc)
    # 查询失败只改变覆盖状态；已有完整对账确认的相同事实仍保留执行终态。
    preserve_terminal = (not complete and bool(doc.get('last_reconciled_at'))
                         and doc.get('terminal_facts_fingerprint') == terminal_facts)
    tasks = doc['qmt_tasks']
    tasks_stopped = bool(tasks) and all(row.get('terminal') for row in tasks)
    algorithm = state_algorithm(doc)
    producer_stopped = tasks_stopped if algorithm else True
    local = doc['submission_status'] in ('CANCELLED_LOCAL', 'EXPIRED', 'REJECTED') and not doc['qmt_orders'] and not doc['fills']
    has_submit_attempt = any(
        row.get('kind') == 'SUBMIT' and row.get('status') != 'ABORTED_NO_CALL'
        for row in doc.get('attempts', ())
    )
    local_unsent = (
        doc['submission_status'] in ('CANCELLED_LOCAL', 'EXPIRED')
        and not doc['qmt_orders']
        and not doc['fills']
        and not tasks
        and not has_submit_attempt
        and not doc.get('unassociated_evidence')
        and not doc.get('reconcile_requested')
    )
    if allow_local_complete and local_unsent:
        doc['reconciliation_complete'] = True
        complete = True
    fill_gap = False
    for item in doc['items']:
        orders = [row for row in doc['qmt_orders'] if row.get('item_id') == item['item_id']]
        fills = [row for row in doc['fills'] if row.get('item_id') == item['item_id']]
        item['filled_quantity'] = sum(row['quantity'] for row in fills)
        item['filled_amount'] = str(sum((Decimal(row['amount']) for row in fills), Decimal(0)))
        open_qty, cancelled_qty = 0, 0
        all_orders_filled = bool(orders)
        for row in orders:
            actual = sum(fill['quantity'] for fill in fills if fill.get('qmt_order_id') == row['qmt_order_id']
                         and (not row.get('trading_day') or fill['trading_day'] == row['trading_day'])
                         and (not row.get('market') or fill['market'] == row['market']))
            traded = max(row.get('filled_quantity', 0), actual)
            fill_gap = (fill_gap or traded > actual
                        or (row.get('status') == 'FILLED' and (not row.get('quantity') or actual < row['quantity'])))
            if row.get('quantity') and actual >= row['quantity']:
                row.update(status='FILLED', terminal=True)
            all_orders_filled = (all_orders_filled and row.get('status') == 'FILLED'
                                 and row.get('quantity', 0) > 0 and actual >= row['quantity'])
            remaining = max(0, row.get('quantity', 0) - traded)
            if row['status'] in ('CANCELLED', 'PARTIALLY_CANCELLED'):
                cancelled_qty += remaining
            elif not row.get('terminal'):
                open_qty += remaining
        item['open_quantity'] = open_qty
        item['cancelled_quantity'] = cancelled_qty
        qty = item.get('requested_quantity')
        filled = item['filled_quantity']
        terminal_orders = bool(orders) and all(row.get('terminal') for row in orders)
        # 达到目标不意味着算法停止，也不意味着超量/迟到子委托已无风险。
        if qty is not None and filled >= qty and producer_stopped and not any(not row.get('terminal') for row in orders):
            status = 'FILLED'
        elif (qty is None and item.get('requested_amount') is not None and not algorithm
              and doc.get('request', {}).get('execution', {}).get('type') == 'DIRECT'
              and (complete or preserve_terminal) and all_orders_filled):
            # 金额单的整手余款不要求成交额等于预算；须由每笔委托及稳定成交共同证明已成。
            status = 'FILLED'
        elif local:
            status = 'REJECTED' if doc['submission_status'] == 'REJECTED' else 'NOT_STARTED'
        elif terminal_orders and producer_stopped and (complete or preserve_terminal):
            if cancelled_qty:
                status = 'PARTIALLY_CANCELLED' if filled else 'CANCELLED'
            elif all(row['status'] == 'REJECTED' for row in orders):
                status = 'REJECTED'
            else:
                status = 'INCOMPLETE'
        elif open_qty:
            status = 'PARTIALLY_FILLED' if filled else 'WORKING'
        elif terminal_orders or tasks_stopped:
            status = 'INCOMPLETE'
        elif filled:
            status = 'PARTIALLY_FILLED'
        elif orders or tasks:
            status = 'WORKING' if any(row.get('status') != 'UNKNOWN' for row in orders + tasks) else 'UNKNOWN'
        else:
            status = 'UNKNOWN' if doc['submission_status'] in ('UNKNOWN', 'CONFIRMED') else 'NOT_STARTED'
        item['execution_status'] = status
    if fill_gap:
        complete = False
    statuses = [item['execution_status'] for item in doc['items']]
    if all(status == 'FILLED' for status in statuses):
        execution = 'FILLED'
    elif len(statuses) == 1:
        execution = statuses[0]
    elif all(status in state_TERMINAL for status in statuses):
        execution = 'PARTIALLY_CANCELLED' if any(item['filled_quantity'] for item in doc['items']) else ('REJECTED' if all(s == 'REJECTED' for s in statuses) else 'CANCELLED')
    elif 'WORKING' in statuses or 'PARTIALLY_FILLED' in statuses:
        execution = 'PARTIALLY_FILLED' if any(item['filled_quantity'] for item in doc['items']) else 'WORKING'
    elif 'INCOMPLETE' in statuses:
        execution = 'INCOMPLETE'
    else:
        execution = 'UNKNOWN' if 'UNKNOWN' in statuses else 'NOT_STARTED'
    if fill_gap or doc.get('unassociated_evidence'):
        execution = 'INCOMPLETE'
    doc['execution_status'] = execution
    if complete:
        if any(status in state_TERMINAL for status in statuses):
            doc['terminal_facts_fingerprint'] = state_terminal_facts(doc)
        else:
            doc.pop('terminal_facts_fingerprint', None)
    elif not preserve_terminal:
        doc.pop('terminal_facts_fingerprint', None)
    if doc['order_type'] == 'SINGLE':
        for field in ('filled_quantity', 'filled_amount', 'open_quantity', 'cancelled_quantity'):
            doc[field] = doc['items'][0][field]
    if doc.get('cancel_requested'):
        attempts = [row for row in doc['attempts'] if row.get('kind') in ('CANCEL_ORDER', 'CANCEL_TASK')
                    and row.get('cancel_request_id') == doc.get('active_cancel_request_id')]
        unresolved_attempts = [attempt for attempt in attempts if any(
            not row.get('terminal') and str(row.get('qmt_order_id' if attempt['kind'] == 'CANCEL_ORDER' else 'qmt_task_id')) == str(attempt.get('target_id'))
            for row in (doc['qmt_orders'] if attempt['kind'] == 'CANCEL_ORDER' else tasks))]
        live = any(not row.get('terminal') for row in doc['qmt_orders'])
        if doc['submission_status'] == 'CANCELLED_LOCAL':
            cancel = 'CONFIRMED'
        elif local:
            cancel = 'NOT_NEEDED'
        elif execution == 'FILLED' and producer_stopped and not live and complete:
            cancel = 'NOT_NEEDED'
        elif producer_stopped and not live and complete and (doc['qmt_orders'] or tasks):
            cancel = 'CONFIRMED'
        elif any(row.get('status') == 'UNKNOWN' for row in unresolved_attempts):
            cancel = 'UNKNOWN'
        elif unresolved_attempts and all(row.get('status') == 'REJECTED' for row in unresolved_attempts):
            cancel = 'REJECTED'
        elif not doc['qmt_orders'] and not tasks:
            cancel = 'WAITING_QMT_ID'
        else:
            cancel = 'PENDING' if attempts else 'REQUESTED'
        doc['cancel_status'] = cancel
        for request in doc['cancel_requests']:
            if request['canonical_cancel_request_id'] == doc.get('active_cancel_request_id'):
                request['status'] = cancel
    doc['sync_status'] = 'COMPLETE' if complete else ('PENDING' if doc['submission_status'] == 'QUEUED' and not doc.get('unassociated_evidence') else 'INCOMPLETE')
    doc['basket_cleanup_eligible'] = doc['order_type'] != 'SINGLE' and state_execution_finished(doc)
    doc['reconcile_pending'] = reconcile_pending(doc)
    return before != doc


def apply_cancel_request(doc, request):
    cancel_id = request['cancel_request_id']
    digest = fingerprint(request)
    previous = next((row for row in doc['cancel_requests'] if row['cancel_request_id'] == cancel_id), None)
    if previous:
        if previous['request_hash'] != digest:
            raise OrderError(409, 'CANCEL_ID_CONFLICT', 'cancel_request_id already has a different request')
        return copy_json(previous), 200
    recompute_order(doc)
    canonical = doc.get('active_cancel_request_id') if doc['cancel_status'] in state_CANCEL_ACTIVE else cancel_id
    record = {'cancel_request_id': cancel_id, 'canonical_cancel_request_id': canonical,
              'request_hash': digest, 'request': copy_json(request), 'status': 'REQUESTED'}
    record.update(new_record_metadata())
    doc['cancel_requests'].append(record)
    doc.update(cancel_requested=True, active_cancel_request_id=canonical)
    if doc['submission_status'] == 'QUEUED':
        doc['submission_status'] = 'CANCELLED_LOCAL'
    recompute_order(doc)
    return copy_json(record), 200 if record['status'] in ('CONFIRMED', 'NOT_NEEDED') else 202


def cancel_response(doc, cancel_request_id, replayed=False):
    record = next((row for row in doc['cancel_requests'] if row['cancel_request_id'] == cancel_request_id), None)
    if record is None:
        raise OrderError(404, 'CANCEL_NOT_FOUND', 'cancel request does not exist')
    result = copy_json(record)
    result.pop('request_hash', None)
    result.pop('record_id', None)
    result.update(order_id=doc['order_id'], client_order_id=doc['client_order_id'],
                  account_id=doc['account_id'], submission_status=doc['submission_status'],
                  execution_status=doc['execution_status'], cancel_status=record['status'], replayed=replayed)
    return result


def pending_cancellations(doc):
    if not doc.get('cancel_requested') or doc['submission_status'] == 'CANCELLED_LOCAL':
        return []
    request_id = doc.get('active_cancel_request_id')
    tasks = doc['qmt_tasks']
    if state_algorithm(doc) and not tasks:
        return []
    live_tasks = [row for row in tasks if not row.get('terminal')]
    targets = [('CANCEL_TASK', row['qmt_task_id'], row) for row in live_tasks]
    if not live_tasks:
        targets = [('CANCEL_ORDER', row['qmt_order_id'], row) for row in doc['qmt_orders'] if not row.get('terminal')]
    actions = []
    for kind, target, row in targets:
        attempts = [attempt for attempt in doc['attempts'] if attempt.get('kind') == kind and str(attempt.get('target_id')) == str(target)]
        # 返回成功只是调用确认；等待真实回报，绝不对UNKNOWN盲重试。
        if any(attempt.get('status') in ('CALLING', 'RETURNED', 'UNKNOWN', 'CONFIRMED') for attempt in attempts):
            continue
        # 停止门闩证明未进入QMT的调用可以续派；明确失败仍要求新撤单ID。
        if any(attempt.get('cancel_request_id') == request_id and attempt.get('status') != 'ABORTED_NO_CALL'
               for attempt in attempts):
            continue
        actions.append({'kind': kind, 'target_id': target, 'cancel_request_id': request_id,
                        'market': row.get('market'), 'trading_day': row.get('trading_day')})
    return actions


def is_order_active(doc):
    if doc['submission_status'] == 'QUEUED':
        return True
    if doc['submission_status'] in ('CANCELLED_LOCAL', 'EXPIRED', 'REJECTED') and not doc['qmt_orders'] and not doc['qmt_tasks']:
        return False
    return not state_execution_finished(doc)


def mark_reconciled(doc, complete=True, now=None):
    before = copy_json(doc)
    # 旧文档尚无事实指纹时，先保存已经完整确认的终态，再记录失败检查点。
    if (not complete and not doc.get('terminal_facts_fingerprint')
            and doc.get('reconciliation_complete') and doc.get('sync_status') == 'COMPLETE'
            and doc.get('last_reconciled_at')
            and any(item.get('execution_status') in state_TERMINAL for item in doc['items'])):
        doc['terminal_facts_fingerprint'] = state_terminal_facts(doc)
    resolve_missing_order_evidence(doc)
    effective_complete = bool(complete) and not doc.get('unassociated_evidence')
    doc['reconciliation_complete'] = effective_complete
    if effective_complete:
        doc['last_reconciled_at'] = now if isinstance(now, str) else iso_datetime(now)
        doc['reconcile_requested'] = False
    recompute_order(doc, now=now, allow_local_complete=effective_complete)
    if effective_complete and doc['execution_status'] in state_TERMINAL and state_execution_finished(doc):
        doc['terminal_reconciliation_checkpoint'] = {
            'facts_fingerprint': state_reconciliation_facts(doc),
            'reconciled_at': doc['last_reconciled_at']}
    return before != doc
