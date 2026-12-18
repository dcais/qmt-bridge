# -*- coding: utf-8 -*-
"""Unified Feed micro-sliced executor and QMT strategy entrypoint (Python 3.6 / GBK compatible)."""
import time

from service.ipc_bridge.ipc_protocol.feed_contracts import (
    BATCH_METHODS,
    FeedError,
    MARKET_DATA_DIVIDEND_TYPES,
    MAX_FULL_TICK_JSON_VALUES,
    MAX_FULL_TICK_STOCKS,
    MAX_MARKET_DATA_CELLS,
    MAX_MARKET_DATA_JSON_VALUES,
    MAX_MARKET_DATA_STOCKS,
    normalize_boolean,
    normalize_financial_list,
    normalize_financial_name,
)
from ..entrypoint import start_unified_runtime
from ..executor import DeferredResult
from ..feed.api import (
    BatchJob,
    bind_feed_apis,
    dispatch_request,
    market_data_frame_to_json,
    normalize_market_data_count,
    normalize_market_data_fields,
    normalize_market_data_time,
    process_batch_request,
    qmt_json_value,
)
from ..order.entrypoint import create_order_executor
from ..unified_executor import UnifiedQmtRuntime


UNIFIED_FULL_TICK_SLICE_SIZE = 5
UNIFIED_BATCH_LIMITS = {
    'get_instrument_details': (4, 0.008),
    'get_weights_in_index': (4, 0.008),
    'get_divid_factors_batch': (2, 0.010),
}


def _dedup_preserve_order(items):
    seen = set()
    result = []
    for item in items:
        if item not in seen:
            seen.add(item)
            result.append(item)
    return result


def _run_full_tick_slice(context, chunk, normalized, json_budget):
    result = context.get_full_tick(chunk)
    if not isinstance(result, dict):
        raise FeedError(
            500,
            'INVALID_QMT_RESULT',
            'get_full_tick did not return a dict',
        )
    if len(result) > len(chunk):
        raise FeedError(
            500,
            'INVALID_QMT_RESULT',
            'get_full_tick returned too many stock results',
        )
    chunk_set = set(chunk)
    for stockcode, tick in result.items():
        if not isinstance(stockcode, str) or stockcode not in chunk_set:
            raise FeedError(
                500,
                'INVALID_QMT_RESULT',
                'get_full_tick returned an unexpected stock code',
            )
        if not isinstance(tick, dict) or not all(isinstance(field, str) for field in tick):
            raise FeedError(
                500,
                'INVALID_QMT_RESULT',
                'get_full_tick returned an invalid tick dict',
            )
        try:
            normalized[stockcode] = qmt_json_value(tick, json_budget)
        except (TypeError, ValueError):
            raise FeedError(
                500,
                'INVALID_QMT_RESULT',
                'get_full_tick result exceeds JSON limits',
            )


def _execute_unified_full_tick(context, params):
    allowed_params = {'stock_code'}
    unknown_params = set(params) - allowed_params
    if unknown_params:
        raise FeedError(
            400,
            'INVALID_PARAMS',
            'unsupported full tick params: {0}'.format(','.join(sorted(unknown_params))),
        )
    # Validate original undeduplicated params first to preserve 100% of 400 contract.
    stocks = normalize_financial_list(
        params.get('stock_code'),
        'stock_code',
        MAX_FULL_TICK_STOCKS,
        stockcodes=True,
    )
    dedup_stocks = _dedup_preserve_order(stocks)
    normalized = {}
    json_budget = [MAX_FULL_TICK_JSON_VALUES]
    if len(dedup_stocks) <= UNIFIED_FULL_TICK_SLICE_SIZE:
        _run_full_tick_slice(context, dedup_stocks, normalized, json_budget)
        return normalized

    state = {'pos': 0}

    def step():
        pos = state['pos']
        chunk = dedup_stocks[pos:pos + UNIFIED_FULL_TICK_SLICE_SIZE]
        _run_full_tick_slice(context, chunk, normalized, json_budget)
        pos += len(chunk)
        state['pos'] = pos
        if pos < len(dedup_stocks):
            return False, None
        return True, normalized

    return DeferredResult(step)


def _run_market_data_slice(context, fields, chunk, period, start_time, end_time,
                           count, dividend_type, fill_data, subscribe,
                           normalized, result_cells, json_budget):
    result = context.get_market_data_ex(
        fields,
        chunk,
        period=period,
        start_time=start_time,
        end_time=end_time,
        count=count,
        dividend_type=dividend_type,
        fill_data=fill_data,
        subscribe=subscribe,
    )
    if not isinstance(result, dict):
        raise FeedError(
            500,
            'INVALID_QMT_RESULT',
            'get_market_data_ex did not return a dict',
        )
    if len(result) > MAX_MARKET_DATA_STOCKS or len(normalized) + len(result) > MAX_MARKET_DATA_STOCKS:
        raise FeedError(
            500,
            'INVALID_QMT_RESULT',
            'get_market_data_ex returned too many stock results',
        )
    for stockcode, frame in result.items():
        if not isinstance(stockcode, str):
            raise FeedError(
                500,
                'INVALID_QMT_RESULT',
                'get_market_data_ex returned a non-string stock code',
            )
        table, table_cells = market_data_frame_to_json(
            frame,
            count,
            MAX_MARKET_DATA_CELLS - result_cells[0],
            json_budget,
        )
        result_cells[0] += table_cells
        normalized[stockcode] = table


def _execute_unified_market_data_ex(context, params):
    allowed_params = {
        'fields',
        'stock_code',
        'period',
        'start_time',
        'end_time',
        'count',
        'dividend_type',
        'fill_data',
        'subscribe',
    }
    unknown_params = set(params) - allowed_params
    if unknown_params:
        raise FeedError(
            400,
            'INVALID_PARAMS',
            'unsupported market data params: {0}'.format(','.join(sorted(unknown_params))),
        )
    period = normalize_financial_name(params.get('period', 'follow'), 'period')
    fields = normalize_market_data_fields(params.get('fields'), context, period)
    # Validate original undeduplicated stock_code & estimated_cells first (400 contract parity).
    stocks = normalize_financial_list(
        params.get('stock_code'),
        'stock_code',
        MAX_MARKET_DATA_STOCKS,
        stockcodes=True,
    )
    start_time, start_value = normalize_market_data_time(params.get('start_time'), 'start_time')
    end_time, end_value = normalize_market_data_time(params.get('end_time'), 'end_time')
    if start_value is not None and end_value is not None and start_value > end_value:
        raise FeedError(400, 'INVALID_PARAMS', 'start_time must not be after end_time')
    count = normalize_market_data_count(params.get('count', 1))
    dividend_type = params.get('dividend_type', 'follow')
    if not isinstance(dividend_type, str) or dividend_type.strip() not in MARKET_DATA_DIVIDEND_TYPES:
        raise FeedError(400, 'INVALID_PARAMS', 'dividend_type is not supported')
    dividend_type = dividend_type.strip()
    fill_data = normalize_boolean(params.get('fill_data'), 'fill_data', False)
    subscribe = normalize_boolean(params.get('subscribe'), 'subscribe', False)
    if subscribe:
        raise FeedError(400, 'INVALID_PARAMS', 'subscribe=true is not supported by the HTTP feed')

    estimated_cells = count * len(stocks) * len(fields)
    if estimated_cells > MAX_MARKET_DATA_CELLS:
        raise FeedError(
            400,
            'INVALID_PARAMS',
            'market data request exceeds {0} estimated cells'.format(MAX_MARKET_DATA_CELLS),
        )

    dedup_stocks = _dedup_preserve_order(stocks)
    slice_size = 2 if (count <= 100 and period.lower() != 'tick') else 1
    normalized = {}
    result_cells = [0]
    json_budget = [MAX_MARKET_DATA_JSON_VALUES]

    if len(dedup_stocks) <= slice_size:
        _run_market_data_slice(
            context, fields, dedup_stocks, period, start_time, end_time,
            count, dividend_type, fill_data, subscribe,
            normalized, result_cells, json_budget,
        )
        return normalized

    state = {'pos': 0}

    def step():
        pos = state['pos']
        chunk = dedup_stocks[pos:pos + slice_size]
        _run_market_data_slice(
            context, fields, chunk, period, start_time, end_time,
            count, dividend_type, fill_data, subscribe,
            normalized, result_cells, json_budget,
        )
        pos += len(chunk)
        state['pos'] = pos
        if pos < len(dedup_stocks):
            return False, None
        return True, normalized

    return DeferredResult(step)


def create_unified_feed_executor(context, apis, account_id=None, request_context=None,
                                 clock=time.monotonic):
    bind_feed_apis(apis)

    def execute(method, params):
        request = {'method': method, 'params': params}
        if not isinstance(method, str) or not isinstance(params, dict):
            raise FeedError(400, 'INVALID_REQUEST', 'method and params are required')
        if method in BATCH_METHODS:
            job = BatchJob(request)
            max_items, max_seconds = UNIFIED_BATCH_LIMITS.get(method, (4, 0.008))

            def step():
                started = clock()
                items = 0
                while items < max_items:
                    done = process_batch_request(context, job)
                    items += 1
                    if done:
                        return True, job.result
                    if (clock() - started) >= max_seconds:
                        break
                return False, None

            return DeferredResult(step)
        if method == 'get_full_tick':
            return _execute_unified_full_tick(context, params)
        if method == 'get_market_data_ex':
            return _execute_unified_market_data_ex(context, params)
        return dispatch_request(context, request)

    return execute, None


def start_unified(context, apis):
    start_unified_runtime(
        context,
        apis,
        create_order_executor,
        create_unified_feed_executor,
        UnifiedQmtRuntime,
    )
