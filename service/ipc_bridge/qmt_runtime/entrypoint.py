# -*- coding: utf-8 -*-
"""QMT callbacks and scheduler. Only the schedule callback dispatches APIs."""
import datetime as dt
import math
import re
from .executor import QmtRuntime, DeferredResult, console_log

_RUNTIME = None
_TIMER = None
_ADAPTER = None


def _setting(apis, context, name, default):
    return apis.get(name, apis.get(name.upper(), getattr(context, name, default)))


def _account_id(value):
    if isinstance(value, str) and value.strip():
        return value.strip()
    if type(value) is int and value > 0:
        return str(value)
    if type(value) is float and math.isfinite(value) and value.is_integer() and 0 < value < 2 ** 53:
        return str(int(value))
    raise ValueError('account_id must be nonempty string or exact positive integer')


def _positive_integer(value, name):
    if type(value) is str and re.match(r'^[0-9]+$', value.strip()):
        value = int(value.strip())
    if type(value) is float and math.isfinite(value) and value.is_integer():
        value = int(value)
    if type(value) is not int or value < 1:
        raise ValueError(name + ' must be a positive integer')
    return value


def _panel_boolean(value, name):
    """Strict boolean parser for QMT GUI panel params (v3-Nit-1 fail-closed)."""
    if type(value) is bool:
        return value
    if type(value) is int:
        if value in (0, 1):
            return bool(value)
        raise ValueError(name + ' must be a boolean')
    if type(value) is float:
        if math.isfinite(value) and value in (0.0, 1.0):
            return bool(int(value))
        raise ValueError(name + ' must be a boolean')
    if type(value) is str:
        text = value.strip().lower()
        if text in ('true', '1'):
            return True
        if text in ('false', '0'):
            return False
    raise ValueError(name + ' must be a boolean')


def start(context, apis, role, executor_factory):
    global _RUNTIME, _TIMER, _ADAPTER
    if _RUNTIME is not None:
        raise RuntimeError('IPC strategy already running')
    if role not in ('feed', 'order'):
        raise ValueError('invalid role')
    bridge_id = _setting(apis, context, 'bridge_id', 'default')
    if not isinstance(bridge_id, str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,64}', bridge_id):
        raise ValueError('invalid bridge_id')
    if role == 'order':
        account_id = _account_id(_setting(apis, context, 'account_id', '66027616'))
    else:
        account_id = None
    pipe_name = str(_setting(apis, context, 'pipe_name',
                            '\\\\.\\pipe\\qmt-bridge.{0}.{1}'.format(bridge_id, role)))
    interval = _positive_integer(_setting(apis, context, 'schedule_interval_ms', 10), 'schedule_interval_ms')
    budget = _positive_integer(_setting(apis, context, 'schedule_budget_ms', 50), 'schedule_budget_ms')
    if interval < 1 or budget < 1 or not bridge_id:
        raise ValueError('invalid IPC settings')
    if role == 'order':
        context.set_account(account_id)
    execute, _ADAPTER = executor_factory(context, apis, account_id,
                                         lambda: runtime.request_context)
    runtime = QmtRuntime(role, bridge_id, account_id, pipe_name, execute, budget_ms=budget)
    _RUNTIME = runtime
    try:
        _TIMER = context.schedule_run(process_ipc_requests, '20200101000000', -1,
                                      dt.timedelta(milliseconds=interval), 'ipc_' + role + '_timer')
    except Exception:
        _RUNTIME.close()
        _RUNTIME = None
        raise
    if role == 'order':
        print('IPC_ORDER started bridge={0} account={1}'.format(bridge_id, account_id))
    else:
        print('IPC_FEED started role=FEED bridge={0}'.format(bridge_id))


def start_unified_runtime(context, apis, order_executor_factory, feed_executor_factory, runtime_factory):
    global _RUNTIME, _TIMER, _ADAPTER
    if _RUNTIME is not None:
        raise RuntimeError('IPC strategy already running')
    bridge_id = _setting(apis, context, 'bridge_id', 'default')
    if not isinstance(bridge_id, str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,64}', bridge_id):
        raise ValueError('invalid bridge_id')
    worker_id = _setting(apis, context, 'worker_id', 'u1')
    if not isinstance(worker_id, str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,32}', worker_id):
        raise ValueError('invalid worker_id')
    order_enabled = _panel_boolean(_setting(apis, context, 'order_enabled', True), 'order_enabled')
    allow_download = _panel_boolean(
        _setting(apis, context, 'allow_unified_download', False),
        'allow_unified_download',
    )
    raw_pipe_name = _setting(apis, context, 'pipe_name', None)
    if raw_pipe_name is not None and str(raw_pipe_name).strip():
        raise ValueError('IPC_UNIFIED does not accept pipe_name; use order_pipe_name / feed_pipe_name')
    raw_order_pipe = _setting(apis, context, 'order_pipe_name', None)
    if not order_enabled and raw_order_pipe is not None and str(raw_order_pipe).strip():
        raise ValueError('order_pipe_name cannot be set when order_enabled is False')
    raw_feed_pipe = _setting(apis, context, 'feed_pipe_name', None)

    default_order_pipe = '\\\\.\\pipe\\qmt-bridge.{0}.u.{1}.order'.format(bridge_id, worker_id)
    default_feed_pipe = '\\\\.\\pipe\\qmt-bridge.{0}.u.{1}.feed'.format(bridge_id, worker_id)
    if order_enabled:
        order_pipe_name = (
            str(raw_order_pipe).strip()
            if raw_order_pipe is not None and str(raw_order_pipe).strip()
            else default_order_pipe
        )
    else:
        order_pipe_name = None
    feed_pipe_name = (
        str(raw_feed_pipe).strip()
        if raw_feed_pipe is not None and str(raw_feed_pipe).strip()
        else default_feed_pipe
    )

    interval = _positive_integer(_setting(apis, context, 'schedule_interval_ms', 10), 'schedule_interval_ms')
    budget = _positive_integer(_setting(apis, context, 'schedule_budget_ms', 50), 'schedule_budget_ms')
    if interval < 1 or budget < 1:
        raise ValueError('invalid IPC settings')

    if order_enabled:
        account_id = _account_id(_setting(apis, context, 'account_id', '66027616'))
        context.set_account(account_id)
    else:
        account_id = None

    runtime_ref = [None]
    feed_execute, _ = feed_executor_factory(
        context, apis, None, lambda: runtime_ref[0].request_context if runtime_ref[0] is not None else {}
    )
    if order_enabled:
        order_execute, adapter = order_executor_factory(
            context, apis, account_id,
            lambda: runtime_ref[0].request_context if runtime_ref[0] is not None else {},
        )
    else:
        order_execute, adapter = None, None

    runtime = runtime_factory(
        bridge_id,
        worker_id,
        account_id,
        order_pipe_name,
        feed_pipe_name,
        order_execute,
        feed_execute,
        order_enabled=order_enabled,
        budget_ms=budget,
        allow_unified_download=allow_download,
    )
    runtime_ref[0] = runtime
    _RUNTIME = runtime
    _ADAPTER = adapter
    try:
        # v3-Nit-2: unique timer name per (bridge_id, worker_id) for multi-instance coexistence.
        _TIMER = context.schedule_run(
            process_ipc_requests,
            '20200101000000',
            -1,
            dt.timedelta(milliseconds=interval),
            'ipc_unified_{0}_{1}_timer'.format(bridge_id, worker_id),
        )
    except Exception:
        _RUNTIME.close()
        _RUNTIME = None
        _ADAPTER = None
        raise
    if order_enabled:
        print('IPC_UNIFIED started bridge={0} worker={1} order_enabled=True account={2}'.format(
            bridge_id, worker_id, account_id))
    else:
        print('IPC_UNIFIED started bridge={0} worker={1} order_enabled=False'.format(
            bridge_id, worker_id))


def process_ipc_requests(ContextInfo):
    runtime = _RUNTIME
    if runtime is not None:
        runtime.tick()


def stop(ContextInfo):
    global _RUNTIME, _TIMER, _ADAPTER
    runtime, timer = _RUNTIME, _TIMER
    _RUNTIME = _TIMER = _ADAPTER = None
    if runtime is not None:
        runtime.closed = True
    try:
        if timer is not None:
            ContextInfo.cancel_schedule_run(timer)
    finally:
        if runtime is not None:
            runtime.close()


def handlebar(ContextInfo):
    pass


def _callback(event, value):
    runtime, adapter = _RUNTIME, _ADAPTER
    if runtime is None or adapter is None:
        return
    try:
        runtime.observe(event, adapter.snapshot(value))
    except Exception as exc:
        runtime.gap = True
        print('IPC callback snapshot failed: {0}'.format(exc))


def order_callback(ContextInfo, orderInfo):
    _callback('order', orderInfo)


def deal_callback(ContextInfo, dealInfo):
    _callback('deal', dealInfo)


def task_callback(ContextInfo, taskInfo):
    _callback('task', taskInfo)


def orderError_callback(ContextInfo, passOrderInfo, msg):
    runtime, adapter = _RUNTIME, _ADAPTER
    if runtime is None or adapter is None:
        return
    try:
        payload = adapter.snapshot(passOrderInfo)
        if not isinstance(payload, dict):
            raise ValueError('error callback must snapshot to an object')
        payload['error_message'] = str(msg)
        runtime.observe('error', payload)
    except Exception as exc:
        runtime.gap = True
        print('IPC error snapshot failed: {0}'.format(exc))


def account_callback(ContextInfo, accountInfo):
    pass
