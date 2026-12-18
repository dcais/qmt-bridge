"""Real Windows named-pipe concurrent stress tests (A / B1 / B2 / C) for IPC_UNIFIED (v3)."""
from concurrent.futures import ThreadPoolExecutor
import os
import threading
import time
from types import SimpleNamespace
import uuid

from prometheus_client.parser import text_string_to_metric_families
import pytest

from service.ipc_bridge.app import BridgeHost
from service.ipc_bridge.config import Config
from service.ipc_bridge.qmt_runtime.unified.entrypoint import create_unified_feed_executor
from service.ipc_bridge.qmt_runtime.unified_executor import UnifiedQmtRuntime


TOKEN = "unified-stress-token-0123456789abcdef0123"


class StressFrame:
    ndim = 2

    def __init__(self, rows, cols):
        self.index = [f"202601{i + 1:02d}" for i in range(rows)]
        self.columns = list(cols)
        self._data = [[1.0 for _ in cols] for _ in range(rows)]

    @property
    def values(self):
        data = self._data
        return SimpleNamespace(tolist=lambda: data)


def _wait_until(predicate, timeout=3.0, interval=0.01):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return bool(predicate())


def _percentile(values, pct):
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, int(round((pct / 100.0) * (len(ordered) - 1)))))
    return ordered[idx]


def _start_timer_thread(runtime, interval=0.005):
    stop_event = threading.Event()

    def loop():
        while not stop_event.is_set() and not runtime.closed:
            runtime.tick()
            stop_event.wait(interval)

    thread = threading.Thread(target=loop, daemon=True)
    thread.start()
    return stop_event, thread


def _assert_no_duplicate_prometheus_series(text):
    seen = set()
    for family in text_string_to_metric_families(text):
        for sample in family.samples:
            key = (sample.name, frozenset(sample.labels.items()))
            assert key not in seen, f"Duplicated timeseries: {key}"
            seen.add(key)


def _make_mock_qmt_context(ft_slice_ms=1.5, md_slice_ms=2.0, detail_ms=1.0):
    def get_full_tick(codes):
        time.sleep(ft_slice_ms / 1000.0)
        return {c: {"lastPrice": 10.0, "volume": 100} for c in codes}

    def get_market_data_ex(fields, codes, **kw):
        time.sleep(md_slice_ms / 1000.0)
        return {c: StressFrame(5, fields) for c in codes}

    def get_instrument_detail(code, iscomplete=False):
        time.sleep(detail_ms / 1000.0)
        return {"InstrumentName": code}

    return SimpleNamespace(
        get_full_tick=get_full_tick,
        get_market_data_ex=get_market_data_ex,
        get_instrument_detail=get_instrument_detail,
    )


@pytest.mark.skipif(os.name != "nt", reason="Windows named pipes required")
def test_stress_a_feed_flood_protects_order_latency(tmp_path):
    bid = f"sa_{uuid.uuid4().hex[:8]}"
    ctx = _make_mock_qmt_context(ft_slice_ms=1.5, md_slice_ms=2.0, detail_ms=1.0)
    feed_exec, _ = create_unified_feed_executor(ctx, {})

    def order_exec(method, params):
        time.sleep(0.003)  # mock 3ms native order call
        return {"ok": True, "method": method}

    rt = UnifiedQmtRuntime(
        bid, "u1", "66027616",
        rf"\\.\pipe\qmt-bridge.{bid}.u.u1.order",
        rf"\\.\pipe\qmt-bridge.{bid}.u.u1.feed",
        order_exec, feed_exec, order_enabled=True,
    )
    cfg = Config(
        bridge_id=bid, account_id="66027616", token=TOKEN,
        order_target="unified:u1", feed_target="unified:u1", log_directory=str(tmp_path),
    )
    host = BridgeHost(cfg)
    host.order_link.authorize = lambda: {"authority": ["e1", 1], "remaining_seconds": 10.0}
    stop_rt, rt_thread = _start_timer_thread(rt, interval=0.004)
    host.feed_link.start()
    host.order_link.start()
    try:
        assert _wait_until(lambda: host.feed_link.ready and host.order_link.ready, timeout=3.0)
        assert _wait_until(lambda: rt.order_ch.authority is not None, timeout=2.0)

        stop_flood = threading.Event()
        stocks10 = [f"0000{i:02d}.SZ" for i in range(10)]
        stocks6 = [f"6000{i:02d}.SH" for i in range(6)]
        flood_ok = [0]
        flood_lock = threading.Lock()

        def flood_worker(idx):
            while not stop_flood.is_set():
                try:
                    mod = idx % 3
                    if mod == 0:
                        host.feed_link.call(
                            "get_market_data_ex",
                            {"stock_code": stocks6, "fields": ["open", "close"], "period": "1d", "count": 20},
                            timeout=5.0,
                        )
                    elif mod == 1:
                        host.feed_link.call("get_instrument_details", {"stock_code": stocks6}, timeout=5.0)
                    else:
                        host.feed_link.call("get_full_tick", {"stock_code": stocks10}, timeout=5.0)
                    with flood_lock:
                        flood_ok[0] += 1
                except Exception:
                    if stop_flood.is_set():
                        break

        with ThreadPoolExecutor(max_workers=16) as pool:
            futs = [pool.submit(flood_worker, i) for i in range(16)]
            # Wait briefly for feed flood to saturate feed queue.
            time.sleep(0.05)

            latencies_ms = []
            for i in range(100):
                method = "order.cancel_action" if i % 2 == 0 else "order.submit"
                t0 = time.monotonic()
                res = host.order_link.call(
                    method,
                    {"action": {"i": i}} if method == "order.cancel_action" else {"document": {"i": i}},
                    timeout=3.0,
                    metadata={"authority": ["e1", 1]},
                )
                dt_ms = (time.monotonic() - t0) * 1000.0
                assert res["ok"] is True
                latencies_ms.append(dt_ms)

            stop_flood.set()
            for f in futs:
                f.result(timeout=5.0)

        p50 = _percentile(latencies_ms, 50)
        p95 = _percentile(latencies_ms, 95)
        p99 = _percentile(latencies_ms, 99)
        print(f"STRESS_A_METRICS p50={p50:.2f}ms p95={p95:.2f}ms p99={p99:.2f}ms flood_ok={flood_ok[0]}")
        assert p50 < 25.0, f"p50={p50:.2f}ms >= 25ms"
        assert p95 < 50.0, f"p95={p95:.2f}ms >= 50ms"
        assert p99 < 80.0, f"p99={p99:.2f}ms >= 80ms"
        assert flood_ok[0] > 0
    finally:
        host.feed_link.stop()
        host.order_link.stop()
        stop_rt.set()
        rt_thread.join(2.0)
        rt.close()


@pytest.mark.skipif(os.name != "nt", reason="Windows named pipes required")
def test_stress_b1_b2_order_storm_protects_feed_bounded_progress(tmp_path):
    bid = f"sb_{uuid.uuid4().hex[:8]}"
    ctx = _make_mock_qmt_context(ft_slice_ms=1.0, md_slice_ms=1.5, detail_ms=0.8)
    feed_exec, _ = create_unified_feed_executor(ctx, {})

    def order_exec(method, params):
        time.sleep(0.003 if method.startswith("order.submit") or method.startswith("order.cancel") else 0.005)
        return {"ok": True}

    rt = UnifiedQmtRuntime(
        bid, "u1", "66027616",
        rf"\\.\pipe\qmt-bridge.{bid}.u.u1.order",
        rf"\\.\pipe\qmt-bridge.{bid}.u.u1.feed",
        order_exec, feed_exec, order_enabled=True,
    )
    cfg = Config(
        bridge_id=bid, account_id="66027616", token=TOKEN,
        order_target="unified:u1", feed_target="unified:u1", log_directory=str(tmp_path),
    )
    host = BridgeHost(cfg)
    host.order_link.authorize = lambda: {"authority": ["e1", 1], "remaining_seconds": 10.0}
    stop_rt, rt_thread = _start_timer_thread(rt, interval=0.004)
    host.feed_link.start()
    host.order_link.start()
    try:
        assert _wait_until(lambda: host.feed_link.ready and host.order_link.ready, timeout=3.0)
        assert _wait_until(lambda: rt.order_ch.authority is not None, timeout=2.0)

        stop_storm = threading.Event()
        storm_count = [0]
        storm_lock = threading.Lock()

        def order_storm_worker(idx):
            while not stop_storm.is_set():
                try:
                    if idx % 2 == 0:
                        host.order_link.call(
                            "order.submit", {"document": {"idx": idx}},
                            timeout=5.0, metadata={"authority": ["e1", 1]},
                        )
                    else:
                        host.order_link.call("order.query", {"kind": "order"}, timeout=5.0)
                    with storm_lock:
                        storm_count[0] += 1
                except Exception:
                    if stop_storm.is_set():
                        break

        stocks20 = [f"0000{i:02d}.SZ" for i in range(20)]
        with ThreadPoolExecutor(max_workers=28) as pool:
            storm_futs = [pool.submit(order_storm_worker, i) for i in range(6)]
            time.sleep(0.05)

            # B1a: 4 concurrent 20-stock get_full_tick < 1.5s
            t0 = time.monotonic()
            b1_ft = [
                pool.submit(host.feed_link.call, "get_full_tick", {"stock_code": stocks20}, 5.0)
                for _ in range(4)
            ]
            for f in b1_ft:
                assert len(f.result(timeout=5.0)) == 20
            b1_ft_s = time.monotonic() - t0

            # B1b: 4 concurrent 20-stock get_instrument_details < 2.5s
            t1 = time.monotonic()
            b1_det = [
                pool.submit(host.feed_link.call, "get_instrument_details", {"stock_code": stocks20}, 5.0)
                for _ in range(4)
            ]
            for f in b1_det:
                assert len(f.result(timeout=5.0)["results"]) == 20
            b1_det_s = time.monotonic() - t1

            # B2: 20 concurrent 20-stock get_full_tick < 4.0s
            t2 = time.monotonic()
            b2_ft = [
                pool.submit(host.feed_link.call, "get_full_tick", {"stock_code": stocks20}, 8.0)
                for _ in range(20)
            ]
            for f in b2_ft:
                assert len(f.result(timeout=8.0)) == 20
            b2_ft_s = time.monotonic() - t2

            # Metrics scrape latency < 10ms & zero duplicate series.
            t_m0 = time.monotonic()
            raw_metrics, _ = host.metrics.render_prometheus()
            metrics_ms = (time.monotonic() - t_m0) * 1000.0
            _assert_no_duplicate_prometheus_series(raw_metrics.decode("utf-8"))

            stop_storm.set()
            for f in storm_futs:
                f.result(timeout=5.0)

        print(
            f"STRESS_B_METRICS b1_ft={b1_ft_s:.3f}s b1_det={b1_det_s:.3f}s "
            f"b2_ft={b2_ft_s:.3f}s metrics={metrics_ms:.2f}ms storm_orders={storm_count[0]}"
        )
        assert b1_ft_s < 1.5, f"B1 get_full_tick took {b1_ft_s:.3f}s >= 1.5s"
        assert b1_det_s < 2.5, f"B1 get_instrument_details took {b1_det_s:.3f}s >= 2.5s"
        assert b2_ft_s < 4.0, f"B2 get_full_tick took {b2_ft_s:.3f}s >= 4.0s"
        assert metrics_ms < 10.0, f"/metrics scrape took {metrics_ms:.2f}ms >= 10ms"
        assert storm_count[0] > 0
    finally:
        host.feed_link.stop()
        host.order_link.stop()
        stop_rt.set()
        rt_thread.join(2.0)
        rt.close()


@pytest.mark.skipif(os.name != "nt", reason="Windows named pipes required")
def test_stress_c_unified_split_to_single_failover_latency(tmp_path):
    bid = f"sc_{uuid.uuid4().hex[:8]}"
    ctx = _make_mock_qmt_context(ft_slice_ms=0.5, md_slice_ms=1.0, detail_ms=0.5)
    feed_exec_a, _ = create_unified_feed_executor(ctx, {})
    feed_exec_b, _ = create_unified_feed_executor(ctx, {})

    qmt_a = UnifiedQmtRuntime(
        bid, "A", None, None,
        rf"\\.\pipe\qmt-bridge.{bid}.u.A.feed",
        None, feed_exec_a, order_enabled=False,
    )
    qmt_b = UnifiedQmtRuntime(
        bid, "B", "66027616",
        rf"\\.\pipe\qmt-bridge.{bid}.u.B.order",
        rf"\\.\pipe\qmt-bridge.{bid}.u.B.feed",
        lambda m, p: {"ok": True}, feed_exec_b, order_enabled=True,
    )
    stop_a, ta = _start_timer_thread(qmt_a, interval=0.005)
    stop_b, tb = _start_timer_thread(qmt_b, interval=0.005)
    try:
        cfg1 = Config(
            bridge_id=bid, account_id="66027616", token=TOKEN,
            order_target="unified:B", feed_target="unified:A", log_directory=str(tmp_path),
        )
        host1 = BridgeHost(cfg1)
        host1.order_link.authorize = lambda: {"authority": ["e1", 1], "remaining_seconds": 10.0}
        host1.feed_link.start()
        host1.order_link.start()
        try:
            assert _wait_until(lambda: host1.feed_link.ready and host1.order_link.ready, timeout=2.0)
            assert host1.health()["bridge"]["topology"] == "unified_split"
        finally:
            host1.feed_link.stop()
            host1.order_link.stop()

        # Simulate A outage and measure Bridge failover restart to unified_single(B).
        stop_a.set()
        ta.join(2.0)
        qmt_a.close()

        t_start = time.monotonic()
        cfg2 = Config(
            bridge_id=bid, account_id="66027616", token=TOKEN,
            order_target="unified:B", feed_target="unified:B", log_directory=str(tmp_path),
        )
        host2 = BridgeHost(cfg2)
        host2.order_link.authorize = lambda: {"authority": ["e1", 2], "remaining_seconds": 10.0}
        host2.feed_link.start()
        host2.order_link.start()
        try:
            observed_conflict = False
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline:
                topo, _, conflict = host2.topology_state()
                if conflict:
                    observed_conflict = True
                if host2.feed_link.ready and host2.order_link.ready and topo == "unified_single":
                    break
                time.sleep(0.005)
            recovery_s = time.monotonic() - t_start
            print(f"STRESS_C_METRICS failover_recovery={recovery_s:.3f}s conflict={observed_conflict}")
            assert host2.feed_link.ready and host2.order_link.ready
            assert host2.health()["bridge"]["topology"] == "unified_single"
            assert observed_conflict is False
            assert recovery_s < 1.0, f"failover took {recovery_s:.3f}s >= 1.0s"
        finally:
            host2.feed_link.stop()
            host2.order_link.stop()
    finally:
        stop_a.set()
        stop_b.set()
        ta.join(2.0)
        tb.join(2.0)
        qmt_a.close()
        qmt_b.close()
