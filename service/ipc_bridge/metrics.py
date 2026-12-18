"""Zero-blocking Prometheus metrics registry and memory-snapshot collector for IPC bridge."""
import math

from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, Counter, Histogram, generate_latest
from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily, HistogramMetricFamily

from .executors import (
    CONTROL_METHODS,
    FEED_LANE_METHODS,
    ORDER_COMMAND_METHODS,
    ORDER_DB_READ_METHODS,
    ORDER_IPC_READ_METHODS,
)


KNOWN_METHODS = frozenset(
    CONTROL_METHODS
    | ORDER_COMMAND_METHODS
    | ORDER_DB_READ_METHODS
    | ORDER_IPC_READ_METHODS
    | FEED_LANE_METHODS
    | {"metrics"}
)

KNOWN_LANES = frozenset({
    "control",
    "order_command",
    "order_db_read",
    "order_ipc_read",
    "feed",
})

KNOWN_ERROR_CODES = frozenset({
    "NONE",
    "OTHER",
    "UNAUTHORIZED",
    "METHOD_NOT_ALLOWED",
    "METHOD_NOT_FOUND",
    "INVALID_PARAMS",
    "INVALID_JSON",
    "INVALID_CONTENT_LENGTH",
    "BODY_TOO_LARGE",
    "INVALID_REQUEST",
    "INVALID_ORDER",
    "INVALID_QUERY",
    "INVALID_TIMESTAMP",
    "COMMAND_CAPACITY_EXCEEDED",
    "QUERY_CAPACITY_EXCEEDED",
    "QUEUE_FULL",
    "DOWNLOAD_TASKS_FULL",
    "DOWNLOAD_TASK_NOT_FOUND",
    "DOWNLOAD_DISABLED_IN_UNIFIED",
    "RESULT_LIMIT_EXCEEDED",
    "API_UNAVAILABLE",
    "QMT_API_UNAVAILABLE",
    "NATIVE_HISTORY_UNSUPPORTED",
    "TRADING_NOT_CONFIGURED",
    "ORDER_STOPPING",
    "ORDER_STOPPED",
    "FEED_STOPPING",
    "STRATEGY_STOPPED",
    "EXECUTOR_NOT_READY",
    "EXECUTOR_ALREADY_RUNNING",
    "EXECUTOR_HOST_MISMATCH",
    "EXECUTOR_LOCK_LOST",
    "EXECUTOR_CHECK_TIMEOUT",
    "AUTHORITY_UNAVAILABLE",
    "PERSISTENCE_UNAVAILABLE",
    "PERSISTENCE_INCONSISTENT",
    "PERSISTENCE_OUTCOME_UNKNOWN",
    "INVALID_PERSISTENCE_CONFIG",
    "SCHEMA_NOT_READY",
    "SCHEMA_VERSION_MISMATCH",
    "IDEMPOTENCY_CONFLICT",
    "DUPLICATE_REQUEST",
    "REQUEST_CAPACITY_EXHAUSTED",
    "BATCH_CAPACITY_EXHAUSTED",
    "SUBMISSION_BANNED",
    "CANCEL_ID_CONFLICT",
    "ORDER_NOT_FOUND",
    "CANCEL_NOT_FOUND",
    "ORDER_EXPIRED",
    "REQUEST_EXPIRED",
    "ORDER_VERSION_CONFLICT",
    "SMART_WINDOW_EXPIRED",
    "SMART_DATE_UNSUPPORTED",
    "SMART_ALGORITHM_UNAVAILABLE",
    "SMART_DEFAULT_UNAVAILABLE",
    "INVALID_SMART_PARAM",
    "INVALID_SMART_TIME",
    "ACCOUNT_MISMATCH",
    "ACCOUNT_NOT_FOUND",
    "ACCOUNT_UNAVAILABLE",
    "QMT_TIMEOUT",
    "QMT_ERROR",
    "INVALID_QMT_RESULT",
    "IPC_DISCONNECTED",
    "IPC_STOPPING",
    "IPC_IDENTITY_MISMATCH",
    "IPC_INVALID_EVENT",
    "IPC_EVENT_QUEUE_FULL",
    "OBSERVATION_QUEUE_FULL",
    "EVIDENCE_CURSOR_INVALID",
    "EVIDENCE_SOURCE_MISSING",
    "EVIDENCE_SOURCE_CHANGED",
    "EVIDENCE_STREAM_CHANGED",
    "EVIDENCE_ANCHOR_CHANGED",
    "EVIDENCE_JOURNAL_GAP",
    "EVIDENCE_RETENTION_GAP",
    "EVIDENCE_SCHEMA_REQUIRED",
    "EVIDENCE_ROLLBACK_OR_INVALID_RANGE",
    "EVIDENCE_CORRECTION_INVALID",
    "EVIDENCE_VOID_INVALID",
})

KNOWN_AUTH_FAILURE_REASONS = frozenset({
    "missing_header",
    "duplicate_header",
    "malformed_header",
    "invalid_token",
    "insufficient_scope",
    "other",
})

KNOWN_IPC_ROLES = frozenset({"feed", "order"})
KNOWN_IPC_PRIORITIES = frozenset({"high", "low"})
KNOWN_IPC_CALL_OUTCOMES = frozenset({
    "ok",
    "timeout",
    "not_ready",
    "queue_full",
    "disconnected",
    "error",
})
KNOWN_IPC_DISCONNECT_REASONS = frozenset({
    "IPC_DISCONNECTED",
    "IPC_IDENTITY_MISMATCH",
    "IPC_INVALID_EVENT",
    "IPC_EVENT_QUEUE_FULL",
    "PipeDisconnected",
    "QueueFull",
    "ProtocolError",
    "EOFError",
    "BrokenPipeError",
    "ConnectionResetError",
    "OSError",
    "TimeoutError",
    "RemoteError",
    "OTHER",
})
KNOWN_IPC_GAP_REASONS = frozenset({
    "IPC_DISCONNECTED",
    "IPC_SESSION_CHANGED",
    "QMT_EVENT_GAP",
    "IPC_EVENT_QUEUE_FULL",
    "IPC_EVENT_SEQUENCE_GAP",
    "OTHER",
})
KNOWN_AUTHORITY_OUTCOMES = frozenset({"ok", "timeout", "error"})
KNOWN_ADMISSION_METHODS = frozenset({"submit_order", "cancel_order"})

_ORDER_BG_QUEUE_KEYS = ("cancel", "submit", "prepare", "query", "results", "observations")
_IPC_QUEUE_KEYS = ("pending", "pending_low", "outgoing_high", "outgoing_low", "events")
_UNIFIED_TOPOLOGIES = (
    "disconnected",
    "partial",
    "dual",
    "unified_single",
    "unified_split",
    "hybrid",
    "mixed_conflict",
)
_UNIFIED_PRIORITIES = ("p1", "p2", "p3", "p4")
_UNIFIED_FAIRNESS_PRIORITIES = ("p2", "p3", "p4")
_UNIFIED_SLICE_METHODS = (
    "get_full_tick",
    "get_market_data_ex",
    "get_instrument_details",
    "get_divid_factors_batch",
    "get_weights_in_index",
)
_UNIFIED_WAIT_BUCKET_LABELS = ("0.005", "0.015", "0.05", "0.15", "0.5", "1.5", "+Inf")

HTTP_DURATION_BUCKETS = (0.005, 0.02, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0)
AUTHORITY_CHECK_DURATION_BUCKETS = (0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5)
ADMISSION_LOCK_WAIT_BUCKETS = (0.0005, 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0)
IPC_CALL_DURATION_BUCKETS = (0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0)


def _is_finite_number(value):
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
    )


def normalize_method(method):
    return method if isinstance(method, str) and method in KNOWN_METHODS else "UNKNOWN"


def normalize_lane(lane):
    return lane if isinstance(lane, str) and lane in KNOWN_LANES else "unknown"


def normalize_status(status):
    if isinstance(status, int) and not isinstance(status, bool) and 100 <= status <= 599:
        return str(status)
    return "500"


def normalize_error_code(error_code, status):
    if isinstance(status, int) and not isinstance(status, bool) and status < 400 and not error_code:
        return "NONE"
    if isinstance(error_code, str) and error_code in KNOWN_ERROR_CODES:
        return error_code
    return "OTHER"


def normalize_auth_reason(reason):
    return reason if isinstance(reason, str) and reason in KNOWN_AUTH_FAILURE_REASONS else "other"


def normalize_ipc_role(role):
    return role if isinstance(role, str) and role in KNOWN_IPC_ROLES else "other"


def normalize_ipc_priority(priority):
    return priority if isinstance(priority, str) and priority in KNOWN_IPC_PRIORITIES else "other"


def normalize_ipc_outcome(outcome):
    return outcome if isinstance(outcome, str) and outcome in KNOWN_IPC_CALL_OUTCOMES else "error"


def normalize_ipc_disconnect_reason(reason):
    return reason if isinstance(reason, str) and reason in KNOWN_IPC_DISCONNECT_REASONS else "OTHER"


def normalize_ipc_gap_reason(reason):
    return reason if isinstance(reason, str) and reason in KNOWN_IPC_GAP_REASONS else "OTHER"


def normalize_authority_outcome(outcome):
    return outcome if isinstance(outcome, str) and outcome in KNOWN_AUTHORITY_OUTCOMES else "error"


def normalize_admission_method(method):
    return method if isinstance(method, str) and method in KNOWN_ADMISSION_METHODS else "other"


class BridgeStateCollector:
    """Zero-I/O, zero-admission-lock collector reading in-memory bridge state snapshots."""

    def __init__(self, host=None, executors=None):
        self._host = host
        self._executors = executors

    def _collect_executors(self):
        executors = self._executors if self._executors is not None else getattr(self._host, "executors", None)
        health_fn = getattr(executors, "health", None)
        if not callable(health_fn):
            return
        try:
            lane_map = health_fn()
        except Exception:
            return
        if not isinstance(lane_map, dict):
            return

        active = GaugeMetricFamily(
            "qmt_bridge_lane_active",
            "Number of requests currently running in each bounded executor lane.",
            labels=["lane"],
        )
        queued = GaugeMetricFamily(
            "qmt_bridge_lane_queued",
            "Number of requests currently queued in each bounded executor lane.",
            labels=["lane"],
        )
        capacity = GaugeMetricFamily(
            "qmt_bridge_lane_capacity",
            "Configured maximum in-flight capacity of each bounded executor lane.",
            labels=["lane"],
        )
        rejected = CounterMetricFamily(
            "qmt_bridge_lane_rejected",
            "Total requests rejected due to bounded executor lane saturation.",
            labels=["lane"],
        )
        for lane_name, stats in lane_map.items():
            if not isinstance(stats, dict):
                continue
            safe_lane = normalize_lane(lane_name)
            if _is_finite_number(stats.get("active")):
                active.add_metric([safe_lane], float(stats["active"]))
            if _is_finite_number(stats.get("queued")):
                queued.add_metric([safe_lane], float(stats["queued"]))
            if _is_finite_number(stats.get("capacity")):
                capacity.add_metric([safe_lane], float(stats["capacity"]))
            if _is_finite_number(stats.get("rejected")):
                rejected.add_metric([safe_lane], float(max(0, stats["rejected"])))

        yield active
        yield queued
        yield capacity
        yield rejected

    def _collect_order(self):
        order = getattr(self._host, "order", None)
        health_fn = getattr(order, "health", None)
        if not callable(health_fn):
            return
        try:
            state = health_fn()
        except Exception:
            return
        if not isinstance(state, dict):
            return

        accepting = GaugeMetricFamily(
            "qmt_bridge_accepting_orders",
            "Whether qmt-bridge is currently accepting new order submissions (1=yes, 0=no).",
        )
        accepting.add_metric([], 1.0 if state.get("accepting_orders") else 0.0)
        yield accepting

        owned = GaugeMetricFamily(
            "qmt_bridge_executor_owned",
            "Whether qmt-bridge currently holds an active executor authority lease (1=yes, 0=no).",
        )
        owned.add_metric([], 1.0 if state.get("executor_owned") else 0.0)
        yield owned

        recovery = GaugeMetricFamily(
            "qmt_bridge_recovery_complete",
            "Whether startup order recovery has completed (1=yes, 0=no).",
        )
        recovery.add_metric([], 1.0 if state.get("recovery_complete") else 0.0)
        yield recovery

        db_avail = GaugeMetricFamily(
            "qmt_bridge_database_available",
            "Whether the order persistence database is currently healthy (1=yes, 0=no).",
        )
        db_avail.add_metric([], 1.0 if state.get("database_available") else 0.0)
        yield db_avail

        remaining_ms = state.get("authority_remaining_ms")
        remaining_s = max(0.0, float(remaining_ms) / 1000.0) if _is_finite_number(remaining_ms) else 0.0
        auth_rem = GaugeMetricFamily(
            "qmt_bridge_authority_remaining_seconds",
            "Remaining lifetime in seconds of the short-lived executor authority lease.",
        )
        auth_rem.add_metric([], remaining_s)
        yield auth_rem

        bg_queues = GaugeMetricFamily(
            "qmt_bridge_order_background_queue_depth",
            "Current depth of internal OrderBackground in-memory queues.",
            labels=["queue"],
        )
        queues = state.get("queues")
        if isinstance(queues, dict):
            for qname in _ORDER_BG_QUEUE_KEYS:
                depth = queues.get(qname)
                if _is_finite_number(depth):
                    bg_queues.add_metric([qname], float(max(0, depth)))
        yield bg_queues

        unknown_count = GaugeMetricFamily(
            "qmt_bridge_order_unknown_count",
            "Last sampled count of orders in UNKNOWN submission status.",
        )
        raw_unknown = state.get("unknown_order_count")
        if _is_finite_number(raw_unknown):
            unknown_count.add_metric([], float(max(0, raw_unknown)))
        yield unknown_count

        pending_count = GaugeMetricFamily(
            "qmt_bridge_order_pending_count",
            "Last sampled count of orders pending reconciliation.",
        )
        raw_pending = state.get("pending_count")
        if _is_finite_number(raw_pending):
            pending_count.add_metric([], float(max(0, raw_pending)))
        yield pending_count

        overflows = CounterMetricFamily(
            "qmt_bridge_observation_overflows",
            "Total observation queue overflow or callback snapshot failures.",
        )
        raw_overflows = state.get("overflow_count")
        if _is_finite_number(raw_overflows):
            overflows.add_metric([], float(max(0, raw_overflows)))
        else:
            overflows.add_metric([], 0.0)
        yield overflows

    def _collect_ipc(self):
        links = []
        for attr, default_role in (("feed_link", "feed"), ("order_link", "order")):
            link = getattr(self._host, attr, None)
            if link is not None:
                links.append((default_role, link))
        if not links:
            return

        connected = GaugeMetricFamily(
            "qmt_bridge_ipc_connected",
            "Whether the named-pipe IPC session is currently connected (1=yes, 0=no).",
            labels=["role"],
        )
        ready = GaugeMetricFamily(
            "qmt_bridge_ipc_ready",
            "Whether the named-pipe IPC session is ready with a fresh heartbeat (1=yes, 0=no).",
            labels=["role"],
        )
        exec_ready = GaugeMetricFamily(
            "qmt_bridge_ipc_execution_ready",
            "Whether the IPC link is ready for execution without an unrecorded gap (1=yes, 0=no).",
            labels=["role"],
        )
        hb_age = GaugeMetricFamily(
            "qmt_bridge_ipc_heartbeat_age_seconds",
            "Elapsed seconds since the last heartbeat frame from the QMT peer.",
            labels=["role"],
        )
        ipc_queues = GaugeMetricFamily(
            "qmt_bridge_ipc_queue_depth",
            "Current depth of in-memory IPC request and event queues.",
            labels=["role", "queue"],
        )
        qmt_tick = GaugeMetricFamily(
            "qmt_bridge_qmt_tick_duration_seconds",
            "Latest QMT strategy scheduler tick duration reported in heartbeat frames.",
            labels=["role"],
        )

        for default_role, link in links:
            snap_fn = getattr(link, "metrics_snapshot", None)
            health_fn = getattr(link, "health", None)
            try:
                if callable(snap_fn):
                    snap = snap_fn()
                elif callable(health_fn):
                    snap = health_fn()
                else:
                    continue
            except Exception:
                continue
            if not isinstance(snap, dict):
                continue

            role = normalize_ipc_role(snap.get("role") or default_role)
            connected.add_metric([role], 1.0 if snap.get("connected") else 0.0)
            ready.add_metric([role], 1.0 if snap.get("ready") else 0.0)
            exec_ready.add_metric([role], 1.0 if snap.get("execution_ready") else 0.0)

            age = snap.get("heartbeat_age_seconds")
            if _is_finite_number(age) and age >= 0:
                hb_age.add_metric([role], float(age))

            queue_depths = snap.get("queues")
            if not isinstance(queue_depths, dict):
                queue_depths = {
                    "pending": snap.get("pending_requests"),
                    "pending_low": snap.get("pending_low_requests"),
                    "events": snap.get("pending_events"),
                }
            for qname in _IPC_QUEUE_KEYS:
                depth = queue_depths.get(qname)
                if _is_finite_number(depth):
                    ipc_queues.add_metric([role, qname], float(max(0, depth)))

            peer_qmt_ms = snap.get("peer_qmt_ms")
            if _is_finite_number(peer_qmt_ms) and peer_qmt_ms >= 0:
                qmt_tick.add_metric([role], float(peer_qmt_ms) / 1000.0)

        yield connected
        yield ready
        yield exec_ready
        yield hb_age
        yield ipc_queues
        yield qmt_tick

    def _collect_logger(self):
        logger = getattr(self._host, "logger", None)
        health_fn = getattr(logger, "health", None)
        if not callable(health_fn):
            return
        try:
            state = health_fn()
        except Exception:
            return
        if not isinstance(state, dict):
            return

        dropped = CounterMetricFamily(
            "qmt_bridge_log_dropped",
            "Total asynchronous log records dropped due to queue overflow or shutdown.",
        )
        raw_dropped = state.get("dropped")
        if _is_finite_number(raw_dropped):
            dropped.add_metric([], float(max(0, raw_dropped)))
        else:
            dropped.add_metric([], 0.0)
        yield dropped

    def _read_unified_scheduler(self, link):
        if link is None:
            return None
        snap_fn = getattr(link, "metrics_snapshot", None)
        if not callable(snap_fn):
            return None
        try:
            snap = snap_fn()
        except Exception:
            return None
        if not isinstance(snap, dict) or not snap.get("connected"):
            return None
        caps = snap.get("capabilities")
        if not isinstance(caps, dict) or caps.get("mode") != "unified":
            return None
        sched = snap.get("unified_scheduler")
        return sched if isinstance(sched, dict) else None

    def _collect_unified(self):
        host = self._host
        if host is None:
            return
        order_link = getattr(host, "order_link", None)
        feed_link = getattr(host, "feed_link", None)
        topology_fn = getattr(host, "topology_state", None)
        if callable(topology_fn):
            try:
                topology, unified_mode, topology_conflict = topology_fn()
            except Exception:
                return
        elif order_link is None and feed_link is None:
            return
        else:
            topology, unified_mode, topology_conflict = "disconnected", 0, 0

        if topology not in _UNIFIED_TOPOLOGIES:
            topology = "disconnected"

        unified_mode_metric = GaugeMetricFamily(
            "qmt_bridge_unified_mode",
            "Whether qmt-bridge is actively running in a unified IPC topology (1=yes, 0=no).",
        )
        unified_mode_metric.add_metric([], 1.0 if unified_mode else 0.0)
        yield unified_mode_metric

        conflict_metric = GaugeMetricFamily(
            "qmt_bridge_unified_topology_conflict",
            "Whether qmt-bridge detected a mixed or conflicting IPC topology (1=yes, 0=no).",
        )
        conflict_metric.add_metric([], 1.0 if topology_conflict else 0.0)
        yield conflict_metric

        topology_info = GaugeMetricFamily(
            "qmt_bridge_topology_info",
            "Current IPC bridge topology mode (1 for active topology, 0 otherwise).",
            labels=["topology"],
        )
        for state_name in _UNIFIED_TOPOLOGIES:
            topology_info.add_metric([state_name], 1.0 if state_name == topology else 0.0)
        yield topology_info

        ord_sched = self._read_unified_scheduler(order_link)
        feed_sched = self._read_unified_scheduler(feed_link)
        if ord_sched is None and feed_sched is None:
            return

        queue_depth = GaugeMetricFamily(
            "qmt_bridge_unified_queue_depth",
            "Current queued work units per priority tier in IPC_UNIFIED scheduler.",
            labels=["priority"],
        )
        head_age = GaugeMetricFamily(
            "qmt_bridge_unified_head_age_seconds",
            "Age in seconds of the oldest queued work unit per priority tier.",
            labels=["priority"],
        )
        dispatched = CounterMetricFamily(
            "qmt_bridge_unified_dispatched",
            "Total work units dispatched per priority tier in IPC_UNIFIED scheduler.",
            labels=["priority"],
        )
        preemptions = CounterMetricFamily(
            "qmt_bridge_unified_preemptions",
            "Total strict-priority preemptions across IPC_UNIFIED scheduler.",
        )
        fairness_grants = CounterMetricFamily(
            "qmt_bridge_unified_fairness_grants",
            "Total anti-starvation fairness grants per priority tier.",
            labels=["priority"],
        )
        slice_yields = CounterMetricFamily(
            "qmt_bridge_unified_slice_yields",
            "Total cooperative micro-slice yields per feed method.",
            labels=["method"],
        )
        queue_wait = HistogramMetricFamily(
            "qmt_bridge_unified_queue_wait_seconds",
            "Queue waiting duration distribution per priority tier in seconds.",
            labels=["priority"],
        )

        if topology == "unified_single":
            primary = ord_sched if ord_sched is not None else feed_sched
            tier_sources = {tier: primary for tier in _UNIFIED_PRIORITIES}
            grant_sources = {tier: primary for tier in _UNIFIED_FAIRNESS_PRIORITIES}
            slice_source = primary
            preemption_sources = (primary,)
        else:
            # unified_split / hybrid / partial: p1/p2 from order_link, p3/p4 & slices from feed_link.
            tier_sources = {
                "p1": ord_sched,
                "p2": ord_sched,
                "p3": feed_sched,
                "p4": feed_sched,
            }
            grant_sources = {
                "p2": ord_sched,
                "p3": feed_sched,
                "p4": feed_sched,
            }
            slice_source = feed_sched
            preemption_sources = tuple(s for s in (ord_sched, feed_sched) if s is not None)

        for tier in _UNIFIED_PRIORITIES:
            src = tier_sources.get(tier)
            if not isinstance(src, dict):
                continue
            qd = src.get("queue_depth")
            if isinstance(qd, dict) and _is_finite_number(qd.get(tier)) and qd[tier] >= 0:
                queue_depth.add_metric([tier], float(qd[tier]))
            ha = src.get("head_age_seconds")
            if isinstance(ha, dict) and _is_finite_number(ha.get(tier)) and ha[tier] >= 0:
                head_age.add_metric([tier], float(ha[tier]))
            disp = src.get("dispatched")
            if isinstance(disp, dict) and _is_finite_number(disp.get(tier)) and disp[tier] >= 0:
                dispatched.add_metric([tier], float(disp[tier]))
            wait_map = src.get("queue_wait_seconds")
            if isinstance(wait_map, dict):
                entry = wait_map.get(tier)
                if isinstance(entry, dict):
                    buckets = entry.get("buckets")
                    total_sum = entry.get("sum")
                    if (
                        isinstance(buckets, list)
                        and len(buckets) == 7
                        and _is_finite_number(total_sum)
                        and total_sum >= 0
                        and all(_is_finite_number(b) and b >= 0 for b in buckets)
                    ):
                        nums = [float(b) for b in buckets]
                        if all(nums[i] <= nums[i + 1] for i in range(6)):
                            pairs = list(zip(_UNIFIED_WAIT_BUCKET_LABELS, nums))
                            queue_wait.add_metric([tier], pairs, sum_value=float(total_sum))

        preemption_total = 0.0
        has_preemptions = False
        for src in preemption_sources:
            val = src.get("preemptions")
            if _is_finite_number(val) and val >= 0:
                preemption_total += float(val)
                has_preemptions = True
        if has_preemptions:
            preemptions.add_metric([], preemption_total)

        for tier in _UNIFIED_FAIRNESS_PRIORITIES:
            src = grant_sources.get(tier)
            if not isinstance(src, dict):
                continue
            grants = src.get("fairness_grants")
            if isinstance(grants, dict) and _is_finite_number(grants.get(tier)) and grants[tier] >= 0:
                fairness_grants.add_metric([tier], float(grants[tier]))

        if isinstance(slice_source, dict):
            yields = slice_source.get("slice_yields")
            if isinstance(yields, dict):
                for method in _UNIFIED_SLICE_METHODS:
                    val = yields.get(method)
                    if _is_finite_number(val) and val >= 0:
                        slice_yields.add_metric([method], float(val))

        yield queue_depth
        yield head_age
        yield dispatched
        yield preemptions
        yield fairness_grants
        yield slice_yields
        yield queue_wait

    def collect(self):
        yield from self._collect_executors()
        yield from self._collect_order()
        yield from self._collect_ipc()
        yield from self._collect_unified()
        yield from self._collect_logger()


class BridgeMetrics:
    """Isolated Prometheus CollectorRegistry and O(1) event recorders for a BridgeHost."""

    def __init__(self, host=None, executors=None):
        self.registry = CollectorRegistry()
        self.http_requests_total = Counter(
            "qmt_bridge_http_requests_total",
            "Total HTTP requests handled by qmt-bridge.",
            ["method", "lane", "status", "error_code"],
            registry=self.registry,
        )
        self.http_request_duration_seconds = Histogram(
            "qmt_bridge_http_request_duration_seconds",
            "HTTP request handling duration in seconds.",
            ["method", "lane"],
            buckets=HTTP_DURATION_BUCKETS,
            registry=self.registry,
        )
        self.auth_failures_total = Counter(
            "qmt_bridge_auth_failures_total",
            "Total HTTP authentication failures.",
            ["reason"],
            registry=self.registry,
        )
        self.authority_check_duration_seconds = Histogram(
            "qmt_bridge_authority_check_duration_seconds",
            "PostgreSQL executor authority check duration in seconds.",
            ["outcome"],
            buckets=AUTHORITY_CHECK_DURATION_BUCKETS,
            registry=self.registry,
        )
        self.authority_check_timeouts_total = Counter(
            "qmt_bridge_authority_check_timeouts_total",
            "Total PostgreSQL executor authority check timeouts.",
            registry=self.registry,
        )
        self.order_admission_lock_wait_seconds = Histogram(
            "qmt_bridge_order_admission_lock_wait_seconds",
            "Wait time to acquire OrderRuntime admission_lock in seconds.",
            ["method"],
            buckets=ADMISSION_LOCK_WAIT_BUCKETS,
            registry=self.registry,
        )
        self.ipc_call_duration_seconds = Histogram(
            "qmt_bridge_ipc_call_duration_seconds",
            "IPC round-trip call duration in seconds.",
            ["role", "priority", "outcome"],
            buckets=IPC_CALL_DURATION_BUCKETS,
            registry=self.registry,
        )
        self.ipc_disconnects_total = Counter(
            "qmt_bridge_ipc_disconnects_total",
            "Total IPC pipe disconnect events.",
            ["role", "reason"],
            registry=self.registry,
        )
        self.ipc_gaps_total = Counter(
            "qmt_bridge_ipc_gaps_total",
            "Total IPC observation or session gap events.",
            ["role", "reason"],
            registry=self.registry,
        )
        self.state_collector = BridgeStateCollector(host=host, executors=executors)
        self.registry.register(self.state_collector)

    def record_http_request(self, method, lane, status, error_code, duration_seconds):
        safe_method = normalize_method(method)
        safe_lane = normalize_lane(lane)
        safe_status = normalize_status(status)
        safe_error = normalize_error_code(error_code, status)
        self.http_requests_total.labels(
            method=safe_method,
            lane=safe_lane,
            status=safe_status,
            error_code=safe_error,
        ).inc()
        if _is_finite_number(duration_seconds) and duration_seconds >= 0:
            self.http_request_duration_seconds.labels(
                method=safe_method,
                lane=safe_lane,
            ).observe(float(duration_seconds))

    def record_auth_failure(self, reason):
        self.auth_failures_total.labels(reason=normalize_auth_reason(reason)).inc()

    def record_authority_check(self, outcome, duration_seconds):
        safe_outcome = normalize_authority_outcome(outcome)
        if _is_finite_number(duration_seconds) and duration_seconds >= 0:
            self.authority_check_duration_seconds.labels(outcome=safe_outcome).observe(
                float(duration_seconds)
            )
        if safe_outcome == "timeout":
            self.authority_check_timeouts_total.inc()

    def record_admission_lock_wait(self, method, duration_seconds):
        if _is_finite_number(duration_seconds) and duration_seconds >= 0:
            self.order_admission_lock_wait_seconds.labels(
                method=normalize_admission_method(method)
            ).observe(float(duration_seconds))

    def record_ipc_call(self, role, priority, outcome, duration_seconds):
        if _is_finite_number(duration_seconds) and duration_seconds >= 0:
            self.ipc_call_duration_seconds.labels(
                role=normalize_ipc_role(role),
                priority=normalize_ipc_priority(priority),
                outcome=normalize_ipc_outcome(outcome),
            ).observe(float(duration_seconds))

    def record_ipc_disconnect(self, role, reason):
        self.ipc_disconnects_total.labels(
            role=normalize_ipc_role(role),
            reason=normalize_ipc_disconnect_reason(reason),
        ).inc()

    def record_ipc_gap(self, role, reason):
        self.ipc_gaps_total.labels(
            role=normalize_ipc_role(role),
            reason=normalize_ipc_gap_reason(reason),
        ).inc()

    def render_prometheus(self):
        return generate_latest(self.registry), CONTENT_TYPE_LATEST
