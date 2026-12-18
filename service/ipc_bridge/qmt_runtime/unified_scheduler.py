# -*- coding: utf-8 -*-
"""Bounded fair priority scheduler for IPC_UNIFIED (Python 3.6 / GBK compatible)."""
import collections


UNIFIED_PRIORITIES = ('p1', 'p2', 'p3', 'p4')
UNIFIED_FAIRNESS_PRIORITIES = ('p2', 'p3', 'p4')
UNIFIED_SLICE_METHODS = (
    'get_full_tick',
    'get_market_data_ex',
    'get_instrument_details',
    'get_divid_factors_batch',
    'get_weights_in_index',
)
# 6 finite upper bounds + "+Inf" = 7 cumulative buckets matching Prometheus HistogramMetricFamily.
UNIFIED_WAIT_BUCKET_BOUNDS = (0.005, 0.015, 0.05, 0.15, 0.5, 1.5)
UNIFIED_WAIT_BUCKET_COUNT = 7

_P4A_METHODS = frozenset((
    'get_sector_list',
    'get_stock_list_in_sector',
    'get_trading_dates',
    'get_instrument_detail',
    'get_divid_factors',
    'get_weight_in_index',
    'get_instrument_details',
    'get_divid_factors_batch',
    'get_weights_in_index',
))
_P4B_HEAVY_METHODS = frozenset((
    'get_his_index_data',
    'get_his_contract_list',
    'get_longhubang',
    'get_financial_data',
))


def classify_unified_work(channel, method, params):
    """Map (channel, method, params) into (tier, subqueue)."""
    if channel == 'order':
        if method == 'order.cancel_action':
            return 'p1', 'p1a'
        if method == 'order.submit':
            return 'p1', 'p1b'
        if method == 'order.prepare_step':
            return 'p1', 'p1c'
        if method == 'order.query' and isinstance(params, dict) and 'kind' in params:
            return 'p2', 'p2a'
        return 'p2', 'p2b'
    if method == 'get_full_tick':
        return 'p3', 'p3'
    if method == 'get_market_data_ex':
        return 'p4', 'p4b_sliced'
    if method in _P4B_HEAVY_METHODS:
        return 'p4', 'p4b_heavy'
    if method == 'download_history_data':
        return 'p4', 'p4_download'
    if method in _P4A_METHODS:
        return 'p4', 'p4a'
    return 'p4', 'p4a'


class WorkItem(object):
    """Single queued or in-progress sliced RPC unit."""

    __slots__ = (
        'channel',
        'tier',
        'subqueue',
        'session_id',
        'request_id',
        'method',
        'params',
        'frame',
        'expires_at',
        'enqueued_at',
        'wait_since',
        'deferred',
        'reason',
        'is_fairness',
    )

    def __init__(self, channel, tier, subqueue, session_id, request_id,
                 method, params, frame, expires_at, enqueued_at):
        self.channel = channel
        self.tier = tier
        self.subqueue = subqueue
        self.session_id = session_id
        self.request_id = request_id
        self.method = method
        self.params = params
        self.frame = frame
        self.expires_at = expires_at
        self.enqueued_at = enqueued_at
        self.wait_since = enqueued_at
        self.deferred = None
        self.reason = ''
        self.is_fairness = False


class BoundedFairScheduler(object):
    """P1-P4 strict-priority scheduler with bounded anti-starvation fairness guards."""

    def __init__(self, schedule_budget_ms=50, feed_tick_budget_ms=35,
                 order_max_queued=1024, feed_max_queued=1024,
                 allow_unified_download=False,
                 k_p1_to_p2=6, t_age_p2=0.250,
                 k_p12_to_p3=4, t_age_p3=0.150, t_hard_p3=0.300,
                 p1a_max_override=2,
                 k_p123_to_p4=8, t_age_p4=0.400, t_hard_p4=2.500,
                 k_p2a_to_p2b=4, k_p4a_to_p4b=4,
                 p4_heavy_min_remaining=0.015):
        self.tick_budget = float(schedule_budget_ms) / 1000.0
        self.feed_tick_budget = float(feed_tick_budget_ms) / 1000.0
        self.order_max_queued = int(order_max_queued)
        self.feed_max_queued = int(feed_max_queued)
        self.allow_unified_download = bool(allow_unified_download)

        self.k_p1_to_p2 = int(k_p1_to_p2)
        self.t_age_p2 = float(t_age_p2)
        self.k_p12_to_p3 = int(k_p12_to_p3)
        self.t_age_p3 = float(t_age_p3)
        self.t_hard_p3 = float(t_hard_p3)
        self.p1a_max_override = int(p1a_max_override)
        self.k_p123_to_p4 = int(k_p123_to_p4)
        self.t_age_p4 = float(t_age_p4)
        self.t_hard_p4 = float(t_hard_p4)
        self.k_p2a_to_p2b = int(k_p2a_to_p2b)
        self.k_p4a_to_p4b = int(k_p4a_to_p4b)
        self.p4_heavy_min_remaining = float(p4_heavy_min_remaining)

        self.q_p1a = collections.deque()
        self.q_p1b = collections.deque()
        self.q_p1c = collections.deque()
        self.q_p2a = collections.deque()
        self.q_p2b = collections.deque()
        self.q_p3 = collections.deque()
        self.q_p4a = collections.deque()
        self.q_p4b_sliced = collections.deque()
        self.q_p4b_heavy = collections.deque()
        self.q_p4_download = collections.deque()

        self._subqueues = {
            'p1a': self.q_p1a,
            'p1b': self.q_p1b,
            'p1c': self.q_p1c,
            'p2a': self.q_p2a,
            'p2b': self.q_p2b,
            'p3': self.q_p3,
            'p4a': self.q_p4a,
            'p4b_sliced': self.q_p4b_sliced,
            'p4b_heavy': self.q_p4b_heavy,
            'p4_download': self.q_p4_download,
        }
        self._all_subqueues = (
            self.q_p1a, self.q_p1b, self.q_p1c,
            self.q_p2a, self.q_p2b,
            self.q_p3,
            self.q_p4a, self.q_p4b_sliced, self.q_p4b_heavy, self.q_p4_download,
        )
        self._tier_subqueues = {
            'p1': (self.q_p1a, self.q_p1b, self.q_p1c),
            'p2': (self.q_p2a, self.q_p2b),
            'p3': (self.q_p3,),
            'p4': (self.q_p4a, self.q_p4b_sliced, self.q_p4b_heavy, self.q_p4_download),
        }

        self.order_queued = 0
        self.feed_queued = 0

        self.streak_above_p2 = 0
        self.streak_above_p3 = 0
        self.streak_above_p4 = 0
        self.streak_p2a_over_p2b = 0
        self.streak_p4a_over_p4b = 0
        self.p1a_override_streak = 0
        self.fairness_preempt_streak = 0
        self.last_fairness_tier = None

        self.dispatched = {tier: 0 for tier in UNIFIED_PRIORITIES}
        self.preemptions = 0
        self.fairness_grants = {tier: 0 for tier in UNIFIED_FAIRNESS_PRIORITIES}
        self.slice_yields = {method: 0 for method in UNIFIED_SLICE_METHODS}
        self._wait_buckets = {tier: [0] * UNIFIED_WAIT_BUCKET_COUNT for tier in UNIFIED_PRIORITIES}
        self._wait_sum = {tier: 0.0 for tier in UNIFIED_PRIORITIES}

    def _inc_channel_queued(self, channel):
        if channel == 'order':
            self.order_queued += 1
        else:
            self.feed_queued += 1

    def _dec_channel_queued(self, channel):
        if channel == 'order':
            if self.order_queued > 0:
                self.order_queued -= 1
        else:
            if self.feed_queued > 0:
                self.feed_queued -= 1

    def channel_full(self, channel):
        if channel == 'order':
            return self.order_queued >= self.order_max_queued
        return self.feed_queued >= self.feed_max_queued

    def enqueue(self, channel, session_id, request_id, method, params, frame,
                expires_at, mono_now):
        if self.channel_full(channel):
            if channel == 'order':
                raise RuntimeError('REQUEST_CAPACITY_EXHAUSTED')
            raise RuntimeError('QUEUE_FULL')
        tier, subqueue = classify_unified_work(channel, method, params)
        work = WorkItem(
            channel=channel,
            tier=tier,
            subqueue=subqueue,
            session_id=session_id,
            request_id=request_id,
            method=method,
            params=params,
            frame=frame,
            expires_at=expires_at,
            enqueued_at=mono_now,
        )
        self._subqueues[subqueue].append(work)
        self._inc_channel_queued(channel)
        return work

    def clear_channel(self, channel):
        if channel == 'order':
            for sub_q in (self.q_p1a, self.q_p1b, self.q_p1c, self.q_p2a, self.q_p2b):
                sub_q.clear()
            self.order_queued = 0
        else:
            for sub_q in (self.q_p3, self.q_p4a, self.q_p4b_sliced, self.q_p4b_heavy, self.q_p4_download):
                sub_q.clear()
            self.feed_queued = 0
        self._clear_streaks_for_empty_tiers()

    def _clear_streaks_for_empty_tiers(self):
        if not (self.q_p2a or self.q_p2b):
            self.streak_above_p2 = 0
            self.streak_p2a_over_p2b = 0
        if not self.q_p3:
            self.streak_above_p3 = 0
            self.p1a_override_streak = 0
        if not (self.q_p4a or self.q_p4b_sliced or self.q_p4b_heavy):
            self.streak_above_p4 = 0
            self.streak_p4a_over_p4b = 0
        if not (self.q_p1a or self.q_p1b or self.q_p1c):
            self.fairness_preempt_streak = 0
            self.last_fairness_tier = None

    def evict_expired_heads(self, wall_now):
        """Pure wall-clock expiry eviction; runtime clears pending_ids and sends REQUEST_EXPIRED."""
        evicted = []
        for sub_q in self._all_subqueues:
            while sub_q and wall_now >= sub_q[0].expires_at:
                work = sub_q.popleft()
                self._dec_channel_queued(work.channel)
                evicted.append(work)
        self._clear_streaks_for_empty_tiers()
        return evicted

    def _peek_wait_since(self, tier):
        oldest = None
        for sub_q in self._tier_subqueues[tier]:
            if sub_q:
                ts = sub_q[0].wait_since
                if oldest is None or ts < oldest:
                    oldest = ts
        return oldest

    def _min_wait_since_non_download_p4(self):
        oldest = None
        for sub_q in (self.q_p4a, self.q_p4b_sliced, self.q_p4b_heavy):
            if sub_q:
                ts = sub_q[0].wait_since
                if oldest is None or ts < oldest:
                    oldest = ts
        return oldest

    def _pop_sub(self, sub_name, reason, is_fairness=False):
        work = self._subqueues[sub_name].popleft()
        self._dec_channel_queued(work.channel)
        work.reason = reason
        work.is_fairness = bool(is_fairness)
        return work

    def _pop_p1(self, reason):
        if self.q_p1a:
            return self._pop_sub('p1a', reason, is_fairness=False)
        if self.q_p1b:
            return self._pop_sub('p1b', reason, is_fairness=False)
        return self._pop_sub('p1c', reason, is_fairness=False)

    def _pop_p2_fair(self, reason, is_fairness):
        if self.q_p2a and self.q_p2b:
            if self.streak_p2a_over_p2b >= self.k_p2a_to_p2b:
                return self._pop_sub('p2b', reason, is_fairness=is_fairness)
            return self._pop_sub('p2a', reason, is_fairness=is_fairness)
        if self.q_p2a:
            return self._pop_sub('p2a', reason, is_fairness=is_fairness)
        return self._pop_sub('p2b', reason, is_fairness=is_fairness)

    def _is_p4_heavy_eligible(self, mono_now, elapsed, is_first_unit, has_p1a, has_p1):
        if not self.q_p4b_heavy:
            return False
        if has_p1a:
            return False
        remaining = self.tick_budget - elapsed
        if not is_first_unit and remaining < self.p4_heavy_min_remaining:
            return False
        if has_p1 and (mono_now - self.q_p4b_heavy[0].wait_since) < self.t_hard_p4:
            return False
        return True

    def _pop_p4_eligible(self, mono_now, elapsed, is_first_unit,
                         has_p1a, has_p1, has_p2, has_p3, reason):
        heavy_ok = self._is_p4_heavy_eligible(mono_now, elapsed, is_first_unit, has_p1a, has_p1)
        has_p4b = bool(self.q_p4b_sliced) or heavy_ok
        if self.q_p4a and has_p4b:
            if self.streak_p4a_over_p4b >= self.k_p4a_to_p4b:
                return self._pop_p4b_candidate(heavy_ok, reason)
            return self._pop_sub('p4a', reason, is_fairness=False)
        if self.q_p4a:
            return self._pop_sub('p4a', reason, is_fairness=False)
        if has_p4b:
            return self._pop_p4b_candidate(heavy_ok, reason)
        # download_history_data only runs when completely idle and first unit of tick.
        if (self.allow_unified_download and self.q_p4_download and is_first_unit and
                not (has_p1 or has_p2 or has_p3) and
                not (self.q_p4a or self.q_p4b_sliced or self.q_p4b_heavy)):
            return self._pop_sub('p4_download', reason, is_fairness=False)
        return None

    def _pop_p4b_candidate(self, heavy_ok, reason):
        if self.q_p4b_sliced and heavy_ok:
            if self.q_p4b_heavy[0].wait_since < self.q_p4b_sliced[0].wait_since:
                return self._pop_sub('p4b_heavy', reason, is_fairness=False)
            return self._pop_sub('p4b_sliced', reason, is_fairness=False)
        if self.q_p4b_sliced:
            return self._pop_sub('p4b_sliced', reason, is_fairness=False)
        return self._pop_sub('p4b_heavy', reason, is_fairness=False)

    def _record_wait(self, tier, wait_seconds):
        wait_s = wait_seconds if wait_seconds > 0.0 else 0.0
        self._wait_sum[tier] += wait_s
        buckets = self._wait_buckets[tier]
        for idx, bound in enumerate(UNIFIED_WAIT_BUCKET_BOUNDS):
            if wait_s <= bound:
                buckets[idx] += 1
        buckets[UNIFIED_WAIT_BUCKET_COUNT - 1] += 1

    def _finalize_pick(self, work, mono_now, has_p2, has_p3, has_p4_non_dl, has_p4_any):
        self.dispatched[work.tier] += 1
        self._record_wait(work.tier, mono_now - work.wait_since)

        if work.tier == 'p1':
            self.fairness_preempt_streak = 0
            self.last_fairness_tier = None
            if has_p2:
                self.streak_above_p2 += 1
            else:
                self.streak_above_p2 = 0
            if has_p3:
                self.streak_above_p3 += 1
            else:
                self.streak_above_p3 = 0
            if has_p4_non_dl:
                self.streak_above_p4 += 1
            else:
                self.streak_above_p4 = 0
            if has_p2 or has_p3 or has_p4_any:
                self.preemptions += 1
        elif work.tier == 'p2':
            self.streak_above_p2 = 0
            if has_p3:
                self.streak_above_p3 += 1
            else:
                self.streak_above_p3 = 0
            if has_p4_non_dl:
                self.streak_above_p4 += 1
            else:
                self.streak_above_p4 = 0
            if work.subqueue == 'p2a':
                self.streak_p2a_over_p2b = self.streak_p2a_over_p2b + 1 if self.q_p2b else 0
            else:
                self.streak_p2a_over_p2b = 0
            if work.is_fairness:
                self.fairness_preempt_streak += 1
                self.last_fairness_tier = 'p2'
                self.fairness_grants['p2'] += 1
            else:
                self.fairness_preempt_streak = 0
                self.last_fairness_tier = None
                if has_p3 or has_p4_any:
                    self.preemptions += 1
        elif work.tier == 'p3':
            self.streak_above_p3 = 0
            self.p1a_override_streak = 0
            if has_p4_non_dl:
                self.streak_above_p4 += 1
            else:
                self.streak_above_p4 = 0
            if work.is_fairness:
                self.fairness_preempt_streak += 1
                self.last_fairness_tier = 'p3'
                self.fairness_grants['p3'] += 1
            else:
                self.fairness_preempt_streak = 0
                self.last_fairness_tier = None
                if has_p4_any:
                    self.preemptions += 1
        else:
            self.streak_above_p4 = 0
            if work.subqueue == 'p4a':
                self.streak_p4a_over_p4b = (
                    self.streak_p4a_over_p4b + 1
                    if (self.q_p4b_sliced or self.q_p4b_heavy)
                    else 0
                )
            else:
                self.streak_p4a_over_p4b = 0
            if work.is_fairness:
                self.fairness_preempt_streak += 1
                self.last_fairness_tier = 'p4'
                self.fairness_grants['p4'] += 1
            else:
                self.fairness_preempt_streak = 0
                self.last_fairness_tier = None
        return work

    def pick_next(self, mono_now, elapsed, is_first_unit):
        """Select next work unit. Callers must call evict_expired_heads(wall_now) first."""
        has_p1a = bool(self.q_p1a)
        has_p1 = has_p1a or bool(self.q_p1b) or bool(self.q_p1c)
        has_p2 = bool(self.q_p2a) or bool(self.q_p2b)
        has_p3 = bool(self.q_p3)
        has_p4_non_dl = bool(self.q_p4a or self.q_p4b_sliced or self.q_p4b_heavy)
        has_p4_any = has_p4_non_dl or bool(self.q_p4_download)

        if not (has_p1 or has_p2 or has_p3 or has_p4_any):
            return None
        if not has_p1 and not has_p2 and (not is_first_unit) and elapsed >= self.feed_tick_budget:
            return None

        # Single-step fairness cooldown lock: between two non-P1 fairness grants under has_p1,
        # reclaim at least 1 P1 unit unless a non-P3 grant is immediately followed by P3 hard-age.
        if has_p1 and self.fairness_preempt_streak >= 1:
            if (has_p3 and self.last_fairness_tier != 'p3' and
                    (mono_now - self.q_p3[0].wait_since) >= self.t_hard_p3):
                work = self._pop_sub('p3', reason='fairness_p3_hard_age', is_fairness=True)
                return self._finalize_pick(work, mono_now, has_p2, has_p3, has_p4_non_dl, has_p4_any)
            work = self._pop_p1(reason='p1_cooldown_reclaim')
            return self._finalize_pick(work, mono_now, has_p2, has_p3, has_p4_non_dl, has_p4_any)

        # Guard 1: P3 hard aging (300ms) -> unconditional 1 slice of real-time full tick.
        if has_p3 and (mono_now - self.q_p3[0].wait_since) >= self.t_hard_p3:
            work = self._pop_sub('p3', reason='fairness_p3_hard_age', is_fairness=(has_p1 or has_p2))
            return self._finalize_pick(work, mono_now, has_p2, has_p3, has_p4_non_dl, has_p4_any)

        # Guard 2: P3 quota or soft aging (K=4 or 150ms) -> up to 2 emergency P1a cancel overrides.
        if has_p3 and (has_p1 or has_p2) and (
                self.streak_above_p3 >= self.k_p12_to_p3 or
                (mono_now - self.q_p3[0].wait_since) >= self.t_age_p3):
            if has_p1a and self.p1a_override_streak < self.p1a_max_override:
                self.p1a_override_streak += 1
                work = self._pop_sub('p1a', reason='p1a_emergency_override', is_fairness=False)
                return self._finalize_pick(work, mono_now, has_p2, has_p3, has_p4_non_dl, has_p4_any)
            work = self._pop_sub('p3', reason='fairness_p3_quota_or_age', is_fairness=True)
            return self._finalize_pick(work, mono_now, has_p2, has_p3, has_p4_non_dl, has_p4_any)

        # Guard 3: P2 anti-starvation (K=6 or 250ms).
        if has_p2 and has_p1 and (
                self.streak_above_p2 >= self.k_p1_to_p2 or
                (mono_now - self._peek_wait_since('p2')) >= self.t_age_p2):
            work = self._pop_p2_fair(reason='fairness_p2_quota_or_age', is_fairness=True)
            return self._finalize_pick(work, mono_now, has_p2, has_p3, has_p4_non_dl, has_p4_any)

        # Guard 4: P4 bounded anti-starvation (K=8 or 400ms, excluding download_history_data).
        p4_non_dl_wait = self._min_wait_since_non_download_p4()
        if (p4_non_dl_wait is not None and (has_p1 or has_p2 or has_p3) and
                (self.streak_above_p4 >= self.k_p123_to_p4 or
                 (mono_now - p4_non_dl_wait) >= self.t_age_p4)):
            cand = self._pop_p4_eligible(
                mono_now, elapsed, is_first_unit,
                has_p1a, has_p1, has_p2, has_p3,
                reason='fairness_p4_quota_or_age',
            )
            if cand is not None:
                cand.is_fairness = True
                return self._finalize_pick(cand, mono_now, has_p2, has_p3, has_p4_non_dl, has_p4_any)

        # Default strict priority path: P1 > P2 > P3 > P4.
        if has_p1:
            work = self._pop_p1(reason='priority_p1')
            return self._finalize_pick(work, mono_now, has_p2, has_p3, has_p4_non_dl, has_p4_any)
        if has_p2:
            work = self._pop_p2_fair(reason='priority_p2', is_fairness=False)
            return self._finalize_pick(work, mono_now, has_p2, has_p3, has_p4_non_dl, has_p4_any)
        if has_p3:
            work = self._pop_sub('p3', reason='priority_p3', is_fairness=False)
            return self._finalize_pick(work, mono_now, has_p2, has_p3, has_p4_non_dl, has_p4_any)
        cand = self._pop_p4_eligible(
            mono_now, elapsed, is_first_unit,
            False, False, False, False,
            reason='priority_p4',
        )
        if cand is None:
            return None
        return self._finalize_pick(cand, mono_now, has_p2, has_p3, has_p4_non_dl, has_p4_any)

    def on_unit_executed(self, work, finished, now):
        if not finished:
            work.wait_since = now
            self._subqueues[work.subqueue].append(work)
            self._inc_channel_queued(work.channel)
            if work.method in self.slice_yields:
                self.slice_yields[work.method] += 1
        self._clear_streaks_for_empty_tiers()

    def snapshot(self, mono_now):
        depths = {}
        head_ages = {}
        for tier in UNIFIED_PRIORITIES:
            subqs = self._tier_subqueues[tier]
            depths[tier] = sum(len(q) for q in subqs)
            oldest = self._peek_wait_since(tier)
            head_ages[tier] = round(max(0.0, mono_now - oldest), 6) if oldest is not None else 0.0
        return {
            'queue_depth': depths,
            'head_age_seconds': head_ages,
            'dispatched': dict(self.dispatched),
            'preemptions': int(self.preemptions),
            'fairness_grants': dict(self.fairness_grants),
            'slice_yields': dict(self.slice_yields),
            'queue_wait_seconds': {
                tier: {
                    'buckets': list(self._wait_buckets[tier]),
                    'sum': round(self._wait_sum[tier], 6),
                }
                for tier in UNIFIED_PRIORITIES
            },
        }
