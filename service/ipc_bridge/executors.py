"""Bounded per-lane thread pool executors for HTTP dispatch isolation."""
import asyncio
import collections
import threading

from .feed.requests import FEED_METHODS
from .transport.pipe.client import RemoteError


CONTROL_METHODS = frozenset({
    "health",
    "metrics",
    "get_download_status",
    "history_capabilities",
})

ORDER_COMMAND_METHODS = frozenset({
    "submit_order",
    "cancel_order",
})

ORDER_DB_READ_METHODS = frozenset({
    "order",
    "orders",
    "order_events",
    "order_events_evidence_v1",
    "order_events_compact_v1",
    "order_event_source_v1",
    "recovery_evidence_v1",
    "order_fee_evidence_v1",
})

ORDER_IPC_READ_GET_ONLY_METHODS = frozenset({
    "account_evidence_v1",
    "positions_evidence_v1",
    "capabilities",
    "get_history_trade_detail_data",
})

ORDER_IPC_READ_METHODS = ORDER_IPC_READ_GET_ONLY_METHODS | frozenset({
    "account",
    "positions",
    "get_smart_algo_param",
})

FEED_LANE_METHODS = FEED_METHODS - {"get_download_status"}

_STATE_PENDING = "PENDING"
_STATE_RUNNING = "RUNNING"
_STATE_CANCELLED = "CANCELLED"
_STATE_DONE = "DONE"


class _LaneFuture(asyncio.Future):
    """Future whose cancel() synchronously arbitrates PENDING cancellation under _cond."""

    def __init__(self, *, loop, on_cancel):
        super().__init__(loop=loop)
        self._on_cancel = on_cancel

    def cancel(self, msg=None):
        if self.done():
            return False
        on_cancel = self._on_cancel
        self._on_cancel = None
        if on_cancel is not None:
            on_cancel()
        return super().cancel(msg)


class _LaneWorkItem:
    __slots__ = ("fn", "args", "loop", "future", "state")

    def __init__(self, fn, args, loop, future):
        self.fn = fn
        self.args = args
        self.loop = loop
        self.future = future
        self.state = _STATE_PENDING

    def clear_payload(self):
        self.fn = None
        self.args = ()

    def clear_all(self):
        self.fn = None
        self.args = ()
        self.loop = None
        self.future = None


class BoundedLane:
    """Dedicated bounded worker pool gated by a non-blocking BoundedSemaphore.

    Uses an explicit deque + Condition + atomic per-item state machine so that:
    - Scale-up thread construction/start failures never leak slots/counters or
      execute business functions for rejected calls.
    - Cancelling a PENDING item synchronously removes it from the queue under
      _cond and clears payload/future references before cancel() returns.
    - Cancelling a RUNNING item keeps its slot and active count held until the
      worker thread exits its finally block.
    """

    def __init__(
        self,
        name,
        workers,
        capacity,
        error_code,
        error_message,
        *,
        slots=None,
        thread_name_prefix=None,
    ):
        if type(workers) is not int or workers < 1:
            raise ValueError("workers must be a positive integer")
        if type(capacity) is not int or capacity < 1:
            raise ValueError("capacity must be a positive integer")
        self.name = name
        self.max_workers = workers
        self.capacity = capacity
        self.error_code = error_code
        self.error_message = error_message
        self._slots = slots if slots is not None else threading.BoundedSemaphore(capacity)
        self._thread_name_prefix = thread_name_prefix or f"ipc-lane-{name}"
        self._cond = threading.Condition(threading.Lock())
        self._queue = collections.deque()
        self._threads = []
        self._worker_idents = set()
        self._thread_seq = 0
        self._alive_workers = 0
        self._starting_workers = 0
        self._idle_workers = 0
        self._active = 0
        self._queued = 0
        self._rejected = 0
        self._shutdown = False

    @staticmethod
    def _deliver_result(loop, future, ok, value):
        if loop is None or future is None:
            return

        def _apply():
            if hasattr(future, "_on_cancel"):
                future._on_cancel = None
            if future.done():
                return
            if ok:
                future.set_result(value)
            else:
                future.set_exception(value)

        try:
            loop.call_soon_threadsafe(_apply)
        except RuntimeError:
            pass

    def _fail_orphaned_pending(self, exc):
        orphaned = []
        while self._queue:
            pending_item = self._queue.popleft()
            if pending_item.state == _STATE_PENDING:
                pending_item.state = _STATE_CANCELLED
                self._queued -= 1
                orphaned.append((pending_item.loop, pending_item.future))
                pending_item.clear_all()
        return orphaned

    def _worker_loop(self):
        ident = threading.get_ident()
        with self._cond:
            self._worker_idents.add(ident)
        try:
            while True:
                item = None
                fn = None
                args = ()
                item_loop = None
                item_future = None
                value = None
                with self._cond:
                    while not self._queue and not self._shutdown:
                        self._idle_workers += 1
                        try:
                            self._cond.wait()
                        finally:
                            self._idle_workers -= 1
                    if not self._queue and self._shutdown:
                        return
                    item = self._queue.popleft()
                    if item.state != _STATE_PENDING:
                        item = None
                        continue
                    item.state = _STATE_RUNNING
                    self._queued -= 1
                    self._active += 1
                    fn = item.fn
                    args = item.args
                    item_loop = item.loop
                    item_future = item.future
                    item.clear_all()

                ok = True
                try:
                    value = fn(*args)
                except BaseException as exc:
                    ok = False
                    value = exc
                finally:
                    fn = None
                    args = ()
                    with self._cond:
                        item.state = _STATE_DONE
                        self._active -= 1
                    item = None
                    self._slots.release()

                self._deliver_result(item_loop, item_future, ok, value)
                item_loop = None
                item_future = None
                value = None
        finally:
            with self._cond:
                self._worker_idents.discard(ident)
                self._alive_workers -= 1
                self._cond.notify_all()

    async def run(self, fn, *args):
        if not self._slots.acquire(False):
            with self._cond:
                self._rejected += 1
            raise RemoteError(429, self.error_code, self.error_message)

        enqueued = False
        item = None
        try:
            loop = asyncio.get_running_loop()
            item = _LaneWorkItem(fn, args, loop, None)
            fn = None
            args = ()

            def _cancel_pending():
                release_slot = False
                with self._cond:
                    if item.state == _STATE_PENDING:
                        item.state = _STATE_CANCELLED
                        try:
                            self._queue.remove(item)
                        except ValueError:
                            pass
                        self._queued -= 1
                        item.clear_all()
                        release_slot = True
                if release_slot:
                    self._slots.release()

            future = _LaneFuture(loop=loop, on_cancel=_cancel_pending)
            item.future = future

            thread_to_start = None
            with self._cond:
                if self._shutdown:
                    raise RuntimeError(f"lane {self.name!r} is shut down")
                if self._alive_workers < self.max_workers and self._idle_workers <= len(self._queue):
                    next_seq = self._thread_seq + 1
                    thread_to_start = threading.Thread(
                        target=self._worker_loop,
                        name=f"{self._thread_name_prefix}_{next_seq}",
                        daemon=True,
                    )
                    self._thread_seq = next_seq
                    self._alive_workers += 1
                    self._starting_workers += 1

            if thread_to_start is not None:
                try:
                    thread_to_start.start()
                except Exception as exc:
                    orphaned = []
                    no_workers = False
                    with self._cond:
                        self._alive_workers -= 1
                        self._starting_workers -= 1
                        if self._alive_workers == 0:
                            no_workers = True
                            orphaned = self._fail_orphaned_pending(exc)
                        self._cond.notify_all()
                    for pending_loop, pending_future in orphaned:
                        self._slots.release()
                        self._deliver_result(pending_loop, pending_future, False, exc)
                    if no_workers:
                        raise
                    # At least one worker is alive or starting; fall through so item runs safely.
                else:
                    with self._cond:
                        self._starting_workers -= 1
                        self._threads.append(thread_to_start)
                        self._cond.notify_all()

            with self._cond:
                if self._shutdown:
                    raise RuntimeError(f"lane {self.name!r} is shut down")
                if self._alive_workers == 0:
                    raise RuntimeError(f"lane {self.name!r} has no available worker threads")
                self._queue.append(item)
                self._queued += 1
                enqueued = True
                self._cond.notify()
        except BaseException:
            if not enqueued:
                if item is not None:
                    item.state = _STATE_CANCELLED
                    item.clear_all()
                self._slots.release()
            raise

        return await future

    def health(self):
        with self._cond:
            return {
                "max_workers": self.max_workers,
                "capacity": self.capacity,
                "active": self._active,
                "queued": self._queued,
                "rejected": self._rejected,
            }

    def shutdown(self, wait=True):
        current = threading.current_thread()
        current_ident = threading.get_ident()
        with self._cond:
            if wait and (current in self._threads or current_ident in self._worker_idents):
                raise RuntimeError(f"cannot call shutdown(wait=True) from a worker thread of lane {self.name!r}")
            self._shutdown = True
            self._cond.notify_all()
        if not wait:
            return
        while True:
            with self._cond:
                if current in self._threads or current_ident in self._worker_idents:
                    raise RuntimeError(
                        f"cannot call shutdown(wait=True) from a worker thread of lane {self.name!r}"
                    )
                threads = list(self._threads)
            for thread in threads:
                thread.join()
            with self._cond:
                if (
                    self._alive_workers == 0
                    and self._starting_workers == 0
                    and len(self._threads) == len(threads)
                ):
                    break
                self._cond.wait(0.05)


class BridgeExecutors:
    """Four isolated business lanes plus event-loop control pass-through."""

    def __init__(self, config, *, command_slots=None):
        self.order_command = BoundedLane(
            "order_command",
            config.order_command_workers,
            config.order_command_max_in_flight,
            "COMMAND_CAPACITY_EXCEEDED",
            "command capacity reached; retry with the same id",
            slots=command_slots,
            thread_name_prefix="ipc-order-cmd",
        )
        self.order_db_read = BoundedLane(
            "order_db_read",
            config.order_db_read_workers,
            config.order_db_read_max_in_flight,
            "QUERY_CAPACITY_EXCEEDED",
            "order read query capacity reached",
            thread_name_prefix="ipc-order-db",
        )
        self.order_ipc_read = BoundedLane(
            "order_ipc_read",
            config.order_ipc_read_workers,
            config.order_ipc_read_max_in_flight,
            "QUERY_CAPACITY_EXCEEDED",
            "order IPC query capacity reached",
            thread_name_prefix="ipc-order-ipc",
        )
        self.feed = BoundedLane(
            "feed",
            config.feed_workers,
            config.feed_max_in_flight,
            "QUEUE_FULL",
            "feed request capacity reached",
            thread_name_prefix="ipc-feed",
        )
        self.lanes = {
            "order_command": self.order_command,
            "order_db_read": self.order_db_read,
            "order_ipc_read": self.order_ipc_read,
            "feed": self.feed,
        }

    def lane_for(self, method, verb="GET"):
        if method in CONTROL_METHODS:
            return "control"
        if method in ORDER_COMMAND_METHODS:
            return "order_command" if verb == "POST" else "control"
        if method in ORDER_DB_READ_METHODS:
            return "order_db_read" if verb == "GET" else "control"
        if method in ORDER_IPC_READ_METHODS:
            if method in ORDER_IPC_READ_GET_ONLY_METHODS and verb != "GET":
                return "control"
            return "order_ipc_read"
        if method in FEED_LANE_METHODS:
            if method == "download_history_data" and verb != "POST":
                return "control"
            return "feed"
        return "control"

    def get_lane(self, name):
        return self.lanes[name]

    def health(self):
        return {name: lane.health() for name, lane in self.lanes.items()}

    def shutdown(self, wait=True):
        for lane in self.lanes.values():
            lane.shutdown(wait=False)
        if wait:
            for lane in self.lanes.values():
                lane.shutdown(wait=True)
