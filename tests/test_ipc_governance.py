# -*- coding: utf-8 -*-
"""Offline unit tests for IPC bridge runtime & PostgreSQL governance fixes."""
import copy
import datetime as dt
import importlib.util
from pathlib import Path
import queue
import tempfile
import threading
import time
import unittest
from unittest.mock import Mock, patch
import uuid

from fastapi.testclient import TestClient

from service.ipc_bridge.app import create_app
from service.ipc_bridge.config import Config
from service.ipc_bridge.feed.tasks import MAX_DOWNLOAD_TASKS, create_download_task, update_download_task
from service.ipc_bridge.ipc_protocol.order_common import OrderError, new_order_document, new_record_metadata, public_order
from service.ipc_bridge.order.async_log import AsyncOrderLogger
from service.ipc_bridge.order.contracts import MAX_BASKET_ITEMS, capabilities, normalize_order
from service.ipc_bridge.order.repository import PostgresRepository
from service.ipc_bridge.order.service import OrderService
from service.ipc_bridge.qmt_runtime.executor import QmtRuntime
from service.ipc_bridge.transport.pipe.client import BridgeLink
from tests.test_ipc_qmt import Endpoint


ROOT = Path(__file__).resolve().parents[1]


class _FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self.results = []
        self.closed = False

    def execute(self, sql, params=None):
        self.conn.executed.append((sql, params))
        if self.conn.on_execute is not None:
            self.results = list(self.conn.on_execute(sql, params))
        else:
            self.results = []

    def fetchone(self):
        return self.results.pop(0) if self.results else None

    def fetchall(self):
        rows, self.results = self.results, []
        return rows

    def close(self):
        self.closed = True


class _FakeConn:
    def __init__(self, on_execute=None):
        self.closed = 0
        self.committed = 0
        self.rolled_back = 0
        self.executed = []
        self.on_execute = on_execute
        self.fail_next_cursor = False

    def cursor(self):
        if self.fail_next_cursor:
            self.fail_next_cursor = False
            raise RuntimeError("broken socket")
        return _FakeCursor(self)

    def commit(self):
        self.committed += 1

    def rollback(self):
        self.rolled_back += 1

    def close(self):
        self.closed = 1


class _FakePipeEndpoint:
    def __init__(self, name, server=False):
        self.name = name
        self.server = server
        self.connected = True
        self.inbound = []
        self.sent = []
        self.closed = False

    def poll(self):
        frames, self.inbound = self.inbound, []
        return frames

    def send(self, frame):
        self.sent.append(frame)

    def close(self):
        self.closed = True


class SqlIndexParityTests(unittest.TestCase):
    def test_runtime_indexes_sql_and_init_sql_parity(self):
        init_sql = (ROOT / "sql" / "order_init.sql").read_text(encoding="utf-8")
        online_sql = (ROOT / "sql" / "order_runtime_indexes_v1.sql").read_text(encoding="utf-8")
        names = (
            "order_active_v1",
            "order_unknown_v1",
            "order_reconcile_round_v1",
            "qmt_observations_unapplied_v1",
            "qmt_observations_order_v1",
        )
        self.assertNotIn("CONCURRENTLY", init_sql)
        self.assertNotIn("BEGIN;", online_sql)
        self.assertNotIn("COMMIT;", online_sql)
        for name in names:
            self.assertIn("CREATE INDEX IF NOT EXISTS " + name, init_sql)
            self.assertIn("CREATE INDEX CONCURRENTLY IF NOT EXISTS " + name, online_sql)


class RepositoryGovernanceTests(unittest.TestCase):
    def test_connection_pool_reuses_recovers_stale_and_closes(self):
        conns = []

        def factory(**kwargs):
            conn = _FakeConn()
            conns.append(conn)
            return conn

        repo = PostgresRepository({"pg_pool_max_size": 2}, "acc", connect_factory=factory)
        self.assertEqual(repo.repo_run(lambda cur: "one"), "one")
        self.assertEqual(repo.repo_run(lambda cur: "two"), "two")
        self.assertEqual(len(conns), 1)
        # 1 commit from repo_connect() setup + 2 commits from repo_run() calls = 3
        self.assertEqual(conns[0].committed, 3)

        # Simulate stale pooled socket on cursor() before callback starts -> transparent reconnect
        conns[0].fail_next_cursor = True
        self.assertEqual(repo.repo_run(lambda cur: "three"), "three")
        self.assertEqual(len(conns), 2)
        self.assertEqual(conns[0].closed, 1)
        self.assertEqual(conns[1].closed, 0)

        # Non-OrderError in callback invalidates schema cache and drops broken connection
        repo._schema_cache = {"schema_version": 5, "ready": True}
        with self.assertRaises(OrderError):
            repo.repo_run(lambda cur: (_ for _ in ()).throw(RuntimeError("boom")))
        self.assertIsNone(repo._schema_cache)
        self.assertEqual(conns[1].closed, 1)

        self.assertEqual(repo.repo_run(lambda cur: "four"), "four")
        self.assertEqual(len(conns), 3)
        repo.close()
        self.assertEqual(conns[2].closed, 1)

    def test_health_uses_cached_schema_and_narrow_subqueries(self):
        queries = []

        def on_execute(sql, params):
            queries.append(sql)
            if "submission_status='UNKNOWN'" in sql:
                return [(2, 5)]
            return []

        conn = _FakeConn(on_execute=on_execute)
        repo = PostgresRepository({}, "acc", connect_factory=lambda **kw: conn)
        with patch("service.ipc_bridge.order.repository.repo_check_storage_schema",
                   return_value={"schema_version": 5, "ready": True}) as check:
            first = repo.health()
            second = repo.health()
            self.assertEqual(check.call_count, 1)
            self.assertEqual(first["unknown_order_count"], 2)
            self.assertEqual(first["pending_count"], 5)
            self.assertEqual(second["schema_version"], 5)
            repo.health(verify_schema=True)
            self.assertEqual(check.call_count, 2)
        self.assertTrue(any("submission_status='UNKNOWN'" in sql and "reconcile_pending=true" in sql for sql in queries))

    def test_incremental_repo_save_skips_unchanged_children(self):
        base_doc = new_order_document({
            "client_order_id": "c1", "account_id": "acc", "order_type": "SINGLE",
            "symbol": "600000.SH", "side": "BUY", "quantity": 100, "execution": {"type": "DIRECT"},
        })
        base_doc["account_type"] = "STOCK"
        for i in range(3):
            base_doc["fills"].append(dict(
                new_record_metadata(), trade_id="t" + str(i), qmt_order_id="q1",
                item_id="single", trading_day="20261128", market="SH",
                symbol="600000.SH", side="BUY", quantity=10, amount="100",
            ))

        updated_doc = copy.deepcopy(base_doc)
        updated_doc["fills"].append(dict(
            new_record_metadata(), trade_id="t3", qmt_order_id="q1",
            item_id="single", trading_day="20261128", market="SH",
            symbol="600000.SH", side="BUY", quantity=10, amount="100",
        ))

        executed = []

        class _Cur:
            def execute(self, sql, params=None):
                executed.append((sql, params))
                if "FROM \"qmt_order\".orders" in sql:
                    self._one = (copy.deepcopy(base_doc), base_doc["created_at"])
                elif "UPDATE \"qmt_order\".account_runtime" in sql:
                    self._one = (2, "FULL", None)
                else:
                    self._one = None

            def fetchone(self):
                return self._one

            def fetchall(self):
                return []

        repo = PostgresRepository({}, "acc")
        repo.repo_save(_Cur(), updated_doc, "QMT_OBSERVATION")

        child_selects = [sql for sql, _ in executed if "SELECT record_id,document,created_at" in sql]
        child_upserts = [sql for sql, _ in executed if "AS existing" in sql]
        self.assertEqual(child_selects, [])
        self.assertEqual(len(child_upserts), 1)
        self.assertIn(".fills ", child_upserts[0])

        # Modified existing fill checks only that record_id via ANY(%s::uuid[])
        executed.clear()
        mod_doc = copy.deepcopy(base_doc)
        mod_doc["fills"][1]["amount"] = "200"

        class _CurMod(_Cur):
            def fetchall(self):
                row = base_doc["fills"][1]
                return [(row["record_id"], copy.deepcopy(row), row["created_at"])]

        repo.repo_save(_CurMod(), mod_doc, "QMT_OBSERVATION")
        child_selects = [sql for sql, _ in executed if "SELECT record_id,document,created_at" in sql]
        child_upserts = [sql for sql, _ in executed if "AS existing" in sql]
        self.assertEqual(len(child_selects), 1)
        self.assertIn("record_id = ANY(%s::uuid[])", child_selects[0])
        self.assertEqual(len(child_upserts), 1)

        # Removing an existing fill still rejects with PERSISTENCE_INCONSISTENT
        removed_doc = copy.deepcopy(base_doc)
        removed_doc["fills"].pop()
        with self.assertRaises(OrderError) as caught:
            repo.repo_save(_Cur(), removed_doc, "QMT_OBSERVATION")
        self.assertEqual(caught.exception.code, "PERSISTENCE_INCONSISTENT")

    def test_narrowed_queries_and_history_gap_backoff_counter(self):
        sqls = []

        def on_execute(sql, params):
            sqls.append(sql)
            if "SELECT executor_instance,executor_epoch" in sql:
                return [("inst", 1)]
            if "FROM \"qmt_order\".account_runtime" in sql:
                return [(0,)]
            return []

        conn = _FakeConn(on_execute=on_execute)
        repo = PostgresRepository({}, "acc", connect_factory=lambda **kw: conn)
        repo.reconcile_round_batch("r1")
        repo.mark_reconcile_gap("2026-11-28T00:00:00Z")
        repo.recover(authority=("inst", 1))

        round_sql = [s for s in sqls if "last_reconcile_round" in s][0]
        gap_sql = [s for s in sqls if "qmt_orders" in s and "FOR UPDATE" in s][0]
        recover_sql = [s for s in sqls if "submission_status IN ('QUEUED','SUBMITTING')" in s][0]
        self.assertIn("reconcile_pending=true", round_sql)
        self.assertIn("(active=true OR reconcile_pending=true)", gap_sql)
        self.assertIn("(active=true OR reconcile_pending=true OR submission_status IN ('QUEUED','SUBMITTING'))", recover_sql)

        doc = new_order_document({
            "client_order_id": "c2", "account_id": "acc", "order_type": "SINGLE",
            "symbol": "600000.SH", "side": "BUY", "quantity": 100, "execution": {"type": "DIRECT"},
        })
        doc.update(account_type="STOCK", submission_status="CONFIRMED", execution_status="UNKNOWN",
                   reconciliation_complete=False, fact_version=1, reconcile_pending=True,
                   reconcile_requested=True, sync_status="INCOMPLETE",
                   created_at="2026-11-20T01:00:00+00:00")
        doc["items"][0]["execution_status"] = "UNKNOWN"
        repo.repo_run = lambda fn, **kw: fn(Mock())
        repo.repo_load = Mock(side_effect=lambda *a, **kw: copy.deepcopy(doc))
        repo.repo_save = Mock()

        self.assertTrue(repo.finish_reconcile(doc["order_id"], 1, False, interval_seconds=300, history_gap=True))
        saved = repo.repo_save.call_args[0][1]
        self.assertEqual(saved["reconcile_history_gap_count"], 1)
        self.assertFalse(repo.repo_save.call_args.kwargs["bump_version"])
        self.assertNotIn("reconcile_history_gap_count", public_order(saved))

        # Subsequent gap scan skips redundant RECONCILE_GAP event when reconcile_history_gap_count > 0
        cursor = Mock()
        cursor.fetchall.return_value = [(saved["order_id"], copy.deepcopy(saved))]
        repo2 = PostgresRepository({}, "acc")
        repo2.repo_run = lambda fn, **kw: fn(cursor)
        repo2.repo_save = Mock()
        res = repo2.mark_reconcile_gap("2026-11-28T02:00:00Z")
        self.assertEqual(res["marked"], 0)
        self.assertIsNone(repo2.repo_save.call_args[0][2])

        # Completing reconciliation clears reconcile_history_gap_count
        doc = saved
        self.assertTrue(repo.finish_reconcile(doc["order_id"], 1, True))
        cleared = repo.repo_save.call_args[0][1]
        self.assertNotIn("reconcile_history_gap_count", cleared)


class BackgroundGovernanceTests(unittest.TestCase):
    def _service(self):
        repo = Mock()
        repo.check_schema.return_value = {"ready": True, "schema_version": 5}
        repo.acquire_executor.return_value = {"epoch": 1}
        repo.recover.return_value = {"next_cursor": None, "has_more": False}
        repo.health.return_value = {"ready": True}
        repo.mark_reconcile_gap.return_value = {"next_cursor": None, "has_more": False}
        repo.queued_orders.return_value = []
        repo.cancellation_orders.return_value = []
        repo.reconcile_history_start.return_value = None
        repo.begin_reconcile_batch.return_value = {"orders": [], "next_cursor": None, "has_more": False}
        repo.reconcile_round_batch.return_value = {"orders": [], "next_cursor": None, "has_more": False}
        repo.ingest_observation.return_value = None
        repo.replay_pending_observations.return_value = 0
        link = Mock(ready=True, execution_ready=True)
        link.call.return_value = []
        service = OrderService("acc", None, {"reconcile_interval_seconds": 30}, link,
                               repository=repo, local_lock=Mock())
        self.addCleanup(self._cleanup, service)
        return service

    def _cleanup(self, service):
        if service.worker is not None:
            service.stop()
            service.runtime.stopped_event.wait(2)

    def test_replay_gated_and_empty_round_skips_round_batch(self):
        service = self._service()
        bg = service.runtime.background
        bg.db_ready = True
        bg.grant = (service.runtime.instance_id, 1, service.runtime.clock() + 100)
        bg.next_round = service.runtime.clock() + 100

        # Initial replay_needed is set -> runs once, then skipped on subsequent idle _service calls
        bg._service()
        self.assertEqual(service.runtime.repo.replay_pending_observations.call_count, 1)
        bg._service()
        self.assertEqual(service.runtime.repo.replay_pending_observations.call_count, 1)

        # report_gap re-arms replay_needed
        service.report_gap("test")
        bg._service()
        self.assertEqual(service.runtime.repo.replay_pending_observations.call_count, 2)

        # Empty freeze skips reconcile_round_batch
        bg.round = None
        bg.next_round = 0
        bg._reconcile_step()
        bg.round["stage"] = len(bg.round["queries"])
        bg.round["waiting"] = False
        bg._reconcile_step()
        service.runtime.repo.reconcile_round_batch.assert_not_called()

    def test_cross_day_history_gap_uses_exponential_backoff(self):
        service = self._service()
        bg = service.runtime.background
        bg.db_ready = True
        bg.grant = (service.runtime.instance_id, 1, service.runtime.clock() + 100)
        bg.round = {
            "id": "r-gap", "stage": 3, "queries": ["task", "order", "deal"],
            "query_day": dt.date(2026, 11, 28), "history_complete": True,
            "frozen": True, "frozen_count": 1, "cursor": None, "waiting": False,
            "complete": True, "live_complete": True, "generation": 0,
        }
        old_doc = {
            "order_id": "old-1", "submission_status": "CONFIRMED",
            "created_at": "2026-11-20T01:00:00+00:00",
            "reconcile_round_fact_version": 1, "fact_version": 1,
            "reconcile_history_gap_count": 3,
        }
        service.runtime.repo.reconcile_round_batch.return_value = {
            "orders": [old_doc], "next_cursor": None, "has_more": False,
        }
        bg._reconcile_step()
        kwargs = service.runtime.repo.finish_reconcile.call_args.kwargs
        self.assertEqual(kwargs["interval_seconds"], 480)
        self.assertTrue(kwargs["history_gap"])


class LinkAndQmtSeenGovernanceTests(unittest.TestCase):
    def test_bridge_link_sends_ack_once_per_seq_and_exposes_seen_count(self):
        link = BridgeLink("pipe", "order", "bridge", "acc", endpoint_factory=_FakePipeEndpoint)
        link.on_event = lambda *a: None
        ep = _FakePipeEndpoint("pipe", server=True)
        link._endpoint = ep
        link._frame({"type": "hello", "protocol": 1, "role": "order", "bridge_id": "bridge",
                     "account_id": "acc", "boot_id": "boot-1"})
        link._frame({"type": "heartbeat", "session_id": link.session_id, "boot_id": "boot-1",
                     "ready": True, "seen_count": 42})
        self.assertEqual(link.health()["seen_count"], 42)

        # Simulate acked seq=1 and run outgoing pump twice -> ack queued only once
        link._acked["boot-1"] = 1
        acked = link._acked.get(link.boot_id, 0)
        if acked and link.session_id and (link._ack_dirty or link._ack_sent.get(link.boot_id, 0) < acked):
            link._queue_ack(link.boot_id, acked)
        acked = link._acked.get(link.boot_id, 0)
        if acked and link.session_id and (link._ack_dirty or link._ack_sent.get(link.boot_id, 0) < acked):
            link._queue_ack(link.boot_id, acked)
        self.assertEqual(link._outgoing.qsize(), 1)

        # Reconnect resets _ack_sent so ack is re-sent once on new session
        link.session_id = None
        link._frame({"type": "hello", "protocol": 1, "role": "order", "bridge_id": "bridge",
                     "account_id": "acc", "boot_id": "boot-1"})
        acked = link._acked.get(link.boot_id, 0)
        self.assertTrue(link._ack_dirty or link._ack_sent.get(link.boot_id, 0) < acked)

    def test_qmt_runtime_seen_prunes_expired_and_keeps_fail_closed(self):
        calls = []
        with patch("service.ipc_bridge.qmt_runtime.executor.console_log"):
            rt = QmtRuntime("order", "b", "acc", "pipe", lambda m, p: calls.append(m),
                            endpoint_factory=Endpoint, request_limit=2, seen_grace_seconds=5.0)
            rt.tick()
            rt.endpoint.frames.append({"type": "welcome", "protocol": 1, "role": "order",
                                       "bridge_id": "b", "account_id": "acc", "session_id": "s1"})
            rt.tick()
            rt.endpoint.frames.append({"type": "authority_grant", "session_id": "s1",
                                       "challenge_id": rt.challenge_id,
                                       "authority": ["owner", 1], "remaining_seconds": 0.5})
            rt.tick()

            now = [1000.0]
            with patch("service.ipc_bridge.qmt_runtime.executor.time.time", side_effect=lambda: now[0]):
                # Expired frame does not consume seen
                rt.endpoint.frames.append({"type": "request", "session_id": "s1", "request_id": "exp",
                                           "method": "order.submit", "params": {}, "authority": ["owner", 1],
                                           "expires_at": 999.0})
                rt.tick()
                self.assertEqual(rt.seen, set())

                # Fill up to request_limit=2 with active requests
                for rid in ("r1", "r2"):
                    rt.endpoint.frames.append({"type": "request", "session_id": "s1", "request_id": rid,
                                               "method": "order.submit", "params": {}, "authority": ["owner", 1],
                                               "expires_at": 1005.0})
                rt.tick()
                self.assertEqual(len(rt.seen), 2)

                # While unexpired, r3 hits REQUEST_CAPACITY_EXHAUSTED
                rt.endpoint.frames.append({"type": "request", "session_id": "s1", "request_id": "r3",
                                           "method": "order.submit", "params": {}, "authority": ["owner", 1],
                                           "expires_at": 1020.0})
                rt.tick()
                r3_res = [f for f in rt.endpoint.sent if f.get("request_id") == "r3"][-1]
                self.assertEqual(r3_res["code"], "REQUEST_CAPACITY_EXHAUSTED")

                # Advance past expires_at + seen_grace_seconds -> r1, r2 pruned, r4 succeeds
                now[0] = 1011.0
                rt.next_heartbeat = 0
                rt.endpoint.frames.append({"type": "request", "session_id": "s1", "request_id": "r4",
                                           "method": "order.submit", "params": {}, "authority": ["owner", 1],
                                           "expires_at": 1020.0})
                rt.tick()
                r4_res = [f for f in rt.endpoint.sent if f.get("request_id") == "r4"][-1]
                self.assertEqual(r4_res["status"], 200)
                self.assertEqual(rt.seen, {"r4"})

                hb = [f for f in rt.endpoint.sent if f.get("type") == "heartbeat"][-1]
                self.assertEqual(hb["seen_count"], 1)


class LogHttpContractsAndTasksTests(unittest.TestCase):
    def test_async_logger_reuses_handle_rotates_and_prunes_old_logs(self):
        with tempfile.TemporaryDirectory() as directory:
            old_file = Path(directory) / "order-2026-01-01.log"
            keep_file = Path(directory) / "order-2026-11-25.log"
            other_file = Path(directory) / "unrelated.log"
            old_file.write_text("old\n", encoding="utf-8")
            keep_file.write_text("keep\n", encoding="utf-8")
            other_file.write_text("other\n", encoding="utf-8")

            day1 = dt.datetime(2026, 11, 28, 10, 0, tzinfo=dt.timezone.utc).timestamp()
            day2 = dt.datetime(2026, 11, 29, 10, 0, tzinfo=dt.timezone.utc).timestamp()
            times = [day1, day1, day2]
            logger = AsyncOrderLogger(directory, retention_days=10)
            with patch("builtins.print"), patch("service.ipc_bridge.order.async_log.order_log_time.time",
                                               side_effect=lambda: times.pop(0)):
                logger("INFO", "m1")
                logger("INFO", "m2")
                logger("INFO", "m3")
                logger.start()
                logger.request_stop()
                self.assertTrue(logger.join(2))
            self.assertIsNone(logger._file)
            self.assertFalse(old_file.exists())
            self.assertTrue(keep_file.exists())
            self.assertTrue(other_file.exists())
            self.assertIn("m2", (Path(directory) / "order-2026-11-28.log").read_text(encoding="utf-8"))
            self.assertIn("m3", (Path(directory) / "order-2026-11-29.log").read_text(encoding="utf-8"))

    def test_app_logs_successful_health_at_debug(self):
        logs = []
        host = Mock()
        host.log.side_effect = lambda level, message, **fields: logs.append((level, message, fields))
        host.handle.return_value = (200, {"ready": True})
        token = "test-governance-token-0123456789abcdef0123"
        with TestClient(create_app(Config(token=token), host),
                        headers={"Authorization": f"Bearer {token}"}) as client:
            self.assertEqual(client.get("/health").status_code, 200)
            self.assertEqual(client.get("/account").status_code, 200)
        health_logs = [entry for entry in logs if entry[2].get("method") == "health"]
        account_logs = [entry for entry in logs if entry[2].get("method") == "account"]
        self.assertEqual(health_logs[0][0], "DEBUG")
        self.assertEqual(account_logs[0][0], "INFO")

    def test_basket_item_limit_and_feed_task_eviction_and_compaction_query(self):
        items = [{"item_id": "i" + str(i), "symbol": "600{:03d}.SH".format(i), "side": "BUY", "quantity": 100}
                 for i in range(MAX_BASKET_ITEMS + 1)]
        req = {"client_order_id": "b1", "account_id": "123", "order_type": "BASKET",
               "sizing_type": "QUANTITY", "price_type": "QUOTE", "quote_type": "LATEST",
               "execution": {"type": "DIRECT"}, "items": items}
        with self.assertRaises(OrderError):
            normalize_order(req, "123")
        req["items"] = items[:MAX_BASKET_ITEMS]
        self.assertEqual(len(normalize_order(req, "123")["items"]), MAX_BASKET_ITEMS)
        self.assertEqual(capabilities()["max_basket_items"], MAX_BASKET_ITEMS)

        state = Mock(download_tasks={}, download_tasks_lock=threading.Lock())
        from collections import OrderedDict
        state.download_tasks = OrderedDict()
        for idx in range(MAX_DOWNLOAD_TASKS):
            t = create_download_task(state, {"stockcode": "600000.SH", "period": "1d", "startTime": "", "endTime": ""})
            if idx == 1:
                update_download_task(state, t["task_id"], "completed", "done")
        created = create_download_task(state, {"stockcode": "000001.SZ", "period": "1d", "startTime": "", "endTime": ""})
        self.assertEqual(len(state.download_tasks), MAX_DOWNLOAD_TASKS)
        self.assertIn(created["task_id"], state.download_tasks)

        spec = importlib.util.spec_from_file_location("order_observation_compaction",
                                                      str(ROOT / "tools" / "order_observation_compaction.py"))
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        queries = []

        class _Cur:
            def __init__(self, rows):
                self._rows = rows

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def execute(self, sql, params=None):
                queries.append(sql)

            def fetchall(self):
                return self._rows

        seq_calls = iter([
            [({"resolved_evidence": [{"observation_id": 7}]},)],
            [("STOCK", "acc", 1, {"manual_resolutions": [{"observation_ids": [8, 9]}]})],
            [],
        ])
        fake_conn = Mock()
        fake_conn.cursor.side_effect = lambda: _Cur(next(seq_calls))
        self.assertEqual(mod._fetch_protected_ids(fake_conn, '"qmt_order"'), {7, 8, 9})
        self.assertTrue(any("document ?|" in q for q in queries))


if __name__ == "__main__":
    unittest.main()
