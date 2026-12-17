# -*- coding: utf-8 -*-
"""真实 PostgreSQL 隔离 schema 验证；未配置数据库时明确跳过。Last modified: 2026-09-28。"""
import copy
import json
import os
import datetime as dt
import sys
import threading
import unittest
import uuid
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from unittest.mock import Mock, patch

from service.ipc_bridge.ipc_protocol.order_common import OrderError, iso_datetime, json_text, new_order_document, new_record_metadata, parse_timestamp, public_order, utc_now
from service.ipc_bridge.order.repository import PostgresRepository
from service.ipc_bridge.order.state import recompute_order
from tools.order_schema import initialize_schema


def repo_test_config():
    return {"pg_host": os.environ.get("ORDER_TEST_PGHOST", "127.0.0.1"),
            "pg_port": int(os.environ.get("ORDER_TEST_PGPORT", "5432")),
            "pg_database": os.environ.get("ORDER_TEST_PGDATABASE", "postgres"),
            "pg_user": os.environ.get("ORDER_TEST_PGUSER", "postgres"),
            "pg_password": os.environ.get("ORDER_TEST_PGPASSWORD", ""),
            "pg_schema": "qmt_test_" + uuid.uuid4().hex,
            "pg_lock_timeout_ms": 5000, "pg_statement_timeout_ms": 10000}


class RepositoryConfigurationTests(unittest.TestCase):
    def test_reconcile_interval_rejects_invalid_values_before_sql(self):
        repo = PostgresRepository({}, "account")
        with patch.object(repo, "repo_run") as run:
            for invalid in (0, -1, True, 1.5, "30", 2147483648):
                with self.assertRaises(ValueError):
                    repo.begin_reconcile_batch(round_id="r", interval_seconds=invalid)
                with self.assertRaises(ValueError):
                    repo.finish_reconcile("o", 0, False, interval_seconds=invalid)
            run.assert_not_called()

    def test_schema_identifier_rejects_injection(self):
        with self.assertRaises(OrderError):
            PostgresRepository({"pg_schema": 'a"; DROP SCHEMA public;--'}, "account")

    def test_connection_error_does_not_disclose_password(self):
        def connect(**kwargs):
            raise RuntimeError("secret_password sensitive server detail")
        repo = PostgresRepository({"pg_password": "secret_password"}, "account", connect_factory=connect)
        with self.assertRaises(OrderError) as caught:
            repo.check_schema()
        self.assertNotIn("secret", str(caught.exception))
        self.assertEqual(caught.exception.status, 503)

    def test_default_driver_uses_psycopg2_with_bounded_timeout(self):
        cursor = Mock()
        conn = Mock()
        conn.cursor.return_value = cursor
        connect = Mock(return_value=conn)
        repo = PostgresRepository({"pg_database": "orders", "pg_connect_timeout": 0.25}, "account")
        with patch.dict(sys.modules, {"psycopg2": SimpleNamespace(connect=connect)}):
            self.assertIs(repo.repo_connect(), conn)
        self.assertEqual(connect.call_args[1]["dbname"], "orders")
        self.assertEqual(connect.call_args[1]["connect_timeout"], 2)
        self.assertNotIn("timeout", connect.call_args[1])
        cursor.execute.assert_called_once()
        conn.commit.assert_called_once()
        cursor.close.assert_called_once()

    def test_connection_timeout_rounds_up_and_rejects_unbounded_values(self):
        conn = Mock()
        connect = Mock(return_value=conn)
        for configured, expected in ((2.01, 3), (3, 3)):
            repo = PostgresRepository({"pg_connect_timeout": configured}, "account", connect_factory=connect)
            repo.repo_connect()
            self.assertEqual(connect.call_args[1]["connect_timeout"], expected)
        for configured in (0, -1, "nan", "inf"):
            repo = PostgresRepository({"pg_connect_timeout": configured}, "account", connect_factory=connect)
            with self.assertRaises(OrderError) as caught:
                repo.repo_connect()
            self.assertEqual(caught.exception.code, "PERSISTENCE_UNAVAILABLE")
        self.assertEqual(connect.call_count, 2)

    def test_failed_session_setup_closes_cursor_and_connection_without_leak(self):
        cursor = Mock()
        cursor.execute.side_effect = RuntimeError("secret_password from server")
        conn = Mock()
        conn.cursor.return_value = cursor
        repo = PostgresRepository({"pg_password": "secret_password"}, "account",
                                  connect_factory=lambda **kwargs: conn)
        with self.assertRaises(OrderError) as caught:
            repo.repo_connect()
        self.assertEqual(caught.exception.code, "PERSISTENCE_UNAVAILABLE")
        self.assertNotIn("secret_password", str(caught.exception))
        cursor.close.assert_called_once()
        conn.close.assert_called_once()

    def test_acquire_executor_uses_wider_statement_timeout_default(self):
        cur = Mock()
        cur.fetchone.side_effect = [(True,), (None, 4)]
        conn = Mock()
        conn.cursor.return_value = cur
        connect = Mock(return_value=conn)
        repo = PostgresRepository({}, "account", connect_factory=connect)
        result = repo.acquire_executor("inst-1", "host-1")
        self.assertEqual(result["epoch"], 5)
        timeout_call = cur.execute.call_args_list[0]
        self.assertIn("statement_timeout", timeout_call.args[0])
        self.assertEqual(timeout_call.args[1][0], "10000")

    def test_check_executor_query_timeout_keeps_open_session_for_retry(self):
        class FakeQueryCanceled(Exception):
            pgcode = "57014"

        cur = Mock()
        cur.execute.side_effect = [FakeQueryCanceled("statement timeout"), None]
        cur.fetchone.return_value = (True,)
        conn = Mock()
        conn.closed = 0
        conn.cursor.return_value = cur

        repo = PostgresRepository({}, "account")
        repo.repo_executor = conn
        repo.repo_executor_epoch = 7
        repo.repo_executor_instance = "inst-1"

        with self.assertRaises(OrderError) as caught:
            repo.check_executor()
        self.assertEqual(caught.exception.code, "EXECUTOR_CHECK_TIMEOUT")
        self.assertFalse(repo.repo_executor_lost)
        conn.rollback.assert_called_once()
        self.assertTrue(repo.check_executor())

    def test_check_executor_timeout_with_broken_rollback_marks_lock_lost(self):
        class FakeQueryCanceled(Exception):
            pgcode = "57014"

        cur = Mock()
        cur.execute.side_effect = FakeQueryCanceled("statement timeout")
        conn = Mock()
        conn.closed = 0
        conn.cursor.return_value = cur
        conn.rollback.side_effect = RuntimeError("socket gone")

        repo = PostgresRepository({}, "account")
        repo.repo_executor = conn

        with self.assertRaises(OrderError) as caught:
            repo.check_executor()
        self.assertEqual(caught.exception.code, "EXECUTOR_LOCK_LOST")
        self.assertTrue(repo.repo_executor_lost)


class _InMemoryOrdersCursor:
    """Minimal stateful cursor executing real PostgresRepository.repo_save/reconcile paths offline."""

    def __init__(self, initial_doc):
        self.doc = copy.deepcopy(initial_doc)
        self.columns = {
            "reconcile_pending": bool(initial_doc.get("reconcile_pending", False)),
            "reconcile_priority": bool(initial_doc.get("reconcile_priority", False)),
            "reconcile_due_at": initial_doc.get("reconcile_due_at"),
            "last_reconcile_attempt_at": initial_doc.get("last_reconcile_attempt_at"),
            "last_reconciled_at": initial_doc.get("last_reconciled_at"),
            "fact_version": int(initial_doc.get("fact_version", 0)),
        }
        self.event_seq = 0
        self.events = []
        self.child_writes = []
        self._rows = []

    def execute(self, sql, params=()):
        self._rows = []
        if ".account_runtime" in sql and "FOR UPDATE" in sql:
            self._rows = [(self.event_seq,)]
        elif "UPDATE " in sql and ".account_runtime SET event_seq=event_seq+1" in sql:
            self.event_seq += 1
            self._rows = [(self.event_seq, "FULL", "stream-1")]
        elif "SELECT order_id,document,last_reconcile_attempt_at,reconcile_priority FROM" in sql:
            self._rows = [(
                self.doc["order_id"],
                copy.deepcopy(self.doc),
                self.columns["last_reconcile_attempt_at"],
                self.columns["reconcile_priority"],
            )]
        elif "SELECT order_id,document FROM" in sql:
            self._rows = [(self.doc["order_id"], copy.deepcopy(self.doc))]
        elif "SELECT document,created_at FROM" in sql:
            self._rows = [(copy.deepcopy(self.doc), self.doc["created_at"])]
        elif "SELECT document FROM" in sql:
            self._rows = [(copy.deepcopy(self.doc),)]
        elif "INSERT INTO " in sql and ".orders(" in sql:
            # Params order: account_type, account_id, order_id, client_order_id, request_hash,
            # remark, active, document, submission_status, cancel_ready, reconcile_pending,
            # reconcile_priority, reconcile_due_at, last_reconcile_attempt_at, last_reconciled_at,
            # fact_version, created_at
            self.doc = json.loads(params[7])
            self.columns = {
                "reconcile_pending": params[10],
                "reconcile_priority": params[11],
                "reconcile_due_at": params[12],
                "last_reconcile_attempt_at": params[13],
                "last_reconciled_at": params[14],
                "fact_version": params[15],
            }
        elif "INSERT INTO " in sql and ".order_events(" in sql:
            self.events.append({
                "event_seq": params[2],
                "order_id": params[3],
                "event_type": params[4],
                "occurred_at": params[5],
                "document": json.loads(params[6]),
            })
        elif "INSERT INTO " in sql:
            self.child_writes.append((sql, params))

    def fetchone(self):
        return self._rows.pop(0) if self._rows else None

    def fetchall(self):
        rows, self._rows = self._rows, []
        return rows

    def close(self):
        pass


class VersionlessSaveImmutabilityTests(unittest.TestCase):
    def _sample_order(self):
        doc = new_order_document({
            "client_order_id": "cid-immut",
            "account_id": "66027616",
            "order_type": "SINGLE",
            "symbol": "513310.SH",
            "side": "SELL",
            "quantity": 10900,
            "execution": {"type": "DIRECT"},
        })
        qmt_order = dict(
            new_record_metadata("2026-12-17T05:19:17+00:00"),
            item_id="single",
            qmt_order_id="qmt-9964",
            trading_day="20261217",
            market="SH",
            symbol="513310.SH",
            side="SELL",
            quantity=10900,
            filled_quantity=0,
            open_quantity=10900,
            cancelled_quantity=0,
            status="SUBMITTED",
            terminal=False,
        )
        doc.update(
            account_type="STOCK",
            version=3,
            created_at="2026-12-17T05:19:17+00:00",
            updated_at="2026-12-17T05:19:17+00:00",
            submission_status="CONFIRMED",
            execution_status="SUBMITTED",
            open_quantity=10900,
            qmt_orders=[qmt_order],
            sync_status="INCOMPLETE",
            reconciliation_complete=False,
            reconcile_pending=True,
            reconcile_requested=True,
            reconcile_priority=True,
            reconcile_due_at="1970-01-01T00:00:00Z",
            last_reconcile_attempt_at=None,
            last_reconciled_at=None,
            fact_version=1,
        )
        doc["items"][0]["created_at"] = "2026-12-17T05:19:17+00:00"
        recompute_order(doc)
        doc["reconcile_priority"] = True
        doc["reconcile_due_at"] = "1970-01-01T00:00:00Z"
        return doc

    def _repo_with_cursor(self, doc):
        cur = _InMemoryOrdersCursor(doc)
        repo = PostgresRepository({}, "66027616")
        repo.repo_run = lambda cb, mutation=False: cb(cur)
        return repo, cur

    def test_begin_reconcile_batch_preserves_version_and_updated_at_while_updating_schedule_columns(self):
        initial = self._sample_order()
        repo, cur = self._repo_with_cursor(initial)
        later = dt.datetime(2026, 12, 17, 5, 19, 47, tzinfo=dt.timezone.utc)

        with patch("service.ipc_bridge.order.repository.utc_now", return_value=later), \
             patch("service.ipc_bridge.order.repository.iso_datetime",
                   side_effect=lambda value=None: iso_datetime(value or later)):
            batch = repo.begin_reconcile_batch(limit=10, round_id="round-30s", interval_seconds=30)

        self.assertEqual(len(batch["orders"]), 1)
        returned = batch["orders"][0]
        self.assertEqual(returned["version"], 3)
        self.assertEqual(returned["updated_at"], "2026-12-17T05:19:17+00:00")
        self.assertEqual(cur.doc["version"], 3)
        self.assertEqual(cur.doc["updated_at"], "2026-12-17T05:19:17+00:00")
        self.assertEqual(public_order(cur.doc)["version"], 3)
        self.assertEqual(public_order(cur.doc)["updated_at"], "2026-12-17T05:19:17+00:00")

        # Database scheduling columns and internal checkpoint metadata advance as expected.
        self.assertTrue(cur.columns["reconcile_pending"])
        self.assertFalse(cur.columns["reconcile_priority"])
        self.assertEqual(cur.columns["last_reconcile_attempt_at"], "2026-12-17T05:19:47+00:00")
        self.assertEqual(cur.columns["reconcile_due_at"], "2026-12-17T05:20:17+00:00")
        self.assertEqual(cur.doc["last_reconcile_round"], "round-30s")
        self.assertEqual(cur.events, [])
        self.assertEqual(cur.child_writes, [])

    def test_noop_finish_reconcile_and_duplicate_gap_preserve_version_and_updated_at(self):
        initial = self._sample_order()
        initial["reconcile_history_gap_count"] = 1
        repo, cur = self._repo_with_cursor(initial)
        later = dt.datetime(2026, 12, 17, 5, 20, 17, tzinfo=dt.timezone.utc)

        with patch("service.ipc_bridge.order.repository.utc_now", return_value=later), \
             patch("service.ipc_bridge.order.repository.iso_datetime",
                   side_effect=lambda value=None: iso_datetime(value or later)):
            ok = repo.finish_reconcile(
                initial["order_id"],
                expected_fact_version=1,
                complete=False,
                interval_seconds=60,
                history_gap=True,
            )
            self.assertTrue(ok)
            self.assertEqual(cur.doc["version"], 3)
            self.assertEqual(cur.doc["updated_at"], "2026-12-17T05:19:17+00:00")
            self.assertEqual(cur.doc["reconcile_history_gap_count"], 2)
            self.assertEqual(cur.columns["reconcile_due_at"], "2026-12-17T05:21:17+00:00")
            self.assertFalse(cur.columns["reconcile_priority"])

            gap = repo.mark_reconcile_gap("2026-12-17T05:20:17+00:00")
            self.assertEqual(gap["marked"], 0)
            self.assertEqual(cur.doc["version"], 3)
            self.assertEqual(cur.doc["updated_at"], "2026-12-17T05:19:17+00:00")
            self.assertEqual(cur.doc["last_reconcile_gap_since"], "2026-12-17T05:20:17+00:00")
            self.assertEqual(cur.events, [])
            self.assertEqual(cur.child_writes, [])

    def test_versionless_repo_save_rejects_business_or_metadata_mutations_and_backfills_missing_updated_at(self):
        initial = self._sample_order()
        repo, cur = self._repo_with_cursor(initial)

        # fresh=True with bump_version=False is rejected.
        with self.assertRaises(OrderError) as caught:
            repo.repo_save(cur, copy.deepcopy(initial), None, fresh=True, child_fields=(), bump_version=False)
        self.assertEqual(caught.exception.code, "PERSISTENCE_INCONSISTENT")

        # Mutating updated_at on bump_version=False is rejected.
        mutated_time = copy.deepcopy(initial)
        mutated_time["updated_at"] = "2026-12-17T05:25:00+00:00"
        with self.assertRaises(OrderError) as caught:
            repo.repo_save(cur, mutated_time, None, child_fields=(), bump_version=False)
        self.assertEqual(caught.exception.code, "PERSISTENCE_INCONSISTENT")

        # Mutating version on bump_version=False is rejected.
        mutated_ver = copy.deepcopy(initial)
        mutated_ver["version"] = 4
        with self.assertRaises(OrderError) as caught:
            repo.repo_save(cur, mutated_ver, None, child_fields=(), bump_version=False)
        self.assertEqual(caught.exception.code, "PERSISTENCE_INCONSISTENT")

        # Mutating observable business field on bump_version=False is rejected.
        mutated_biz = copy.deepcopy(initial)
        mutated_biz["execution_status"] = "FILLED"
        with self.assertRaises(OrderError) as caught:
            repo.repo_save(cur, mutated_biz, None, child_fields=(), bump_version=False)
        self.assertEqual(caught.exception.code, "PERSISTENCE_INCONSISTENT")

        # Legacy doc missing updated_at gets backfilled cleanly even on bump_version=False.
        legacy = self._sample_order()
        legacy.pop("updated_at")
        legacy_repo, legacy_cur = self._repo_with_cursor(legacy)
        later = dt.datetime(2026, 12, 17, 5, 30, 0, tzinfo=dt.timezone.utc)
        with patch("service.ipc_bridge.order.repository.iso_datetime",
                   side_effect=lambda value=None: iso_datetime(value or later)):
            saved = legacy_repo.repo_save(legacy_cur, copy.deepcopy(legacy), None, child_fields=(), bump_version=False)
        self.assertEqual(saved["version"], 3)
        self.assertEqual(saved["updated_at"], "2026-12-17T05:30:00+00:00")

    def test_versioned_repo_save_advances_version_and_updated_at_together(self):
        initial = self._sample_order()
        repo, cur = self._repo_with_cursor(initial)
        later = dt.datetime(2026, 12, 17, 5, 22, 0, tzinfo=dt.timezone.utc)

        with patch("service.ipc_bridge.order.repository.utc_now", return_value=later), \
             patch("service.ipc_bridge.order.repository.iso_datetime",
                   side_effect=lambda value=None: iso_datetime(value or later)):
            ok = repo.finish_reconcile(
                initial["order_id"],
                expected_fact_version=1,
                complete=True,
                stamp="2026-12-17T05:22:00+00:00",
                interval_seconds=30,
            )

        self.assertTrue(ok)
        self.assertEqual(cur.doc["version"], 4)
        self.assertEqual(cur.doc["updated_at"], "2026-12-17T05:22:00+00:00")
        self.assertEqual(cur.doc["sync_status"], "COMPLETE")
        self.assertEqual(len(cur.events), 1)
        self.assertEqual(cur.events[0]["event_type"], "RECONCILE_STATE_CHANGED")
        self.assertEqual(cur.events[0]["occurred_at"], cur.doc["updated_at"])
        self.assertEqual(cur.events[0]["document"]["version"], 4)


@unittest.skipUnless(os.environ.get("ORDER_TEST_PGHOST"), "ORDER_TEST_PGHOST unset: real PostgreSQL integration skipped")
class PostgresRepositoryTests(unittest.TestCase):
    def setUp(self):
        self.config = repo_test_config()
        self.repo = PostgresRepository(self.config, "test-account")
        initialize_schema(self.repo)
        self.repo.ensure_account_runtime()
        self.extra = []

    def tearDown(self):
        for repo in self.extra + [self.repo]:
            repo.close()
        conn = self.repo.repo_connect()
        try:
            cur = conn.cursor()
            cur.execute("DROP SCHEMA " + self.repo.repo_s + " CASCADE")
            conn.commit()
        finally:
            conn.close()

    def other(self, account="test-account", factory=None):
        repo = PostgresRepository(self.config, account, connect_factory=factory)
        self.extra.append(repo)
        return repo

    def request(self, client="order-one"):
        return {"client_order_id": client, "account_id": "test-account", "order_type": "SINGLE",
                "symbol": "510300.SH", "side": "BUY", "quantity": 100,
                "execution": {"type": "DIRECT"}}

    def order(self, client="order-one"):
        return self.repo.accept_order(self.request(client))[1]

    def owner(self):
        self.repo.acquire_executor("instance-one", "host-one")

    def legacy_missing_order_identity(self):
        """重现旧版本已持久化的缺号回报，不依赖新归并器再次制造缺陷。"""
        doc = self.order("legacy-missing-order-id")
        early = {"m_strRemark": doc["remark"], "m_strAccountID": "test-account",
                 "m_strOrderSysID": "", "m_nOrderStatus": 50,
                 "m_nVolumeTotalOriginal": 100, "m_nVolumeTraded": 0,
                 "m_strInstrumentID": "510300", "m_nOffsetFlag": 48,
                 "m_strExchangeID": "SH", "m_strInsertDate": "20260926",
                 "m_nRef": 123456, "m_strOrderRef": "9000000000000000123",
                 "m_nTaskId": 1}
        initial = self.repo.ingest_observation("order", early)
        evidence = initial["unassociated_evidence"]
        final = dict(early, m_strOrderSysID="xt-test-rejected", m_nOrderStatus=57,
                     m_strCancelInfo="[120141] test counter not initialized")
        self.repo.ingest_observation("order", final)
        current = self.repo.ingest_observation("task", {
            "m_strRemark": doc["remark"], "m_strAccountID": "test-account",
            "m_nTaskId": 1, "m_eStatus": 10})
        current["unassociated_evidence"] = evidence
        current.pop("resolved_evidence", None)
        current.update(execution_status="INCOMPLETE", sync_status="INCOMPLETE",
                       reconciliation_complete=True, reconcile_requested=False,
                       reconcile_pending=True)
        current["items"][0]["execution_status"] = "INCOMPLETE"
        self.repo.repo_run(lambda cur: self.repo.repo_save(cur, current, None), mutation=True)
        return self.repo.get_by_id(doc["order_id"]), early, final

    def test_legacy_missing_identity_resolves_after_restart_and_completed_round(self):
        legacy, early, unused = self.legacy_missing_order_identity()
        self.owner()
        self.repo.close()
        reopened = self.other()
        reopened.acquire_executor("restarted-instance", "host-one")
        reopened.recover()
        current = reopened.get_by_id(legacy["order_id"])
        self.assertTrue(reopened.finish_reconcile(current["order_id"], current["fact_version"], True))
        stored = reopened.get_by_id(current["order_id"])
        self.assertEqual(stored["execution_status"], "REJECTED")
        self.assertEqual(stored["sync_status"], "COMPLETE")
        self.assertFalse(stored["reconcile_pending"])
        self.assertEqual(stored["unassociated_evidence"], [])
        self.assertEqual(stored["resolved_evidence"][0]["raw"], early)
        self.assertEqual(stored["attempts"], [])
        self.assertEqual(reopened.reconcile_orders(due_before="2099-01-01T00:00:00Z"), [])
        self.assertEqual(len(reopened.lookup_observations(current["order_id"])), 3)

    def test_duplicate_observation_dedup_does_not_block_legacy_resolution(self):
        legacy, early, final = self.legacy_missing_order_identity()
        duplicate = self.repo.ingest_observation("order", final)
        self.assertEqual(duplicate["version"], legacy["version"])
        self.assertTrue(self.repo.finish_reconcile(legacy["order_id"], legacy["fact_version"], True))
        stored = self.repo.get_by_id(legacy["order_id"])
        self.assertFalse(stored["reconcile_pending"])
        self.assertEqual(stored["execution_status"], "REJECTED")
        self.assertEqual(len(stored["resolved_evidence"]), 1)
        version, event_count = stored["version"], len(self.repo.events()["events"])
        self.repo.ingest_observation("order", early)
        self.repo.ingest_observation("order", final)
        self.assertEqual(self.repo.get_by_id(legacy["order_id"])["version"], version)
        self.assertEqual(len(self.repo.events()["events"]), event_count)
        self.assertEqual(self.repo.events()["events"][-1]["type"], "RECONCILE_STATE_CHANGED")

    def test_legacy_resolution_keeps_stale_and_incomplete_round_guards(self):
        legacy, unused, unused_final = self.legacy_missing_order_identity()
        self.assertFalse(self.repo.finish_reconcile(legacy["order_id"], legacy["fact_version"] - 1, True))
        self.assertEqual(self.repo.get_by_id(legacy["order_id"]), legacy)
        self.assertTrue(self.repo.finish_reconcile(legacy["order_id"], legacy["fact_version"], False))
        current = self.repo.get_by_id(legacy["order_id"])
        self.assertTrue(current["reconcile_pending"])
        self.assertEqual(current["sync_status"], "INCOMPLETE")
        self.assertTrue(self.repo.finish_reconcile(current["order_id"], current["fact_version"], True))
        self.assertFalse(self.repo.get_by_id(current["order_id"])["reconcile_pending"])

    def test_schema_check_needs_no_account_and_does_not_insert_one(self):
        other = self.other("new-startup-account")
        self.assertEqual(other.check_schema(), {"schema_version": 5, "ready": True})
        def records(cur):
            cur.execute("SELECT account_id FROM " + other.repo_s +
                        ".account_runtime WHERE account_type=%s AND account_id=%s", other.repo_scope)
            return [tuple(row) for row in cur.fetchall()]
        self.assertEqual(other.repo_run(records), [])
        self.assertTrue(other.ensure_account_runtime())
        self.assertEqual(other.repo_run(records), [("new-startup-account",)])

    def test_concurrent_account_creation_has_one_row_and_preserves_existing_state(self):
        other = self.other("concurrent-startup-account")
        barrier = threading.Barrier(8)
        def ensure(index):
            barrier.wait()
            return other.ensure_account_runtime()
        with ThreadPoolExecutor(max_workers=8) as pool:
            created = list(pool.map(ensure, range(8)))
        self.assertEqual(sum(created), 1)
        def initial(cur):
            cur.execute("SELECT event_seq,executor_host,executor_instance,executor_epoch FROM " + other.repo_s +
                        ".account_runtime WHERE account_type=%s AND account_id=%s", other.repo_scope)
            return [tuple(row) for row in cur.fetchall()]
        self.assertEqual(other.repo_run(initial), [(0, None, None, 0)])
        def set_existing(cur):
            cur.execute("UPDATE " + other.repo_s + ".account_runtime SET event_seq=37,executor_host='bound-host',"
                        "executor_instance='running-instance',executor_epoch=8 "
                        "WHERE account_type=%s AND account_id=%s", other.repo_scope)
        other.repo_run(set_existing)
        self.assertFalse(other.ensure_account_runtime())
        self.assertEqual(other.repo_run(initial), [(37, "bound-host", "running-instance", 8)])
        with self.assertRaises(OrderError) as caught:
            other.acquire_executor("new-instance", "different-host")
        self.assertEqual(caught.exception.code, "EXECUTOR_HOST_MISMATCH")

    def test_concurrent_idempotent_accept_and_conflict(self):
        barrier = threading.Barrier(8)
        def accept(index):
            barrier.wait()
            return self.repo.accept_order(self.request())
        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(accept, range(8)))
        self.assertEqual(sum(int(row[0]) for row in results), 1)
        self.assertEqual(len(set(row[1]["order_id"] for row in results)), 1)
        changed = self.request()
        changed["quantity"] = 200
        with self.assertRaises(OrderError) as caught:
            self.repo.accept_order(changed)
        self.assertEqual(caught.exception.status, 409)
        self.assertEqual(len(self.repo.events()["events"]), 1)

    def test_event_sequence_atomic_with_projection_and_rollback(self):
        doc = self.order()
        self.repo.update_order(doc["order_id"], "NO_CHANGE", lambda row: None)
        self.assertEqual(len(self.repo.events()["events"]), 1)
        def failure(row):
            row["submission_status"] = "UNKNOWN"
            raise OrderError(400, "TEST", "deliberate rollback")
        with self.assertRaises(OrderError):
            self.repo.update_order(doc["order_id"], "FAILED", failure)
        self.assertEqual(self.repo.get_by_id(doc["order_id"])["submission_status"], "QUEUED")
        def mutate(index):
            self.repo.update_order(doc["order_id"], "CHANGE", lambda row: row.update(counter=row.get("counter", 0) + 1))
        with ThreadPoolExecutor(max_workers=6) as pool:
            list(pool.map(mutate, range(12)))
        events = self.repo.events(limit=100)["events"]
        self.assertEqual([row["event_seq"] for row in events], list(range(1, 14)))
        self.assertEqual(events[-1]["order"], self.repo.get_by_id(doc["order_id"]))
        self.assertEqual(events[-1]["order"]["counter"], 12)

    def test_executor_exclusion_host_binding_and_lost_session(self):
        self.owner()
        second = self.other()
        with self.assertRaises(OrderError) as caught:
            second.acquire_executor("other", "host-one")
        self.assertEqual(caught.exception.code, "EXECUTOR_ALREADY_RUNNING")
        self.repo.release_executor()
        with self.assertRaises(OrderError) as caught:
            second.acquire_executor("other", "host-two")
        self.assertEqual(caught.exception.code, "EXECUTOR_HOST_MISMATCH")
        second.acquire_executor("other", "host-one")
        second.repo_executor.close()
        with self.assertRaises(OrderError):
            second.check_executor()
        with self.assertRaises(OrderError):
            second.acquire_executor("third", "host-one")

    def test_cancel_before_claim_and_cancel_id_conflict(self):
        doc = self.order()
        self.owner()
        request = {"client_order_id": doc["client_order_id"], "cancel_request_id": "cancel-one"}
        status, response = self.repo.request_cancel(request)
        self.assertEqual(status, 200)
        self.assertEqual(response["cancel_status"], "CONFIRMED")
        self.assertFalse(self.repo.claim_submission(doc["order_id"])[0])
        self.assertTrue(self.repo.request_cancel(request)[1]["replayed"])
        self.order("order-two")
        with self.assertRaises(OrderError) as caught:
            self.repo.request_cancel(dict(request, client_order_id="order-two"))
        self.assertEqual(caught.exception.status, 409)

    def test_claim_once_recover_unknown_and_no_reissue(self):
        self.owner()
        doc = self.order()
        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(lambda n: self.repo.claim_submission(doc["order_id"]), range(4)))
        self.assertEqual(sum(int(row[0]) for row in results), 1)
        self.repo.recover()
        current = self.repo.get_by_id(doc["order_id"])
        self.assertEqual(current["submission_status"], "UNKNOWN")
        self.assertEqual(current["attempts"][0]["status"], "UNKNOWN")
        self.assertFalse(self.repo.claim_submission(doc["order_id"])[0])

    def test_recover_queued_basket_rechecks_existing_qmt_basket(self):
        self.owner()
        def basket(client, stage, complete, state):
            request = {"client_order_id": client, "account_id": "test-account", "order_type": "BASKET",
                       "items": [{"item_id": "first", "symbol": "510300.SH", "side": "BUY", "quantity": 100}],
                       "execution": {"type": "DIRECT"}}
            doc = self.repo.accept_order(request)[1]
            frozen = {"orderCode": doc["basket_name"], "basket_payload": {"stock": "510300.SH", "quantity": 100}}
            def prepared(row):
                row.update(resolved_request=frozen, preparation_stage=stage,
                           preparation_complete=complete, basket_state=state)
            return self.repo.update_order(doc["order_id"], "BASKET_PREPARED", prepared), frozen
        in_set, set_frozen = basket("basket-set", "BASKET_SET", False, "PENDING")
        verified, verified_frozen = basket("basket-verified", None, True, "VERIFIED")
        claimed, claimed_frozen = basket("basket-submitting", None, True, "VERIFIED")
        self.assertTrue(self.repo.claim_submission(claimed["order_id"])[0])
        self.repo.recover()
        for before, frozen in ((in_set, set_frozen), (verified, verified_frozen)):
            after = self.repo.get_by_id(before["order_id"])
            self.assertEqual(after["submission_status"], "QUEUED")
            self.assertEqual(after["preparation_stage"], "BASKET_GET")
            self.assertFalse(after["preparation_complete"])
            self.assertEqual(after["basket_state"], "PENDING")
            self.assertEqual(after["resolved_request"], frozen)
            self.assertEqual(after["basket_name"], before["basket_name"])
        after_claim = self.repo.get_by_id(claimed["order_id"])
        self.assertEqual(after_claim["submission_status"], "UNKNOWN")
        self.assertEqual(after_claim["resolved_request"], claimed_frozen)
        self.assertFalse(self.repo.claim_submission(claimed["order_id"])[0])

    def test_claim_requires_executor_and_deadline(self):
        doc = self.order()
        with self.assertRaises(OrderError):
            self.repo.claim_submission(doc["order_id"])
        self.owner()
        self.repo.update_order(doc["order_id"], "DEADLINE", lambda row: row.update(submit_before="2000-01-01T00:00:00Z"))
        claimed, doc = self.repo.claim_submission(doc["order_id"])
        self.assertFalse(claimed)
        self.assertEqual(doc["submission_status"], "EXPIRED")
        self.assertEqual(doc["attempts"], [])

    def test_pending_callback_replayed_and_fill_deduplicated(self):
        doc = self.order()
        fill = {"qmt_order_id": "qmt-one", "trade_id": "trade-one", "trading_day": "20260925",
                "market": "SH", "symbol": "510300.SH", "side": "BUY", "quantity": 100, "amount": "420"}
        self.assertIsNone(self.repo.ingest_observation("deal", fill))
        raw = {"remark": doc["remark"], "qmt_order_id": "qmt-one", "trading_day": "20260925", "market": "SH",
               "symbol": "510300.SH", "side": "BUY", "quantity": 100, "filled_quantity": 100, "status": 56}
        current = self.repo.ingest_observation("order", raw)
        self.assertEqual(current["filled_quantity"], 100)
        current = self.repo.ingest_observation("deal", fill)
        self.assertEqual(len(current["fills"]), 1)
        self.assertEqual(len(self.repo.lookup_observations(doc["order_id"])), 2)
        counts = self.repo.repo_run(lambda cur: self.counts(cur))
        self.assertEqual(counts, [1, 1, 1])

    def counts(self, cur):
        result = []
        for table in ("order_items", "qmt_orders", "fills"):
            cur.execute("SELECT count(*) FROM " + self.repo.repo_s + "." + table)
            result.append(cur.fetchone()[0])
        return result

    def test_account_guard_and_no_symbol_guess(self):
        doc = self.order()
        raw = {"remark": doc["remark"], "account_id": "wrong-account", "qmt_order_id": "qmt-one"}
        self.assertIsNone(self.repo.ingest_observation("order", raw))
        self.assertIsNone(self.repo.ingest_observation("order", {"symbol": "510300.SH", "quantity": 100}))
        self.assertEqual(self.repo.get_by_id(doc["order_id"])["qmt_orders"], [])

    def test_reused_qmt_id_requires_unambiguous_day_and_market(self):
        first, second = self.order("first"), self.order("second")
        base = {"qmt_order_id": "reused", "market": "SH", "symbol": "510300.SH", "side": "BUY",
                "quantity": 100, "status": 50}
        self.repo.ingest_observation("order", dict(base, remark=first["remark"], trading_day="20260924"))
        self.repo.ingest_observation("order", dict(base, remark=second["remark"], trading_day="20260925"))
        self.assertIsNone(self.repo.ingest_observation("order", base))
        matched = self.repo.ingest_observation("order", dict(base, trading_day="20260925"))
        self.assertEqual(matched["order_id"], second["order_id"])

    def test_cancel_recovery_preserves_submit_confirmation(self):
        self.owner()
        doc = self.order()
        self.repo.claim_submission(doc["order_id"])
        raw = {"remark": doc["remark"], "qmt_order_id": "qmt-one", "trading_day": "20260925", "market": "SH",
               "symbol": "510300.SH", "side": "BUY", "quantity": 100, "status": 50}
        self.repo.ingest_observation("order", raw)
        self.repo.request_cancel({"client_order_id": "order-one", "cancel_request_id": "cancel-one"})
        def cancelling(row):
            row["attempts"][0]["status"] = "RETURNED"
            row["attempts"].append(dict(new_record_metadata(), attempt_id="cancel-attempt", kind="CANCEL_ORDER",
                                        target_id="qmt-one", cancel_request_id="cancel-one", status="CALLING"))
        self.repo.update_order(doc["order_id"], "CANCEL_CALLING", cancelling)
        self.repo.recover()
        current = self.repo.get_by_id(doc["order_id"])
        self.assertEqual(current["submission_status"], "CONFIRMED")
        self.assertEqual(current["attempts"][0]["status"], "RETURNED")
        self.assertEqual(current["attempts"][1]["status"], "UNKNOWN")
        self.assertEqual(current["cancel_status"], "UNKNOWN")

    def test_commit_ambiguity_is_error_and_original_id_reads_back(self):
        import psycopg2
        class AmbiguousConnection(object):
            def __init__(self, conn):
                self.conn, self.commits = conn, 0
            def cursor(self):
                return self.conn.cursor()
            def commit(self):
                self.commits += 1
                self.conn.commit()
                if self.commits == 2:
                    raise OSError("lost commit reply")
            def rollback(self):
                return self.conn.rollback()
            def close(self):
                return self.conn.close()
        repo = self.other(factory=lambda **kwargs: AmbiguousConnection(psycopg2.connect(**kwargs)))
        with self.assertRaises(OrderError) as caught:
            repo.accept_order(self.request())
        self.assertEqual(caught.exception.code, "PERSISTENCE_OUTCOME_UNKNOWN")
        self.assertEqual(self.repo.get_order("order-one")["client_order_id"], "order-one")
        self.assertFalse(self.repo.accept_order(self.request())[0])

    def test_account_isolation_pagination_and_queue_fairness(self):
        first = self.order("first")
        self.repo.update_order(first["order_id"], "UNKNOWN", lambda row: row.update(submission_status="UNKNOWN"))
        second = self.order("second")
        self.assertEqual(self.repo.queued_orders(limit=1)[0]["order_id"], second["order_id"])
        page = self.repo.list_orders(active=False, limit=1)
        self.assertTrue(page["has_more"])
        following = self.repo.list_orders(active=False, limit=1, cursor=page["next_cursor"])
        self.assertFalse(following["has_more"])
        self.assertNotEqual(page["orders"][0]["order_id"], following["orders"][0]["order_id"])
        other = self.other("different-account")
        other.ensure_account_runtime()
        self.assertEqual(other.events()["events"], [])
        with self.assertRaises(OrderError) as caught:
            other.get_by_id(first["order_id"])
        self.assertEqual(caught.exception.status, 404)

    def test_health_and_canonical_event_contract(self):
        self.assertEqual(self.repo.health(), {"schema_version": 5, "ready": True,
                                             "executor": False, "unknown_order_count": 0, "pending_count": 0})
        self.owner()
        doc = self.order()
        self.repo.update_order(doc["order_id"], "UNKNOWN", lambda row: row.update(submission_status="UNKNOWN"))
        health = self.repo.health()
        self.assertTrue(health["executor"])
        self.assertEqual(health["unknown_order_count"], 1)
        self.assertEqual(health["pending_count"], 1)
        event = self.repo.events(after=1)["events"][0]
        self.assertEqual(event["event_id"], 2)
        self.assertEqual(event["order_version"], 2)
        self.assertEqual(event["type"], "UNKNOWN")
        self.assertEqual(event["recorded_at"], event["data"]["updated_at"])
        self.assertEqual(event["data"], self.repo.get_by_id(doc["order_id"]))

    def test_startup_check_does_not_create_missing_schema(self):
        config = dict(self.config, pg_schema="qmt_absent_" + uuid.uuid4().hex)
        missing = PostgresRepository(config, "test-account")
        self.extra.append(missing)
        with self.assertRaises(OrderError) as caught:
            missing.check_schema()
        self.assertEqual(caught.exception.code, "SCHEMA_NOT_READY")
        def exists(cur):
            cur.execute("SELECT 1 FROM pg_namespace WHERE nspname=%s", (config["pg_schema"],))
            return cur.fetchone()
        self.assertIsNone(self.repo.repo_run(exists))

    def test_startup_check_reports_missing_table_and_column_without_repair(self):
        def remove_table(cur):
            cur.execute("DROP TABLE " + self.repo.repo_s + ".fills")
        self.repo.repo_run(remove_table)
        with self.assertRaises(OrderError) as caught:
            self.repo.check_schema()
        self.assertEqual(caught.exception.code, "SCHEMA_NOT_READY")
        self.assertIn("fills", caught.exception.message)
        initialize_schema(self.repo)
        def remove_column(cur):
            cur.execute("ALTER TABLE " + self.repo.repo_s + ".orders DROP COLUMN request_hash")
        self.repo.repo_run(remove_column)
        with self.assertRaises(OrderError) as caught:
            self.repo.check_schema()
        self.assertIn("request_hash", caught.exception.message)

    def test_installer_rejects_incompatible_version_before_ddl(self):
        def incompatible(cur):
            cur.execute("UPDATE " + self.repo.repo_s + ".schema_version SET version=999")
            cur.execute("DROP TABLE " + self.repo.repo_s + ".fills")
        self.repo.repo_run(incompatible)
        with self.assertRaises(OrderError) as caught:
            initialize_schema(self.repo)
        self.assertEqual(caught.exception.code, "SCHEMA_VERSION_MISMATCH")
        def table_exists(cur):
            cur.execute("SELECT to_regclass(%s)", (self.repo.repo_s + ".fills",))
            return cur.fetchone()[0]
        self.assertIsNone(self.repo.repo_run(table_exists))

    def test_new_cancel_precedes_unresolved_unknown_cancel(self):
        frozen, fresh = self.order("frozen"), self.order("fresh")
        for doc in (frozen, fresh):
            self.repo.ingest_observation("order", {"remark": doc["remark"], "qmt_order_id": doc["client_order_id"],
                                                 "trading_day": "20260925", "market": "SH", "symbol": "510300.SH",
                                                 "side": "BUY", "quantity": 100, "status": 50})
            self.repo.request_cancel({"client_order_id": doc["client_order_id"],
                                      "cancel_request_id": "cancel-" + doc["client_order_id"]})
        self.repo.update_order(frozen["order_id"], "CANCEL_UNKNOWN", lambda row: row["attempts"].append(
            dict(new_record_metadata(), attempt_id="frozen-attempt", kind="CANCEL_ORDER", target_id="frozen",
                 cancel_request_id="cancel-frozen", status="UNKNOWN")))
        self.assertEqual(self.repo.cancellation_orders(limit=1)[0]["order_id"], fresh["order_id"])

    def test_selectors_rounds_and_stale_reconcile_fact_version(self):
        docs = [self.order("page-" + str(index)) for index in range(5)]
        ids = sorted(row["order_id"] for row in docs)
        queued = []
        cursor = None
        while True:
            page = self.repo.queued_orders(limit=2, cursor=cursor)
            queued.extend(row["order_id"] for row in page)
            if len(page) < 2:
                break
            cursor = page[-1]["order_id"]
        self.assertEqual(queued, ids)
        first = docs[0]
        raw = {"remark": first["remark"], "qmt_order_id": "qmt-" + first["client_order_id"],
               "trading_day": "20260925", "market": "SH", "symbol": "510300.SH", "side": "BUY",
               "quantity": 100, "filled_quantity": 100, "status": 56}
        current = self.repo.ingest_observation("order", raw)
        self.assertEqual(current["fact_version"], 1)
        self.assertEqual([row["order_id"] for row in self.repo.reconcile_orders(limit=10)], [first["order_id"]])
        batch = self.repo.begin_reconcile_batch(limit=1, round_id="round-one")
        self.assertEqual(len(batch["orders"]), 1)
        self.assertEqual(batch["orders"][0]["order_id"], first["order_id"])
        self.assertEqual(self.repo.begin_reconcile_batch(limit=1, round_id="round-one")["orders"], [])
        self.repo.ingest_observation("deal", {"qmt_order_id": raw["qmt_order_id"], "trade_id": "trade-one",
                                               "trading_day": "20260925", "market": "SH", "symbol": "510300.SH",
                                               "side": "BUY", "quantity": 100, "amount": "420"})
        self.assertFalse(self.repo.finish_reconcile(first["order_id"], current["fact_version"], True))
        newer = self.repo.get_by_id(first["order_id"])
        self.assertTrue(newer["reconcile_pending"])
        self.assertEqual(newer["fact_version"], 2)
        self.assertTrue(self.repo.finish_reconcile(first["order_id"], newer["fact_version"], True))
        finished = self.repo.get_by_id(first["order_id"])
        self.assertFalse(finished["reconcile_pending"])
        self.assertIsNotNone(finished["last_reconciled_at"])
        self.assertEqual(self.repo.ingest_observation("deal", {"qmt_order_id": raw["qmt_order_id"], "trade_id": "trade-one",
                                                                "trading_day": "20260925", "market": "SH", "symbol": "510300.SH",
                                                                "side": "BUY", "quantity": 100, "amount": "420"})["fact_version"], 2)
        self.assertFalse(self.repo.get_by_id(first["order_id"])["reconcile_pending"])
        reopened = self.repo.ingest_observation("order", dict(raw, qmt_order_id="late-child", status=50,
                                                                 filled_quantity=0))
        self.assertTrue(reopened["reconcile_pending"])
        self.assertEqual(reopened["fact_version"], 3)
        self.assertIsNotNone(self.repo.reconcile_history_start())

    def test_custom_reconcile_interval_persists_on_begin_and_failure(self):
        doc = self.order("custom-interval")
        current = self.repo.ingest_observation("order", {
            "remark": doc["remark"], "qmt_order_id": "interval-order",
            "trading_day": "20260926", "market": "SH", "symbol": "510300.SH",
            "side": "BUY", "quantity": 100, "filled_quantity": 0, "status": 50})
        fixed = utc_now()
        with patch("service.ipc_bridge.order.repository.utc_now", return_value=fixed):
            batch = self.repo.begin_reconcile_batch(round_id="custom-round", interval_seconds=17)
            self.assertEqual(len(batch["orders"]), 1)
            self.assertEqual(parse_timestamp(batch["orders"][0]["reconcile_due_at"]),
                             fixed + dt.timedelta(seconds=17))
            self.assertTrue(self.repo.finish_reconcile(doc["order_id"], current["fact_version"],
                                                       False, interval_seconds=43))
        stored = self.repo.get_by_id(doc["order_id"])
        self.assertEqual(parse_timestamp(stored["reconcile_due_at"]), fixed + dt.timedelta(seconds=43))
        self.assertEqual(stored["sync_status"], "INCOMPLETE")
        self.assertIsNone(stored["last_reconciled_at"])

    def test_unchanged_reconcile_rounds_keep_events_and_child_rows(self):
        doc = self.order("reconcile-checkpoint")
        current = self.repo.ingest_observation("order", {
            "remark": doc["remark"], "qmt_order_id": "checkpoint-order",
            "trading_day": "20260926", "market": "SH", "symbol": "510300.SH",
            "side": "BUY", "quantity": 100, "filled_quantity": 0, "status": 50})
        def snapshot(cur):
            cur.execute("SELECT event_seq FROM " + self.repo.repo_s +
                        ".account_runtime WHERE account_type=%s AND account_id=%s", self.repo.repo_scope)
            sequence = cur.fetchone()[0]
            cur.execute("SELECT ctid::text FROM " + self.repo.repo_s +
                        ".order_items WHERE account_type=%s AND account_id=%s AND order_id=%s",
                        self.repo.repo_scope + (doc["order_id"],))
            return sequence, [row[0] for row in cur.fetchall()]
        initial = self.repo.get_by_id(doc["order_id"])
        sequence, child_rows = self.repo.repo_run(snapshot)
        event_count = len(self.repo.events()["events"])
        self.assertEqual(initial["sync_status"], "INCOMPLETE")
        after_round_one = None
        for round_id in ("checkpoint-one", "checkpoint-two"):
            if round_id == "checkpoint-two":
                # 推进候选查询的时间，避免测试依赖墙钟等待。
                clock = patch("service.ipc_bridge.order.repository.iso_datetime",
                              side_effect=lambda value=None: iso_datetime(value or (utc_now() + dt.timedelta(seconds=5))))
            else:
                clock = patch("service.ipc_bridge.order.repository.iso_datetime", wraps=iso_datetime)
            with clock:
                batch = self.repo.begin_reconcile_batch(limit=1, round_id=round_id, interval_seconds=1)
                self.assertEqual(len(batch["orders"]), 1)
                if round_id == "checkpoint-one":
                    self.assertEqual(batch["orders"][0]["version"], initial["version"])
                    self.assertEqual(batch["orders"][0]["updated_at"], initial["updated_at"])
                else:
                    self.assertEqual(batch["orders"][0]["version"], after_round_one["version"])
                    self.assertEqual(batch["orders"][0]["updated_at"], after_round_one["updated_at"])
                self.assertTrue(self.repo.finish_reconcile(doc["order_id"], current["fact_version"], False,
                                                           interval_seconds=1))
            stored = self.repo.get_by_id(doc["order_id"])
            if round_id == "checkpoint-one":
                after_round_one = stored
            self.assertEqual(stored["last_reconcile_round"], round_id)
            self.assertIsNotNone(stored["last_reconcile_attempt_at"])
            self.assertIsNotNone(stored["reconcile_due_at"])
            self.assertEqual(stored["fact_version"], current["fact_version"])
            self.assertEqual(self.repo.repo_run(snapshot), (sequence, child_rows))
            self.assertEqual(len(self.repo.events()["events"]), event_count)
        self.assertEqual(stored["version"], after_round_one["version"])
        self.assertEqual(stored["updated_at"], after_round_one["updated_at"])

    def test_reconcile_completion_emits_final_state_snapshot_and_stale_round_does_not_write(self):
        doc = self.order("reconcile-final-state")
        raw = {"remark": doc["remark"], "qmt_order_id": "final-order", "trading_day": "20260926",
               "market": "SH", "symbol": "510300.SH", "side": "BUY", "quantity": 100,
               "filled_quantity": 100, "status": 56}
        self.repo.ingest_observation("order", raw)
        current = self.repo.ingest_observation("deal", {
            "qmt_order_id": "final-order", "trade_id": "final-fill", "trading_day": "20260926",
            "market": "SH", "symbol": "510300.SH", "side": "BUY", "quantity": 100, "amount": "420"})
        before = self.repo.get_by_id(doc["order_id"])
        previous = self.repo.events()["events"]
        self.assertFalse(self.repo.finish_reconcile(doc["order_id"], current["fact_version"] - 1, True))
        self.assertEqual(self.repo.get_by_id(doc["order_id"]), before)
        self.assertEqual(self.repo.events()["events"], previous)
        self.assertTrue(self.repo.finish_reconcile(doc["order_id"], current["fact_version"], True))
        finished = self.repo.get_by_id(doc["order_id"])
        events = self.repo.events()["events"]
        self.assertEqual(len(events), len(previous) + 1)
        self.assertEqual(events[-1]["event_seq"], previous[-1]["event_seq"] + 1)
        self.assertEqual(events[-1]["type"], "RECONCILE_STATE_CHANGED")
        self.assertEqual(events[-1]["order"], finished)
        self.assertEqual(events[-1]["order_version"], finished["version"])
        self.assertEqual(finished["sync_status"], "COMPLETE")
        self.assertFalse(finished["reconcile_pending"])
        self.assertTrue(finished["basket_cleanup_eligible"] is False)

    def test_working_reconcile_sync_changes_emit_once_per_transition(self):
        doc = self.order("reconcile-working-sync")
        current = self.repo.ingest_observation("order", {
            "remark": doc["remark"], "qmt_order_id": "working-sync-order",
            "trading_day": "20260926", "market": "SH", "symbol": "510300.SH",
            "side": "BUY", "quantity": 100, "filled_quantity": 0, "status": 50})
        previous_count = len(self.repo.events()["events"])
        previous_version = current["version"]
        steps = ((True, "2026-09-26T01:00:00Z", "COMPLETE", 1),
                 (True, "2026-09-26T01:01:00Z", "COMPLETE", 0),
                 (False, "2026-09-26T01:02:00Z", "INCOMPLETE", 1),
                 (False, "2026-09-26T01:03:00Z", "INCOMPLETE", 0),
                 (True, "2026-09-26T01:04:00Z", "COMPLETE", 1),
                 (True, "2026-09-26T01:05:00Z", "COMPLETE", 0))
        for complete, stamp, expected_sync, new_events in steps:
            self.assertTrue(self.repo.finish_reconcile(doc["order_id"], current["fact_version"],
                                                       complete, stamp=stamp))
            stored = self.repo.get_by_id(doc["order_id"])
            events = self.repo.events()["events"]
            previous_count += new_events
            previous_version += 1
            self.assertEqual(len(events), previous_count)
            self.assertEqual(stored["version"], previous_version)
            self.assertEqual(stored["sync_status"], expected_sync)
            self.assertTrue(stored["reconcile_pending"])
            if complete:
                self.assertEqual(stored["last_reconciled_at"], stamp)
            if new_events:
                self.assertEqual(events[-1]["type"], "RECONCILE_STATE_CHANGED")
                self.assertEqual(events[-1]["order"], stored)
        self.assertEqual(stored["last_reconciled_at"], "2026-09-26T01:05:00Z")

    def test_reconcile_cancel_completion_updates_cancel_request_projection(self):
        doc = self.order("reconcile-cancel-projection")
        raw = {"remark": doc["remark"], "qmt_order_id": "cancel-projection-order",
               "trading_day": "20260926", "market": "SH", "symbol": "510300.SH",
               "side": "BUY", "quantity": 100, "filled_quantity": 0, "status": 50}
        self.repo.ingest_observation("order", raw)
        self.repo.request_cancel({"client_order_id": doc["client_order_id"],
                                  "cancel_request_id": "cancel-projection"})
        current = self.repo.ingest_observation("order", dict(raw, status=54))
        def projected_status(cur):
            cur.execute("SELECT document->>'status' FROM " + self.repo.repo_s +
                        ".cancel_requests WHERE account_type=%s AND account_id=%s AND order_id=%s "
                        "AND cancel_request_id=%s", self.repo.repo_scope +
                        (doc["order_id"], "cancel-projection"))
            return cur.fetchone()[0]
        self.assertEqual(self.repo.repo_run(projected_status), "REQUESTED")
        before_count = len(self.repo.events()["events"])
        self.assertTrue(self.repo.finish_reconcile(doc["order_id"], current["fact_version"], True))
        stored = self.repo.get_by_id(doc["order_id"])
        self.assertEqual(stored["cancel_status"], "CONFIRMED")
        self.assertEqual(stored["cancel_requests"][0]["status"], "CONFIRMED")
        self.assertEqual(self.repo.repo_run(projected_status), "CONFIRMED")
        events = self.repo.events()["events"]
        self.assertEqual(len(events), before_count + 1)
        self.assertEqual(events[-1]["type"], "RECONCILE_STATE_CHANGED")
        self.assertEqual(events[-1]["order"], stored)

    def test_reconcile_event_failure_rolls_back_checkpoint_and_sequence(self):
        doc = self.order("reconcile-rollback")
        current = self.repo.ingest_observation("order", {
            "remark": doc["remark"], "qmt_order_id": "rollback-order", "trading_day": "20260926",
            "market": "SH", "symbol": "510300.SH", "side": "BUY", "quantity": 100,
            "filled_quantity": 0, "status": 50})
        before = self.repo.get_by_id(doc["order_id"])
        events = self.repo.events()["events"]
        save = self.repo.repo_save
        def fail_after_save(cur, document, event_type, **kwargs):
            save(cur, document, event_type, **kwargs)
            raise RuntimeError("forced rollback after event insert")
        with patch.object(self.repo, "repo_save", side_effect=fail_after_save):
            with self.assertRaises(OrderError):
                self.repo.finish_reconcile(doc["order_id"], current["fact_version"], True)
        self.assertEqual(self.repo.get_by_id(doc["order_id"]), before)
        self.assertEqual(self.repo.events()["events"], events)

    def test_startup_gap_skips_settled_terminal_and_advances_mixed_pages(self):
        settled = []
        for index, status in enumerate((56, 57, 56)):
            doc = self.order("gap-" + str(index))
            raw = {"remark": doc["remark"], "qmt_order_id": "qmt-" + doc["client_order_id"],
                   "trading_day": "20260925", "market": "SH", "symbol": "510300.SH", "side": "BUY",
                   "quantity": 100, "filled_quantity": 100 if status == 56 else 0, "status": status}
            current = self.repo.ingest_observation("order", raw)
            if status == 56:
                current = self.repo.ingest_observation("deal", {"qmt_order_id": raw["qmt_order_id"],
                                                           "trade_id": "fill-" + doc["client_order_id"],
                                                           "trading_day": "20260925", "market": "SH", "symbol": "510300.SH",
                                                           "side": "BUY", "quantity": 100, "amount": "420"})
            self.assertTrue(self.repo.finish_reconcile(doc["order_id"], current["fact_version"], True))
            finished = self.repo.get_by_id(doc["order_id"])
            self.assertFalse(finished["reconcile_pending"])
            self.assertEqual(finished["execution_status"], "REJECTED" if status == 57 else "FILLED")
            settled.append(finished)
        active = self.order("gap-active")
        self.repo.ingest_observation("order", {
            "remark": active["remark"], "qmt_order_id": "qmt-active", "trading_day": "20260925",
            "market": "SH", "symbol": "510300.SH", "side": "BUY", "quantity": 100, "status": 50})
        requested = settled[2]
        self.repo.update_order(requested["order_id"], "TEST_MANUAL_RECONCILE", lambda row: row.update(
            reconcile_requested=True, reconcile_pending=True))
        before = {doc["order_id"]: self.repo.get_by_id(doc["order_id"])["version"] for doc in settled}
        cursor, marked, pages = None, 0, 0
        while True:
            page = self.repo.mark_reconcile_gap("2026-09-25T00:00:00Z", limit=1,
                                                cursor=cursor, startup=True)
            pages += 1
            marked += page["marked"]
            if not page["has_more"]:
                break
            self.assertIsNotNone(page["next_cursor"])
            cursor = page["next_cursor"]
        # Settled terminal orders are filtered out in SQL via (active=true OR reconcile_pending=true).
        self.assertEqual(pages, 2)
        self.assertEqual(marked, 2)
        for doc in settled[:2]:
            current = self.repo.get_by_id(doc["order_id"])
            self.assertEqual(current["version"], before[doc["order_id"]])
            self.assertFalse(current["reconcile_pending"])
        for doc in (requested, active):
            current = self.repo.get_by_id(doc["order_id"])
            self.assertTrue(current["reconcile_pending"])
            self.assertTrue(current["reconcile_requested"])
        # 相同扫描标记不能重复计数；普通覆盖缺口同样保留已闭合终态。
        self.assertEqual(self.repo.mark_reconcile_gap("2026-09-25T00:00:00Z", startup=True)["marked"], 0)
        self.assertEqual(self.repo.mark_reconcile_gap("2026-09-25T00:01:00Z")["marked"], 2)
        self.assertFalse(self.repo.get_by_id(settled[1]["order_id"])["reconcile_pending"])

    def test_late_child_after_startup_skip_still_reopens_reconciliation(self):
        doc = self.order("startup-late")
        raw = {"remark": doc["remark"], "qmt_order_id": "first-child", "trading_day": "20260925",
               "market": "SH", "symbol": "510300.SH", "side": "BUY", "quantity": 100,
               "filled_quantity": 100, "status": 56}
        self.repo.ingest_observation("order", raw)
        current = self.repo.ingest_observation("deal", {
            "qmt_order_id": "first-child", "trade_id": "first-fill", "trading_day": "20260925",
            "market": "SH", "symbol": "510300.SH", "side": "BUY", "quantity": 100, "amount": "420"})
        self.repo.finish_reconcile(doc["order_id"], current["fact_version"], True)
        self.assertEqual(self.repo.mark_reconcile_gap("2026-09-25T00:00:00Z", startup=True)["marked"], 0)
        current = self.repo.ingest_observation("order", dict(raw, qmt_order_id="late-child",
                                                             filled_quantity=0, status=50))
        self.assertTrue(current["reconcile_pending"])
        self.assertEqual(len(current["qmt_orders"]), 2)

    def test_startup_gap_keeps_active_algorithm_basket_with_rejected_child(self):
        request = {"client_order_id": "active-algo-basket", "account_id": "test-account",
                   "order_type": "BASKET", "items": [
                       {"item_id": "first", "symbol": "510300.SH", "side": "BUY", "quantity": 100}],
                   "execution": {"type": "SLICED", "mode": "ALGO", "params": {}}}
        doc = self.repo.accept_order(request)[1]
        self.repo.ingest_observation("task", {
            "remark": doc["remark"], "qmt_task_id": "basket-task", "trading_day": "20260925",
            "market": "SH", "symbol": "510300.SH", "side": "BUY", "status": 3})
        current = self.repo.ingest_observation("order", {
            "remark": doc["remark"], "qmt_task_id": "basket-task", "qmt_order_id": "rejected-child",
            "trading_day": "20260925", "market": "SH", "symbol": "510300.SH", "side": "BUY",
            "quantity": 100, "filled_quantity": 0, "status": 57})
        self.assertTrue(self.repo.finish_reconcile(doc["order_id"], current["fact_version"], True))
        before = self.repo.get_by_id(doc["order_id"])
        self.assertTrue(before["reconcile_pending"])
        self.assertNotEqual(before["execution_status"], "REJECTED")
        self.assertEqual(self.repo.mark_reconcile_gap("2026-09-25T00:00:00Z", startup=True)["marked"], 1)
        self.assertTrue(self.repo.get_by_id(doc["order_id"])["reconcile_requested"])

    def test_authority_claims_do_not_touch_advisory_connection(self):
        self.owner()
        authority = (self.repo.repo_executor_instance, self.repo.repo_executor_epoch)
        queued = self.order("authority-submit")
        original_check = self.repo.check_executor
        self.repo.check_executor = lambda: self.fail("DB claim touched advisory connection")
        try:
            claimed, submitted = self.repo.claim_submission(queued["order_id"], authority=authority)
            self.assertTrue(claimed)
            self.assertEqual(submitted["submission_status"], "SUBMITTING")
            with self.assertRaises(OrderError) as caught:
                self.repo.claim_submission(queued["order_id"], authority=(authority[0], authority[1] + 1))
            self.assertEqual(caught.exception.code, "EXECUTOR_LOCK_LOST")
            live = self.order("authority-cancel")
            self.repo.ingest_observation("order", {"remark": live["remark"], "qmt_order_id": "cancel-target",
                                                   "trading_day": "20260925", "market": "SH", "symbol": "510300.SH",
                                                   "side": "BUY", "quantity": 100, "status": 50})
            self.repo.request_cancel({"client_order_id": live["client_order_id"], "cancel_request_id": "cancel-one"})
            action = self.repo.cancellation_orders(limit=1)[0]
            from service.ipc_bridge.order.state import pending_cancellations
            target = pending_cancellations(action)[0]
            claimed, current = self.repo.claim_cancel(live["order_id"], target, authority=authority)
            self.assertTrue(claimed)
            self.assertEqual(current["attempts"][-1]["status"], "CALLING")
            self.assertEqual(self.repo.cancellation_orders(limit=1), [])
            self.assertFalse(self.repo.claim_cancel(live["order_id"], target, authority=authority)[0])
        finally:
            self.repo.check_executor = original_check

    def test_query_merge_after_round_freeze_does_not_hide_callback(self):
        doc = self.order("round-fact")
        raw = {"remark": doc["remark"], "qmt_order_id": "qmt-round", "trading_day": "20260925",
               "market": "SH", "symbol": "510300.SH", "side": "BUY", "quantity": 100,
               "filled_quantity": 100, "status": 56}
        initial = self.repo.ingest_observation("order", raw, source="callback")
        self.assertEqual(initial["fact_version"], 1)
        self.repo.begin_reconcile_batch(limit=1, round_id="round-frozen")
        from_query = self.repo.ingest_observation("deal", {"qmt_order_id": "qmt-round", "trade_id": "q-fill",
                                                             "trading_day": "20260925", "market": "SH",
                                                             "symbol": "510300.SH", "side": "BUY", "quantity": 100,
                                                             "amount": "420"}, source="query")
        self.assertEqual(from_query["fact_version"], 1)
        frozen = self.repo.reconcile_round_batch("round-frozen", limit=1)["orders"][0]
        self.assertEqual(frozen["reconcile_round_fact_version"], 1)
        self.assertTrue(self.repo.finish_reconcile(doc["order_id"], frozen["reconcile_round_fact_version"], True))
        self.assertFalse(self.repo.get_by_id(doc["order_id"])["reconcile_pending"])

        callback = self.repo.ingest_observation("order", dict(raw, qmt_order_id="late-qmt", status=50,
                                                                 filled_quantity=0), source="callback")
        self.assertEqual(callback["fact_version"], 2)
        self.repo.begin_reconcile_batch(limit=1, round_id="next-frozen")
        from_query = self.repo.ingest_observation("order", dict(raw, qmt_order_id="late-qmt", status=54,
                                                                   filled_quantity=0), source="query")
        self.assertEqual(from_query["fact_version"], 2)
        during_round = self.repo.ingest_observation("order", dict(raw, qmt_order_id="third-qmt", status=50,
                                                                    filled_quantity=0), source="callback")
        self.assertEqual(during_round["fact_version"], 3)
        frozen = self.repo.reconcile_round_batch("next-frozen", limit=1)["orders"][0]
        self.assertEqual(frozen["reconcile_round_fact_version"], 2)
        self.assertFalse(self.repo.finish_reconcile(doc["order_id"], frozen["reconcile_round_fact_version"], True))
        self.assertTrue(self.repo.get_by_id(doc["order_id"])["reconcile_pending"])

    def test_thousand_pending_reconcile_pages_without_starvation(self):
        # 批量装载合法文档，验证 100 限额游标及索引可用性；业务受理另有并发测试。
        docs = []
        for index in range(1000):
            doc = new_order_document(self.request("bulk-" + str(index)))
            doc["account_type"] = "STOCK"
            doc["submission_status"] = "UNKNOWN"
            doc["reconcile_pending"] = True
            doc["reconcile_requested"] = True
            doc["reconcile_due_at"] = "1970-01-01T00:00:00Z"
            doc["reconcile_priority"] = False
            doc["last_reconcile_attempt_at"] = None
            doc["fact_version"] = 0
            docs.append(doc)
        def insert(cur):
            sql = ("INSERT INTO " + self.repo.repo_s + ".orders "
                   "(account_type,account_id,order_id,client_order_id,request_hash,remark,active,document,"
                   "submission_status,cancel_ready,reconcile_pending,reconcile_priority,reconcile_due_at,"
                   "last_reconcile_attempt_at,last_reconciled_at,fact_version,created_at) "
                   "VALUES(%s,%s,%s,%s,%s,%s,true,%s::jsonb,'UNKNOWN',false,true,false,'epoch',null,null,0,%s)")
            for doc in docs:
                cur.execute(sql, self.repo.repo_scope +
                            (doc["order_id"], doc["client_order_id"], doc["request_hash"], doc["remark"],
                             json_text(doc), doc["created_at"]))
            cur.execute("SELECT indexname FROM pg_indexes WHERE schemaname=%s AND tablename='orders'",
                        (self.config["pg_schema"],))
            return {row[0] for row in cur.fetchall()}
        indexes = self.repo.repo_run(insert)
        self.assertIn("order_reconcile_rotation_v2", indexes)
        self.assertIn("order_reconcile_due_v2", indexes)
        def explain(cur):
            # 小测试表不代表生产代价；关闭顺序扫描/排序仅证明选择器可使用对应索引。
            cur.execute("SET LOCAL enable_seqscan=off")
            cur.execute("SET LOCAL enable_bitmapscan=off")
            cur.execute("SET LOCAL enable_sort=off")
            plans = {}
            for name, suffix in (
                    ("queued", "submission_status='QUEUED' ORDER BY order_id"),
                    ("cancel", "cancel_ready=true ORDER BY order_id"),
                    ("reconcile", "reconcile_pending=true AND reconcile_due_at<=now() "
                                  "ORDER BY reconcile_priority DESC,"
                                  "COALESCE(last_reconcile_attempt_at,'epoch'::timestamptz),order_id")):
                cur.execute("EXPLAIN (COSTS OFF) SELECT document FROM " + self.repo.repo_s +
                            ".orders WHERE account_type=%s AND account_id=%s AND " + suffix + " LIMIT 100",
                            self.repo.repo_scope)
                plans[name] = "\n".join(row[0] for row in cur.fetchall())
            return plans
        plans = self.repo.repo_run(explain)
        self.assertIn("order_queued_v2", plans["queued"])
        self.assertIn("order_cancel_ready_v2", plans["cancel"])
        self.assertIn("order_reconcile_rotation_v2", plans["reconcile"])
        cursor, chosen, pages = None, [], 0
        while True:
            batch = self.repo.begin_reconcile_batch(limit=100, round_id="bulk-round", cursor=cursor)
            self.assertLessEqual(len(batch["orders"]), 100)
            chosen.extend(row["order_id"] for row in batch["orders"])
            pages += 1
            if not batch["has_more"]:
                break
            cursor = batch["next_cursor"]
        self.assertEqual(pages, 10)
        self.assertEqual(len(chosen), 1000)
        self.assertEqual(len(set(chosen)), 1000)
        cursor, processed, pages = None, [], 0
        while True:
            batch = self.repo.reconcile_round_batch("bulk-round", limit=100, cursor=cursor)
            processed.extend(row["order_id"] for row in batch["orders"])
            pages += 1
            if not batch["has_more"]:
                break
            cursor = batch["next_cursor"]
        self.assertEqual(pages, 10)
        self.assertEqual(set(processed), set(chosen))


    def manual_fixture(self, client="manual"):
        # New append-only manual repair requires a durable original stream identity.
        # This migration is scoped to this test's explicitly isolated schema only.
        def evidence_scope(cur):
            cur.execute('ALTER TABLE ' + self.repo.repo_s + '.account_runtime ADD COLUMN IF NOT EXISTS evidence_stream_id uuid')
            cur.execute('UPDATE ' + self.repo.repo_s + '.account_runtime SET evidence_stream_id=COALESCE(evidence_stream_id,%s::uuid) '
                        'WHERE account_type=%s AND account_id=%s', (str(uuid.uuid4()),) + self.repo.repo_scope)
        self.repo.repo_run(evidence_scope)
        doc = self.order(client)
        doc = self.repo.update_order(doc["order_id"], "UNKNOWN", lambda row: row.update(submission_status="UNKNOWN"))
        raw = {"account_id": "test-account", "qmt_order_id": "manual-qmt", "symbol": "510300.SH", "side": "BUY",
               "trading_day": "20260925", "market": "SH", "quantity": 100, "status": 50}
        self.assertIsNone(self.repo.ingest_observation("order", raw))
        candidates = self.repo.lookup_observations(doc["order_id"], include_unassociated=True)
        obs_id = candidates[-1]["observation_id"]
        audit = {"operator": "test-human", "reason": "verified QMT persisted raw evidence",
                 "qmt_order_ids": ["manual-qmt"], "qmt_task_ids": [],
                 "evidence": {"manual_attribution": {"account_id": "test-account", "order_id": doc["order_id"],
                             "observation_ids": [obs_id], "basis": "human verified broker screen and exact submission chronology"}}}
        return doc, raw, obs_id, audit

    def test_manual_missing_remark_association_is_audited_raw_unchanged(self):
        doc, raw, obs_id, audit = self.manual_fixture()
        result = self.repo.manual_associate(doc["order_id"], [obs_id], doc["version"], audit)
        self.assertEqual(result["submission_status"], "CONFIRMED")
        self.assertEqual(result["qmt_orders"][0]["qmt_order_id"], "manual-qmt")
        self.assertEqual(result["manual_resolutions"][0]["observation_ids"], [obs_id])
        self.assertEqual(result["manual_resolutions"][0]["operator"], "test-human")
        observations = self.repo.lookup_observations(doc["order_id"])
        self.assertEqual(observations[0]["raw"], raw)
        self.assertTrue(observations[0]["applied"])
        self.assertEqual(self.repo.events()["events"][-1]["type"], "MANUAL_UNKNOWN_RESOLUTION")

    def test_manual_association_rejects_wrong_ids_missing_proof_and_stale_version(self):
        doc, raw, obs_id, audit = self.manual_fixture()
        for bad_audit in (dict(audit, qmt_order_ids=["invented"]), dict(audit, evidence="no attribution")):
            with self.assertRaises(OrderError) as caught:
                self.repo.manual_associate(doc["order_id"], [obs_id], doc["version"], bad_audit)
            self.assertEqual(caught.exception.status, 409)
        with self.assertRaises(OrderError) as caught:
            self.repo.manual_associate(doc["order_id"], [obs_id], doc["version"] - 1, audit)
        self.assertEqual(caught.exception.code, "ORDER_VERSION_CONFLICT")
        self.assertEqual(self.repo.lookup_observations(doc["order_id"]), [])
        self.assertEqual(self.repo.get_by_id(doc["order_id"])["submission_status"], "UNKNOWN")

    def test_manual_association_concurrency_exactly_one_resolution(self):
        doc, raw, obs_id, audit = self.manual_fixture()
        def apply(index):
            try:
                self.repo.manual_associate(doc["order_id"], [obs_id], doc["version"], audit)
                return "ok"
            except OrderError as exc:
                return exc.code
        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(apply, range(2)))
        self.assertEqual(sorted(outcomes), ["ORDER_VERSION_CONFLICT", "ok"])
        self.assertEqual(len(self.repo.get_by_id(doc["order_id"])["manual_resolutions"]), 1)

    def test_manual_observation_owned_by_other_order_is_rejected(self):
        doc, raw, obs_id, audit = self.manual_fixture()
        other = self.order("real-owner")
        self.repo.ingest_observation("order", dict(raw, remark=other["remark"]))
        with self.assertRaises(OrderError) as caught:
            self.repo.manual_associate(doc["order_id"], [obs_id], doc["version"], audit)
        self.assertEqual(caught.exception.code, "OBSERVATION_CONFLICT")
        self.assertEqual(self.repo.get_by_id(doc["order_id"])["submission_status"], "UNKNOWN")

    def test_manual_rejects_contradictory_raw_identity_and_hides_bad_candidates(self):
        doc, raw, obs_id, audit = self.manual_fixture()
        for changes in ({"remark": "contradictory"}, {"side": "SELL"}, {"account_id": "other-account"}):
            self.repo.ingest_observation("order", dict(raw, **changes))
            def latest(cur):
                cur.execute("SELECT max(observation_id) FROM " + self.repo.repo_s + ".qmt_observations")
                return cur.fetchone()[0]
            invalid_id = self.repo.repo_run(latest)
            candidate_ids = [row["observation_id"] for row in self.repo.lookup_observations(doc["order_id"], True)]
            self.assertNotIn(invalid_id, candidate_ids)
            proof = dict(audit)
            proof["evidence"] = {"manual_attribution": dict(audit["evidence"]["manual_attribution"], observation_ids=[invalid_id])}
            with self.assertRaises(OrderError) as caught:
                self.repo.manual_associate(doc["order_id"], [invalid_id], doc["version"], proof)
            self.assertEqual(caught.exception.code, "OBSERVATION_CONFLICT")

    def test_repeated_external_queries_deduplicate_without_pending_replay(self):
        raw = {"qmt_order_id": "external", "symbol": "510300.SH", "side": "BUY", "status": 50}
        original = self.repo.repo_apply_pending
        def forbidden(cur):
            raise AssertionError("unrelated or duplicate observation must not scan pending records")
        self.repo.repo_apply_pending = forbidden
        try:
            for index in range(10):
                self.assertIsNone(self.repo.ingest_observation("order", raw, source="query"))
        finally:
            self.repo.repo_apply_pending = original
        def count(cur):
            cur.execute("SELECT count(*) FROM " + self.repo.repo_s + ".qmt_observations")
            return cur.fetchone()[0]
        self.assertEqual(self.repo.repo_run(count), 1)
        self.assertEqual(self.repo.events()["events"], [])

    def test_changed_status_of_known_identity_does_not_scan_pending(self):
        doc = self.order()
        raw = {"remark": doc["remark"], "qmt_order_id": "known", "symbol": "510300.SH", "side": "BUY", "status": 50}
        self.repo.ingest_observation("order", raw)
        def forbidden(cur):
            raise AssertionError("known identity change must not scan pending records")
        self.repo.repo_apply_pending = forbidden
        updated = self.repo.ingest_observation("order", dict(raw, status=51))
        self.assertEqual(updated["order_id"], doc["order_id"])


if __name__ == "__main__":
    unittest.main()
