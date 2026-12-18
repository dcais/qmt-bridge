# -*- coding: utf-8 -*-
"""PostgreSQL 订单事实库；事务头锁同时保护投影和连续事件游标。Last modified: 2026-10-11。"""
import collections
import hashlib
import json
import math
import re
import threading
import time
import uuid
from datetime import timedelta

from service.ipc_bridge.ipc_protocol.order_common import (OrderError, copy_json, fingerprint, iso_datetime,
                     json_text, new_order_document, new_record_metadata, parse_timestamp, public_order, utc_now)
from .journal_storage import journal_pack, journal_unpack
from .storage_schema import repo_check_storage_schema
from .evidence import evidence_page
from .sequence_void import VOID_EVENT_TYPE, void_event
from .event_correction import manual_resolution_notice
from .state import (apply_cancel_request, apply_observation, cancel_response,
                    is_order_active, observation_identifiers, observation_identity_valid, pending_cancellations,
                    reconcile_pending, recompute_order, mark_reconciled,
                    state_execution_finished, state_TERMINAL, restore_terminal_reconciliation)


repo_SCHEMA_VERSION = 5
repo_EPOCH = "1970-01-01T00:00:00Z"
repo_CHILD_TABLES = {"order_items": "items", "execution_attempts": "attempts",
                     "cancel_requests": "cancel_requests", "qmt_tasks": "qmt_tasks",
                     "qmt_orders": "qmt_orders", "fills": "fills"}
repo_RECONCILE_CHECKPOINT_FIELDS = frozenset((
    "version", "updated_at", "last_reconcile_round", "reconcile_round_fact_version",
    "last_reconcile_attempt_at", "last_reconciled_at", "reconcile_due_at",
    "reconcile_priority", "reconcile_requested", "reconcile_history_gap_count"))
repo_VERSIONLESS_MUTABLE_FIELDS = frozenset((
    "last_reconcile_round", "reconcile_round_fact_version",
    "last_reconcile_attempt_at", "reconcile_due_at",
    "reconcile_priority", "reconcile_history_gap_count",
    "last_reconcile_gap_since"))


def repo_reconcile_state(doc):
    """排除轮次和时间检查点，保留同步、终态及子记录的业务变化。"""
    return {key: value for key, value in doc.items()
            if key not in repo_RECONCILE_CHECKPOINT_FIELDS}


def repo_schema(value):
    if not isinstance(value, str) or not re.match(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$", value):
        raise OrderError(503, "INVALID_PERSISTENCE_CONFIG", "invalid PostgreSQL schema identifier")
    return '"' + value + '"'


def repo_json(value):
    return json.loads(value) if isinstance(value, str) else copy_json(value)


def repo_timestamp(value):
    """Keep ISO strings compatible with legacy fixtures; normalize DB datetimes to UTC."""
    return value if isinstance(value, str) else iso_datetime(value)


def repo_inconsistent(message):
    return OrderError(409, "PERSISTENCE_INCONSISTENT", message)


def repo_record_time(value):
    try:
        stamp = parse_timestamp(value) if isinstance(value, str) else value
        if stamp is None or stamp.tzinfo is None:
            raise ValueError("timezone required")
        return stamp
    except (ValueError, TypeError, AttributeError, OrderError):
        raise repo_inconsistent("invalid record creation timestamp")


def repo_child_records(field, records):
    """内部 UUID 和业务身份分别校验；不在保存时生成或修补身份。"""
    keys = {"items": "item_id", "attempts": "attempt_id", "cancel_requests": "cancel_request_id",
            "qmt_tasks": "qmt_task_id", "qmt_orders": "qmt_order_id", "fills": "trade_id"}
    indexed, identities = {}, set()
    if not isinstance(records, list):
        raise repo_inconsistent("invalid child collection: " + field)
    for record in records:
        if not isinstance(record, dict):
            raise repo_inconsistent("invalid child record: " + field)
        value = record.get("record_id")
        try:
            if not isinstance(value, str) or str(uuid.UUID(value)) != value:
                raise ValueError("canonical UUID required")
        except (ValueError, TypeError, AttributeError):
            raise repo_inconsistent("invalid child UUID: " + field)
        if value in indexed:
            raise repo_inconsistent("duplicate child UUID: " + field)
        repo_record_time(record.get("created_at"))
        business_id = record.get(keys[field])
        if not isinstance(business_id, str) or not business_id.strip():
            raise repo_inconsistent("missing child business identity: " + field)
        identity = (business_id,)
        if field in ("qmt_tasks", "qmt_orders", "fills"):
            if any(record.get(key) is not None and not isinstance(record[key], str)
                   for key in ("trading_day", "market")):
                raise repo_inconsistent("invalid child identity dimensions: " + field)
            identity = (record.get("trading_day"), record.get("market"), business_id)
        if identity in identities:
            raise repo_inconsistent("duplicate child business identity: " + field)
        identities.add(identity)
        indexed[value] = record
    return indexed


def repo_error(code="PERSISTENCE_UNAVAILABLE"):
    # 驱动异常可能包含连接串和口令，不向调用方透出原始错误。
    return OrderError(503, code, "PostgreSQL persistence unavailable" if code != "PERSISTENCE_OUTCOME_UNKNOWN"
                      else "transaction commit outcome unknown; reconcile using original request identifier")


class PostgresRepository(object):
    def __init__(self, config, account_id, account_type="STOCK", connect_factory=None):
        self.config = dict(config)
        self.account_id = str(account_id)
        self.account_type = str(account_type)
        self.repo_scope = (self.account_type, self.account_id)
        self.repo_s = repo_schema(config.get("pg_schema", "qmt_order"))
        self.repo_connect_factory = connect_factory
        self.repo_executor = None
        self.repo_executor_epoch = None
        self.repo_executor_instance = None
        self.repo_executor_lost = False
        self.repo_executor_mutex = threading.RLock()
        self.repo_pending_cursor = 0
        self._pool = collections.deque()
        self._pool_lock = threading.Lock()
        self._pool_max_size = max(1, int(config.get("pg_pool_max_size", 8)))
        self._pool_max_age = float(config.get("pg_pool_max_age_seconds", 300))
        self._schema_cache = None
        # PostgreSQL advisory lock 本身已隔离数据库，不把可别名的连接参数混入锁键。
        lock_scope = [config.get("pg_schema", "qmt_order"),
                      self.account_type, self.account_id]
        self.repo_lock_key = int.from_bytes(hashlib.sha256(json_text(lock_scope).encode("utf-8")).digest()[:8],
                                           byteorder="big", signed=True)

    @staticmethod
    def _is_query_timeout(exc):
        return getattr(exc, "pgcode", None) == "57014" or type(exc).__name__ == "QueryCanceled"

    def repo_connect(self, statement_timeout_ms=None):
        conn = None
        cur = None
        try:
            factory = self.repo_connect_factory
            if factory is None:
                import psycopg2
                factory = psycopg2.connect
            timeout = float(self.config.get("pg_connect_timeout", 3))
            if not math.isfinite(timeout) or timeout <= 0:
                raise ValueError("pg_connect_timeout must be finite and positive")
            # libpq accepts whole seconds and treats zero as an unlimited wait.
            connect_timeout = max(2, int(math.ceil(timeout)))
            conn = factory(host=self.config.get("pg_host", "127.0.0.1"),
                           port=int(self.config.get("pg_port", 5432)),
                           dbname=self.config.get("pg_database", "postgres"),
                           user=self.config.get("pg_user", "postgres"),
                           password=self.config.get("pg_password", ""),
                           connect_timeout=connect_timeout)
            effective_statement_timeout = (
                self.config.get("pg_statement_timeout_ms", 2000)
                if statement_timeout_ms is None
                else statement_timeout_ms
            )
            cur = conn.cursor()
            cur.execute("SELECT set_config('statement_timeout', %s, false), set_config('lock_timeout', %s, false)",
                        (str(int(effective_statement_timeout)),
                         str(int(self.config.get("pg_lock_timeout_ms", 1000)))))
            conn.commit()
            cur.close()
            return conn
        except Exception:
            if cur is not None:
                try:
                    cur.close()
                except Exception:
                    pass
            try:
                if conn is not None:
                    conn.close()
            except Exception:
                pass
            raise repo_error() from None

    @staticmethod
    def _conn_closed(conn):
        closed = getattr(conn, "closed", 0)
        return isinstance(closed, (bool, int)) and bool(closed)

    def _acquire_connection(self):
        stale = []
        now = time.monotonic()
        with self._pool_lock:
            while self._pool:
                conn, created_at = self._pool.popleft()
                if self._conn_closed(conn) or now - created_at >= self._pool_max_age:
                    stale.append(conn)
                    continue
                break
            else:
                conn = None
                created_at = 0.0
        for dead in stale:
            try:
                dead.close()
            except Exception:
                pass
        if conn is not None:
            return conn, created_at, True
        return self.repo_connect(), time.monotonic(), False

    def _release_connection(self, conn, created_at, broken=False):
        if conn is None:
            return
        if broken or self._conn_closed(conn) or time.monotonic() - created_at >= self._pool_max_age:
            try:
                conn.close()
            except Exception:
                pass
            return
        with self._pool_lock:
            if len(self._pool) < self._pool_max_size:
                self._pool.append((conn, created_at))
                return
        try:
            conn.close()
        except Exception:
            pass

    def _close_pool(self):
        with self._pool_lock:
            conns = list(self._pool)
            self._pool.clear()
        for conn, _ in conns:
            try:
                conn.close()
            except Exception:
                pass

    def repo_run(self, callback, mutation=False):
        conn, created_at, reused = self._acquire_connection()
        cur = None
        broken = False
        try:
            try:
                cur = conn.cursor()
                if mutation:
                    cur.execute("SELECT event_seq FROM " + self.repo_s +
                                ".account_runtime WHERE account_type=%s AND account_id=%s FOR UPDATE", self.repo_scope)
                    if cur.fetchone() is None:
                        raise OrderError(503, "SCHEMA_NOT_READY", "account runtime record is missing; restart the bridge")
            except OrderError:
                raise
            except Exception:
                if not reused:
                    raise
                if cur is not None:
                    try:
                        cur.close()
                    except Exception:
                        pass
                    cur = None
                try:
                    conn.close()
                except Exception:
                    pass
                conn = None
                conn = self.repo_connect()
                created_at = time.monotonic()
                cur = conn.cursor()
                if mutation:
                    cur.execute("SELECT event_seq FROM " + self.repo_s +
                                ".account_runtime WHERE account_type=%s AND account_id=%s FOR UPDATE", self.repo_scope)
                    if cur.fetchone() is None:
                        raise OrderError(503, "SCHEMA_NOT_READY", "account runtime record is missing; restart the bridge")
            result = callback(cur)
            try:
                conn.commit()
            except Exception:
                broken = True
                self._schema_cache = None
                raise repo_error("PERSISTENCE_OUTCOME_UNKNOWN") from None
            return result
        except OrderError:
            if conn is not None:
                try:
                    conn.rollback()
                except Exception:
                    broken = True
            raise
        except Exception:
            broken = True
            self._schema_cache = None
            if conn is not None:
                try:
                    conn.rollback()
                except Exception:
                    pass
            raise repo_error() from None
        finally:
            if cur is not None:
                try:
                    cur.close()
                except Exception:
                    pass
            if conn is not None:
                self._release_connection(conn, created_at, broken=broken)

    def check_schema(self):
        """只检查既有表结构和版本；账户记录由策略启动时自动补齐。"""
        result = self.repo_run(lambda cur: repo_check_storage_schema(cur, self.repo_s, None))
        self._schema_cache = dict(result)
        return result

    def ensure_account_runtime(self):
        """按启动账户幂等插入运行记录；冲突时保留事件序号、主机和执行代次。"""
        def ensure(cur):
            cur.execute("INSERT INTO " + self.repo_s +
                        ".account_runtime(account_type,account_id) VALUES(%s,%s) "
                        "ON CONFLICT(account_type,account_id) DO NOTHING RETURNING account_id", self.repo_scope)
            return cur.fetchone() is not None
        # 首次运行尚无可锁的账户行，依靠主键和 ON CONFLICT 处理并发创建。
        return self.repo_run(ensure)

    def health(self, verify_schema=False):
        if verify_schema or self._schema_cache is None:
            result = self.check_schema()
        else:
            result = dict(self._schema_cache)
        # 健康请求可能从 HTTP/DB 线程发起；专用 advisory 会话仅由后台所有者检查。
        result["executor"] = self.repo_executor is not None and not self.repo_executor_lost
        def unknown_count(cur):
            cur.execute("SELECT "
                        "(SELECT count(*) FROM " + self.repo_s +
                        ".orders WHERE account_type=%s AND account_id=%s AND submission_status='UNKNOWN'),"
                        "(SELECT count(*) FROM " + self.repo_s +
                        ".orders WHERE account_type=%s AND account_id=%s AND reconcile_pending=true)",
                        self.repo_scope + self.repo_scope)
            return cur.fetchone()
        result["unknown_order_count"], result["pending_count"] = self.repo_run(unknown_count)
        return result

    def acquire_executor(self, instance_id, host_id):
        with self.repo_executor_mutex:
            if self.repo_executor_lost:
                raise OrderError(503, "EXECUTOR_LOCK_LOST", "executor lock was lost; restart required")
            if self.repo_executor is not None:
                self.check_executor()
                return {"epoch": self.repo_executor_epoch, "instance_id": self.repo_executor_instance}
            conn = self.repo_connect(
                statement_timeout_ms=int(self.config.get("pg_executor_statement_timeout_ms", 10000))
            )
            try:
                cur = conn.cursor()
                cur.execute("SELECT pg_try_advisory_lock(%s)", (self.repo_lock_key,))
                if not cur.fetchone()[0]:
                    raise OrderError(503, "EXECUTOR_ALREADY_RUNNING", "another executor holds this account")
                cur.execute("SELECT executor_host,executor_epoch FROM " + self.repo_s +
                            ".account_runtime WHERE account_type=%s AND account_id=%s FOR UPDATE", self.repo_scope)
                row = cur.fetchone()
                if row is None:
                    raise OrderError(503, "SCHEMA_NOT_READY", "account runtime has not been initialized")
                if row[0] and row[0] != host_id:
                    raise OrderError(503, "EXECUTOR_HOST_MISMATCH", "account is bound to another QMT host")
                epoch = row[1] + 1
                cur.execute("UPDATE " + self.repo_s + ".account_runtime SET executor_host=%s,executor_instance=%s,"
                            "executor_epoch=%s WHERE account_type=%s AND account_id=%s",
                            (host_id, instance_id, epoch) + self.repo_scope)
                try:
                    conn.commit()
                except Exception:
                    raise repo_error("PERSISTENCE_OUTCOME_UNKNOWN") from None
                self.repo_executor = conn
                self.repo_executor_epoch = epoch
                self.repo_executor_instance = instance_id
                return {"epoch": epoch, "instance_id": instance_id, "host_id": host_id}
            except Exception as exc:
                try:
                    conn.close()
                except Exception:
                    pass
                if isinstance(exc, OrderError):
                    raise
                raise repo_error() from None

    def check_executor(self):
        with self.repo_executor_mutex:
            if self.repo_executor is None or self.repo_executor_lost:
                raise OrderError(503, "EXECUTOR_LOCK_LOST", "executor session is not available")
            try:
                cur = self.repo_executor.cursor()
                # 不再次获取 advisory lock，避免重入计数掩盖意外 unlock。
                key = self.repo_lock_key & ((1 << 64) - 1)
                cur.execute("SELECT EXISTS(SELECT 1 FROM pg_locks WHERE locktype='advisory' "
                            "AND pid=pg_backend_pid() AND classid=%s::oid AND objid=%s::oid "
                            "AND objsubid=1 AND granted)", (key >> 32, key & 0xffffffff))
                held = cur.fetchone()[0]
                self.repo_executor.commit()
                cur.close()
                if not held:
                    raise RuntimeError("lock absent")
                return True
            except Exception as exc:
                if (
                    self._is_query_timeout(exc)
                    and self.repo_executor is not None
                    and not self._conn_closed(self.repo_executor)
                ):
                    try:
                        self.repo_executor.rollback()
                    except Exception:
                        pass
                    else:
                        if not self._conn_closed(self.repo_executor):
                            raise OrderError(
                                503,
                                "EXECUTOR_CHECK_TIMEOUT",
                                "executor lock verification timed out; session still open",
                            ) from None
                self.repo_executor_lost = True
                raise OrderError(503, "EXECUTOR_LOCK_LOST", "executor lock lost; automatic takeover disabled") from None

    def release_executor(self):
        with self.repo_executor_mutex:
            conn, self.repo_executor = self.repo_executor, None
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass

    def close(self):
        self.release_executor()
        self._close_pool()

    def repo_load(self, cur, value, by_client=False, lock=False):
        column = "client_order_id" if by_client else "order_id"
        cur.execute("SELECT document FROM " + self.repo_s + ".orders WHERE account_type=%s AND account_id=%s AND " +
                    column + "=%s" + (" FOR UPDATE" if lock else ""), self.repo_scope + (value,))
        row = cur.fetchone()
        return repo_json(row[0]) if row else None

    def repo_require(self, doc):
        if doc is None:
            raise OrderError(404, "ORDER_NOT_FOUND", "order not found")
        return doc

    def repo_save(self, cur, doc, event_type, fresh=False, fact_source=None, child_fields=None, bump_version=True):
        # 先验证旧状态及所有目标投影；任何不一致均在本事务中拒绝。
        explicit_children = child_fields is not None
        selected = set(repo_CHILD_TABLES.values()) if not explicit_children else set(child_fields)
        if not selected.issubset(set(repo_CHILD_TABLES.values())):
            raise repo_inconsistent("unknown child collection")
        if not bump_version:
            if fresh:
                raise repo_inconsistent("new order requires versioned save")
            if event_type is not None or selected:
                raise repo_inconsistent("versionless save cannot mutate events or child records")
        cur.execute("SELECT document,created_at FROM " + self.repo_s + ".orders "
                    "WHERE account_type=%s AND account_id=%s AND order_id=%s FOR UPDATE",
                    self.repo_scope + (doc["order_id"],))
        old_row = cur.fetchone()
        previous = repo_json(old_row[0]) if old_row else None
        if previous is not None:
            if (repo_record_time(doc.get("created_at")) != repo_record_time(old_row[1]) or
                    repo_record_time(previous.get("created_at")) != repo_record_time(old_row[1])):
                raise repo_inconsistent("order creation timestamp changed")
            if not fresh and not bump_version:
                if doc.get("version") != previous.get("version"):
                    raise repo_inconsistent("versionless save cannot change order version")
                if previous.get("updated_at") is not None and doc.get("updated_at") != previous.get("updated_at"):
                    raise repo_inconsistent("versionless save cannot change order updated_at")
                mutated = [key for key in (set(previous) | set(doc)) - repo_VERSIONLESS_MUTABLE_FIELDS
                           if (key in previous) != (key in doc) or previous.get(key) != doc.get(key)]
                if mutated:
                    raise repo_inconsistent("versionless save cannot mutate order fields: " + ",".join(sorted(mutated)))
            if not explicit_children:
                selected = {field for field in repo_CHILD_TABLES.values()
                            if doc.get(field, []) != previous.get(field, [])}
        else:
            repo_record_time(doc.get("created_at"))
            if selected != set(repo_CHILD_TABLES.values()):
                raise repo_inconsistent("new order requires all child projections")
        prepared = {}
        id_keys = {"items": "item_id", "attempts": "attempt_id", "cancel_requests": "cancel_request_id",
                   "qmt_tasks": "qmt_task_id", "qmt_orders": "qmt_order_id", "fills": "trade_id"}
        for table, field in repo_CHILD_TABLES.items():
            target = doc.get(field, [])
            if field not in selected:
                if target != previous.get(field, []):
                    raise repo_inconsistent("unselected child collection changed: " + field)
                continue
            indexed = repo_child_records(field, target)
            prior_records = repo_child_records(field, previous.get(field, [])) if previous else {}
            for record_id, old in prior_records.items():
                if record_id not in indexed:
                    raise repo_inconsistent("existing child record removed: " + field)
                incoming = indexed[record_id]
                if repo_record_time(incoming["created_at"]) != repo_record_time(old["created_at"]):
                    raise repo_inconsistent("child creation timestamp changed: " + field)
                if incoming.get(id_keys[field]) != old.get(id_keys[field]):
                    raise repo_inconsistent("child business identifier changed: " + field)
            delta = {record_id: record for record_id, record in indexed.items()
                     if prior_records.get(record_id) != record}
            modified_ids = [record_id for record_id in delta if record_id in prior_records]
            if modified_ids:
                cur.execute("SELECT record_id,document,created_at FROM " + self.repo_s + "." + table +
                            " WHERE account_type=%s AND account_id=%s AND order_id=%s AND record_id = ANY(%s::uuid[])",
                            self.repo_scope + (doc["order_id"], modified_ids))
                old_records = {}
                for record_id, payload, created_at in cur.fetchall():
                    old = repo_json(payload)
                    record_id = str(record_id)
                    if old.get("record_id") != record_id or repo_record_time(old.get("created_at")) != repo_record_time(created_at):
                        raise repo_inconsistent("child metadata differs from projection: " + field)
                    incoming = delta[record_id]
                    if repo_record_time(incoming["created_at"]) != repo_record_time(created_at):
                        raise repo_inconsistent("child creation timestamp changed: " + field)
                    if incoming.get(id_keys[field]) != old.get(id_keys[field]):
                        raise repo_inconsistent("child business identifier changed: " + field)
                    old_records[record_id] = old
                expected_records = {record_id: prior_records[record_id] for record_id in modified_ids}
                if old_records != expected_records:
                    raise repo_inconsistent("child projection differs from order document: " + field)
            prepared[table] = delta
        doc.setdefault("fact_version", 0)
        doc.setdefault("last_reconcile_attempt_at", None)
        doc.setdefault("reconcile_due_at", repo_EPOCH)
        doc.setdefault("reconcile_priority", False)
        doc.setdefault("reconcile_requested", False)
        doc["reconcile_pending"] = reconcile_pending(doc)
        if event_type in ("QMT_OBSERVATION", "MANUAL_UNKNOWN_RESOLUTION", "RECONCILE_GAP"):
            # fact_version 是外部异步事实代次；本轮 QMT 查询归并只改变普通文档版本。
            if event_type != "QMT_OBSERVATION" or fact_source not in ("query", "history"):
                doc["fact_version"] += 1
                doc.pop("reconcile_history_gap_count", None)
            doc["reconcile_requested"] = True
            doc["reconcile_pending"] = True
            doc["reconcile_priority"] = True
            doc["reconcile_due_at"] = repo_EPOCH
        if not fresh and bump_version:
            doc["version"] = int(doc.get("version", 0)) + 1
        if fresh or bump_version or not doc.get("updated_at"):
            doc["updated_at"] = iso_datetime()
        cancel_ready = bool(pending_cancellations(doc))
        cur.execute("INSERT INTO " + self.repo_s + ".orders(account_type,account_id,order_id,client_order_id,request_hash,"
                    "remark,active,document,submission_status,cancel_ready,reconcile_pending,reconcile_priority,reconcile_due_at,"
                    "last_reconcile_attempt_at,last_reconciled_at,fact_version,created_at) "
                    "VALUES(%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s,%s,%s,%s,%s,%s,%s,%s,%s) "
                    "ON CONFLICT(account_type,account_id,order_id) DO UPDATE SET active=EXCLUDED.active,document=EXCLUDED.document,"
                    "submission_status=EXCLUDED.submission_status,cancel_ready=EXCLUDED.cancel_ready,"
                    "reconcile_pending=EXCLUDED.reconcile_pending,reconcile_priority=EXCLUDED.reconcile_priority,"
                    "reconcile_due_at=EXCLUDED.reconcile_due_at,last_reconcile_attempt_at=EXCLUDED.last_reconcile_attempt_at,"
                    "last_reconciled_at=EXCLUDED.last_reconciled_at,fact_version=EXCLUDED.fact_version",
                    self.repo_scope + (doc["order_id"], doc["client_order_id"], doc["request_hash"], doc["remark"],
                                       is_order_active(doc), json_text(doc), doc["submission_status"], cancel_ready,
                                       bool(doc["reconcile_pending"]), bool(doc["reconcile_priority"]), doc["reconcile_due_at"],
                                       doc["last_reconcile_attempt_at"], doc.get("last_reconciled_at"), doc["fact_version"],
                                       doc["created_at"]))
        for table, field in repo_CHILD_TABLES.items():
            if field not in selected:
                continue
            for record_id, record in prepared[table].items():
                cur.execute("INSERT INTO " + self.repo_s + "." + table + " AS existing "
                            "(account_type,account_id,order_id,record_id,document,created_at) "
                            "VALUES(%s,%s,%s,%s::uuid,%s::jsonb,%s) "
                            "ON CONFLICT(account_type,account_id,order_id,record_id) "
                            "DO UPDATE SET document=EXCLUDED.document "
                            "WHERE existing.document IS DISTINCT FROM EXCLUDED.document",
                            self.repo_scope + (doc["order_id"], record_id, json_text(record), record["created_at"]))
        if event_type is not None:
            cur.execute("UPDATE " + self.repo_s + ".account_runtime SET event_seq=event_seq+1 "
                        "WHERE account_type=%s AND account_id=%s RETURNING event_seq,"
                        "COALESCE(to_jsonb(account_runtime)->>'event_journal_write_mode','FULL'),"
                        "to_jsonb(account_runtime)->>'evidence_stream_id'", self.repo_scope)
            seq, mode, stream_id = cur.fetchone()
            raw = json_text(doc)
            prefix = "INSERT INTO " + self.repo_s + ".order_events(account_type,account_id,event_seq,order_id,event_type,"
            params = self.repo_scope + (seq, doc["order_id"], event_type, doc["updated_at"])
            if mode == 'BASE_DELTA_V1':
                base_seq, raw = journal_pack(self, cur, seq, doc, raw, stream_id)
                cur.execute(prefix + "occurred_at,document,storage_stream_id,base_event_seq) "
                            "VALUES(%s,%s,%s,%s,%s,%s,%s::jsonb,%s,%s)", params + (raw, stream_id, base_seq))
            elif mode == 'FULL':
                cur.execute(prefix + "occurred_at,document) VALUES(%s,%s,%s,%s,%s,%s,%s::jsonb)", params + (raw,))
            else:
                raise repo_inconsistent("unknown order journal storage mode")
        return doc

    def repo_ban(self, cur, value, by_cancel=False):
        column = "cancel_request_id" if by_cancel else "client_order_id"
        cur.execute("SELECT request_hash,document FROM " + self.repo_s +
                    ".submission_bans WHERE account_type=%s AND account_id=%s AND " + column + "=%s",
                    self.repo_scope + (value,))
        row = cur.fetchone()
        return (row[0], repo_json(row[1])) if row else None

    def accept_order(self, normalized):
        if str(normalized.get("account_id")) != self.account_id:
            raise OrderError(400, "ACCOUNT_MISMATCH", "request does not belong to this account")
        def accept(cur):
            if self.repo_ban(cur, normalized["client_order_id"]):
                raise OrderError(409, "SUBMISSION_BANNED", "client_order_id is durably cancelled before submission")
            doc = self.repo_load(cur, normalized["client_order_id"], by_client=True, lock=True)
            if doc:
                if doc["request_hash"] != fingerprint(normalized):
                    raise OrderError(409, "IDEMPOTENCY_CONFLICT", "client_order_id already has different request content")
                return False, doc
            doc = new_order_document(normalized)
            doc["account_type"] = self.account_type
            return True, self.repo_save(cur, doc, "ORDER_ACCEPTED", fresh=True)
        return self.repo_run(accept, mutation=True)

    def get_order(self, client_order_id):
        def read(cur):
            doc = self.repo_load(cur, client_order_id, by_client=True)
            if doc is not None:
                return doc
            ban = self.repo_ban(cur, client_order_id)
            return ban[1] if ban else self.repo_require(None)
        return self.repo_run(read)

    def get_by_id(self, order_id):
        return self.repo_run(lambda cur: self.repo_require(self.repo_load(cur, order_id)))

    def update_order(self, order_id, event_type, mutator):
        def update(cur):
            doc = self.repo_require(self.repo_load(cur, order_id, lock=True))
            before = json_text(doc)
            mutator(doc)
            if json_text(doc) == before:
                return doc
            if event_type == "MANUAL_UNKNOWN_RESOLUTION":
                if not doc.get('manual_resolutions'):
                    raise OrderError(409, 'EVIDENCE_CORRECTION_INVALID', 'manual resolution audit is required')
                manual_resolution_notice(self, cur, doc, doc['manual_resolutions'][-1])
            return self.repo_save(cur, doc, event_type)
        return self.repo_run(update, mutation=True)

    def claim_submission(self, order_id, authority=None):
        if authority is None:
            # 仅供后台执行权所有者沿用；跨线程必须显式传入冻结授权。
            self.check_executor()
            authority = (self.repo_executor_instance, self.repo_executor_epoch)
        elif isinstance(authority, dict):
            authority = (authority.get("instance_id"), authority.get("epoch"))
        authority = tuple(authority)
        def claim(cur):
            cur.execute("SELECT executor_instance,executor_epoch FROM " + self.repo_s +
                        ".account_runtime WHERE account_type=%s AND account_id=%s", self.repo_scope)
            if tuple(cur.fetchone()) != authority:
                raise OrderError(503, "EXECUTOR_LOCK_LOST", "executor epoch changed")
            doc = self.repo_require(self.repo_load(cur, order_id, lock=True))
            if doc["submission_status"] != "QUEUED" or doc.get("cancel_requested"):
                return False, doc
            if doc.get("submit_before") and parse_timestamp(doc["submit_before"]) <= utc_now():
                doc["submission_status"] = "EXPIRED"
                return False, self.repo_save(cur, doc, "SUBMISSION_EXPIRED")
            doc["submission_status"] = "SUBMITTING"
            doc["attempts"].append(dict(new_record_metadata(), attempt_id=str(uuid.uuid4()), kind="SUBMIT",
                                        remark=doc["remark"], status="CALLING", executor_epoch=authority[1]))
            return True, self.repo_save(cur, doc, "SUBMISSION_CLAIMED")
        return self.repo_run(claim, mutation=True)

    def claim_cancel(self, order_id, action, authority):
        """持久化一次撤单调用意图，同时核验执行代次和仍可执行的目标。"""
        if isinstance(authority, dict):
            authority = (authority.get("instance_id"), authority.get("epoch"))
        authority = tuple(authority)
        def claim(cur):
            cur.execute("SELECT executor_instance,executor_epoch FROM " + self.repo_s +
                        ".account_runtime WHERE account_type=%s AND account_id=%s", self.repo_scope)
            if tuple(cur.fetchone()) != authority:
                raise OrderError(503, "EXECUTOR_LOCK_LOST", "executor epoch changed")
            doc = self.repo_require(self.repo_load(cur, order_id, lock=True))
            keys = ("kind", "target_id", "cancel_request_id")
            candidate = next((row for row in pending_cancellations(doc)
                              if all(str(row.get(key)) == str(action.get(key)) for key in keys)), None)
            if candidate is None:
                return False, doc
            attempt = dict(candidate, attempt_id=str(action.get("attempt_id") or uuid.uuid4()),
                           status="CALLING", executor_epoch=authority[1])
            attempt.update(new_record_metadata())
            doc["attempts"].append(attempt)
            return True, self.repo_save(cur, doc, "CANCEL_CLAIMED")
        return self.repo_run(claim, mutation=True)

    def request_cancel(self, normalized):
        if normalized.get("account_id") is not None and str(normalized["account_id"]) != self.account_id:
            raise OrderError(400, "ACCOUNT_MISMATCH", "request does not belong to this account")
        def cancel(cur):
            cancel_id = normalized["cancel_request_id"]
            ban = self.repo_ban(cur, cancel_id, by_cancel=True)
            if ban:
                if ban[0] != fingerprint(normalized):
                    raise OrderError(409, "IDEMPOTENCY_CONFLICT", "cancel_request_id already has different request content")
                return 200, ban[1]
            cur.execute("SELECT order_id,document FROM " + self.repo_s + ".cancel_requests "
                        "WHERE account_type=%s AND account_id=%s AND cancel_request_id=%s", self.repo_scope + (cancel_id,))
            row = cur.fetchone()
            if row:
                record = repo_json(row[1])
                if record.get("request_hash") != fingerprint(normalized):
                    raise OrderError(409, "IDEMPOTENCY_CONFLICT", "cancel_request_id already has different request content")
                doc = self.repo_require(self.repo_load(cur, row[0], lock=True))
                return record.get("http_status", 200), cancel_response(doc, cancel_id, replayed=True)
            doc = self.repo_load(cur, normalized["client_order_id"], by_client=True, lock=True)
            if doc is None:
                if self.repo_ban(cur, normalized["client_order_id"]):
                    raise OrderError(409, "IDEMPOTENCY_CONFLICT", "client_order_id already has a different cancellation receipt")
                cur.execute("SELECT to_jsonb(r)->>'evidence_stream_id' FROM " + self.repo_s +
                            ".account_runtime r WHERE account_type=%s AND account_id=%s", self.repo_scope)
                stream = cur.fetchone()
                if not stream or not stream[0]:
                    raise OrderError(503, "EVIDENCE_SCHEMA_REQUIRED", "durable submission ban requires persisted evidence stream identity")
                receipt = dict(receipt_type="SUBMISSION_BAN", receipt_version=1,
                               source="BRIDGE_PERSISTED_SUBMISSION_BAN", stream_id=stream[0],
                               account_type=self.account_type, account_id=self.account_id,
                               client_order_id=normalized["client_order_id"], cancel_request_id=cancel_id,
                               ban_id=str(uuid.uuid4()), created_at=iso_datetime(utc_now()),
                               submission_status="CANCELLED_LOCAL", cancel_status="CONFIRMED",
                               no_submission=True, execution_attempt_count=0)
                cur.execute("INSERT INTO " + self.repo_s + ".submission_bans "
                            "(account_type,account_id,client_order_id,cancel_request_id,request_hash,document) "
                            "VALUES(%s,%s,%s,%s,%s,%s::jsonb)", self.repo_scope +
                            (normalized["client_order_id"], cancel_id, fingerprint(normalized), json_text(receipt)))
                return 200, receipt
            record, status = apply_cancel_request(doc, normalized)
            record = next(row for row in doc["cancel_requests"] if row["cancel_request_id"] == cancel_id)
            record["request_hash"] = fingerprint(normalized)
            record["http_status"] = status
            self.repo_save(cur, doc, "CANCEL_REQUESTED")
            return status, cancel_response(doc, cancel_id)
        return self.repo_run(cancel, mutation=True)

    def list_orders(self, active=True, limit=100, cursor=None):
        limit = max(1, min(int(limit), 1000))
        def listing(cur):
            params = self.repo_scope
            sql = "SELECT document FROM " + self.repo_s + ".orders WHERE account_type=%s AND account_id=%s"
            if active:
                sql += " AND active=true"
            if cursor:
                sql += " AND order_id>%s"
                params += (str(cursor),)
            cur.execute(sql + " ORDER BY order_id LIMIT %s", params + (limit + 1,))
            docs = [repo_json(row[0]) for row in cur.fetchall()]
            return {"orders": docs[:limit], "has_more": len(docs) > limit,
                    "next_cursor": docs[limit - 1]["order_id"] if len(docs) > limit else None}
        return self.repo_run(listing)

    def events(self, after=0, limit=100):
        limit = max(1, min(int(limit), 1000))
        def listing(cur):
            cur.execute("SELECT event_seq,order_id,event_type,occurred_at,document FROM " + self.repo_s +
                        ".order_events WHERE account_type=%s AND account_id=%s AND event_seq>%s "
                        "ORDER BY event_seq LIMIT %s", self.repo_scope + (int(after), limit + 1))
            rows = cur.fetchall()
            events = []
            bases = {}
            for row in rows[:limit]:
                doc = journal_unpack(self, cur, row[0], row[4], bases)
                events.append({"event_id": row[0], "order_id": row[1], "order_version": doc["version"],
                               "type": row[2], "recorded_at": repo_timestamp(row[3]), "data": doc,
                               "event_seq": row[0], "event_type": row[2], "occurred_at": repo_timestamp(row[3]), "order": doc})
            return {"events": events, "next_after": events[-1]["event_seq"] if events else int(after),
                    "has_more": len(rows) > limit}
        return self.repo_run(listing)

    def repo_void_available(self, cur):
        cur.execute('SELECT to_regclass(%s)', (self.repo_s + '.event_sequence_void_receipts',))
        row = cur.fetchone()
        return bool(row and row[0])

    def repo_journal_row(self, cur, stream_id, event_id, include_void_receipts=False, voids_available=None):
        cur.execute('SELECT document,event_type,occurred_at FROM ' + self.repo_s +
                    '.order_events WHERE account_type=%s AND account_id=%s AND event_seq=%s',
                    self.repo_scope + (event_id,))
        row = cur.fetchone()
        event = (dict(event_id=event_id, type=row[1], recorded_at=repo_timestamp(row[2]), data=journal_unpack(self, cur, event_id, row[0]))
                 if row else None)
        if include_void_receipts and (self.repo_void_available(cur) if voids_available is None else voids_available):
            cur.execute('SELECT document FROM ' + self.repo_s + '.event_sequence_void_receipts '
                        'WHERE stream_id=%s AND account_type=%s AND account_id=%s AND event_seq=%s',
                        (stream_id,) + self.repo_scope + (event_id,))
            receipt = cur.fetchone()
            if receipt:
                if event is not None:
                    raise OrderError(409, 'EVIDENCE_JOURNAL_CONFLICT', 'original event and void receipt occupy the same sequence')
                event = void_event(repo_json(receipt[0]), dict(stream_id=stream_id, account_type=self.account_type,
                                   account_id=self.account_id, event_seq=event_id))
        return event

    def journal_source(self, stream_id, event_id, include_void_receipts=False):
        """Return immutable original/opt-in imported evidence, never current order state."""
        def read(cur):
            cur.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY')
            cur.execute("SELECT to_jsonb(r)->>'evidence_stream_id' FROM " + self.repo_s +
                        '.account_runtime r WHERE account_type=%s AND account_id=%s', self.repo_scope)
            marker = cur.fetchone()
            if not marker or marker[0] != stream_id:
                raise OrderError(409, 'EVIDENCE_STREAM_CHANGED', 'journal source stream differs')
            event = self.repo_journal_row(cur, stream_id, event_id, include_void_receipts)
            if event and event['type'] != VOID_EVENT_TYPE:
                event['data'] = public_order(event['data'])
            return event
        return self.repo_run(read)

    def evidence_marker(self):
        """HTTP thread bracketing marker, never called on QMT scheduler thread."""
        def read(cur):
            cur.execute("SELECT to_jsonb(r)->>'evidence_stream_id',event_seq,executor_epoch,executor_instance "
                        "FROM " + self.repo_s + ".account_runtime r WHERE account_type=%s AND account_id=%s", self.repo_scope)
            row = cur.fetchone()
            if not row or not row[0]:
                return None
            return dict(stream_id=row[0], high_watermark=row[1], executor_epoch=row[2],
                        executor_instance=row[3], observed_at=iso_datetime(), account_id=self.account_id,
                        account_type=self.account_type)
        return self.repo_run(read)

    def evidence_events(self, after=0, limit=100, checkpoint=None, recovery=False, include_void_receipts=False):
        """One read-only repeatable-read transaction; no QMT calls or writer locks."""
        def listing(cur):
            cur.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY')
            cur.execute("SELECT to_jsonb(r)->>'evidence_stream_id',event_seq,executor_epoch,executor_instance "
                        "FROM " + self.repo_s + ".account_runtime r WHERE account_type=%s AND account_id=%s", self.repo_scope)
            row = cur.fetchone()
            if not row or not row[0]:
                raise OrderError(503, 'EVIDENCE_SCHEMA_REQUIRED', 'optional evidence stream migration has not been applied')
            stream, current, epoch, instance = row
            high = checkpoint['high_watermark'] if checkpoint else current
            if checkpoint and (checkpoint['stream_id'] != stream or checkpoint['executor_epoch'] != epoch or
                               checkpoint['executor_instance'] != instance or checkpoint['account_id'] != self.account_id or
                               checkpoint['account_type'] != self.account_type):
                raise OrderError(409, 'EVIDENCE_STREAM_CHANGED', 'account, stream, or executor changed; restart evidence query')
            cur.execute('SELECT min(event_seq) FROM ' + self.repo_s +
                        '.order_events WHERE account_type=%s AND account_id=%s', self.repo_scope)
            retained = cur.fetchone()[0]
            retained = retained if retained is not None else current + 1
            voids_available = include_void_receipts and self.repo_void_available(cur)
            if voids_available:
                cur.execute('SELECT min(event_seq) FROM ' + self.repo_s + '.event_sequence_void_receipts '
                            'WHERE stream_id=%s AND account_type=%s AND account_id=%s', (stream,) + self.repo_scope)
                void_floor = cur.fetchone()[0]
                if void_floor is not None:
                    retained = min(retained, void_floor)
            tail = self.repo_journal_row(cur, stream, high, include_void_receipts, voids_available)
            anchor = fingerprint([tail['data'], tail['type'], tail['recorded_at']]) if tail else None
            if checkpoint and checkpoint['anchor'] != anchor:
                raise OrderError(409, 'EVIDENCE_ANCHOR_CHANGED', 'journal anchor changed or disappeared')
            cur.execute('SELECT event_seq,event_type,occurred_at,document FROM ' + self.repo_s +
                        '.order_events WHERE account_type=%s AND account_id=%s AND event_seq>%s AND event_seq<=%s '
                        'ORDER BY event_seq LIMIT %s', self.repo_scope + (after, high, limit + 1))
            bases = {}
            events = [dict(event_id=item[0], type=item[1], recorded_at=repo_timestamp(item[2]),
                           data=journal_unpack(self, cur, item[0], item[3], bases)) for item in cur.fetchall()]
            if voids_available:
                cur.execute('SELECT event_seq,document FROM ' + self.repo_s + '.event_sequence_void_receipts '
                            'WHERE stream_id=%s AND account_type=%s AND account_id=%s AND event_seq>%s AND event_seq<=%s '
                            'ORDER BY event_seq LIMIT %s', (stream,) + self.repo_scope + (after, high, limit + 1))
                for seq, payload in cur.fetchall():
                    events.append(void_event(repo_json(payload), dict(stream_id=stream, account_type=self.account_type,
                                             account_id=self.account_id, event_seq=seq)))
                events.sort(key=lambda item: item['event_id'])
                sequences = [item['event_id'] for item in events]
                if len(sequences) != len(set(sequences)):
                    raise OrderError(409, 'EVIDENCE_JOURNAL_CONFLICT', 'original event and void receipt occupy the same sequence')
            meta = dict(stream_id=stream, high_watermark=current, retained_from=retained,
                        executor_epoch=epoch, executor_instance=instance, account_id=self.account_id,
                        account_type=self.account_type)
            result = evidence_page(meta, events, after, high, limit)
            result['coverage']['sequence_kinds'] = ('ORIGINAL_OR_ATTESTED_VOID' if include_void_receipts else 'ORIGINAL_ONLY')
            result['anchor'] = anchor
            if recovery:
                cur.execute('SELECT document FROM ' + self.repo_s +
                            '.orders WHERE account_type=%s AND account_id=%s AND '
                            "(active OR reconcile_pending OR submission_status IN ('UNKNOWN','SUBMITTING') OR cancel_ready) "
                            'ORDER BY order_id LIMIT %s', self.repo_scope + (limit + 1,))
                pending = [repo_json(item[0]) for item in cur.fetchall()]
                result['pending_requests'] = [dict(order_id=item['order_id'], client_order_id=item['client_order_id'],
                    submission_status=item['submission_status'], order_version=item.get('version'),
                    cancel_requests=public_order(item).get('cancel_requests', []),
                    unresolved_attempts=[{key: attempt.get(key) for key in
                        ('attempt_id', 'kind', 'status', 'executor_epoch', 'cancel_request_id', 'target_id')}
                        for attempt in item.get('attempts', []) if attempt.get('status') in ('CALLING', 'UNKNOWN', 'RETURNED')])
                    for item in pending[:limit]]
                result['pending_truncated'] = len(pending) > limit
                result['pending_as_of_high_watermark'] = current
                result['pending_consistency'] = 'CURRENT_DATABASE_READ_SNAPSHOT'
            return result
        return self.repo_run(listing)

    def work_orders(self, limit=100):
        return self.list_orders(active=True, limit=limit)["orders"]

    def queued_orders(self, limit=10, cursor=None):
        def listing(cur):
            params = self.repo_scope
            after = ""
            if cursor:
                after = " AND order_id>%s"
                params += (str(cursor),)
            cur.execute("SELECT document FROM " + self.repo_s + ".orders WHERE account_type=%s AND account_id=%s "
                        "AND submission_status='QUEUED'" + after + " ORDER BY order_id LIMIT %s",
                        params + (max(1, min(int(limit), 1000)),))
            return [repo_json(row[0]) for row in cur.fetchall()]
        return self.repo_run(listing)

    def cancellation_orders(self, limit=100, cursor=None):
        def listing(cur):
            params = self.repo_scope
            after = ""
            if cursor:
                after = " AND order_id>%s"
                params += (str(cursor),)
            cur.execute("SELECT document FROM " + self.repo_s + ".orders WHERE account_type=%s AND account_id=%s "
                        "AND cancel_ready=true" + after + " ORDER BY order_id LIMIT %s",
                        params + (max(1, min(int(limit), 1000)),))
            return [repo_json(row[0]) for row in cur.fetchall()]
        return self.repo_run(listing)

    def reconcile_orders(self, limit=100, cursor=None, due_before=None):
        """候选只读页；cursor 为 (优先标志,最近尝试时间,order_id)。"""
        def listing(cur):
            params = self.repo_scope + (due_before or iso_datetime(),)
            after = ""
            if cursor:
                after = " AND (NOT reconcile_priority,COALESCE(last_reconcile_attempt_at,'epoch'::timestamptz),order_id)>(%s,%s::timestamptz,%s)"
                params += (not cursor[0], cursor[1] or repo_EPOCH, cursor[2])
            cur.execute("SELECT document FROM " + self.repo_s + ".orders WHERE account_type=%s AND account_id=%s "
                        "AND reconcile_pending=true AND reconcile_due_at<=%s" + after +
                        " ORDER BY reconcile_priority DESC,COALESCE(last_reconcile_attempt_at,'epoch'::timestamptz),order_id LIMIT %s",
                        params + (max(1, min(int(limit), 1000)),))
            return [repo_json(row[0]) for row in cur.fetchall()]
        return self.repo_run(listing)

    def reconcile_history_start(self):
        def read(cur):
            cur.execute("SELECT min(created_at) FROM " + self.repo_s + ".orders "
                        "WHERE account_type=%s AND account_id=%s AND reconcile_pending=true", self.repo_scope)
            value = cur.fetchone()[0]
            return iso_datetime(value) if value else None
        return self.repo_run(read)

    def begin_reconcile_batch(self, limit=100, round_id=None, cursor=None, interval_seconds=30):
        """同一轮只选一次订单，逐单记录尝试；后续批次共用外部 QMT 快照。"""
        if not round_id:
            raise ValueError("round_id is required")
        if isinstance(interval_seconds, bool) or not isinstance(interval_seconds, int) or not 1 <= interval_seconds <= 2147483647:
            raise ValueError("reconcile interval must be a positive integer")
        limit = max(1, min(int(limit), 1000))
        def begin(cur):
            params = self.repo_scope + (iso_datetime(), str(round_id))
            after = ""
            if cursor:
                after = " AND (NOT reconcile_priority,COALESCE(last_reconcile_attempt_at,'epoch'::timestamptz),order_id)>(%s,%s::timestamptz,%s)"
                params += (not cursor[0], cursor[1] or repo_EPOCH, cursor[2])
            cur.execute("SELECT order_id,document,last_reconcile_attempt_at,reconcile_priority FROM " + self.repo_s +
                        ".orders WHERE account_type=%s AND account_id=%s AND reconcile_pending=true "
                        "AND reconcile_due_at<=%s AND document->>'last_reconcile_round' IS DISTINCT FROM %s" + after +
                        " ORDER BY reconcile_priority DESC,COALESCE(last_reconcile_attempt_at,'epoch'::timestamptz),order_id LIMIT %s FOR UPDATE",
                        params + (limit + 1,))
            rows = cur.fetchall()
            selected = rows[:limit]
            stamp = iso_datetime()
            docs = []
            for order_id, raw, unused, priority in selected:
                doc = repo_json(raw)
                doc["last_reconcile_round"] = str(round_id)
                doc["reconcile_round_fact_version"] = int(doc.get("fact_version", 0))
                doc["last_reconcile_attempt_at"] = stamp
                # 选中的订单至少在本轮归并结束前不会再次进入首页。
                doc["reconcile_due_at"] = iso_datetime(utc_now() + timedelta(seconds=interval_seconds))
                doc["reconcile_priority"] = False
                self.repo_save(cur, doc, None, child_fields=(), bump_version=False)
                docs.append(doc)
            next_cursor = None
            if len(rows) > limit and selected:
                last = selected[-1]
                next_cursor = [last[3], iso_datetime(last[2]) if last[2] else None, last[0]]
            return {"orders": docs, "next_cursor": next_cursor, "has_more": len(rows) > limit}
        return self.repo_run(begin, mutation=True)

    def reconcile_round_batch(self, round_id, limit=100, cursor=None):
        """查询后按冻结轮次有界取单，携带查询前的逐单事实代次。"""
        limit = max(1, min(int(limit), 1000))
        def listing(cur):
            params = self.repo_scope + (str(round_id),)
            after = ""
            if cursor:
                after = " AND order_id>%s"
                params += (str(cursor),)
            cur.execute("SELECT document FROM " + self.repo_s + ".orders WHERE account_type=%s AND account_id=%s "
                        "AND reconcile_pending=true AND document->>'last_reconcile_round'=%s" + after + " ORDER BY order_id LIMIT %s",
                        params + (limit + 1,))
            docs = [repo_json(row[0]) for row in cur.fetchall()]
            return {"orders": docs[:limit], "next_cursor": docs[limit - 1]["order_id"] if len(docs) > limit else None,
                    "has_more": len(docs) > limit}
        return self.repo_run(listing)

    def finish_reconcile(self, order_id, expected_fact_version, complete, stamp=None, interval_seconds=30, restore_terminal=False, history_gap=False):
        """旧快照只能记录尝试，不能清除其后回报/缺口设下的门闩。"""
        if isinstance(interval_seconds, bool) or not isinstance(interval_seconds, int) or not 1 <= interval_seconds <= 2147483647:
            raise ValueError("reconcile interval must be a positive integer")
        def finish(cur):
            doc = self.repo_require(self.repo_load(cur, order_id, lock=True))
            if int(doc.get("fact_version", 0)) != int(expected_fact_version):
                return False
            before = copy_json(doc)
            if restore_terminal:
                if not restore_terminal_reconciliation(doc):
                    return False
            else:
                mark_reconciled(doc, complete=complete, now=stamp)
            if complete:
                doc.pop("reconcile_history_gap_count", None)
            elif history_gap:
                doc["reconcile_history_gap_count"] = int(doc.get("reconcile_history_gap_count", 0)) + 1
            doc["reconcile_due_at"] = iso_datetime(utc_now() + timedelta(seconds=interval_seconds))
            doc["reconcile_priority"] = False
            changed_children = tuple(field for field in repo_CHILD_TABLES.values()
                                     if before.get(field) != doc.get(field))
            event_type = ("RECONCILE_STATE_CHANGED" if repo_reconcile_state(before) != repo_reconcile_state(doc)
                          else None)
            noop_reconcile = (
                event_type is None
                and not changed_children
                and before.get("reconcile_pending") == doc.get("reconcile_pending")
                and before.get("reconciliation_complete") == doc.get("reconciliation_complete")
                and before.get("last_reconciled_at") == doc.get("last_reconciled_at")
                and before.get("sync_status") == doc.get("sync_status")
                and before.get("execution_status") == doc.get("execution_status")
                and before.get("reconcile_requested") == doc.get("reconcile_requested")
            )
            self.repo_save(cur, doc, event_type, child_fields=changed_children, bump_version=not noop_reconcile)
            return True
        return self.repo_run(finish, mutation=True)

    def mark_reconcile_gap(self, since, limit=100, cursor=None, startup=False):
        """按 order_id 有界重开进入过 QMT 的记录；任何覆盖缺口均保留已完整对账的终态。"""
        since = since if isinstance(since, str) else iso_datetime(since)
        limit = max(1, min(int(limit), 1000))
        def mark(cur):
            params = self.repo_scope
            after = ""
            if cursor:
                after = " AND order_id>%s"
                params += (str(cursor),)
            cur.execute("SELECT order_id,document FROM " + self.repo_s +
                        ".orders WHERE account_type=%s AND account_id=%s "
                        "AND (active=true OR reconcile_pending=true) "
                        "AND (submission_status NOT IN ('QUEUED','CANCELLED_LOCAL','EXPIRED','REJECTED') "
                        "OR document->'qmt_orders'<>'[]'::jsonb OR document->'qmt_tasks'<>'[]'::jsonb "
                        "OR document->'fills'<>'[]'::jsonb)" + after + " ORDER BY order_id LIMIT %s FOR UPDATE",
                        params + (limit + 1,))
            rows = cur.fetchall()
            marked = 0
            for order_id, raw in rows[:limit]:
                doc = repo_json(raw)
                if doc.get("last_reconcile_gap_since") == since:
                    continue
                if (doc.get("execution_status") in state_TERMINAL
                        and state_execution_finished(doc) and doc.get("last_reconciled_at")
                        and not doc.get("reconcile_pending") and not doc.get("reconcile_requested")
                        and not doc.get("unassociated_evidence")):
                    continue
                doc["last_reconcile_gap_since"] = since
                if (
                    doc.get("sync_status") == "INCOMPLETE"
                    and doc.get("reconcile_pending")
                    and (
                        doc.get("unassociated_evidence")
                        or (doc.get("reconcile_requested")
                            and int(doc.get("reconcile_history_gap_count", 0)) > 0)
                    )
                ):
                    self.repo_save(cur, doc, None, child_fields=(), bump_version=False)
                    continue
                doc["reconcile_requested"] = True
                self.repo_save(cur, doc, "RECONCILE_GAP")
                marked += 1
            has_more = len(rows) > limit
            return {"marked": marked, "next_cursor": rows[limit - 1][0] if has_more else None,
                    "has_more": has_more}
        return self.repo_run(mark, mutation=True)

    def repo_match(self, cur, kind, raw):
        identifiers = observation_identifiers(kind, raw)
        if identifiers.get("account_id") and str(identifiers["account_id"]) != self.account_id:
            return None
        remark = identifiers.get("remark")
        if remark:
            cur.execute("SELECT document FROM " + self.repo_s + ".orders WHERE account_type=%s AND account_id=%s AND remark=%s FOR UPDATE",
                        self.repo_scope + (str(remark),))
            row = cur.fetchone()
            if row:
                return repo_json(row[0])
        matches = {}
        if not observation_identity_valid(kind, raw, identifiers):
            # 无法归属的异常身份留在原始观察队列，不把数组等值传入 SQL 文本比较。
            return None
        for field, table in (("qmt_task_id", "qmt_tasks"), ("qmt_order_id", "qmt_orders")):
            value = identifiers.get(field)
            if value is None or str(value) in ("", "0", "-1"):
                continue
            sql = "SELECT DISTINCT order_id FROM " + self.repo_s + "." + table + \
                  " WHERE account_type=%s AND account_id=%s AND " + field + "=%s"
            params = self.repo_scope + (str(value),)
            for dimension in ("trading_day", "market"):
                if identifiers.get(dimension):
                    sql += " AND (" + dimension + " IS NULL OR " + dimension + "=%s)"
                    params += (str(identifiers[dimension]),)
            cur.execute(sql, params)
            for row in cur.fetchall():
                matches[row[0]] = True
        if len(matches) == 1:
            doc = self.repo_load(cur, next(iter(matches)), lock=True)
            if remark and str(remark) != doc["remark"]:
                return None
            return doc
        return None

    def repo_apply_pending(self, cur, limit=100):
        limit = max(1, min(int(limit), 1000))
        cur.execute("SELECT observation_id,kind,raw,source,observed_at FROM " + self.repo_s +
                    ".qmt_observations WHERE account_type=%s AND account_id=%s AND applied=false "
                    "AND observation_id>%s ORDER BY observation_id LIMIT %s",
                    self.repo_scope + (self.repo_pending_cursor, limit))
        rows = cur.fetchall()
        if not rows and self.repo_pending_cursor:
            self.repo_pending_cursor = 0
            cur.execute("SELECT observation_id,kind,raw,source,observed_at FROM " + self.repo_s +
                        ".qmt_observations WHERE account_type=%s AND account_id=%s AND applied=false "
                        "ORDER BY observation_id LIMIT %s", self.repo_scope + (limit,))
            rows = cur.fetchall()
        for row in rows:
            doc = self.repo_match(cur, row[1], repo_json(row[2]))
            if doc is None:
                continue
            before = json_text(doc)
            apply_observation(doc, row[1], repo_json(row[2]), row[3], observed_at=repo_timestamp(row[4]))
            if json_text(doc) != before:
                self.repo_save(cur, doc, "QMT_OBSERVATION", fact_source=row[3])
            cur.execute("UPDATE " + self.repo_s + ".qmt_observations SET order_id=%s,applied=true WHERE observation_id=%s",
                        (doc["order_id"], row[0]))
        if rows:
            self.repo_pending_cursor = rows[-1][0]
        return len(rows)

    def replay_pending_observations(self, limit=100):
        return self.repo_run(lambda cur: self.repo_apply_pending(cur, limit), mutation=True)

    @staticmethod
    def observation_dedup_hashes(kind, source, raw):
        legacy = fingerprint({"kind": kind, "source": source, "raw": raw})
        if isinstance(raw, dict) and "m_nOrderStrategyType" in raw:
            normalized = {k: v for k, v in raw.items() if k != "m_nOrderStrategyType"}
            return fingerprint({"kind": kind, "source": source, "raw": normalized}), legacy
        return legacy, legacy

    def ingest_observation(self, kind, raw, source="callback"):
        def ingest(cur):
            norm_hash, legacy_hash = self.observation_dedup_hashes(kind, source, raw)
            for candidate in ((norm_hash,) if norm_hash == legacy_hash else (norm_hash, legacy_hash)):
                cur.execute("SELECT order_id FROM " + self.repo_s + ".qmt_observations "
                            "WHERE account_type=%s AND account_id=%s AND observation_hash=%s", self.repo_scope + (candidate,))
                previous = cur.fetchone()
                if previous is not None:
                    return self.repo_load(cur, previous[0]) if previous[0] else None
            return self.repo_ingest_new_observation(cur, kind, raw, source, norm_hash)
        return self.repo_run(ingest, mutation=True)

    def ingest_observations(self, kind, raws, source="query"):
        """单批复用事务，原始哈希判重后仍按输入顺序保存新增事实。"""
        observations = [(*self.observation_dedup_hashes(kind, source, raw), raw) for raw in raws]
        if not observations:
            return 0
        def ingest(cur):
            candidates = list(dict.fromkeys(h for norm_h, legacy_h, _ in observations for h in (norm_h, legacy_h)))
            cur.execute("SELECT observation_hash FROM " + self.repo_s + ".qmt_observations "
                        "WHERE account_type=%s AND account_id=%s AND observation_hash=ANY(%s)",
                        self.repo_scope + (candidates,))
            seen = {row[0] for row in cur.fetchall()}
            inserted = 0
            for norm_hash, legacy_hash, raw in observations:
                if norm_hash in seen or legacy_hash in seen:
                    continue
                self.repo_ingest_new_observation(cur, kind, raw, source, norm_hash)
                seen.add(norm_hash)
                seen.add(legacy_hash)
                inserted += 1
            return inserted
        return self.repo_run(ingest, mutation=True)

    def repo_ingest_new_observation(self, cur, kind, raw, source, digest):
        stamp = iso_datetime()
        cur.execute("INSERT INTO " + self.repo_s + ".qmt_observations(account_type,account_id,kind,source,observed_at,raw,observation_hash) "
                    "VALUES(%s,%s,%s,%s,%s,%s::jsonb,%s) RETURNING observation_id",
                    self.repo_scope + (kind, source, stamp, json_text(raw), digest))
        obs_id = cur.fetchone()[0]
        doc = self.repo_match(cur, kind, raw)
        if doc is None:
            return None
        before = json_text(doc)
        identities_before = self.repo_qmt_identities(doc)
        apply_observation(doc, kind, raw, source, observed_at=stamp)
        if json_text(doc) != before:
            self.repo_save(cur, doc, "QMT_OBSERVATION", fact_source=source)
        cur.execute("UPDATE " + self.repo_s + ".qmt_observations SET order_id=%s,applied=true WHERE observation_id=%s",
                    (doc["order_id"], obs_id))
        # 外部回报不全扫历史积压；仅新增可关联身份时重放先到的子回报。
        if self.repo_qmt_identities(doc) != identities_before:
            self.repo_apply_pending(cur)
        return self.repo_load(cur, doc["order_id"])

    def repo_qmt_identities(self, doc):
        return {(field, str(row.get(field)), str(row.get("trading_day")), str(row.get("market")))
                for collection, field in (("qmt_orders", "qmt_order_id"), ("qmt_tasks", "qmt_task_id"))
                for row in doc.get(collection, [])}

    def recover(self, limit=100, cursor=None, authority=None):
        if authority is None:
            self.check_executor()
        limit = max(1, min(int(limit), 1000))
        def recovery(cur):
            if authority is not None:
                expected = (authority.get("instance_id"), authority.get("epoch")) if isinstance(authority, dict) else tuple(authority)
                cur.execute("SELECT executor_instance,executor_epoch FROM " + self.repo_s +
                            ".account_runtime WHERE account_type=%s AND account_id=%s", self.repo_scope)
                if tuple(cur.fetchone()) != expected:
                    raise OrderError(503, "EXECUTOR_LOCK_LOST", "executor epoch changed")
            params = self.repo_scope
            after = ""
            if cursor:
                after = " AND order_id>%s"
                params += (str(cursor),)
            cur.execute("SELECT document FROM " + self.repo_s + ".orders WHERE account_type=%s AND account_id=%s "
                        "AND (active=true OR reconcile_pending=true OR submission_status IN ('QUEUED','SUBMITTING'))"
                        + after + " ORDER BY order_id LIMIT %s FOR UPDATE", params + (limit + 1,))
            docs = [repo_json(row[0]) for row in cur.fetchall()]
            count = 0
            for doc in docs[:limit]:
                before = json_text(doc)
                submitting = doc["submission_status"] == "SUBMITTING"
                if (doc["submission_status"] == "QUEUED" and doc.get("order_type") == "BASKET"
                        and doc.get("resolved_request")):
                    # 崩溃可能发生在 set_basket 成功与阶段落库之间；先读回，再决定是否需要设置。
                    doc["preparation_stage"] = "BASKET_GET"
                    doc["preparation_complete"] = False
                    doc["basket_state"] = "PENDING"
                if submitting:
                    doc["submission_status"] = "UNKNOWN"
                    doc["sync_status"] = "PENDING"
                for attempt in doc.get("attempts", []):
                    is_cancel = attempt.get("kind") in ("CANCEL", "CANCEL_ORDER", "CANCEL_TASK")
                    if (is_cancel or submitting) and attempt.get("status") in ("CALLING", "RETURNED"):
                        attempt["status"] = "UNKNOWN"
                        if is_cancel:
                            doc["cancel_status"] = "UNKNOWN"
                recompute_order(doc)
                if json_text(doc) != before:
                    self.repo_save(cur, doc, "EXECUTOR_RECOVERY")
                    count += 1
            self.repo_apply_pending(cur)
            has_more = len(docs) > limit
            return {"recovered": count, "next_cursor": docs[limit - 1]["order_id"] if has_more else None,
                    "has_more": has_more}
        return self.repo_run(recovery, mutation=True)

    def lookup_observations(self, order_id, include_unassociated=False):
        def lookup(cur):
            doc = self.repo_require(self.repo_load(cur, order_id))
            predicate = "(order_id=%s OR order_id IS NULL)" if include_unassociated else "order_id=%s"
            cur.execute("SELECT observation_id,kind,raw,source,observed_at,applied,order_id FROM " + self.repo_s +
                        ".qmt_observations WHERE account_type=%s AND account_id=%s AND " + predicate + " ORDER BY observation_id",
                        self.repo_scope + (order_id,))
            result = []
            members = {(item["symbol"], item["side"]) for item in doc["items"]}
            for row in cur.fetchall():
                raw = repo_json(row[2])
                ids = observation_identifiers(row[1], raw)
                if row[6] is None:
                    if (ids.get("symbol"), ids.get("side")) not in members:
                        continue
                    if ids.get("remark") and str(ids["remark"]) != doc["remark"]:
                        continue
                    if ids.get("account_id") and str(ids["account_id"]) != self.account_id:
                        continue
                result.append({"observation_id": row[0], "kind": row[1], "raw": raw, "source": row[3],
                               "observed_at": repo_timestamp(row[4]), "applied": row[5], "order_id": row[6]})
            return result
        return self.repo_run(lookup)

    def manual_associate(self, order_id, observation_ids, expected_version, audit):
        if not isinstance(audit, dict) or any(not audit.get(key) for key in ("reason", "operator", "evidence")):
            raise OrderError(400, "MANUAL_AUDIT_REQUIRED", "reason, operator and positive evidence are required")
        if not isinstance(observation_ids, (list, tuple)) or not observation_ids:
            raise OrderError(400, "INVALID_OBSERVATIONS", "select persisted QMT observations")
        if any(isinstance(value, bool) or not isinstance(value, int) or value <= 0 for value in observation_ids):
            raise OrderError(400, "INVALID_OBSERVATIONS", "observation IDs must be positive integers")
        selected = sorted(set(observation_ids))
        if len(selected) != len(observation_ids):
            raise OrderError(400, "INVALID_OBSERVATIONS", "observation IDs must be unique")
        def associate(cur):
            doc = self.repo_require(self.repo_load(cur, order_id, lock=True))
            if doc["version"] != expected_version:
                raise OrderError(409, "ORDER_VERSION_CONFLICT", "order changed; inspect current facts")
            if doc["submission_status"] != "UNKNOWN":
                raise OrderError(409, "ORDER_NOT_UNKNOWN", "manual association requires UNKNOWN submission")
            members = {(row["symbol"], row["side"]) for row in doc["items"]}
            observations, qmt_orders, qmt_tasks = [], set(), set()
            for observation_id in selected:
                cur.execute("SELECT kind,raw,source,observed_at,order_id FROM " + self.repo_s +
                            ".qmt_observations WHERE account_type=%s AND account_id=%s AND observation_id=%s FOR UPDATE",
                            self.repo_scope + (observation_id,))
                row = cur.fetchone()
                if row is None:
                    raise OrderError(404, "OBSERVATION_NOT_FOUND", "observation is not in this account")
                kind, raw, source, observed_at, associated_order = row
                raw = repo_json(raw)
                ids = observation_identifiers(kind, raw)
                if associated_order is not None and associated_order != order_id:
                    raise OrderError(409, "OBSERVATION_CONFLICT", "observation already belongs to another order")
                if ids.get("account_id") and str(ids["account_id"]) != self.account_id:
                    raise OrderError(409, "OBSERVATION_CONFLICT", "observation account differs")
                if ids.get("remark") and str(ids["remark"]) != doc["remark"]:
                    raise OrderError(409, "OBSERVATION_CONFLICT", "observation remark contradicts target order")
                if not ids.get("remark"):
                    evidence = audit.get("evidence")
                    attribution = evidence.get("manual_attribution") if isinstance(evidence, dict) else None
                    attributed_ids = attribution.get("observation_ids") if isinstance(attribution, dict) else None
                    if (not isinstance(attribution, dict) or attribution.get("order_id") != order_id
                            or attribution.get("account_id") != self.account_id
                            or not isinstance(attributed_ids, list)
                            or any(type(value) is not int for value in attributed_ids)
                            or sorted(attributed_ids) != selected
                            or not isinstance(attribution.get("basis"), str) or len(attribution["basis"].strip()) < 20):
                        raise OrderError(409, "MANUAL_ATTRIBUTION_REQUIRED", "missing remark requires explicit order/account/observations and attribution basis")
                if (ids.get("symbol"), ids.get("side")) not in members:
                    raise OrderError(409, "OBSERVATION_CONFLICT", "observation symbol and side do not match an order item")
                if kind not in ("order", "task", "deal") or not (ids.get("qmt_order_id") or ids.get("qmt_task_id")):
                    raise OrderError(409, "OBSERVATION_CONFLICT", "observation has no positive QMT identity")
                for field, table, found in (("qmt_order_id", "qmt_orders", qmt_orders),
                                            ("qmt_task_id", "qmt_tasks", qmt_tasks)):
                    if not ids.get(field):
                        continue
                    found.add(str(ids[field]))
                    sql = "SELECT 1 FROM " + self.repo_s + "." + table + \
                          " WHERE account_type=%s AND account_id=%s AND order_id<>%s AND document->>%s=%s"
                    params = self.repo_scope + (order_id, field, str(ids[field]))
                    for dimension in ("trading_day", "market"):
                        if ids.get(dimension):
                            sql += " AND (document->>%s IS NULL OR document->>%s=%s)"
                            params += (dimension, dimension, str(ids[dimension]))
                    cur.execute(sql + " LIMIT 1", params)
                    if cur.fetchone() is not None:
                        raise OrderError(409, "QMT_ID_CONFLICT", "QMT identity already belongs to another order")
                observations.append((observation_id, kind, raw, source, repo_timestamp(observed_at)))
            for key, actual in (("qmt_order_ids", qmt_orders), ("qmt_task_ids", qmt_tasks)):
                if key in audit and {str(value) for value in audit[key]} != actual:
                    raise OrderError(409, "QMT_ID_CONFLICT", "supplied QMT identities differ from selected observations")
            # 核验全部证据后才归并；原始记录保持不变，人工凭据单独追加审计。
            for observation_id, kind, raw, source, observed_at in observations:
                apply_observation(doc, kind, raw, source, observed_at=observed_at)
                cur.execute("UPDATE " + self.repo_s + ".qmt_observations SET order_id=%s,applied=true WHERE observation_id=%s",
                            (order_id, observation_id))
            if doc["submission_status"] != "CONFIRMED":
                raise OrderError(409, "INSUFFICIENT_QMT_EVIDENCE", "selected facts do not confirm submission")
            entry = copy_json(audit)
            entry.update(expected_version=expected_version, resolution="observed", observation_ids=selected,
                         qmt_order_ids=sorted(qmt_orders), qmt_task_ids=sorted(qmt_tasks),
                         before_submission_status="UNKNOWN", after_submission_status=doc["submission_status"], at=iso_datetime())
            manual_resolution_notice(self, cur, doc, entry)
            doc.setdefault("manual_resolutions", []).append(entry)
            doc["resolution"] = "OBSERVED"
            doc["reconcile_requested"] = True
            self.repo_save(cur, doc, "MANUAL_UNKNOWN_RESOLUTION")
            self.repo_apply_pending(cur)
            return self.repo_load(cur, order_id)
        return self.repo_run(associate, mutation=True)
