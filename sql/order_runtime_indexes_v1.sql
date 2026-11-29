-- Online additive partial indexes for existing schema v5/v6 databases.
-- Execute outside a transaction block (autocommit) so CREATE INDEX CONCURRENTLY succeeds without blocking writes.
CREATE INDEX CONCURRENTLY IF NOT EXISTS order_active_v1
 ON "qmt_order".orders(account_type,account_id,order_id)
 WHERE active;
CREATE INDEX CONCURRENTLY IF NOT EXISTS order_unknown_v1
 ON "qmt_order".orders(account_type,account_id)
 WHERE submission_status='UNKNOWN';
CREATE INDEX CONCURRENTLY IF NOT EXISTS order_reconcile_round_v1
 ON "qmt_order".orders(account_type,account_id,(document->>'last_reconcile_round'),order_id)
 WHERE reconcile_pending;
CREATE INDEX CONCURRENTLY IF NOT EXISTS qmt_observations_unapplied_v1
 ON "qmt_order".qmt_observations(account_type,account_id,observation_id)
 WHERE NOT applied;
CREATE INDEX CONCURRENTLY IF NOT EXISTS qmt_observations_order_v1
 ON "qmt_order".qmt_observations(account_type,account_id,order_id,observation_id)
 WHERE order_id IS NOT NULL;
