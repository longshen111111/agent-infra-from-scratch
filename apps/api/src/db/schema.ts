import type { Pool } from 'pg';

/**
 * 模块 3 / 模块 5 / 模块 6：八表 PostgreSQL 持久化 Schema（方案 3 —— 真正的 O(N) 增量存储）
 *
 * 1. runs               — 任务权威父表（行锁锚点 FOR UPDATE + 崩溃恢复扫描索引）
 * 2. run_events         — 纯 Append-Only SSE 进度流与审计账本（UNIQUE(run_id, seq)）
 * 3. run_messages       — 纯 Append-Only 对话历史表（UNIQUE(run_id, msg_seq)，消除 O(N^2) 写放大）
 * 4. checkpoints        — 轻量级步骤书签表（UNIQUE(run_id, step)，仅存 last_msg_seq 与控制面状态）
 * 5. action_drafts      — 事务型本地副作用表（UNIQUE(idempotency_key) + ON CONFLICT DO NOTHING）
 * 6. side_effects       — 非事务外部工具幂等账本（Write-Ahead in_progress -> succeeded/failed）
 * 7. run_approvals      — 人工审批单表（UNIQUE(run_id, step, tool_call_id) + 超时扫描部分索引）
 * 8. sandbox_executions — 沙箱工具脱敏执行审计表（按 (run_id, started_at ASC, seq_id ASC) 有序查询）
 */
export const MODULE_3_SCHEMA_SQL = `
CREATE TABLE IF NOT EXISTS runs (
  run_id        TEXT PRIMARY KEY,
  status        TEXT NOT NULL CONSTRAINT runs_status_check CHECK (status IN ('queued', 'running', 'waiting_approval', 'cancelling', 'cancelled', 'completed', 'failed')),
  user_prompt   TEXT NOT NULL,
  system_prompt TEXT,
  budget_json   JSONB,
  last_seq      INTEGER NOT NULL DEFAULT 0,
  step_count    INTEGER NOT NULL DEFAULT 0,
  usage_json    JSONB,
  report_json   JSONB,
  stop_reason   TEXT,
  error_message TEXT,
  created_at          TIMESTAMPTZ NOT NULL,
  updated_at          TIMESTAMPTZ NOT NULL,
  started_at          TIMESTAMPTZ,
  finished_at         TIMESTAMPTZ,
  lease_owner         TEXT,
  lease_expires_at    TIMESTAMPTZ,
  fencing_token       BIGINT NOT NULL DEFAULT 0,
  attempt_count       INTEGER NOT NULL DEFAULT 0,
  max_attempts        INTEGER NOT NULL DEFAULT 3,
  next_attempt_at     TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  approval_timeout_ms INTEGER
);

ALTER TABLE runs ADD COLUMN IF NOT EXISTS lease_owner TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS lease_expires_at TIMESTAMPTZ;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS fencing_token BIGINT NOT NULL DEFAULT 0;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS attempt_count INTEGER NOT NULL DEFAULT 0;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS max_attempts INTEGER NOT NULL DEFAULT 3;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp();
ALTER TABLE runs ADD COLUMN IF NOT EXISTS approval_timeout_ms INTEGER;

DO $$
DECLARE
  c RECORD;
BEGIN
  FOR c IN
    SELECT conname
    FROM pg_constraint
    WHERE conrelid = 'runs'::regclass
      AND contype = 'c'
      AND pg_get_constraintdef(oid) ~ '\\mstatus\\M'
      AND pg_get_constraintdef(oid) NOT LIKE '%waiting_approval%'
  LOOP
    EXECUTE format('ALTER TABLE runs DROP CONSTRAINT %I', c.conname);
  END LOOP;

  IF NOT EXISTS (
    SELECT 1
    FROM pg_constraint
    WHERE conrelid = 'runs'::regclass
      AND contype = 'c'
      AND conname = 'runs_status_check'
      AND pg_get_constraintdef(oid) LIKE '%waiting_approval%'
  ) THEN
    ALTER TABLE runs DROP CONSTRAINT IF EXISTS runs_status_check;
    ALTER TABLE runs ADD CONSTRAINT runs_status_check
      CHECK (status IN ('queued', 'running', 'waiting_approval', 'cancelling', 'cancelled', 'completed', 'failed'));
  END IF;
END $$;

CREATE INDEX IF NOT EXISTS idx_runs_status_updated
  ON runs (status, updated_at);

CREATE INDEX IF NOT EXISTS idx_runs_claimable_queued
  ON runs (next_attempt_at ASC, created_at ASC)
  WHERE status = 'queued';

CREATE INDEX IF NOT EXISTS idx_runs_running_lease
  ON runs (lease_expires_at ASC)
  WHERE status = 'running' AND lease_expires_at IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_runs_cancelling_lease
  ON runs (lease_expires_at ASC)
  WHERE status = 'cancelling' AND lease_expires_at IS NOT NULL;

CREATE TABLE IF NOT EXISTS run_events (
  id           BIGSERIAL PRIMARY KEY,
  run_id       TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
  seq          INTEGER NOT NULL,
  type         TEXT NOT NULL,
  payload_json JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at   TIMESTAMPTZ NOT NULL,
  CONSTRAINT uq_run_events_run_seq UNIQUE (run_id, seq)
);

CREATE INDEX IF NOT EXISTS idx_run_events_run_seq
  ON run_events (run_id, seq);

CREATE TABLE IF NOT EXISTS run_messages (
  id           BIGSERIAL PRIMARY KEY,
  run_id       TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
  msg_seq      INTEGER NOT NULL,
  role         TEXT NOT NULL,
  message_json JSONB NOT NULL,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  CONSTRAINT uq_run_messages_run_seq UNIQUE (run_id, msg_seq)
);

CREATE INDEX IF NOT EXISTS idx_run_messages_run_seq
  ON run_messages (run_id, msg_seq);

CREATE TABLE IF NOT EXISTS checkpoints (
  id                         BIGSERIAL PRIMARY KEY,
  run_id                     TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
  step                       INTEGER NOT NULL,
  last_msg_seq               INTEGER NOT NULL,
  usage_json                 JSONB NOT NULL,
  observed_log_lines_json    JSONB NOT NULL,
  call_signature_counts_json JSONB NOT NULL,
  pending_approval_json      JSONB,
  created_at                 TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  CONSTRAINT uq_checkpoints_run_step UNIQUE (run_id, step)
);

ALTER TABLE checkpoints ADD COLUMN IF NOT EXISTS pending_approval_json JSONB;

CREATE INDEX IF NOT EXISTS idx_checkpoints_run_step_desc
  ON checkpoints (run_id, step DESC);

CREATE TABLE IF NOT EXISTS action_drafts (
  draft_id        TEXT PRIMARY KEY,
  run_id          TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
  idempotency_key TEXT NOT NULL,
  tenant_id       TEXT NOT NULL,
  service         TEXT NOT NULL,
  action_type     TEXT NOT NULL,
  summary         TEXT NOT NULL,
  payload_json    JSONB NOT NULL,
  status          TEXT NOT NULL DEFAULT 'pending_approval',
  created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  CONSTRAINT uq_action_drafts_idempotency_key UNIQUE (idempotency_key)
);

CREATE INDEX IF NOT EXISTS idx_action_drafts_run_id
  ON action_drafts (run_id);

CREATE TABLE IF NOT EXISTS side_effects (
  idempotency_key      TEXT PRIMARY KEY,
  run_id               TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
  tool_name            TEXT NOT NULL,
  status               TEXT NOT NULL CHECK (status IN ('in_progress', 'succeeded', 'failed')),
  request_payload_json JSONB NOT NULL,
  result_json          JSONB,
  error_message        TEXT,
  created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_side_effects_run_id
  ON side_effects (run_id);

CREATE TABLE IF NOT EXISTS run_approvals (
  approval_id              TEXT PRIMARY KEY,
  run_id                   TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
  step                     INTEGER NOT NULL,
  tool_call_id             TEXT NOT NULL,
  tool_name                TEXT NOT NULL,
  arguments_json           JSONB NOT NULL,
  status                   TEXT NOT NULL CHECK (status IN ('pending', 'approved', 'rejected', 'cancelled', 'expired')),
  decision_idempotency_key TEXT,
  decided_by               TEXT,
  decision_comment         TEXT,
  expires_at               TIMESTAMPTZ,
  created_at               TIMESTAMPTZ NOT NULL,
  decided_at               TIMESTAMPTZ,
  CONSTRAINT uq_run_approvals_run_step_tool UNIQUE (run_id, step, tool_call_id)
);

CREATE INDEX IF NOT EXISTS idx_run_approvals_pending_expires
  ON run_approvals (expires_at ASC)
  WHERE status = 'pending' AND expires_at IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_run_approvals_run_id
  ON run_approvals (run_id, created_at ASC);

CREATE TABLE IF NOT EXISTS sandbox_executions (
  seq_id              BIGSERIAL NOT NULL,
  execution_id        TEXT PRIMARY KEY,
  run_id              TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
  step                INTEGER NOT NULL,
  tool_call_id        TEXT NOT NULL,
  tool_name           TEXT NOT NULL,
  backend             TEXT NOT NULL,
  status              TEXT NOT NULL CHECK (status IN ('success', 'timeout', 'killed', 'policy_violation', 'output_limit', 'aborted', 'error')),
  duration_ms         INTEGER NOT NULL,
  exit_code           INTEGER,
  signal              TEXT,
  killed_process_tree BOOLEAN NOT NULL DEFAULT FALSE,
  output_bytes        INTEGER NOT NULL DEFAULT 0,
  policy_json         JSONB NOT NULL,
  error_code          TEXT,
  violation_detail    TEXT,
  started_at          TIMESTAMPTZ NOT NULL,
  finished_at         TIMESTAMPTZ NOT NULL,
  created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_sandbox_executions_run_order
  ON sandbox_executions (run_id, started_at ASC, seq_id ASC);
`;

export async function ensureSchema(pool: Pool): Promise<void> {
  await pool.query(MODULE_3_SCHEMA_SQL);
}

export async function truncateAllTables(pool: Pool): Promise<void> {
  await pool.query(`
    TRUNCATE TABLE
      sandbox_executions,
      run_approvals,
      side_effects,
      action_drafts,
      checkpoints,
      run_messages,
      run_events,
      runs
    RESTART IDENTITY CASCADE;
  `);
}
