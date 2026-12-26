import type { Pool } from 'pg';

/**
 * 模块 3 / 模块 5 / 模块 6 / 模块 7 / 模块 8：十六表 PostgreSQL 持久化 Schema（方案 3 —— 真正的 O(N) 增量存储）
 *
 * 1. runs               — 任务权威父表（行锁锚点 FOR UPDATE + 多租户公平调度索引）
 * 2. run_events         — 纯 Append-Only SSE 进度流与审计账本（UNIQUE(run_id, seq)）
 * 3. run_messages       — 纯 Append-Only 对话历史表（UNIQUE(run_id, msg_seq)，消除 O(N^2) 写放大）
 * 4. checkpoints        — 轻量级步骤书签表（UNIQUE(run_id, step)，仅存 last_msg_seq 与控制面状态）
 * 5. action_drafts      — 事务型本地副作用表（UNIQUE(idempotency_key) + ON CONFLICT DO NOTHING）
 * 6. side_effects       — 非事务外部工具幂等账本（Write-Ahead in_progress -> succeeded/failed）
 * 7. run_approvals      — 人工审批单表（UNIQUE(run_id, step, tool_call_id) + 超时扫描部分索引）
 * 8. sandbox_executions — 沙箱工具脱敏执行审计表（按 (run_id, started_at ASC, seq_id ASC) 有序查询）
 * 9. threads            — 多轮会话容器表（active_run_id 串行互斥与滚动摘要状态）
 * 10. thread_turns      — 多轮会话轮次表（UNIQUE(thread_id, turn_seq) 与 UNIQUE(run_id)）
 * 11. memory_items      — 长期记忆表（embedding_json + tsvector GIN + tenant 级 idempotency 部分唯一索引）
 * 12. run_compactions   — 单 Run 压缩水位锚点表（崩溃/HITL 恢复前缀复用）
 * 13. tenants           — 多租户配置、状态与配额治理表
 * 14. tenant_api_keys   — 租户 API Key SHA-256 哈希与实时吊销表
 * 15. tool_policies     — 租户级声明式 FGA/ABAC 工具策略表
 * 16. authz_audit_logs  — 脱敏鉴权与工具策略裁决审计表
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
  approval_timeout_ms INTEGER,
  tenant_id           TEXT NOT NULL DEFAULT 'default',
  priority            INTEGER NOT NULL DEFAULT 0,
  principal_json      JSONB
);

ALTER TABLE runs ADD COLUMN IF NOT EXISTS lease_owner TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS lease_expires_at TIMESTAMPTZ;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS fencing_token BIGINT NOT NULL DEFAULT 0;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS attempt_count INTEGER NOT NULL DEFAULT 0;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS max_attempts INTEGER NOT NULL DEFAULT 3;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp();
ALTER TABLE runs ADD COLUMN IF NOT EXISTS approval_timeout_ms INTEGER;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default';
ALTER TABLE runs ADD COLUMN IF NOT EXISTS priority INTEGER NOT NULL DEFAULT 0;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS principal_json JSONB;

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

CREATE INDEX IF NOT EXISTS idx_runs_tenant_status_created
  ON runs (tenant_id, status, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_runs_tenant_created
  ON runs (tenant_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_runs_claimable_fair
  ON runs (tenant_id, priority DESC, next_attempt_at ASC, created_at ASC)
  WHERE status = 'queued';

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
  tenant_id                TEXT NOT NULL DEFAULT 'default',
  CONSTRAINT uq_run_approvals_run_step_tool UNIQUE (run_id, step, tool_call_id)
);

ALTER TABLE run_approvals ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default';

CREATE INDEX IF NOT EXISTS idx_run_approvals_pending_expires
  ON run_approvals (expires_at ASC)
  WHERE status = 'pending' AND expires_at IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_run_approvals_run_id
  ON run_approvals (run_id, created_at ASC);

CREATE INDEX IF NOT EXISTS idx_run_approvals_tenant_run
  ON run_approvals (tenant_id, run_id, created_at ASC);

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
  created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  tenant_id           TEXT NOT NULL DEFAULT 'default'
);

ALTER TABLE sandbox_executions ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default';

CREATE INDEX IF NOT EXISTS idx_sandbox_executions_run_order
  ON sandbox_executions (run_id, started_at ASC, seq_id ASC);

CREATE INDEX IF NOT EXISTS idx_sandbox_executions_tenant_run
  ON sandbox_executions (tenant_id, run_id, started_at ASC, seq_id ASC);

CREATE TABLE IF NOT EXISTS threads (
  thread_id                TEXT PRIMARY KEY,
  resource_id              TEXT NOT NULL,
  title                    TEXT,
  status                   TEXT NOT NULL CHECK (status IN ('active', 'archived')),
  active_run_id            TEXT REFERENCES runs(run_id) ON DELETE SET NULL,
  summary_text             TEXT,
  summary_through_turn_seq INTEGER NOT NULL DEFAULT 0,
  summary_status           TEXT NOT NULL DEFAULT 'idle' CHECK (summary_status IN ('idle', 'running', 'failed')),
  summary_error            TEXT,
  turn_count               INTEGER NOT NULL DEFAULT 0,
  metadata_json            JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at               TIMESTAMPTZ NOT NULL,
  updated_at               TIMESTAMPTZ NOT NULL,
  tenant_id                TEXT NOT NULL DEFAULT 'default'
);

ALTER TABLE threads ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default';

CREATE INDEX IF NOT EXISTS idx_threads_resource_updated
  ON threads (resource_id, updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_threads_tenant_resource_updated
  ON threads (tenant_id, resource_id, updated_at DESC);

CREATE TABLE IF NOT EXISTS thread_turns (
  seq_id            BIGSERIAL NOT NULL,
  thread_id         TEXT NOT NULL REFERENCES threads(thread_id) ON DELETE CASCADE,
  turn_seq          INTEGER NOT NULL,
  run_id            TEXT NOT NULL UNIQUE REFERENCES runs(run_id) ON DELETE CASCADE,
  user_prompt       TEXT NOT NULL,
  assistant_summary TEXT,
  report_json       JSONB,
  status            TEXT NOT NULL CHECK (status IN ('running', 'completed', 'failed', 'cancelled')),
  created_at        TIMESTAMPTZ NOT NULL,
  completed_at      TIMESTAMPTZ,
  CONSTRAINT uq_thread_turns_thread_seq UNIQUE (thread_id, turn_seq)
);

CREATE INDEX IF NOT EXISTS idx_thread_turns_thread_seq
  ON thread_turns (thread_id, turn_seq ASC);

CREATE TABLE IF NOT EXISTS memory_items (
  seq_id          BIGSERIAL NOT NULL,
  memory_id       TEXT PRIMARY KEY,
  resource_id     TEXT NOT NULL,
  thread_id       TEXT REFERENCES threads(thread_id) ON DELETE SET NULL,
  source_run_id   TEXT REFERENCES runs(run_id) ON DELETE SET NULL,
  kind            TEXT NOT NULL CHECK (kind IN ('episodic', 'semantic', 'summary')),
  content         TEXT NOT NULL,
  content_tsv     TSVECTOR GENERATED ALWAYS AS (to_tsvector('simple', content)) STORED,
  embedding_json  JSONB NOT NULL,
  embedding_dim   INTEGER NOT NULL,
  importance      DOUBLE PRECISION NOT NULL DEFAULT 0.5 CHECK (importance >= 0 AND importance <= 1),
  idempotency_key TEXT,
  created_at      TIMESTAMPTZ NOT NULL,
  updated_at      TIMESTAMPTZ NOT NULL,
  expires_at      TIMESTAMPTZ,
  tenant_id       TEXT NOT NULL DEFAULT 'default'
);

ALTER TABLE memory_items ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default';

DROP INDEX IF EXISTS uq_memory_items_resource_idempotency;

CREATE UNIQUE INDEX IF NOT EXISTS uq_memory_items_tenant_resource_idempotency
  ON memory_items (tenant_id, resource_id, idempotency_key)
  WHERE idempotency_key IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_memory_items_resource_created
  ON memory_items (resource_id, created_at DESC, seq_id DESC);

CREATE INDEX IF NOT EXISTS idx_memory_items_tenant_resource_created
  ON memory_items (tenant_id, resource_id, created_at DESC, seq_id DESC);

CREATE INDEX IF NOT EXISTS idx_memory_items_content_tsv
  ON memory_items USING GIN (content_tsv);

CREATE TABLE IF NOT EXISTS run_compactions (
  run_id                     TEXT PRIMARY KEY REFERENCES runs(run_id) ON DELETE CASCADE,
  compacted_through_msg_index INTEGER NOT NULL CHECK (compacted_through_msg_index >= 1),
  summary_text               TEXT NOT NULL,
  updated_at                 TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS tenants (
  tenant_id           TEXT PRIMARY KEY,
  name                TEXT,
  status              TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'suspended')),
  max_concurrent_runs INTEGER NOT NULL DEFAULT 4 CHECK (max_concurrent_runs >= 1),
  max_queued_runs     INTEGER NOT NULL DEFAULT 100 CHECK (max_queued_runs >= 1),
  max_runs_per_minute INTEGER NOT NULL DEFAULT 60 CHECK (max_runs_per_minute >= 1),
  max_priority        INTEGER NOT NULL DEFAULT 10 CHECK (max_priority >= 0 AND max_priority <= 100),
  default_priority    INTEGER NOT NULL DEFAULT 0 CHECK (default_priority >= 0 AND default_priority <= 100),
  scheduling_weight   INTEGER NOT NULL DEFAULT 1 CHECK (scheduling_weight >= 1 AND scheduling_weight <= 100),
  daily_token_quota   BIGINT CHECK (daily_token_quota IS NULL OR daily_token_quota >= 1),
  created_at          TIMESTAMPTZ NOT NULL,
  updated_at          TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS tenant_api_keys (
  key_id          TEXT PRIMARY KEY,
  tenant_id       TEXT NOT NULL REFERENCES tenants(tenant_id) ON DELETE CASCADE,
  key_prefix      TEXT NOT NULL,
  key_hash        TEXT NOT NULL UNIQUE,
  subject_id      TEXT NOT NULL,
  roles_json      JSONB NOT NULL,
  attributes_json JSONB NOT NULL DEFAULT '{}'::jsonb,
  status          TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'revoked')),
  expires_at      TIMESTAMPTZ,
  created_at      TIMESTAMPTZ NOT NULL,
  revoked_at      TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_tenant_api_keys_tenant_created
  ON tenant_api_keys (tenant_id, created_at DESC);

CREATE TABLE IF NOT EXISTS tool_policies (
  policy_id           TEXT PRIMARY KEY,
  tenant_id           TEXT NOT NULL REFERENCES tenants(tenant_id) ON DELETE CASCADE,
  name                TEXT NOT NULL,
  effect              TEXT NOT NULL CHECK (effect IN ('allow', 'deny', 'require_approval')),
  priority            INTEGER NOT NULL DEFAULT 0,
  roles_json          JSONB,
  subjects_json       JSONB,
  tool_patterns_json  JSONB NOT NULL,
  arg_conditions_json JSONB,
  enabled             BOOLEAN NOT NULL DEFAULT TRUE,
  created_at          TIMESTAMPTZ NOT NULL,
  updated_at          TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_tool_policies_tenant_enabled
  ON tool_policies (tenant_id, enabled, priority DESC, policy_id ASC);

CREATE TABLE IF NOT EXISTS authz_audit_logs (
  seq_id            BIGSERIAL NOT NULL,
  audit_id          TEXT PRIMARY KEY,
  tenant_id         TEXT NOT NULL,
  run_id            TEXT REFERENCES runs(run_id) ON DELETE CASCADE,
  step              INTEGER,
  tool_call_id      TEXT,
  subject_id        TEXT NOT NULL,
  roles_json        JSONB NOT NULL,
  action            TEXT NOT NULL,
  resource          TEXT NOT NULL,
  decision          TEXT NOT NULL CHECK (decision IN ('allow', 'deny', 'require_approval')),
  matched_policy_id TEXT,
  reason            TEXT NOT NULL,
  created_at        TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX IF NOT EXISTS idx_authz_audit_logs_run_order
  ON authz_audit_logs (tenant_id, run_id, created_at ASC, seq_id ASC);
`;

export async function ensureSchema(pool: Pool): Promise<void> {
  await pool.query(MODULE_3_SCHEMA_SQL);
}

export async function truncateAllTables(pool: Pool): Promise<void> {
  await pool.query(`
    TRUNCATE TABLE
      authz_audit_logs,
      tool_policies,
      tenant_api_keys,
      tenants,
      run_compactions,
      memory_items,
      thread_turns,
      threads,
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
