import crypto from 'node:crypto';
import { Pool } from 'pg';
import { afterEach, describe, expect, it } from 'vitest';
import { ensureSchema, truncateAllTables } from './db/schema.js';

const DATABASE_URL =
  process.env.TEST_DATABASE_URL ??
  process.env.DATABASE_URL ??
  'postgresql://agent_infra:agent_infra_dev@127.0.0.1:5432/agent_infra';

const LEGACY_12_TABLE_SCHEMA_SQL = `
CREATE TABLE runs (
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

CREATE TABLE run_events (
  id           BIGSERIAL PRIMARY KEY,
  run_id       TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
  seq          INTEGER NOT NULL,
  type         TEXT NOT NULL,
  payload_json JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at   TIMESTAMPTZ NOT NULL,
  CONSTRAINT uq_run_events_run_seq UNIQUE (run_id, seq)
);

CREATE TABLE run_messages (
  id           BIGSERIAL PRIMARY KEY,
  run_id       TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
  msg_seq      INTEGER NOT NULL,
  role         TEXT NOT NULL,
  message_json JSONB NOT NULL,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  CONSTRAINT uq_run_messages_run_seq UNIQUE (run_id, msg_seq)
);

CREATE TABLE checkpoints (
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

CREATE TABLE action_drafts (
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

CREATE TABLE side_effects (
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

CREATE TABLE run_approvals (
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

CREATE TABLE sandbox_executions (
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

CREATE TABLE threads (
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
  updated_at               TIMESTAMPTZ NOT NULL
);

CREATE TABLE thread_turns (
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

CREATE TABLE memory_items (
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
  expires_at      TIMESTAMPTZ
);

CREATE UNIQUE INDEX uq_memory_items_resource_idempotency
  ON memory_items (resource_id, idempotency_key)
  WHERE idempotency_key IS NOT NULL;

CREATE TABLE run_compactions (
  run_id                      TEXT PRIMARY KEY REFERENCES runs(run_id) ON DELETE CASCADE,
  compacted_through_msg_index INTEGER NOT NULL CHECK (compacted_through_msg_index >= 1),
  summary_text                TEXT NOT NULL,
  updated_at                  TIMESTAMPTZ NOT NULL
);
`;

const EXPECTED_16_TABLES = [
  'action_drafts',
  'authz_audit_logs',
  'checkpoints',
  'memory_items',
  'run_approvals',
  'run_compactions',
  'run_events',
  'run_messages',
  'runs',
  'sandbox_executions',
  'side_effects',
  'tenant_api_keys',
  'tenants',
  'thread_turns',
  'threads',
  'tool_policies',
];

const EXPECTED_NEW_INDEXES = [
  'idx_runs_tenant_status_created',
  'idx_runs_tenant_created',
  'idx_runs_claimable_fair',
  'idx_run_approvals_tenant_run',
  'idx_sandbox_executions_tenant_run',
  'idx_threads_tenant_resource_updated',
  'uq_memory_items_tenant_resource_idempotency',
  'idx_memory_items_tenant_resource_created',
  'idx_tenant_api_keys_tenant_created',
  'idx_tool_policies_tenant_enabled',
  'idx_authz_audit_logs_run_order',
];

describe('schema migration from 12-table legacy schema to 16-table multi-tenant schema', () => {
  const createdSchemas: string[] = [];

  afterEach(async () => {
    if (createdSchemas.length === 0) return;
    const admin = new Pool({ connectionString: DATABASE_URL });
    try {
      while (createdSchemas.length > 0) {
        const schema = createdSchemas.pop()!;
        await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
      }
    } finally {
      await admin.end();
    }
  });

  async function createIsolatedPool(): Promise<{ schema: string; pool: Pool }> {
    const schema = `mig_test_${crypto.randomBytes(6).toString('hex')}`;
    const admin = new Pool({ connectionString: DATABASE_URL });
    try {
      await admin.query(`CREATE SCHEMA "${schema}"`);
    } finally {
      await admin.end();
    }
    createdSchemas.push(schema);
    const pool = new Pool({
      connectionString: DATABASE_URL,
      options: `-c search_path=${schema}`,
    });
    return { schema, pool };
  }

  it('upgrades legacy 12 tables with existing rows idempotently to 16 tables and truncates all 16', async () => {
    const { schema, pool } = await createIsolatedPool();
    try {
      await pool.query(LEGACY_12_TABLE_SCHEMA_SQL);

      const now = '2026-06-10T10:00:00.000Z';
      await pool.query(
        `INSERT INTO runs (run_id, status, user_prompt, created_at, updated_at)
         VALUES ('run_leg_1', 'waiting_approval', 'legacy prompt', $1, $1)`,
        [now],
      );
      await pool.query(
        `INSERT INTO run_approvals (approval_id, run_id, step, tool_call_id, tool_name, arguments_json, status, created_at)
         VALUES ('apr_leg_1', 'run_leg_1', 1, 'tc_1', 'restart_pod', '{}'::jsonb, 'pending', $1)`,
        [now],
      );
      await pool.query(
        `INSERT INTO sandbox_executions (
           execution_id, run_id, step, tool_call_id, tool_name, backend,
           status, duration_ms, policy_json, started_at, finished_at
         ) VALUES ('sbx_leg_1', 'run_leg_1', 1, 'tc_1', 'read_logs', 'process', 'success', 42, '{}'::jsonb, $1, $1)`,
        [now],
      );
      await pool.query(
        `INSERT INTO threads (thread_id, resource_id, status, created_at, updated_at)
         VALUES ('thr_leg_1', 'shared_res', 'active', $1, $1)`,
        [now],
      );
      await pool.query(
        `INSERT INTO memory_items (
           memory_id, resource_id, thread_id, source_run_id, kind, content,
           embedding_json, embedding_dim, importance, idempotency_key, created_at, updated_at
         ) VALUES ('mem_leg_1', 'shared_res', 'thr_leg_1', 'run_leg_1', 'semantic', 'legacy fact', '[1,0]'::jsonb, 2, 0.8, 'idem_shared', $1, $1)`,
        [now],
      );

      // Run ensureSchema twice to assert full idempotency
      await ensureSchema(pool);
      await ensureSchema(pool);

      const tablesRes = await pool.query<{ table_name: string }>(
        `SELECT table_name
         FROM information_schema.tables
         WHERE table_schema = $1 AND table_type = 'BASE TABLE'
         ORDER BY table_name`,
        [schema],
      );
      expect(tablesRes.rows.map(r => r.table_name)).toEqual(EXPECTED_16_TABLES);

      // Legacy rows must receive tenant_id = 'default' (and runs.priority = 0, principal_json = null)
      const runRow = await pool.query<{
        tenant_id: string;
        priority: number;
        principal_json: unknown;
      }>(`SELECT tenant_id, priority, principal_json FROM runs WHERE run_id = 'run_leg_1'`);
      expect(runRow.rows[0]).toEqual({ tenant_id: 'default', priority: 0, principal_json: null });

      for (const [table, idCol, idVal] of [
        ['run_approvals', 'approval_id', 'apr_leg_1'],
        ['sandbox_executions', 'execution_id', 'sbx_leg_1'],
        ['threads', 'thread_id', 'thr_leg_1'],
        ['memory_items', 'memory_id', 'mem_leg_1'],
      ] as const) {
        const res = await pool.query<{ tenant_id: string }>(
          `SELECT tenant_id FROM ${table} WHERE ${idCol} = $1`,
          [idVal],
        );
        expect(res.rows[0]?.tenant_id).toBe('default');
      }

      // Old memory unique index must be dropped; all new indexes must exist
      const idxRes = await pool.query<{ indexname: string }>(
        `SELECT indexname FROM pg_indexes WHERE schemaname = $1`,
        [schema],
      );
      const indexNames = new Set(idxRes.rows.map(r => r.indexname));
      expect(indexNames.has('uq_memory_items_resource_idempotency')).toBe(false);
      for (const expectedIdx of EXPECTED_NEW_INDEXES) {
        expect(indexNames.has(expectedIdx)).toBe(true);
      }

      // New unique index allows same (resource_id, idempotency_key) across different tenants
      await pool.query(
        `INSERT INTO memory_items (
           memory_id, tenant_id, resource_id, kind, content,
           embedding_json, embedding_dim, importance, idempotency_key, created_at, updated_at
         ) VALUES ('mem_tenant_b', 'tenant_b', 'shared_res', 'semantic', 'tenant b fact', '[0,1]'::jsonb, 2, 0.7, 'idem_shared', $1, $1)`,
        [now],
      );
      // Duplicate within same (tenant_id, resource_id, idempotency_key) must fail with 23505
      await expect(
        pool.query(
          `INSERT INTO memory_items (
             memory_id, tenant_id, resource_id, kind, content,
             embedding_json, embedding_dim, importance, idempotency_key, created_at, updated_at
           ) VALUES ('mem_dup_default', 'default', 'shared_res', 'semantic', 'dup fact', '[1,0]'::jsonb, 2, 0.5, 'idem_shared', $1, $1)`,
          [now],
        ),
      ).rejects.toMatchObject({ code: '23505' });

      // Populate remaining tables to confirm truncateAllTables clears all 16 tables
      await pool.query(
        `INSERT INTO run_events (run_id, seq, type, created_at) VALUES ('run_leg_1', 1, 'run.queued', $1)`,
        [now],
      );
      await pool.query(
        `INSERT INTO run_messages (run_id, msg_seq, role, message_json) VALUES ('run_leg_1', 1, 'user', '{}'::jsonb)`,
      );
      await pool.query(
        `INSERT INTO checkpoints (run_id, step, last_msg_seq, usage_json, observed_log_lines_json, call_signature_counts_json)
         VALUES ('run_leg_1', 1, 1, '{}'::jsonb, '[]'::jsonb, '{}'::jsonb)`,
      );
      await pool.query(
        `INSERT INTO action_drafts (draft_id, run_id, idempotency_key, tenant_id, service, action_type, summary, payload_json)
         VALUES ('drf_1', 'run_leg_1', 'drf_idem_1', 'default', 'svc', 'restart', 'sum', '{}'::jsonb)`,
      );
      await pool.query(
        `INSERT INTO side_effects (idempotency_key, run_id, tool_name, status, request_payload_json)
         VALUES ('se_1', 'run_leg_1', 'notify', 'succeeded', '{}'::jsonb)`,
      );
      await pool.query(
        `INSERT INTO thread_turns (thread_id, turn_seq, run_id, user_prompt, status, created_at)
         VALUES ('thr_leg_1', 1, 'run_leg_1', 'hello', 'running', $1)`,
        [now],
      );
      await pool.query(
        `INSERT INTO run_compactions (run_id, compacted_through_msg_index, summary_text, updated_at)
         VALUES ('run_leg_1', 1, 'compact', $1)`,
        [now],
      );
      await pool.query(
        `INSERT INTO tenants (tenant_id, name, created_at, updated_at) VALUES ('tenant_b', 'Tenant B', $1, $1)`,
        [now],
      );
      await pool.query(
        `INSERT INTO tenant_api_keys (key_id, tenant_id, key_prefix, key_hash, subject_id, roles_json, created_at)
         VALUES ('key_1', 'tenant_b', 'ak_test', 'hash_1', 'sub_1', '["operator"]'::jsonb, $1)`,
        [now],
      );
      await pool.query(
        `INSERT INTO tool_policies (policy_id, tenant_id, name, effect, tool_patterns_json, created_at, updated_at)
         VALUES ('pol_1', 'tenant_b', 'allow logs', 'allow', '["read_logs"]'::jsonb, $1, $1)`,
        [now],
      );
      await pool.query(
        `INSERT INTO authz_audit_logs (audit_id, tenant_id, run_id, subject_id, roles_json, action, resource, decision, reason)
         VALUES ('aud_1', 'default', 'run_leg_1', 'sub_1', '["operator"]'::jsonb, 'tool.invoke', 'read_logs', 'allow', 'matched pol_1')`,
      );

      for (const table of EXPECTED_16_TABLES) {
        const before = await pool.query<{ cnt: string }>(`SELECT COUNT(*)::text AS cnt FROM ${table}`);
        expect(Number(before.rows[0]!.cnt)).toBeGreaterThanOrEqual(1);
      }

      await truncateAllTables(pool);

      for (const table of EXPECTED_16_TABLES) {
        const after = await pool.query<{ cnt: string }>(`SELECT COUNT(*)::text AS cnt FROM ${table}`);
        expect(Number(after.rows[0]!.cnt)).toBe(0);
      }
    } finally {
      await pool.end();
    }
  });
});
