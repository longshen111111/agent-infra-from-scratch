import { randomUUID } from 'node:crypto';
import { Pool } from 'pg';
import { afterEach, describe, expect, it } from 'vitest';
import { ensureSchema, truncateAllTables } from './db/schema.js';
import {
  ALLOWED_TRANSITIONS,
  assertValidTransition,
  canTransition,
  InvalidRunTransitionError,
  isTerminalStatus,
  TERMINAL_RUN_STATUSES,
  type RunStatus,
} from './state-machine.js';

const DATABASE_URL =
  process.env.TEST_DATABASE_URL ??
  process.env.DATABASE_URL ??
  'postgresql://agent_infra:agent_infra_dev@127.0.0.1:5432/agent_infra';

const ALL_STATUSES: readonly RunStatus[] = [
  'queued',
  'running',
  'waiting_approval',
  'cancelling',
  'cancelled',
  'completed',
  'failed',
];

const EXPECTED_TRANSITIONS: Record<RunStatus, readonly RunStatus[]> = {
  queued: ['running', 'cancelled'],
  running: ['completed', 'failed', 'cancelling', 'waiting_approval'],
  waiting_approval: ['queued', 'cancelled', 'failed'],
  cancelling: ['cancelled', 'failed'],
  completed: [],
  failed: [],
  cancelled: [],
};

const tempSchemas: string[] = [];

function createTempSchemaName(): string {
  const name = `test_hitl_${randomUUID().replaceAll('-', '')}`;
  tempSchemas.push(name);
  return name;
}

async function createSchemaPool(schemaName: string): Promise<Pool> {
  const adminPool = new Pool({ connectionString: DATABASE_URL });
  try {
    await adminPool.query(`CREATE SCHEMA "${schemaName}"`);
  } finally {
    await adminPool.end();
  }
  return new Pool({
    connectionString: DATABASE_URL,
    options: `-c search_path=${schemaName}`,
  });
}

async function dropTempSchema(schemaName: string): Promise<void> {
  const adminPool = new Pool({ connectionString: DATABASE_URL });
  try {
    await adminPool.query(`DROP SCHEMA IF EXISTS "${schemaName}" CASCADE`);
  } finally {
    await adminPool.end();
  }
}

async function insertSampleRun(pool: Pool, runId: string, status: string, timeoutMs?: number): Promise<void> {
  await pool.query(
    `INSERT INTO runs (run_id, status, user_prompt, created_at, updated_at, approval_timeout_ms)
     VALUES ($1, $2, $3, NOW(), NOW(), $4)`,
    [runId, status, 'check approval schema', timeoutMs ?? null],
  );
}

describe('7-state run state machine', () => {
  it('treats waiting_approval as non-terminal and keeps terminal set unchanged', () => {
    expect([...TERMINAL_RUN_STATUSES].sort()).toEqual(['cancelled', 'completed', 'failed']);
    expect(isTerminalStatus('waiting_approval')).toBe(false);
    expect(isTerminalStatus('queued')).toBe(false);
    expect(isTerminalStatus('running')).toBe(false);
    expect(isTerminalStatus('cancelling')).toBe(false);
    expect(isTerminalStatus('completed')).toBe(true);
    expect(isTerminalStatus('failed')).toBe(true);
    expect(isTerminalStatus('cancelled')).toBe(true);
  });

  it('matches the exact 7x7 transition matrix', () => {
    for (const from of ALL_STATUSES) {
      const expectedSet = new Set<RunStatus>(EXPECTED_TRANSITIONS[from]);
      expect([...ALLOWED_TRANSITIONS[from]].sort()).toEqual([...expectedSet].sort());

      for (const to of ALL_STATUSES) {
        const expected = expectedSet.has(to);
        expect(canTransition(from, to), `${from} -> ${to}`).toBe(expected);
        if (expected) {
          expect(() => assertValidTransition('run-1', from, to)).not.toThrow();
        } else {
          expect(() => assertValidTransition('run-1', from, to)).toThrow(InvalidRunTransitionError);
        }
      }
    }
  });

  it('forbids direct waiting_approval transitions to running, completed, or cancelling', () => {
    expect(canTransition('waiting_approval', 'running')).toBe(false);
    expect(canTransition('waiting_approval', 'completed')).toBe(false);
    expect(canTransition('waiting_approval', 'cancelling')).toBe(false);
    expect(canTransition('waiting_approval', 'waiting_approval')).toBe(false);
  });
});

describe('PostgreSQL approval schema evolution', () => {
  afterEach(async () => {
    while (tempSchemas.length > 0) {
      const schemaName = tempSchemas.pop()!;
      await dropTempSchema(schemaName);
    }
  });

  it('creates 7-table schema idempotently with constraints, indexes, and truncate support', async () => {
    const schemaName = createTempSchemaName();
    const pool = await createSchemaPool(schemaName);
    try {
      await ensureSchema(pool);
      await ensureSchema(pool);

      await insertSampleRun(pool, 'run-approval-1', 'waiting_approval', 30000);
      const runRow = await pool.query<{ status: string; approval_timeout_ms: number }>(
        `SELECT status, approval_timeout_ms FROM runs WHERE run_id = $1`,
        ['run-approval-1'],
      );
      expect(runRow.rows[0]).toEqual({ status: 'waiting_approval', approval_timeout_ms: 30000 });

      await expect(insertSampleRun(pool, 'run-invalid', 'bogus_status')).rejects.toThrow();

      const pendingPayload = {
        approvalId: 'apr-1',
        step: 1,
        toolCall: { id: 'tc-1', name: 'create_ticket', arguments: { title: 'ops' } },
        remainingToolCalls: [],
      };
      await pool.query(
        `INSERT INTO checkpoints (
          run_id, step, last_msg_seq, usage_json, observed_log_lines_json, call_signature_counts_json, pending_approval_json
        ) VALUES ($1, $2, $3, $4, $5, $6, $7)`,
        ['run-approval-1', 1, 2, '{}', '[]', '{}', JSON.stringify(pendingPayload)],
      );
      const cpRow = await pool.query<{ pending_approval_json: unknown }>(
        `SELECT pending_approval_json FROM checkpoints WHERE run_id = $1 AND step = $2`,
        ['run-approval-1', 1],
      );
      expect(cpRow.rows[0]?.pending_approval_json).toEqual(pendingPayload);

      const approvalStatuses = ['pending', 'approved', 'rejected', 'cancelled', 'expired'] as const;
      for (let i = 0; i < approvalStatuses.length; i++) {
        await pool.query(
          `INSERT INTO run_approvals (
            approval_id, run_id, step, tool_call_id, tool_name, arguments_json, status, expires_at, created_at
          ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NOW())`,
          [
            `apr-${i}`,
            'run-approval-1',
            i + 1,
            `tc-${i}`,
            'create_ticket',
            JSON.stringify({ idx: i }),
            approvalStatuses[i],
            approvalStatuses[i] === 'pending' ? new Date(Date.now() + 60_000).toISOString() : null,
          ],
        );
      }

      await expect(
        pool.query(
          `INSERT INTO run_approvals (
            approval_id, run_id, step, tool_call_id, tool_name, arguments_json, status, created_at
          ) VALUES ('apr-dup', 'run-approval-1', 1, 'tc-0', 'create_ticket', '{}', 'pending', NOW())`,
        ),
      ).rejects.toMatchObject({ code: '23505' });

      await expect(
        pool.query(
          `INSERT INTO run_approvals (
            approval_id, run_id, step, tool_call_id, tool_name, arguments_json, status, created_at
          ) VALUES ('apr-bad-status', 'run-approval-1', 99, 'tc-99', 'create_ticket', '{}', 'unknown', NOW())`,
        ),
      ).rejects.toMatchObject({ code: '23514' });

      const indexRows = await pool.query<{ indexname: string; indexdef: string }>(
        `SELECT indexname, indexdef
         FROM pg_indexes
         WHERE schemaname = $1 AND tablename = 'run_approvals'
         ORDER BY indexname`,
        [schemaName],
      );
      const indexMap = new Map(indexRows.rows.map(r => [r.indexname, r.indexdef]));
      expect(indexMap.has('idx_run_approvals_pending_expires')).toBe(true);
      expect(indexMap.get('idx_run_approvals_pending_expires')).toContain(
        "WHERE ((status = 'pending'::text) AND (expires_at IS NOT NULL))",
      );
      expect(indexMap.has('idx_run_approvals_run_id')).toBe(true);

      await truncateAllTables(pool);
      const countRow = await pool.query<{ cnt: string }>(`SELECT COUNT(*) AS cnt FROM run_approvals`);
      expect(countRow.rows[0]?.cnt).toBe('0');
      const runsCountRow = await pool.query<{ cnt: string }>(`SELECT COUNT(*) AS cnt FROM runs`);
      expect(runsCountRow.rows[0]?.cnt).toBe('0');
    } finally {
      await pool.end();
    }
  });

  it('cascades deletion from runs to run_approvals', async () => {
    const schemaName = createTempSchemaName();
    const pool = await createSchemaPool(schemaName);
    try {
      await ensureSchema(pool);
      await insertSampleRun(pool, 'run-cascade', 'waiting_approval');
      await pool.query(
        `INSERT INTO run_approvals (
          approval_id, run_id, step, tool_call_id, tool_name, arguments_json, status, created_at
        ) VALUES ('apr-cascade', 'run-cascade', 1, 'tc-1', 'create_ticket', '{}', 'pending', NOW())`,
      );
      await pool.query(`DELETE FROM runs WHERE run_id = $1`, ['run-cascade']);
      const countRow = await pool.query<{ cnt: string }>(`SELECT COUNT(*) AS cnt FROM run_approvals`);
      expect(countRow.rows[0]?.cnt).toBe('0');
    } finally {
      await pool.end();
    }
  });

  it('upgrades a legacy 6-state runs/checkpoints schema smoothly and idempotently', async () => {
    const schemaName = createTempSchemaName();
    const pool = await createSchemaPool(schemaName);
    try {
      await pool.query(`
        CREATE TABLE runs (
          run_id        TEXT PRIMARY KEY,
          status        TEXT NOT NULL CHECK (status IN ('queued', 'running', 'cancelling', 'cancelled', 'completed', 'failed')),
          user_prompt   TEXT NOT NULL,
          system_prompt TEXT,
          budget_json   JSONB,
          last_seq      INTEGER NOT NULL DEFAULT 0,
          step_count    INTEGER NOT NULL DEFAULT 0,
          usage_json    JSONB,
          report_json   JSONB,
          stop_reason   TEXT,
          error_message TEXT,
          created_at    TIMESTAMPTZ NOT NULL,
          updated_at    TIMESTAMPTZ NOT NULL,
          started_at    TIMESTAMPTZ,
          finished_at   TIMESTAMPTZ
        );

        CREATE TABLE checkpoints (
          id                         BIGSERIAL PRIMARY KEY,
          run_id                     TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
          step                       INTEGER NOT NULL,
          last_msg_seq               INTEGER NOT NULL,
          usage_json                 JSONB NOT NULL,
          observed_log_lines_json    JSONB NOT NULL,
          call_signature_counts_json JSONB NOT NULL,
          created_at                 TIMESTAMPTZ NOT NULL DEFAULT NOW(),
          CONSTRAINT uq_checkpoints_run_step UNIQUE (run_id, step)
        );
      `);

      await pool.query(
        `INSERT INTO runs (run_id, status, user_prompt, created_at, updated_at)
         VALUES ('legacy-run', 'queued', 'legacy prompt', NOW(), NOW())`,
      );
      await expect(
        pool.query(
          `INSERT INTO runs (run_id, status, user_prompt, created_at, updated_at)
           VALUES ('legacy-wait', 'waiting_approval', 'legacy wait', NOW(), NOW())`,
        ),
      ).rejects.toMatchObject({ code: '23514' });

      await ensureSchema(pool);
      await ensureSchema(pool);

      const legacyRow = await pool.query<{ status: string; approval_timeout_ms: number | null }>(
        `SELECT status, approval_timeout_ms FROM runs WHERE run_id = 'legacy-run'`,
      );
      expect(legacyRow.rows[0]).toEqual({ status: 'queued', approval_timeout_ms: null });

      await insertSampleRun(pool, 'upgraded-wait', 'waiting_approval', 5000);
      const upgradedCols = await pool.query<{ column_name: string }>(
        `SELECT column_name FROM information_schema.columns
         WHERE table_schema = $1 AND table_name = 'checkpoints' AND column_name = 'pending_approval_json'`,
        [schemaName],
      );
      expect(upgradedCols.rowCount).toBe(1);

      const tables = await pool.query<{ table_name: string }>(
        `SELECT table_name FROM information_schema.tables
         WHERE table_schema = $1 AND table_name = 'run_approvals'`,
        [schemaName],
      );
      expect(tables.rowCount).toBe(1);
    } finally {
      await pool.end();
    }
  });

  it('replaces custom-named legacy status check constraints', async () => {
    const schemaName = createTempSchemaName();
    const pool = await createSchemaPool(schemaName);
    try {
      await pool.query(`
        CREATE TABLE runs (
          run_id        TEXT PRIMARY KEY,
          status        TEXT NOT NULL CONSTRAINT legacy_runs_status_chk CHECK (status IN ('queued', 'running', 'cancelling', 'cancelled', 'completed', 'failed')),
          user_prompt   TEXT NOT NULL,
          created_at    TIMESTAMPTZ NOT NULL,
          updated_at    TIMESTAMPTZ NOT NULL
        );
      `);

      await ensureSchema(pool);
      await insertSampleRun(pool, 'custom-chk-wait', 'waiting_approval');

      const constraints = await pool.query<{ conname: string }>(
        `SELECT conname
         FROM pg_constraint
         WHERE conrelid = $1::regclass AND contype = 'c'`,
        [`${schemaName}.runs`],
      );
      expect(constraints.rows.map(r => r.conname)).toEqual(['runs_status_check']);
    } finally {
      await pool.end();
    }
  });
});
