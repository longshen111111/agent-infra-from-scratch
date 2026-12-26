import type { Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { Pool } from 'pg';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import type {
  ResolvedToolSandboxPolicy,
  SandboxExecutionAuditInput,
  SandboxExecutionTelemetry,
} from '@agent-infra/core';
import { DistributedRunManager } from './distributed/distributed-run-manager.js';
import { LeaseLostError } from './distributed/fencing.js';
import { PgRunStore } from './db/pg-run-store.js';
import { PgSandboxAuditStore } from './db/pg-sandbox-audit-store.js';
import { ensureSchema, truncateAllTables } from './db/schema.js';
import { InMemoryRunStore } from './run-store.js';
import { InMemorySandboxAuditStore } from './sandbox-audit.js';
import { createRunServer } from './server.js';

const DATABASE_URL =
  process.env.TEST_DATABASE_URL ??
  process.env.DATABASE_URL ??
  'postgresql://agent_infra:agent_infra_dev@127.0.0.1:5432/agent_infra';

const DEFAULT_POLICY: ResolvedToolSandboxPolicy = {
  timeoutMs: 5_000,
  maxMemoryMb: 128,
  maxOutputBytes: 262_144,
  envAllowlistCount: 0,
  fsMode: 'readwrite_workspace',
  allowChildProcess: false,
};

function makeAuditInput(
  overrides: Partial<Omit<SandboxExecutionAuditInput, 'telemetry'>> & {
    telemetry?: Partial<SandboxExecutionTelemetry>;
  } = {},
): SandboxExecutionAuditInput {
  const startedAt = overrides.telemetry?.startedAt ?? '2026-06-01T10:00:00.000Z';
  const finishedAt = overrides.telemetry?.finishedAt ?? '2026-06-01T10:00:00.120Z';
  return {
    runId: overrides.runId ?? 'run_audit_1',
    step: overrides.step ?? 1,
    toolCallId: overrides.toolCallId ?? 'tc_1',
    toolName: overrides.toolName ?? 'read_logs',
    telemetry: {
      backend: 'process',
      status: 'success',
      startedAt,
      finishedAt,
      durationMs: 120,
      exitCode: 0,
      signal: null,
      killedProcessTree: false,
      outputBytes: 512,
      policy: { ...DEFAULT_POLICY },
      ...overrides.telemetry,
    },
  };
}

async function startServer(server: Server): Promise<string> {
  await new Promise<void>(resolve => {
    server.listen(0, '127.0.0.1', () => resolve());
  });
  const addr = server.address() as AddressInfo;
  return `http://127.0.0.1:${addr.port}`;
}

async function stopServer(server: Server): Promise<void> {
  await new Promise<void>(resolve => {
    server.close(() => resolve());
  });
}

describe('InMemorySandboxAuditStore', () => {
  it('orders executions by (startedAt ASC, insertionOrder ASC) including same-ms ties and isolates copies', async () => {
    const auditStore = new InMemorySandboxAuditStore();

    const tLate = '2026-06-01T10:00:02.000Z';
    const tTie = '2026-06-01T10:00:01.000Z';
    const tEarly = '2026-06-01T10:00:00.500Z';

    const recordedLate = await auditStore.recordSandboxExecution(
      makeAuditInput({
        runId: 'run_mem_1',
        step: 3,
        toolCallId: 'tc_late',
        telemetry: { startedAt: tLate, finishedAt: '2026-06-01T10:00:02.100Z' },
      }),
    );
    await auditStore.recordSandboxExecution(
      makeAuditInput({
        runId: 'run_mem_1',
        step: 2,
        toolCallId: 'tc_tie_1',
        telemetry: { startedAt: tTie, finishedAt: '2026-06-01T10:00:01.050Z' },
      }),
    );
    await auditStore.recordSandboxExecution(
      makeAuditInput({
        runId: 'run_mem_1',
        step: 2,
        toolCallId: 'tc_tie_2',
        telemetry: {
          startedAt: tTie,
          finishedAt: '2026-06-01T10:00:01.080Z',
          status: 'policy_violation',
          errorCode: 'SANDBOX_POLICY_VIOLATION',
          violation: 'PATH_TRAVERSAL',
          violationDetail: 'Path escapes workspace',
        },
      }),
    );
    await auditStore.recordSandboxExecution(
      makeAuditInput({
        runId: 'run_mem_1',
        step: 1,
        toolCallId: 'tc_early',
        telemetry: { startedAt: tEarly, finishedAt: '2026-06-01T10:00:00.600Z' },
      }),
    );
    await auditStore.recordSandboxExecution(
      makeAuditInput({
        runId: 'run_mem_other',
        step: 1,
        toolCallId: 'tc_other',
      }),
    );

    // Mutate returned object to ensure internal state cannot be tampered with
    recordedLate.toolName = 'tampered';
    recordedLate.policy.timeoutMs = 999_999;

    const list = await auditStore.listSandboxExecutionsByRun('run_mem_1');
    expect(list.map(r => r.toolCallId)).toEqual(['tc_early', 'tc_tie_1', 'tc_tie_2', 'tc_late']);
    expect(list[2]?.errorCode).toBe('SANDBOX_POLICY_VIOLATION');
    expect(list[2]?.violationDetail).toBe('Path escapes workspace');
    expect(list[3]?.toolName).toBe('read_logs');
    expect(list[3]?.policy.timeoutMs).toBe(5_000);

    // Mutate listed copy and verify subsequent reads remain clean
    list[0]!.backend = 'mutated';
    list[0]!.policy.fsMode = 'none';
    const reread = await auditStore.listSandboxExecutionsByRun('run_mem_1');
    expect(reread[0]?.backend).toBe('process');
    expect(reread[0]?.policy.fsMode).toBe('readwrite_workspace');
    expect(await auditStore.listSandboxExecutionsByRun('run_unknown')).toEqual([]);
  });
});

describe('PgSandboxAuditStore + schema + HTTP /runs/:id/sandbox-executions (real PostgreSQL)', () => {
  let pool: Pool;
  let runStore: PgRunStore;
  let auditStore: PgSandboxAuditStore;
  const activeServers: Server[] = [];

  beforeAll(async () => {
    pool = new Pool({ connectionString: DATABASE_URL });
    await ensureSchema(pool);
    runStore = new PgRunStore({ pool });
    auditStore = new PgSandboxAuditStore({ pool });
  });

  beforeEach(async () => {
    await truncateAllTables(pool);
  });

  afterEach(async () => {
    while (activeServers.length > 0) {
      await stopServer(activeServers.pop()!);
    }
  });

  afterAll(async () => {
    await pool.end();
  });

  async function createQueuedRun(runId: string) {
    const now = new Date().toISOString();
    return runStore.createRunWithEvent({
      record: {
        runId,
        status: 'queued',
        userPrompt: `Prompt for ${runId}`,
        createdAt: now,
        updatedAt: now,
      },
      maxAttempts: 3,
    });
  }

  it('ensureSchema is idempotent, creates sandbox_executions table/index/constraints, and truncateAllTables clears it', async () => {
    await ensureSchema(pool);
    await ensureSchema(pool);

    const colsRes = await pool.query<{ column_name: string }>(
      `
      SELECT column_name
      FROM information_schema.columns
      WHERE table_schema = current_schema()
        AND table_name = 'sandbox_executions'
      ORDER BY ordinal_position
      `,
    );
    const colNames = colsRes.rows.map(r => r.column_name);
    expect(colNames).toEqual([
      'seq_id',
      'execution_id',
      'run_id',
      'step',
      'tool_call_id',
      'tool_name',
      'backend',
      'status',
      'duration_ms',
      'exit_code',
      'signal',
      'killed_process_tree',
      'output_bytes',
      'policy_json',
      'error_code',
      'violation_detail',
      'started_at',
      'finished_at',
      'created_at',
      'tenant_id',
    ]);
    // Audit table must never persist raw args, stdout, stderr, or env values
    expect(colNames).not.toContain('args');
    expect(colNames).not.toContain('stdout');
    expect(colNames).not.toContain('stderr');
    expect(colNames).not.toContain('env');

    const idxRes = await pool.query<{ indexdef: string }>(
      `
      SELECT indexdef
      FROM pg_indexes
      WHERE schemaname = current_schema()
        AND tablename = 'sandbox_executions'
        AND indexname = 'idx_sandbox_executions_run_order'
      `,
    );
    expect(idxRes.rows).toHaveLength(1);
    expect(idxRes.rows[0]!.indexdef).toContain('(run_id, started_at, seq_id)');

    await createQueuedRun('run_schema_chk');
    await expect(
      pool.query(
        `
        INSERT INTO sandbox_executions (
          execution_id, run_id, step, tool_call_id, tool_name, backend,
          status, duration_ms, policy_json, started_at, finished_at
        )
        VALUES ('sbx_bad', 'run_schema_chk', 1, 'tc_1', 'tool', 'process', 'invalid_status', 10, '{}'::jsonb, NOW(), NOW())
        `,
      ),
    ).rejects.toThrow(/sandbox_executions_status_check|check constraint/i);

    await auditStore.recordSandboxExecution(makeAuditInput({ runId: 'run_schema_chk' }));
    expect(await auditStore.listSandboxExecutionsByRun('run_schema_chk')).toHaveLength(1);

    await truncateAllTables(pool);
    const countRes = await pool.query<{ cnt: string }>(
      `SELECT COUNT(*)::text AS cnt FROM sandbox_executions`,
    );
    expect(Number(countRes.rows[0]!.cnt)).toBe(0);
  });

  it('persists records and lists them strictly ordered by (started_at ASC, seq_id ASC) including same-ms ties', async () => {
    await createQueuedRun('run_order_1');
    await createQueuedRun('run_order_2');

    const tLate = '2026-06-01T12:00:05.000Z';
    const tTie = '2026-06-01T12:00:02.000Z';
    const tEarly = '2026-06-01T12:00:01.000Z';

    await auditStore.recordSandboxExecution(
      makeAuditInput({
        runId: 'run_order_1',
        step: 3,
        toolCallId: 'tc_late',
        telemetry: {
          startedAt: tLate,
          finishedAt: '2026-06-01T12:00:05.250Z',
          status: 'timeout',
          durationMs: 250,
          exitCode: null,
          signal: 'SIGKILL',
          killedProcessTree: true,
          killReason: 'timeout',
          outputBytes: 128,
          errorCode: 'TOOL_TIMEOUT',
        },
      }),
    );
    await auditStore.recordSandboxExecution(
      makeAuditInput({
        runId: 'run_order_1',
        step: 2,
        toolCallId: 'tc_tie_first',
        telemetry: { startedAt: tTie, finishedAt: '2026-06-01T12:00:02.020Z', durationMs: 20 },
      }),
    );
    await auditStore.recordSandboxExecution(
      makeAuditInput({
        runId: 'run_order_1',
        step: 2,
        toolCallId: 'tc_tie_second',
        telemetry: {
          startedAt: tTie,
          finishedAt: '2026-06-01T12:00:02.040Z',
          durationMs: 40,
          status: 'policy_violation',
          errorCode: 'SANDBOX_POLICY_VIOLATION',
          violationDetail: 'FS_READONLY: cannot write in readonly workspace',
        },
      }),
    );
    await auditStore.recordSandboxExecution(
      makeAuditInput({
        runId: 'run_order_1',
        step: 1,
        toolCallId: 'tc_early',
        telemetry: { startedAt: tEarly, finishedAt: '2026-06-01T12:00:01.050Z', durationMs: 50 },
      }),
    );
    await auditStore.recordSandboxExecution(
      makeAuditInput({
        runId: 'run_order_2',
        step: 1,
        toolCallId: 'tc_other_run',
      }),
    );

    const rows = await auditStore.listSandboxExecutionsByRun('run_order_1');
    expect(rows.map(r => r.toolCallId)).toEqual([
      'tc_early',
      'tc_tie_first',
      'tc_tie_second',
      'tc_late',
    ]);

    expect(rows[0]).toMatchObject({
      runId: 'run_order_1',
      step: 1,
      toolCallId: 'tc_early',
      toolName: 'read_logs',
      backend: 'process',
      status: 'success',
      durationMs: 50,
      exitCode: 0,
      signal: null,
      killedProcessTree: false,
      outputBytes: 512,
      policy: DEFAULT_POLICY,
      startedAt: tEarly,
    });
    expect(rows[0]?.errorCode).toBeUndefined();
    expect(rows[0]?.violationDetail).toBeUndefined();

    expect(rows[2]).toMatchObject({
      status: 'policy_violation',
      errorCode: 'SANDBOX_POLICY_VIOLATION',
      violationDetail: 'FS_READONLY: cannot write in readonly workspace',
    });

    expect(rows[3]).toMatchObject({
      status: 'timeout',
      exitCode: null,
      signal: 'SIGKILL',
      killedProcessTree: true,
      errorCode: 'TOOL_TIMEOUT',
    });
  });

  it('enforces fencing via withFencedChildTransaction and rejects stale token, wrong owner, or null lease_expires_at without inserting dirty rows', async () => {
    await createQueuedRun('run_fence_1');
    const claimed = await runStore.claimNextRun({ workerId: 'worker-1', leaseMs: 10_000 });
    expect(claimed).not.toBeNull();
    const activeFence = claimed!.fence;

    // 1. Direct fence argument succeeds
    const r1 = await auditStore.recordSandboxExecution(
      makeAuditInput({ runId: 'run_fence_1', step: 1, toolCallId: 'tc_valid_arg' }),
      activeFence,
    );
    expect(r1.toolCallId).toBe('tc_valid_arg');

    // 2. Bound .withFence(fence) succeeds
    const fencedStore = auditStore.withFence(activeFence);
    const r2 = await fencedStore.recordSandboxExecution(
      makeAuditInput({ runId: 'run_fence_1', step: 2, toolCallId: 'tc_valid_bound' }),
    );
    expect(r2.toolCallId).toBe('tc_valid_bound');

    // 3. Stale fencingToken throws LeaseLostError with zero dirty row
    const staleTokenFence = { ...activeFence, fencingToken: activeFence.fencingToken - 1 };
    await expect(
      auditStore.recordSandboxExecution(
        makeAuditInput({ runId: 'run_fence_1', step: 3, toolCallId: 'tc_stale_token' }),
        staleTokenFence,
      ),
    ).rejects.toBeInstanceOf(LeaseLostError);

    // 4. Wrong ownerId throws LeaseLostError with zero dirty row
    const wrongOwnerFence = { ...activeFence, ownerId: 'worker-impostor' };
    await expect(
      auditStore.withFence(wrongOwnerFence).recordSandboxExecution(
        makeAuditInput({ runId: 'run_fence_1', step: 3, toolCallId: 'tc_wrong_owner' }),
      ),
    ).rejects.toBeInstanceOf(LeaseLostError);

    // 5. Mismatched runId throws LeaseLostError with zero dirty row
    await createQueuedRun('run_fence_other');
    await expect(
      fencedStore.recordSandboxExecution(
        makeAuditInput({ runId: 'run_fence_other', step: 1, toolCallId: 'tc_wrong_run' }),
      ),
    ).rejects.toBeInstanceOf(LeaseLostError);

    // 6. lease_expires_at IS NULL throws LeaseLostError even if owner & token still match
    await pool.query(`UPDATE runs SET lease_expires_at = NULL WHERE run_id = $1`, ['run_fence_1']);
    await expect(
      fencedStore.recordSandboxExecution(
        makeAuditInput({ runId: 'run_fence_1', step: 4, toolCallId: 'tc_null_lease' }),
      ),
    ).rejects.toBeInstanceOf(LeaseLostError);

    const stored = await auditStore.listSandboxExecutionsByRun('run_fence_1');
    expect(stored.map(r => r.toolCallId)).toEqual(['tc_valid_arg', 'tc_valid_bound']);
    expect(await auditStore.listSandboxExecutionsByRun('run_fence_other')).toEqual([]);
  });

  it('serves GET /runs/:id/sandbox-executions with 200 ordered list, 404 for unknown run, and empty array when store omitted', async () => {
    const manager = new DistributedRunManager({ store: runStore });
    const pgServer = createRunServer({
      store: runStore,
      manager,
      sandboxAuditStore: auditStore,
    });
    activeServers.push(pgServer);
    const pgBaseUrl = await startServer(pgServer);

    // 404 when run does not exist (exact PRD §3.5 wording)
    const missingRes = await fetch(`${pgBaseUrl}/runs/run_missing/sandbox-executions`);
    expect(missingRes.status).toBe(404);
    expect(await missingRes.json()).toEqual({ error: 'Run "run_missing" not found' });

    // Create run and verify empty list before any execution
    const created = await manager.createRun({ userPrompt: 'Check sandbox audit endpoint' });
    const emptyRes = await fetch(
      `${pgBaseUrl}/runs/${encodeURIComponent(created.runId)}/sandbox-executions`,
    );
    expect(emptyRes.status).toBe(200);
    expect(await emptyRes.json()).toEqual({ runId: created.runId, executions: [] });

    // Record two executions with reversed startedAt and verify sorted HTTP response
    await auditStore.recordSandboxExecution(
      makeAuditInput({
        runId: created.runId,
        step: 2,
        toolCallId: 'tc_http_2',
        telemetry: {
          startedAt: '2026-06-01T15:00:02.000Z',
          finishedAt: '2026-06-01T15:00:02.100Z',
        },
      }),
    );
    await auditStore.recordSandboxExecution(
      makeAuditInput({
        runId: created.runId,
        step: 1,
        toolCallId: 'tc_http_1',
        telemetry: {
          startedAt: '2026-06-01T15:00:01.000Z',
          finishedAt: '2026-06-01T15:00:01.050Z',
        },
      }),
    );

    const listRes = await fetch(
      `${pgBaseUrl}/runs/${encodeURIComponent(created.runId)}/sandbox-executions`,
    );
    expect(listRes.status).toBe(200);
    const body = (await listRes.json()) as {
      runId: string;
      executions: Array<{ toolCallId: string; step: number; policy: ResolvedToolSandboxPolicy }>;
    };
    expect(body.runId).toBe(created.runId);
    expect(body.executions.map(e => e.toolCallId)).toEqual(['tc_http_1', 'tc_http_2']);
    expect(body.executions[0]?.policy).toEqual(DEFAULT_POLICY);

    // Server without sandboxAuditStore returns 200 { runId, executions: [] } and 404 for unknown run
    const memStore = new InMemoryRunStore();
    const memManager = new DistributedRunManager({ store: memStore });
    const noAuditServer = createRunServer({ store: memStore, manager: memManager });
    activeServers.push(noAuditServer);
    const noAuditBaseUrl = await startServer(noAuditServer);

    const memRun = await memManager.createRun({ userPrompt: 'No audit store' });
    const noStoreOk = await fetch(
      `${noAuditBaseUrl}/runs/${encodeURIComponent(memRun.runId)}/sandbox-executions`,
    );
    expect(noStoreOk.status).toBe(200);
    expect(await noStoreOk.json()).toEqual({ runId: memRun.runId, executions: [] });

    const noStoreMissing = await fetch(`${noAuditBaseUrl}/runs/run_ghost/sandbox-executions`);
    expect(noStoreMissing.status).toBe(404);
    expect(await noStoreMissing.json()).toEqual({ error: 'Run "run_ghost" not found' });
  });
});
