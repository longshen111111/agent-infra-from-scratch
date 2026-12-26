import { Pool } from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import {
  DEFAULT_TENANT_ID,
  type DiagnosticReport,
  type ResolvedToolSandboxPolicy,
  type SandboxExecutionAuditInput,
} from '@agent-infra/core';
import {
  assembleRunContext,
  finalizeRunThreadAndMemory,
} from './context-assembly.js';
import { PgMemoryStore } from './db/pg-memory-store.js';
import { PgRunStore } from './db/pg-run-store.js';
import { PgSandboxAuditStore } from './db/pg-sandbox-audit-store.js';
import { PgThreadStore } from './db/pg-thread-store.js';
import { ensureSchema, truncateAllTables } from './db/schema.js';
import { LeaseLostError } from './distributed/fencing.js';
import { InMemoryMemoryStore, type MemoryStore } from './memory-store.js';
import { InMemoryRunStore, type RunRecord, type RunStore } from './run-store.js';
import { InMemorySandboxAuditStore, type SandboxAuditStore } from './sandbox-audit.js';
import { InMemoryThreadStore, type ThreadStore } from './thread-store.js';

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

const SAMPLE_REPORT: DiagnosticReport = {
  rootCause: 'Redis connection timeout triggered checkout latency',
  evidence: [{ lineNumber: 17, excerpt: 'ERROR redis timeout on checkout' }],
};

function makeRunRecord(runId: string, prompt = 'Diagnose redis timeout'): RunRecord {
  const now = new Date().toISOString();
  return {
    runId,
    status: 'queued',
    userPrompt: prompt,
    createdAt: now,
    updatedAt: now,
  };
}

function makeSandboxAuditInput(
  runId: string,
  tenantId?: string,
  toolCallId = 'tc_1',
): SandboxExecutionAuditInput & { tenantId?: string } {
  const startedAt = '2026-07-01T10:00:00.000Z';
  const finishedAt = '2026-07-01T10:00:00.050Z';
  return {
    runId,
    ...(tenantId !== undefined ? { tenantId } : {}),
    step: 1,
    toolCallId,
    toolName: 'read_logs',
    telemetry: {
      backend: 'process',
      status: 'success',
      startedAt,
      finishedAt,
      durationMs: 50,
      exitCode: 0,
      signal: null,
      killedProcessTree: false,
      outputBytes: 128,
      policy: { ...DEFAULT_POLICY },
    },
  };
}

interface StoreBundle {
  runStore: RunStore;
  threadStore: ThreadStore;
  memoryStore: MemoryStore;
  sandboxAuditStore: SandboxAuditStore;
}

function registerTenantIsolationSuite(label: string, getBundle: () => StoreBundle) {
  describe(`tenant_id isolation (${label})`, () => {
    it('isolates ThreadStore getThread, listTurns, reserveAndCreateRun, and archiveThread across tenants', async () => {
      const { runStore, threadStore } = getBundle();

      const defaultThread = await threadStore.createThread({ resourceId: 'shared_res' });
      expect(defaultThread.tenantId).toBe(DEFAULT_TENANT_ID);

      const threadA = await threadStore.createThread({
        tenantId: 'tenant_a',
        resourceId: 'shared_res',
        title: 'Tenant A thread',
      });
      expect(threadA.tenantId).toBe('tenant_a');

      // Same-tenant lookup succeeds; cross-tenant returns undefined; omitted stays compatible
      expect((await threadStore.getThread(threadA.threadId, 'tenant_a'))?.tenantId).toBe('tenant_a');
      expect(await threadStore.getThread(threadA.threadId, 'tenant_b')).toBeUndefined();
      expect((await threadStore.getThread(threadA.threadId))?.threadId).toBe(threadA.threadId);

      // Cross-tenant reserveAndCreateRun returns not_found without invoking createRun
      let crossTenantCreateCalls = 0;
      const blockedReserve = await threadStore.reserveAndCreateRun({
        threadId: threadA.threadId,
        tenantId: 'tenant_b',
        userPrompt: 'intrusion attempt',
        createRun: async () => {
          crossTenantCreateCalls += 1;
          return (await runStore.createRunWithEvent({ record: makeRunRecord('run_intrusion') })).run;
        },
      });
      expect(blockedReserve).toEqual({ kind: 'not_found' });
      expect(crossTenantCreateCalls).toBe(0);
      expect(await runStore.getRun('run_intrusion')).toBeUndefined();

      // Same-tenant reserveAndCreateRun binds cleanly
      const bound = await threadStore.reserveAndCreateRun({
        threadId: threadA.threadId,
        tenantId: 'tenant_a',
        userPrompt: 'valid turn 1',
        createRun: async () => (await runStore.createRunWithEvent({ record: makeRunRecord('run_ta_1') })).run,
      });
      expect(bound.kind).toBe('bound');

      // getThreadContextByRunId preserves tenantId
      const ctx = await threadStore.getThreadContextByRunId('run_ta_1');
      expect(ctx?.thread.tenantId).toBe('tenant_a');

      // listTurns is isolated by tenantId
      expect(await threadStore.listTurns(threadA.threadId, 'tenant_a')).toHaveLength(1);
      expect(await threadStore.listTurns(threadA.threadId, 'tenant_b')).toEqual([]);
      expect(await threadStore.listTurns(threadA.threadId)).toHaveLength(1);

      // Complete turn so archiving is permitted
      await threadStore.completeTurn({ runId: 'run_ta_1', status: 'completed' });

      // Cross-tenant archiveThread returns not_found and keeps thread active
      expect(await threadStore.archiveThread(threadA.threadId, 'tenant_b')).toEqual({
        kind: 'not_found',
      });
      expect((await threadStore.getThread(threadA.threadId, 'tenant_a'))?.status).toBe('active');

      // Same-tenant archiveThread succeeds
      const archived = await threadStore.archiveThread(threadA.threadId, 'tenant_a');
      expect(archived.kind).toBe('archived');
      if (archived.kind === 'archived') {
        expect(archived.changed).toBe(true);
        expect(archived.thread.tenantId).toBe('tenant_a');
      }
    });

    it('isolates MemoryStore search, list, (tenant, resource, idempotencyKey) dedup, and delete across tenants', async () => {
      const { memoryStore } = getBundle();

      const defaultMem = await memoryStore.upsertMemory({
        resourceId: 'shared_res',
        kind: 'semantic',
        content: 'default tenant checkout redis timeout note',
        idempotencyKey: 'same_idem_key',
      });
      expect(defaultMem.deduplicated).toBe(false);
      expect(defaultMem.record.tenantId).toBe(DEFAULT_TENANT_ID);

      const memA1 = await memoryStore.upsertMemory({
        tenantId: 'tenant_a',
        resourceId: 'shared_res',
        kind: 'semantic',
        content: 'tenant_a checkout redis timeout note alpha',
        idempotencyKey: 'same_idem_key',
        importance: 0.9,
      });
      const memB1 = await memoryStore.upsertMemory({
        tenantId: 'tenant_b',
        resourceId: 'shared_res',
        kind: 'semantic',
        content: 'tenant_b checkout redis timeout note beta',
        idempotencyKey: 'same_idem_key',
        importance: 0.9,
      });

      expect(memA1.deduplicated).toBe(false);
      expect(memB1.deduplicated).toBe(false);
      expect(memA1.record.memoryId).not.toBe(memB1.record.memoryId);
      expect(memA1.record.memoryId).not.toBe(defaultMem.record.memoryId);
      expect(memA1.record.tenantId).toBe('tenant_a');
      expect(memB1.record.tenantId).toBe('tenant_b');

      // Duplicate within same tenant deduplicates strictly to that tenant's record
      const memADup = await memoryStore.upsertMemory({
        tenantId: 'tenant_a',
        resourceId: 'shared_res',
        kind: 'semantic',
        content: 'should deduplicate under tenant_a',
        idempotencyKey: 'same_idem_key',
      });
      expect(memADup.deduplicated).toBe(true);
      expect(memADup.record.memoryId).toBe(memA1.record.memoryId);

      // searchMemories on shared resourceId returns zero cross-tenant hits
      const hitsA = await memoryStore.searchMemories({
        tenantId: 'tenant_a',
        resourceId: 'shared_res',
        query: 'checkout redis timeout',
      });
      expect(hitsA.map(h => h.record.memoryId)).toEqual([memA1.record.memoryId]);

      const hitsB = await memoryStore.searchMemories({
        tenantId: 'tenant_b',
        resourceId: 'shared_res',
        query: 'checkout redis timeout',
      });
      expect(hitsB.map(h => h.record.memoryId)).toEqual([memB1.record.memoryId]);

      // listMemories on shared resourceId returns zero cross-tenant items
      expect((await memoryStore.listMemories({ tenantId: 'tenant_a', resourceId: 'shared_res' })).map(m => m.memoryId)).toEqual([
        memA1.record.memoryId,
      ]);
      expect((await memoryStore.listMemories({ tenantId: 'tenant_b', resourceId: 'shared_res' })).map(m => m.memoryId)).toEqual([
        memB1.record.memoryId,
      ]);
      expect((await memoryStore.listMemories({ resourceId: 'shared_res' })).map(m => m.memoryId)).toEqual([
        defaultMem.record.memoryId,
      ]);

      // Cross-tenant deleteMemory returns false and preserves the record
      expect(await memoryStore.deleteMemory(memA1.record.memoryId, 'tenant_b')).toBe(false);
      expect(await memoryStore.listMemories({ tenantId: 'tenant_a', resourceId: 'shared_res' })).toHaveLength(1);

      // Same-tenant deleteMemory succeeds and leaves tenant_b untouched
      expect(await memoryStore.deleteMemory(memA1.record.memoryId, 'tenant_a')).toBe(true);
      expect(await memoryStore.listMemories({ tenantId: 'tenant_a', resourceId: 'shared_res' })).toEqual([]);
      expect(await memoryStore.listMemories({ tenantId: 'tenant_b', resourceId: 'shared_res' })).toHaveLength(1);

      // After tenant_a deletes its record, same idempotencyKey can be re-inserted for tenant_a
      const memAReinserted = await memoryStore.upsertMemory({
        tenantId: 'tenant_a',
        resourceId: 'shared_res',
        kind: 'semantic',
        content: 'tenant_a reinserted fact',
        idempotencyKey: 'same_idem_key',
      });
      expect(memAReinserted.deduplicated).toBe(false);
      expect(memAReinserted.record.memoryId).not.toBe(memB1.record.memoryId);
    });

    it('isolates SandboxAuditStore records by tenantId while preserving backward-compatible queries', async () => {
      const { runStore, sandboxAuditStore } = getBundle();
      await runStore.createRunWithEvent({ record: makeRunRecord('run_sbx_iso') });

      const recDefault = await sandboxAuditStore.recordSandboxExecution(
        makeSandboxAuditInput('run_sbx_iso', undefined, 'tc_default'),
      );
      expect(recDefault.tenantId).toBe(DEFAULT_TENANT_ID);

      const recA = await sandboxAuditStore.recordSandboxExecution(
        makeSandboxAuditInput('run_sbx_iso', 'tenant_a', 'tc_a'),
      );
      expect(recA.tenantId).toBe('tenant_a');

      const recB = await sandboxAuditStore.recordSandboxExecution(
        makeSandboxAuditInput('run_sbx_iso', 'tenant_b', 'tc_b'),
      );
      expect(recB.tenantId).toBe('tenant_b');

      expect((await sandboxAuditStore.listSandboxExecutionsByRun('run_sbx_iso', 'tenant_a')).map(r => r.toolCallId)).toEqual(['tc_a']);
      expect((await sandboxAuditStore.listSandboxExecutionsByRun('run_sbx_iso', 'tenant_b')).map(r => r.toolCallId)).toEqual(['tc_b']);
      expect((await sandboxAuditStore.listSandboxExecutionsByRun('run_sbx_iso', 'tenant_c'))).toEqual([]);
      expect((await sandboxAuditStore.listSandboxExecutionsByRun('run_sbx_iso')).map(r => r.toolCallId)).toEqual([
        'tc_default',
        'tc_a',
        'tc_b',
      ]);
    });

    it('isolates context-assembly recall and finalizeRunThreadAndMemory writes across tenants sharing resourceId', async () => {
      const { runStore, threadStore, memoryStore } = getBundle();

      await memoryStore.upsertMemory({
        tenantId: 'tenant_a',
        resourceId: 'shared_res',
        kind: 'semantic',
        content: 'tenant_a secret redis timeout runbook',
        importance: 0.9,
      });
      await memoryStore.upsertMemory({
        tenantId: 'tenant_b',
        resourceId: 'shared_res',
        kind: 'semantic',
        content: 'tenant_b secret redis timeout runbook',
        importance: 0.9,
      });

      const threadA = await threadStore.createThread({
        tenantId: 'tenant_a',
        resourceId: 'shared_res',
      });
      const threadB = await threadStore.createThread({
        tenantId: 'tenant_b',
        resourceId: 'shared_res',
      });

      await threadStore.reserveAndCreateRun({
        threadId: threadA.threadId,
        tenantId: 'tenant_a',
        userPrompt: 'Investigate redis timeout',
        createRun: async () => (await runStore.createRunWithEvent({ record: makeRunRecord('run_ctx_a') })).run,
      });
      await threadStore.reserveAndCreateRun({
        threadId: threadB.threadId,
        tenantId: 'tenant_b',
        userPrompt: 'Investigate redis timeout',
        createRun: async () => (await runStore.createRunWithEvent({ record: makeRunRecord('run_ctx_b') })).run,
      });

      // Assemble without explicit tenantId: must derive tenantId from thread.tenantId
      const ctxA = await assembleRunContext({
        runId: 'run_ctx_a',
        userPrompt: 'redis timeout runbook',
        isRecovery: false,
        threadStore,
        memoryStore,
      });
      expect(ctxA.recalledMemories?.map(m => m.content)).toEqual([
        'tenant_a secret redis timeout runbook',
      ]);

      const ctxB = await assembleRunContext({
        runId: 'run_ctx_b',
        userPrompt: 'redis timeout runbook',
        isRecovery: false,
        threadStore,
        memoryStore,
      });
      expect(ctxB.recalledMemories?.map(m => m.content)).toEqual([
        'tenant_b secret redis timeout runbook',
      ]);

      // Finalize tenant_a run -> episodic memory must be written strictly under tenant_a
      const finA = await finalizeRunThreadAndMemory({
        runId: 'run_ctx_a',
        userPrompt: 'Investigate tenant_a redis timeout',
        status: 'completed',
        report: SAMPLE_REPORT,
        thread: ctxA.thread,
        threadStore,
        memoryStore,
      });
      expect(finA.storedMemory?.record.tenantId).toBe('tenant_a');

      // Explicit tenantId override on finalizeRunThreadAndMemory persists under specified tenant
      const finB = await finalizeRunThreadAndMemory({
        runId: 'run_ctx_b',
        tenantId: 'tenant_b',
        userPrompt: 'Investigate tenant_b redis timeout',
        status: 'completed',
        report: SAMPLE_REPORT,
        thread: ctxB.thread,
        threadStore,
        memoryStore,
      });
      expect(finB.storedMemory?.record.tenantId).toBe('tenant_b');

      const listA = await memoryStore.listMemories({ tenantId: 'tenant_a', resourceId: 'shared_res' });
      const listB = await memoryStore.listMemories({ tenantId: 'tenant_b', resourceId: 'shared_res' });
      expect(listA.every(m => m.tenantId === 'tenant_a')).toBe(true);
      expect(listB.every(m => m.tenantId === 'tenant_b')).toBe(true);
      expect(listA.some(m => m.sourceRunId === 'run_ctx_a')).toBe(true);
      expect(listA.some(m => m.sourceRunId === 'run_ctx_b')).toBe(false);
      expect(listB.some(m => m.sourceRunId === 'run_ctx_b')).toBe(true);
      expect(listB.some(m => m.sourceRunId === 'run_ctx_a')).toBe(false);
    });
  });
}

registerTenantIsolationSuite('InMemory', () => {
  const runStore = new InMemoryRunStore();
  return {
    runStore,
    threadStore: new InMemoryThreadStore({ runStore }),
    memoryStore: new InMemoryMemoryStore(),
    sandboxAuditStore: new InMemorySandboxAuditStore(),
  };
});

describe('PostgreSQL store tenant isolation', () => {
  let pool: Pool;
  let runStore: PgRunStore;
  let threadStore: PgThreadStore;
  let memoryStore: PgMemoryStore;
  let sandboxAuditStore: PgSandboxAuditStore;

  beforeAll(async () => {
    pool = new Pool({ connectionString: DATABASE_URL });
    await ensureSchema(pool);
    runStore = new PgRunStore({ pool });
    threadStore = new PgThreadStore({ pool });
    memoryStore = new PgMemoryStore({ pool });
    sandboxAuditStore = new PgSandboxAuditStore({ pool });
  });

  beforeEach(async () => {
    await truncateAllTables(pool);
  });

  afterAll(async () => {
    await pool.end();
  });

  registerTenantIsolationSuite('PostgreSQL 16', () => ({
    runStore,
    threadStore,
    memoryStore,
    sandboxAuditStore,
  }));

  it('keeps fencing protection active on PgSandboxAuditStore when tenantId is provided', async () => {
    await runStore.createRunWithEvent({ record: makeRunRecord('run_pg_sbx_fence') });
    const claimed = await runStore.claimNextRun({ workerId: 'worker-1', leaseMs: 10_000 });
    expect(claimed).not.toBeNull();
    const staleFence = { ...claimed!.fence, fencingToken: claimed!.fence.fencingToken - 1 };

    await expect(
      sandboxAuditStore.recordSandboxExecution(
        makeSandboxAuditInput('run_pg_sbx_fence', 'tenant_a', 'tc_stale'),
        staleFence,
      ),
    ).rejects.toBeInstanceOf(LeaseLostError);
    expect(await sandboxAuditStore.listSandboxExecutionsByRun('run_pg_sbx_fence', 'tenant_a')).toEqual([]);

    const saved = await sandboxAuditStore.recordSandboxExecution(
      makeSandboxAuditInput('run_pg_sbx_fence', 'tenant_a', 'tc_ok'),
      claimed!.fence,
    );
    expect(saved.tenantId).toBe('tenant_a');
    expect((await sandboxAuditStore.listSandboxExecutionsByRun('run_pg_sbx_fence', 'tenant_a')).map(r => r.toolCallId)).toEqual(['tc_ok']);
    expect(await sandboxAuditStore.listSandboxExecutionsByRun('run_pg_sbx_fence', 'tenant_b')).toEqual([]);
  });
});
