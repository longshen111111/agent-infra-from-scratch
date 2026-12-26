import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { Pool } from 'pg';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { z } from 'zod';
import {
  DEFAULT_TENANT_ID,
  DefaultToolPolicyEngine,
  ProcessSandboxBackend,
  ScriptedMockModel,
  defineSandboxedTool,
  type AuthPrincipal,
  type TokenUsage,
  type ToolDefinition,
} from '@agent-infra/core';
import { PgAuthzAuditStore } from './db/pg-authz-audit-store.js';
import { PgMemoryStore } from './db/pg-memory-store.js';
import { PgRunStore } from './db/pg-run-store.js';
import { PgSandboxAuditStore } from './db/pg-sandbox-audit-store.js';
import { PgTenantStore } from './db/pg-tenant-store.js';
import { PgThreadStore } from './db/pg-thread-store.js';
import { ensureSchema, truncateAllTables } from './db/schema.js';
import { PgListenEventBus } from './distributed/event-bus.js';
import { isLeaseLostError, type LeaseLostError } from './distributed/fencing.js';
import { WorkerRuntime } from './distributed/worker-runtime.js';

const DATABASE_URL =
  process.env.TEST_DATABASE_URL ??
  process.env.DATABASE_URL ??
  'postgresql://agent_infra:agent_infra_dev@127.0.0.1:5432/agent_infra';

const SAMPLE_TOOL_PATH = fileURLToPath(
  new URL('../../../packages/core/src/test-fixtures/sample-sandbox-tool.mjs', import.meta.url),
);

function usage(total: number): TokenUsage {
  const input = Math.floor(total * 0.7);
  return { inputTokens: input, outputTokens: total - input, totalTokens: total };
}

function createDeferred<T = void>() {
  let resolve!: (value: T | PromiseLike<T>) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

async function waitFor(
  predicate: () => Promise<boolean> | boolean,
  timeoutMs = 10_000,
  intervalMs = 20,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise(resolve => setTimeout(resolve, intervalMs));
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for condition`);
}

function makeFinalReportText(
  rootCause: string,
  excerpt = '2026-12-26T01:00:02Z ERROR db_pool exhausted (50/50)',
): string {
  return JSON.stringify({
    rootCause,
    evidence: [{ lineNumber: 2, excerpt }],
  });
}

describe('T6: Distributed WorkerRuntime/WorkerExecutor FGA, fenced authz audit & tenant propagation (real PG 16)', () => {
  let pool: Pool;
  let store: PgRunStore;
  let tenantStore: PgTenantStore;
  let authzAuditStore: PgAuthzAuditStore;
  let sandboxAuditStore: PgSandboxAuditStore;
  let threadStore: PgThreadStore;
  let memoryStore: PgMemoryStore;
  const activeWorkers: WorkerRuntime[] = [];
  const activeBuses: PgListenEventBus[] = [];
  const tempDirs: string[] = [];

  beforeAll(async () => {
    pool = new Pool({ connectionString: DATABASE_URL });
    await ensureSchema(pool);
    store = new PgRunStore({ pool });
    tenantStore = new PgTenantStore({ pool });
    authzAuditStore = new PgAuthzAuditStore({ pool });
    sandboxAuditStore = new PgSandboxAuditStore({ pool });
    threadStore = new PgThreadStore({ pool });
    memoryStore = new PgMemoryStore({ pool });
  });

  beforeEach(async () => {
    await truncateAllTables(pool);
  });

  afterEach(async () => {
    while (activeWorkers.length > 0) {
      await activeWorkers.pop()!.stop();
    }
    while (activeBuses.length > 0) {
      await activeBuses.pop()!.close();
    }
    while (tempDirs.length > 0) {
      fs.rmSync(tempDirs.pop()!, { recursive: true, force: true });
    }
  });

  afterAll(async () => {
    await pool.end();
  });

  async function createBus(channels: Array<'run_available' | 'run_cancel'> = ['run_available', 'run_cancel']) {
    const bus = new PgListenEventBus({ connectionString: DATABASE_URL, channels });
    await bus.start();
    activeBuses.push(bus);
    return bus;
  }

  function createDynamicPolicyEngine() {
    return new DefaultToolPolicyEngine(tenantId =>
      tenantStore.listToolPolicies(tenantId, { enabledOnly: true }),
    );
  }

  function createSandboxBackend() {
    const baseDir = fs.mkdtempSync(path.join(os.tmpdir(), 'agent-infra-t6-'));
    tempDirs.push(baseDir);
    return new ProcessSandboxBackend({ workspaceBaseDir: baseDir });
  }

  async function createQueuedRun(params: {
    runId: string;
    tenantId: string;
    userPrompt: string;
    principal: AuthPrincipal;
  }) {
    const now = new Date().toISOString();
    await store.createRunWithEvent({
      record: {
        runId: params.runId,
        tenantId: params.tenantId,
        priority: 0,
        principal: params.principal,
        status: 'queued',
        userPrompt: params.userPrompt,
        createdAt: now,
        updatedAt: now,
      },
      maxAttempts: 3,
    });
  }

  it('1. denies tool calls via FGA policy with authorization_denied, zero side effects, redacted event, and persisted authz audit', async () => {
    const tenantId = 'tenant-deny';
    const principal: AuthPrincipal = {
      tenantId,
      subjectId: 'op-deny-1',
      roles: ['operator'],
    };
    await tenantStore.createTenant({ tenantId, name: 'Deny Tenant' });
    await tenantStore.createToolPolicy({
      policyId: 'pol_allow_high_prio',
      tenantId,
      name: 'Allow all high priority',
      effect: 'allow',
      priority: 100,
      roles: ['operator'],
      toolPatterns: ['*'],
      enabled: true,
    });
    await tenantStore.createToolPolicy({
      policyId: 'pol_deny_secret',
      tenantId,
      name: 'Explicit deny secret tool',
      effect: 'deny',
      priority: 10,
      roles: ['operator'],
      toolPatterns: ['secret_tool'],
      enabled: true,
    });

    let toolExecCount = 0;
    const secretTool: ToolDefinition = {
      name: 'secret_tool',
      description: 'Sensitive operation',
      inputSchema: z.object({ secretToken: z.string() }),
      requiresApproval: true,
      execute: async () => {
        toolExecCount += 1;
        return { ok: true };
      },
    };

    const bus = await createBus();
    const errors: Error[] = [];
    const worker = new WorkerRuntime({
      workerId: 'worker-t6-deny',
      store: new PgRunStore({ pool }),
      eventBus: bus,
      modelFactory: () =>
        new ScriptedMockModel([
          {
            finishReason: 'tool_calls',
            toolCalls: [
              { id: 'tc_deny_1', name: 'secret_tool', arguments: { secretToken: 'SUPER_SECRET_XYZ' } },
            ],
            usage: usage(40),
          },
          { finishReason: 'stop', text: makeFinalReportText('Should never be reached'), usage: usage(20) },
        ]),
      tools: [secretTool],
      sandboxBackend: createSandboxBackend(),
      sandboxAuditStore,
      toolPolicyEngine: createDynamicPolicyEngine(),
      authzAuditStore,
      maxConcurrency: 1,
      leaseMs: 10_000,
      heartbeatIntervalMs: 2_000,
      minBackoffMs: 20,
      maxBackoffMs: 100,
      onError: err => errors.push(err),
    });
    activeWorkers.push(worker);
    await worker.start();

    await createQueuedRun({
      runId: 'run_t6_deny',
      tenantId,
      userPrompt: 'Attempt secret tool',
      principal,
    });

    await waitFor(async () => (await store.getRun('run_t6_deny'))?.status === 'failed');

    const run = await store.getRun('run_t6_deny');
    expect(run?.stopReason).toBe('authorization_denied');
    expect(toolExecCount).toBe(0);
    expect(await store.listApprovalsByRun('run_t6_deny')).toEqual([]);
    expect(await sandboxAuditStore.listSandboxExecutionsByRun('run_t6_deny')).toEqual([]);

    const events = await store.listEventsAfter('run_t6_deny', 0);
    const authzEvents = events.filter(e => e.type === 'tool.authorization');
    expect(authzEvents).toHaveLength(1);
    expect(authzEvents[0]!.payload).toMatchObject({
      tenantId,
      subjectId: 'op-deny-1',
      toolCallId: 'tc_deny_1',
      toolName: 'secret_tool',
      decision: 'deny',
      matchedPolicyId: 'pol_deny_secret',
    });
    expect(JSON.stringify(authzEvents[0]!.payload)).not.toContain('SUPER_SECRET_XYZ');

    const audits = await authzAuditStore.listAuthzAuditsByRun('run_t6_deny', tenantId);
    expect(audits).toHaveLength(1);
    expect(audits[0]).toMatchObject({
      tenantId,
      runId: 'run_t6_deny',
      step: 1,
      toolCallId: 'tc_deny_1',
      subjectId: 'op-deny-1',
      roles: ['operator'],
      action: 'tool:execute',
      resource: 'secret_tool',
      decision: 'deny',
      matchedPolicyId: 'pol_deny_secret',
    });
    expect(audits[0]!.reason).not.toContain('SUPER_SECRET_XYZ');
    expect(await authzAuditStore.listAuthzAuditsByRun('run_t6_deny', 'other-tenant')).toEqual([]);
    expect(errors).toEqual([]);
  });

  it('2. re-checks FGA after HITL approval resume and aborts with authorization_denied when denied while suspended', async () => {
    const tenantId = 'tenant-hitl';
    const principal: AuthPrincipal = {
      tenantId,
      subjectId: 'op-hitl-1',
      roles: ['operator'],
    };
    await tenantStore.createTenant({ tenantId, name: 'HITL Tenant' });
    await tenantStore.createToolPolicy({
      policyId: 'pol_hitl_req',
      tenantId,
      name: 'Require approval for create_ticket',
      effect: 'require_approval',
      priority: 50,
      roles: ['operator'],
      toolPatterns: ['create_ticket'],
      enabled: true,
    });

    let toolExecCount = 0;
    const ticketTool: ToolDefinition = {
      name: 'create_ticket',
      description: 'Create incident ticket',
      inputSchema: z.object({ title: z.string() }),
      execute: async () => {
        toolExecCount += 1;
        return { ticketId: 'T-1' };
      },
    };

    const bus = await createBus();
    const errors: Error[] = [];
    const worker = new WorkerRuntime({
      workerId: 'worker-t6-hitl',
      store: new PgRunStore({ pool }),
      eventBus: bus,
      modelFactory: () =>
        new ScriptedMockModel([
          {
            finishReason: 'tool_calls',
            toolCalls: [{ id: 'tc_hitl_1', name: 'create_ticket', arguments: { title: 'Restart DB' } }],
            usage: usage(40),
          },
          { finishReason: 'stop', text: makeFinalReportText('Should not complete'), usage: usage(20) },
        ]),
      tools: [ticketTool],
      toolPolicyEngine: createDynamicPolicyEngine(),
      authzAuditStore,
      maxConcurrency: 1,
      leaseMs: 10_000,
      heartbeatIntervalMs: 2_000,
      minBackoffMs: 20,
      maxBackoffMs: 100,
      onError: err => errors.push(err),
    });
    activeWorkers.push(worker);
    await worker.start();

    await createQueuedRun({
      runId: 'run_t6_hitl',
      tenantId,
      userPrompt: 'Create ticket after approval',
      principal,
    });

    await waitFor(async () => (await store.getRun('run_t6_hitl'))?.status === 'waiting_approval');
    const approvals = await store.listApprovalsByRun('run_t6_hitl');
    expect(approvals).toHaveLength(1);
    expect(toolExecCount).toBe(0);

    await tenantStore.createToolPolicy({
      policyId: 'pol_hitl_deny_after',
      tenantId,
      name: 'Deny create_ticket while suspended',
      effect: 'deny',
      priority: 10,
      roles: ['operator'],
      toolPatterns: ['create_ticket'],
      enabled: true,
    });

    const decided = await store.decideApproval({
      approvalId: approvals[0]!.approvalId,
      decision: 'approved',
      decidedBy: 'approver-1',
    });
    expect(decided.kind).toBe('applied');

    await waitFor(async () => (await store.getRun('run_t6_hitl'))?.status === 'failed');
    const finalRun = await store.getRun('run_t6_hitl');
    expect(finalRun?.stopReason).toBe('authorization_denied');
    expect(toolExecCount).toBe(0);

    const audits = await authzAuditStore.listAuthzAuditsByRun('run_t6_hitl', tenantId);
    expect(audits.map(a => a.decision)).toEqual(['require_approval', 'deny']);
    expect(audits[0]!.matchedPolicyId).toBe('pol_hitl_req');
    expect(audits[1]!.matchedPolicyId).toBe('pol_hitl_deny_after');
    expect(errors).toEqual([]);
  });

  it('3. stale-fence zombie worker hits LeaseLostError in onAuthzAudit, exits silently, and leaves zero dirty audit rows', async () => {
    const tenantId = 'tenant-fence';
    const principal: AuthPrincipal = {
      tenantId,
      subjectId: 'op-fence-1',
      roles: ['operator'],
    };
    await tenantStore.createTenant({ tenantId, name: 'Fence Tenant' });

    const w1EnteredAuthz = createDeferred<void>();
    const releaseW1Authz = createDeferred<void>();
    const w1LeaseLost: LeaseLostError[] = [];
    const w1Errors: Error[] = [];

    const bus1 = await createBus();
    const worker1 = new WorkerRuntime({
      workerId: 'worker-t6-zombie',
      store: new PgRunStore({ pool }),
      eventBus: bus1,
      modelFactory: () =>
        new ScriptedMockModel([
          {
            finishReason: 'tool_calls',
            toolCalls: [{ id: 'tc_fence_1', name: 'guarded_tool', arguments: {} }],
            usage: usage(20),
          },
          { finishReason: 'stop', text: makeFinalReportText('Zombie should never finish'), usage: usage(20) },
        ]),
      tools: [
        {
          name: 'guarded_tool',
          description: 'Guarded tool',
          inputSchema: z.object({}),
          execute: async () => ({ ok: true }),
        },
      ],
      toolPolicyEngine: {
        authorizeToolCall: async () => {
          w1EnteredAuthz.resolve();
          await releaseW1Authz.promise;
          return {
            decision: 'allow',
            matchedPolicyId: 'pol_zombie_dirty',
            reason: 'zombie attempt',
          };
        },
      },
      authzAuditStore,
      maxConcurrency: 1,
      leaseMs: 10_000,
      heartbeatIntervalMs: 5_000,
      minBackoffMs: 20,
      maxBackoffMs: 100,
      onLeaseLost: err => w1LeaseLost.push(err),
      onError: err => w1Errors.push(err),
    });
    activeWorkers.push(worker1);
    await worker1.start();

    await createQueuedRun({
      runId: 'run_t6_fence',
      tenantId,
      userPrompt: 'Fence audit test',
      principal,
    });

    await w1EnteredAuthz.promise;

    await pool.query(
      `UPDATE runs SET lease_expires_at = clock_timestamp() - interval '5 seconds' WHERE run_id = $1`,
      ['run_t6_fence'],
    );
    const w2Claim = await store.claimNextRun({ workerId: 'worker-t6-winner', leaseMs: 10_000 });
    expect(w2Claim?.run.runId).toBe('run_t6_fence');
    expect(w2Claim?.fence.fencingToken).toBe(2);

    releaseW1Authz.resolve();

    await waitFor(() => w1LeaseLost.length === 1);
    expect(isLeaseLostError(w1LeaseLost[0])).toBe(true);
    expect(w1Errors).toEqual([]);

    const dirtyRows = await authzAuditStore.listAuthzAuditsByRun('run_t6_fence', tenantId);
    expect(dirtyRows).toEqual([]);

    const stillRunning = await store.getRun('run_t6_fence');
    expect(stillRunning?.status).toBe('running');
    expect(stillRunning?.leaseOwner).toBe('worker-t6-winner');
    expect(stillRunning?.fencingToken).toBe(2);
  });

  it('4. single-slot tenant (maxConcurrentRuns=1) does not self-lock on lease expiry and Worker-2 inherits principal_json', async () => {
    const tenantId = 'tenant-single-slot';
    const principal: AuthPrincipal = {
      tenantId,
      subjectId: 'op-recover',
      roles: ['operator'],
    };
    await tenantStore.createTenant({
      tenantId,
      name: 'Single Slot Tenant',
      maxConcurrentRuns: 1,
    });
    await tenantStore.createToolPolicy({
      policyId: 'pol_slot_eq_tenant',
      tenantId,
      name: 'Allow ops_tool only for own tenant',
      effect: 'allow',
      priority: 50,
      roles: ['operator'],
      toolPatterns: ['ops_tool'],
      argConditions: [{ path: 'tenantId', op: 'eq_principal_tenant' }],
      enabled: true,
    });

    const w1Stalled = createDeferred<void>();
    const releaseW1 = createDeferred<void>();
    const w1LeaseLost: LeaseLostError[] = [];

    const bus1 = await createBus();
    const worker1 = new WorkerRuntime({
      workerId: 'worker-t6-slot-1',
      store: new PgRunStore({ pool }),
      eventBus: bus1,
      modelFactory: () => ({
        generate: async ({ abortSignal }) => {
          w1Stalled.resolve();
          await Promise.race([
            releaseW1.promise,
            new Promise<void>(resolve => {
              if (abortSignal?.aborted) {
                resolve();
                return;
              }
              abortSignal?.addEventListener('abort', () => resolve(), { once: true });
            }),
          ]);
          return {
            finishReason: 'stop',
            text: makeFinalReportText('Stale worker should never commit'),
            toolCalls: [],
            usage: usage(10),
          };
        },
      }),
      toolPolicyEngine: createDynamicPolicyEngine(),
      authzAuditStore,
      maxConcurrency: 1,
      leaseMs: 10_000,
      heartbeatIntervalMs: 5_000,
      minBackoffMs: 20,
      maxBackoffMs: 100,
      onLeaseLost: err => w1LeaseLost.push(err),
    });
    activeWorkers.push(worker1);
    try {
      await worker1.start();

      await createQueuedRun({
        runId: 'run_t6_slot',
        tenantId,
        userPrompt: 'Recover single-slot tenant run',
        principal,
      });

      await w1Stalled.promise;

      await pool.query(
        `UPDATE runs SET lease_expires_at = clock_timestamp() - interval '5 seconds' WHERE run_id = $1`,
        ['run_t6_slot'],
      );

      let observedPrincipal: AuthPrincipal | undefined;
      let opsToolRuns = 0;
      const bus2 = await createBus();
      const worker2 = new WorkerRuntime({
        workerId: 'worker-t6-slot-2',
        store: new PgRunStore({ pool }),
        eventBus: bus2,
        modelFactory: ctx => {
          observedPrincipal = ctx.run.principal;
          return new ScriptedMockModel([
            {
              finishReason: 'tool_calls',
              toolCalls: [{ id: 'tc_slot_1', name: 'ops_tool', arguments: { tenantId } }],
              usage: usage(30),
            },
            {
              finishReason: 'stop',
              text: makeFinalReportText('Recovered with persisted principal'),
              usage: usage(30),
            },
          ]);
        },
        tools: [
          {
            name: 'ops_tool',
            description: 'Tenant-scoped ops tool',
            inputSchema: z.object({ tenantId: z.string() }),
            execute: async (_args, ctx) => {
              opsToolRuns += 1;
              expect(ctx.principal).toEqual(principal);
              ctx.recordObservedLogLines([2]);
              return { observedLogLines: [2], ok: true };
            },
          },
        ],
        toolPolicyEngine: createDynamicPolicyEngine(),
        authzAuditStore,
        maxConcurrency: 1,
        leaseMs: 10_000,
        heartbeatIntervalMs: 2_000,
        minBackoffMs: 20,
        maxBackoffMs: 100,
      });
      activeWorkers.push(worker2);
      await worker2.start();

      await waitFor(async () => (await store.getRun('run_t6_slot'))?.status === 'completed');
      releaseW1.resolve();
      await waitFor(() => w1LeaseLost.length === 1);
      expect(isLeaseLostError(w1LeaseLost[0])).toBe(true);

      const completed = await store.getRun('run_t6_slot');
      expect(completed?.status).toBe('completed');
      expect(completed?.leaseOwner).toBe('worker-t6-slot-2');
      expect(completed?.fencingToken).toBe(2);
      expect(observedPrincipal).toEqual(principal);
      expect(opsToolRuns).toBe(1);

      const audits = await authzAuditStore.listAuthzAuditsByRun('run_t6_slot', tenantId);
      expect(audits).toHaveLength(1);
      expect(audits[0]).toMatchObject({
        tenantId,
        subjectId: 'op-recover',
        resource: 'ops_tool',
        decision: 'allow',
        matchedPolicyId: 'pol_slot_eq_tenant',
      });
    } finally {
      releaseW1.resolve();
    }
  });

  it('5. propagates run.tenantId to sandbox_executions, memory_items, and authz_audit_logs', async () => {
    const tenantId = 'tenant-mt';
    const resourceId = 'shared-resource';
    const principal: AuthPrincipal = {
      tenantId,
      subjectId: 'op-mt',
      roles: ['operator'],
    };
    await tenantStore.createTenant({ tenantId, name: 'Multi-tenant Context' });
    await tenantStore.createToolPolicy({
      policyId: 'pol_mt_allow_sbx',
      tenantId,
      name: 'Allow sandbox log reader',
      effect: 'allow',
      priority: 50,
      roles: ['operator'],
      toolPatterns: ['read_logs_sandbox'],
      enabled: true,
    });

    const thread = await threadStore.createThread({
      tenantId,
      resourceId,
      title: 'MT Thread',
    });

    const readLogsTool = defineSandboxedTool({
      name: 'read_logs_sandbox',
      description: 'Read diagnostic log lines in sandbox',
      inputSchema: z.object({
        file: z.string().min(1),
        startLine: z.number().int().min(1),
        endLine: z.number().int().min(1),
      }),
      sandbox: {
        policy: { timeoutMs: 5000, maxMemoryMb: 128, fsMode: 'readonly_workspace' },
        entrypoint: { kind: 'module', modulePath: SAMPLE_TOOL_PATH },
        workspaceFiles: {
          'pay.log': [
            '2026-12-26T01:00:01Z INFO boot ok',
            '2026-12-26T01:00:02Z ERROR db_pool exhausted (50/50)',
          ].join('\n'),
        },
      },
    });

    const reserved = await threadStore.reserveAndCreateRun({
      threadId: thread.threadId,
      tenantId,
      userPrompt: 'Investigate db pool for tenant-mt',
      createRun: async () => {
        const now = new Date().toISOString();
        const { run } = await store.createRunWithEvent({
          record: {
            runId: 'run_t6_mt',
            tenantId,
            priority: 0,
            principal,
            status: 'queued',
            userPrompt: 'Investigate db pool for tenant-mt',
            createdAt: now,
            updatedAt: now,
          },
          maxAttempts: 3,
        });
        return run;
      },
    });
    expect(reserved.kind).toBe('bound');

    const bus = await createBus();
    const errors: Error[] = [];
    const worker = new WorkerRuntime({
      workerId: 'worker-t6-mt',
      store: new PgRunStore({ pool }),
      eventBus: bus,
      modelFactory: () =>
        new ScriptedMockModel([
          {
            finishReason: 'tool_calls',
            toolCalls: [
              {
                id: 'tc_mt_1',
                name: 'read_logs_sandbox',
                arguments: { file: 'pay.log', startLine: 1, endLine: 2 },
              },
            ],
            usage: usage(40),
          },
          {
            finishReason: 'stop',
            text: makeFinalReportText('DB pool exhausted in tenant-mt'),
            usage: usage(30),
          },
        ]),
      tools: [readLogsTool],
      sandboxBackend: createSandboxBackend(),
      sandboxAuditStore,
      toolPolicyEngine: createDynamicPolicyEngine(),
      authzAuditStore,
      threadStore,
      memoryStore,
      maxConcurrency: 1,
      leaseMs: 10_000,
      heartbeatIntervalMs: 2_000,
      minBackoffMs: 20,
      maxBackoffMs: 100,
      onError: err => errors.push(err),
    });
    activeWorkers.push(worker);
    await worker.start();

    await waitFor(async () => (await store.getRun('run_t6_mt'))?.status === 'completed');

    const sbxTenant = await sandboxAuditStore.listSandboxExecutionsByRun('run_t6_mt', tenantId);
    expect(sbxTenant).toHaveLength(1);
    expect(sbxTenant[0]!.tenantId).toBe(tenantId);
    expect(
      await sandboxAuditStore.listSandboxExecutionsByRun('run_t6_mt', DEFAULT_TENANT_ID),
    ).toEqual([]);

    const memTenant = await memoryStore.listMemories({ tenantId, resourceId });
    expect(memTenant).toHaveLength(1);
    expect(memTenant[0]!.tenantId).toBe(tenantId);
    expect(
      await memoryStore.listMemories({ tenantId: DEFAULT_TENANT_ID, resourceId }),
    ).toEqual([]);

    const auditsTenant = await authzAuditStore.listAuthzAuditsByRun('run_t6_mt', tenantId);
    expect(auditsTenant).toHaveLength(1);
    expect(auditsTenant[0]!.tenantId).toBe(tenantId);
    expect(auditsTenant[0]!.decision).toBe('allow');
    expect(errors).toEqual([]);
  });
});
