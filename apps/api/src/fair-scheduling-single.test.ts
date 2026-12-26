import { describe, expect, it, vi } from 'vitest';
import { z } from 'zod';
import {
  DefaultToolPolicyEngine,
  ScriptedMockModel,
  defineTool,
  type AuthPrincipal,
  type LoopOutcome,
  type ToolPolicyRule,
} from '@agent-infra/core';
import { InMemoryAuthzAuditStore } from './authz-audit.js';
import { DistributedRunManager } from './distributed/distributed-run-manager.js';
import {
  PriorityLimitExceededError,
  TenantQuotaExceededError,
  TenantSuspendedError,
} from './fair-scheduling.js';
import { RunManager } from './run-manager.js';
import { InMemoryRunStore } from './run-store.js';
import { InMemoryTenantStore } from './tenant-store.js';

interface Deferred<T = void> {
  promise: Promise<T>;
  resolve: (value: T | PromiseLike<T>) => void;
}

function createDeferred<T = void>(): Deferred<T> {
  let resolve!: (value: T | PromiseLike<T>) => void;
  const promise = new Promise<T>(r => {
    resolve = r;
  });
  return { promise, resolve };
}

function makeCompletedOutcome(runId: string): LoopOutcome {
  return {
    status: 'completed',
    runId,
    stopReason: 'model_finished',
    report: {
      rootCause: 'ok',
      evidence: [],
      missingEvidenceReason: 'unit test',
    },
    stepCount: 1,
    usage: { inputTokens: 10, outputTokens: 10, totalTokens: 20 },
    observedLogLines: [],
    trace: [],
  };
}

async function flushMicrotasksAndImmediates(turns = 5): Promise<void> {
  for (let i = 0; i < turns; i += 1) {
    await new Promise<void>(resolve => setImmediate(resolve));
  }
}

describe('Module 8 AC-3 (Single-node): RunManager fair scheduling, FGA, and tenant isolation', () => {
  it('dispatches higher priority runs first within the same tenant', async () => {
    const tenantStore = new InMemoryTenantStore();
    await tenantStore.createTenant({ tenantId: 'tenant-p', maxPriority: 20 });
    const store = new InMemoryRunStore({ tenantStore });
    const startOrder: string[] = [];

    const manager = new RunManager({
      store,
      tenantStore,
      maxConcurrency: 1,
      executor: async ({ runId, input }) => {
        startOrder.push(input.userPrompt);
        return makeCompletedOutcome(runId);
      },
    });

    const low = await manager.createRun({ tenantId: 'tenant-p', priority: 1, userPrompt: 'low' });
    const high = await manager.createRun({ tenantId: 'tenant-p', priority: 10, userPrompt: 'high' });

    await flushMicrotasksAndImmediates();
    await manager.waitForRun(high.runId);
    await manager.waitForRun(low.runId);
    await manager.close();

    expect(startOrder).toEqual(['high', 'low']);
  });

  it('enforces per-tenant maxConcurrentRuns without blocking other tenants', async () => {
    const tenantStore = new InMemoryTenantStore();
    await tenantStore.createTenant({ tenantId: 'noisy', maxConcurrentRuns: 1, maxPriority: 20 });
    await tenantStore.createTenant({ tenantId: 'quiet', maxConcurrentRuns: 2, maxPriority: 20 });
    const store = new InMemoryRunStore({ tenantStore });

    const a1Started = createDeferred();
    const a1Release = createDeferred();
    const b1Started = createDeferred();
    const started: string[] = [];

    const manager = new RunManager({
      store,
      tenantStore,
      maxConcurrency: 2,
      executor: async ({ runId, input }) => {
        started.push(input.userPrompt);
        if (input.userPrompt === 'A1') {
          a1Started.resolve();
          await a1Release.promise;
        }
        if (input.userPrompt === 'B1') {
          b1Started.resolve();
        }
        return makeCompletedOutcome(runId);
      },
    });

    const a1 = await manager.createRun({ tenantId: 'noisy', priority: 10, userPrompt: 'A1' });
    const a2 = await manager.createRun({ tenantId: 'noisy', priority: 10, userPrompt: 'A2' });
    const b1 = await manager.createRun({ tenantId: 'quiet', priority: 1, userPrompt: 'B1' });

    await a1Started.promise;
    await b1Started.promise;
    expect(started).toEqual(['A1', 'B1']);

    a1Release.resolve();
    await flushMicrotasksAndImmediates();
    await manager.waitForRun(a1.runId);
    await manager.waitForRun(b1.runId);
    await manager.waitForRun(a2.runId);
    await manager.close();

    expect(started).toEqual(['A1', 'B1', 'A2']);
  });

  it('favors higher schedulingWeight tenant when activeInFlight counts are equal', async () => {
    const tenantStore = new InMemoryTenantStore();
    await tenantStore.createTenant({ tenantId: 'w2', maxConcurrentRuns: 4, schedulingWeight: 2 });
    await tenantStore.createTenant({ tenantId: 'w1', maxConcurrentRuns: 4, schedulingWeight: 1 });
    const store = new InMemoryRunStore({ tenantStore });

    const gates = new Map<string, Deferred>([
      ['W2-1', createDeferred()],
      ['W1-1', createDeferred()],
    ]);
    const startedInitial = {
      w2: createDeferred(),
      w1: createDeferred(),
    };
    const started: string[] = [];

    const manager = new RunManager({
      store,
      tenantStore,
      maxConcurrency: 3,
      fairSchedulingPolicy: { fairSharePenalty: 10 },
      executor: async ({ runId, input }) => {
        started.push(input.userPrompt);
        if (input.userPrompt === 'W2-1') startedInitial.w2.resolve();
        if (input.userPrompt === 'W1-1') startedInitial.w1.resolve();
        const gate = gates.get(input.userPrompt);
        if (gate) await gate.promise;
        return makeCompletedOutcome(runId);
      },
    });

    const w2First = await manager.createRun({ tenantId: 'w2', priority: 0, userPrompt: 'W2-1' });
    const w1First = await manager.createRun({ tenantId: 'w1', priority: 0, userPrompt: 'W1-1' });
    await startedInitial.w2.promise;
    await startedInitial.w1.promise;

    // With W2-1 (load 1/2 = 0.5, score -5) and W1-1 (load 1/1 = 1.0, score -10), W2-2 wins slot 3
    const w1Second = await manager.createRun({ tenantId: 'w1', priority: 0, userPrompt: 'W1-2' });
    const w2Second = await manager.createRun({ tenantId: 'w2', priority: 0, userPrompt: 'W2-2' });
    await flushMicrotasksAndImmediates();

    expect(new Set(started.slice(0, 2))).toEqual(new Set(['W2-1', 'W1-1']));
    expect(started[2]).toBe('W2-2');

    gates.get('W2-1')!.resolve();
    gates.get('W1-1')!.resolve();
    await flushMicrotasksAndImmediates();
    await Promise.all([
      manager.waitForRun(w2First.runId),
      manager.waitForRun(w1First.runId),
      manager.waitForRun(w2Second.runId),
      manager.waitForRun(w1Second.runId),
    ]);
    await manager.close();

    expect(started[3]).toBe('W1-2');
  });

  it('prevents starvation by aging long-waiting low-priority runs above fresh high-priority runs', async () => {
    const tenantStore = new InMemoryTenantStore();
    await tenantStore.createTenant({ tenantId: 'tenant-age', maxPriority: 20 });
    const store = new InMemoryRunStore({ tenantStore });

    const oldIso = new Date(Date.now() - 10_000).toISOString();
    const nowIso = new Date().toISOString();

    await store.createRunWithEvent({
      record: {
        runId: 'run_old_low',
        tenantId: 'tenant-age',
        priority: 0,
        status: 'queued',
        userPrompt: 'old-low',
        createdAt: oldIso,
        updatedAt: oldIso,
        nextAttemptAt: oldIso,
      },
    });
    await store.createRunWithEvent({
      record: {
        runId: 'run_new_high',
        tenantId: 'tenant-age',
        priority: 10,
        status: 'queued',
        userPrompt: 'new-high',
        createdAt: nowIso,
        updatedAt: nowIso,
        nextAttemptAt: nowIso,
      },
    });

    const startOrder: string[] = [];
    const manager = new RunManager({
      store,
      tenantStore,
      maxConcurrency: 1,
      fairSchedulingPolicy: { agingIntervalMs: 500, maxAgingBoost: 100, fairSharePenalty: 0 },
      executor: async ({ runId, input }) => {
        startOrder.push(input.userPrompt);
        return makeCompletedOutcome(runId);
      },
    });

    await manager.recoverIncompleteRuns();
    await flushMicrotasksAndImmediates();
    await manager.waitForRun('run_old_low');
    await manager.waitForRun('run_new_high');
    await manager.close();

    // old-low aged 10_000ms / 500ms = +20 > new-high priority 10
    expect(startOrder).toEqual(['old-low', 'new-high']);
  });

  it('wires FGA deny/require_approval/resume-recheck and AuthzAuditStore in single-node RunManager and frees slots on suspend', async () => {
    const tenantStore = new InMemoryTenantStore();
    await tenantStore.createTenant({ tenantId: 'tenant-fga' });
    const store = new InMemoryRunStore({ tenantStore });
    const authzAuditStore = new InMemoryAuthzAuditStore();

    const principal: AuthPrincipal = {
      tenantId: 'tenant-fga',
      subjectId: 'alice',
      roles: ['operator'],
    };

    const deploySpy = vi.fn(() => ({ deployed: true }));
    const deleteSpy = vi.fn(() => ({ deleted: true }));

    let policies: ToolPolicyRule[] = [
      {
        policyId: 'pol_deploy_approve',
        tenantId: 'tenant-fga',
        name: 'Approve deploys',
        effect: 'require_approval',
        priority: 10,
        toolPatterns: ['deploy_svc'],
        enabled: true,
      },
    ];
    const toolPolicyEngine = new DefaultToolPolicyEngine(async () => policies);

    const manager = new RunManager({
      store,
      tenantStore,
      maxConcurrency: 1,
      toolPolicyEngine,
      authzAuditStore,
      createTools: () => [
        defineTool({
          name: 'deploy_svc',
          description: 'deploy service',
          inputSchema: z.object({ service: z.string() }),
          execute: deploySpy,
        }),
        defineTool({
          name: 'delete_all',
          description: 'delete everything',
          inputSchema: z.object({}),
          execute: deleteSpy,
        }),
      ],
      createModel: (input, ctx) => {
        if (input.userPrompt === 'deny-me') {
          return new ScriptedMockModel([
            {
              finishReason: 'tool_calls',
              toolCalls: [{ id: 'tc_del', name: 'delete_all', arguments: {} }],
              usage: { inputTokens: 10, outputTokens: 10, totalTokens: 20 },
            },
          ]);
        }
        if (ctx?.resumed) {
          return new ScriptedMockModel([]);
        }
        return new ScriptedMockModel([
          {
            finishReason: 'tool_calls',
            toolCalls: [{ id: 'tc_dep', name: 'deploy_svc', arguments: { service: 'api' } }],
            usage: { inputTokens: 10, outputTokens: 10, totalTokens: 20 },
          },
        ]);
      },
    });

    // 1. Run 1 suspends on FGA require_approval and frees the single concurrency slot
    const suspendedRun = await manager.createRun({
      tenantId: 'tenant-fga',
      principal,
      userPrompt: 'deploy-me',
    });
    await flushMicrotasksAndImmediates();
    await manager.waitForRun(suspendedRun.runId);
    const afterSuspend = await store.getRun(suspendedRun.runId);
    expect(afterSuspend?.status).toBe('waiting_approval');
    expect(afterSuspend?.pendingApprovalId).toBeDefined();
    expect(deploySpy).not.toHaveBeenCalled();

    // 2. Run 2 uses the freed slot and gets hard-stopped by FGA default-deny
    const deniedRun = await manager.createRun({
      tenantId: 'tenant-fga',
      principal,
      userPrompt: 'deny-me',
    });
    await flushMicrotasksAndImmediates();
    await manager.waitForRun(deniedRun.runId);
    const afterDeny = await store.getRun(deniedRun.runId);
    expect(afterDeny?.status).toBe('failed');
    expect(afterDeny?.stopReason).toBe('authorization_denied');
    expect(deleteSpy).not.toHaveBeenCalled();

    const denyAudits = await authzAuditStore.listAuthzAuditsByRun(deniedRun.runId, 'tenant-fga');
    expect(denyAudits).toHaveLength(1);
    expect(denyAudits[0]).toMatchObject({
      tenantId: 'tenant-fga',
      runId: deniedRun.runId,
      subjectId: 'alice',
      roles: ['operator'],
      action: 'tool:execute',
      resource: 'delete_all',
      decision: 'deny',
    });

    // 3. Add emergency deny policy, then approve suspended run -> resume re-check blocks execution
    policies = [
      ...policies,
      {
        policyId: 'pol_deploy_deny',
        tenantId: 'tenant-fga',
        name: 'Freeze deploys',
        effect: 'deny',
        priority: 100,
        toolPatterns: ['deploy_svc'],
        enabled: true,
      },
    ];
    const decided = await manager.decideApproval({
      approvalId: afterSuspend!.pendingApprovalId!,
      tenantId: 'tenant-fga',
      decision: 'approved',
      decidedBy: 'approver-1',
    });
    expect(decided.kind).toBe('applied');
    await flushMicrotasksAndImmediates();
    await manager.waitForRun(suspendedRun.runId);

    const afterRecheck = await store.getRun(suspendedRun.runId);
    expect(afterRecheck?.status).toBe('failed');
    expect(afterRecheck?.stopReason).toBe('authorization_denied');
    expect(deploySpy).not.toHaveBeenCalled();

    const deployAudits = await authzAuditStore.listAuthzAuditsByRun(suspendedRun.runId, 'tenant-fga');
    expect(deployAudits.map(a => a.decision)).toEqual(['require_approval', 'deny']);
    expect(deployAudits[1]?.matchedPolicyId).toBe('pol_deploy_deny');
    await manager.close();
  });

  it('enforces tenant-scoped cancelRun and removes queued runs from fair queue', async () => {
    const tenantStore = new InMemoryTenantStore();
    await tenantStore.createTenant({ tenantId: 'tenant-a' });
    await tenantStore.createTenant({ tenantId: 'tenant-b' });
    const store = new InMemoryRunStore({ tenantStore });

    const r1Started = createDeferred();
    const r1Release = createDeferred();
    const executed: string[] = [];

    const manager = new RunManager({
      store,
      tenantStore,
      maxConcurrency: 1,
      executor: async ({ runId, input }) => {
        executed.push(input.userPrompt);
        if (input.userPrompt === 'first') {
          r1Started.resolve();
          await r1Release.promise;
        }
        return makeCompletedOutcome(runId);
      },
    });

    const first = await manager.createRun({ tenantId: 'tenant-a', priority: 10, userPrompt: 'first' });
    const queued = await manager.createRun({ tenantId: 'tenant-a', priority: 1, userPrompt: 'queued' });
    await r1Started.promise;

    expect(await manager.cancelRun(queued.runId, 'tenant-b')).toBeNull();
    const cancelled = await manager.cancelRun(queued.runId, 'tenant-a');
    expect(cancelled?.changed).toBe(true);
    expect(cancelled?.run.status).toBe('cancelled');

    r1Release.resolve();
    await flushMicrotasksAndImmediates();
    await manager.waitForRun(first.runId);
    await manager.close();

    expect(executed).toEqual(['first']);
  });

  it('persists tenant fields, enforces quotas, and isolates cancelRun in DistributedRunManager', async () => {
    const tenantStore = new InMemoryTenantStore();
    await tenantStore.createTenant({ tenantId: 't-ok', maxQueuedRuns: 1, maxPriority: 5 });
    await tenantStore.createTenant({ tenantId: 't-susp', status: 'suspended' });
    const store = new InMemoryRunStore({ tenantStore });
    const manager = new DistributedRunManager({ store, tenantStore });

    const principal: AuthPrincipal = {
      tenantId: 't-ok',
      subjectId: 'bob',
      roles: ['operator'],
    };
    const run = await manager.createRun({
      tenantId: 't-ok',
      priority: 4,
      principal,
      userPrompt: 'distributed prompt',
    });
    expect(run.tenantId).toBe('t-ok');
    expect(run.priority).toBe(4);
    expect(run.principal).toEqual(principal);

    await expect(
      manager.createRun({ tenantId: 't-ok', priority: 1, userPrompt: 'over queue limit' }),
    ).rejects.toBeInstanceOf(TenantQuotaExceededError);
    await expect(
      manager.createRun({ tenantId: 't-ok', priority: 9, userPrompt: 'over priority limit' }),
    ).rejects.toBeInstanceOf(PriorityLimitExceededError);
    await expect(
      manager.createRun({ tenantId: 't-susp', userPrompt: 'suspended tenant' }),
    ).rejects.toBeInstanceOf(TenantSuspendedError);

    expect(await manager.cancelRun(run.runId, 'other-tenant')).toBeNull();
    expect(await manager.getRun(run.runId, 'other-tenant')).toBeUndefined();
    const cancelled = await manager.cancelRun(run.runId, 't-ok');
    expect(cancelled?.changed).toBe(true);
    expect(cancelled?.run.status).toBe('cancelled');
  });
});
