import { Client, Pool } from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { DEFAULT_TENANT_ID, type AuthPrincipal } from '@agent-infra/core';
import { PgRunStore } from './db/pg-run-store.js';
import { PgTenantStore } from './db/pg-tenant-store.js';
import { ensureSchema, truncateAllTables } from './db/schema.js';
import {
  PriorityLimitExceededError,
  TenantNotFoundError,
  TenantQuotaExceededError,
  TenantSuspendedError,
} from './fair-scheduling.js';
import { InMemoryRunStore, type RunRecord, type RunStore } from './run-store.js';
import { InMemoryTenantStore, type TenantStore } from './tenant-store.js';

const DATABASE_URL =
  process.env.TEST_DATABASE_URL ??
  process.env.DATABASE_URL ??
  'postgresql://agent_infra:agent_infra_dev@127.0.0.1:5432/agent_infra';

function makeRunRecord(
  runId: string,
  overrides: Partial<RunRecord> = {},
): RunRecord {
  const now = new Date().toISOString();
  return {
    runId,
    status: 'queued',
    userPrompt: `Prompt for ${runId}`,
    createdAt: now,
    updatedAt: now,
    ...overrides,
  };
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

function registerRunStoreAndQuotaSuite(
  label: string,
  getStores: () => { runStore: RunStore; tenantStore: TenantStore },
) {
  describe(`RunStore tenant isolation & admission quota (${label})`, () => {
    it('persists tenantId, priority, principal and isolates run & approval queries across tenants', async () => {
      const { runStore, tenantStore } = getStores();
      await tenantStore.createTenant({ tenantId: 'tenant_a', maxPriority: 10 });
      const principalA: AuthPrincipal = {
        tenantId: 'tenant_a',
        subjectId: 'alice',
        roles: ['operator'],
        credentialId: 'ak_alice',
      };

      const defaultCreated = await runStore.createRunWithEvent({
        record: makeRunRecord('run_default_fields'),
      });
      expect(defaultCreated.run.tenantId).toBe(DEFAULT_TENANT_ID);
      expect(defaultCreated.run.priority).toBe(0);
      expect(defaultCreated.run.principal).toBeUndefined();

      const createdA = await runStore.createRunWithEvent({
        record: makeRunRecord('run_iso_a', {
          tenantId: 'tenant_a',
          priority: 7,
          principal: principalA,
        }),
      });
      expect(createdA.run.tenantId).toBe('tenant_a');
      expect(createdA.run.priority).toBe(7);
      expect(createdA.run.principal).toEqual(principalA);

      // getRun isolation
      expect((await runStore.getRun('run_iso_a', 'tenant_a'))?.principal).toEqual(principalA);
      expect(await runStore.getRun('run_iso_a', 'tenant_b')).toBeUndefined();
      expect((await runStore.getRun('run_iso_a'))?.runId).toBe('run_iso_a');

      // Suspend run_iso_a for approval and verify approval isolation
      await runStore.transitionRunWithEvent({
        runId: 'run_iso_a',
        to: 'running',
        eventType: 'run.started',
      });
      const suspended = await runStore.suspendRunForApproval({
        runId: 'run_iso_a',
        approvalId: 'apr_iso_a',
        step: 1,
        toolCallId: 'tc_1',
        toolName: 'restart_pod',
        arguments: { service: 'checkout' },
      });
      expect(suspended.approval.tenantId).toBe('tenant_a');

      expect((await runStore.getApproval('apr_iso_a', 'tenant_a'))?.tenantId).toBe('tenant_a');
      expect(await runStore.getApproval('apr_iso_a', 'tenant_b')).toBeUndefined();
      expect(await runStore.listApprovalsByRun('run_iso_a', 'tenant_a')).toHaveLength(1);
      expect(await runStore.listApprovalsByRun('run_iso_a', 'tenant_b')).toEqual([]);
      expect(await runStore.listApprovalsByRun('run_iso_a')).toHaveLength(1);

      // Cross-tenant decideApproval returns not_found and keeps approval pending
      const deniedDecision = await runStore.decideApproval({
        approvalId: 'apr_iso_a',
        tenantId: 'tenant_b',
        decision: 'approved',
        decidedBy: 'mallory',
      });
      expect(deniedDecision).toEqual({ kind: 'not_found' });
      expect((await runStore.getApproval('apr_iso_a', 'tenant_a'))?.status).toBe('pending');

      // Same-tenant decideApproval succeeds
      const allowedDecision = await runStore.decideApproval({
        approvalId: 'apr_iso_a',
        tenantId: 'tenant_a',
        decision: 'approved',
        decidedBy: 'approver_a',
      });
      expect(allowedDecision.kind).toBe('applied');
    });

    it('rejects unknown, suspended, and over-priority runs with zero orphan rows', async () => {
      const { runStore, tenantStore } = getStores();

      await expect(
        runStore.createRunWithEvent({
          record: makeRunRecord('run_unknown_t', { tenantId: 'unregistered' }),
          enforceTenantQuota: true,
        }),
      ).rejects.toBeInstanceOf(TenantNotFoundError);
      expect(await runStore.getRun('run_unknown_t')).toBeUndefined();

      await tenantStore.createTenant({
        tenantId: 't_susp',
        status: 'suspended',
      });
      await expect(
        runStore.createRunWithEvent({
          record: makeRunRecord('run_susp_t', { tenantId: 't_susp' }),
          enforceTenantQuota: true,
        }),
      ).rejects.toBeInstanceOf(TenantSuspendedError);
      expect(await runStore.getRun('run_susp_t')).toBeUndefined();

      await tenantStore.createTenant({
        tenantId: 't_prio',
        maxPriority: 5,
        defaultPriority: 2,
      });
      const defaultPrioRun = await runStore.createRunWithEvent({
        record: makeRunRecord('run_def_prio', { tenantId: 't_prio' }),
        enforceTenantQuota: true,
      });
      expect(defaultPrioRun.run.priority).toBe(2);

      await expect(
        runStore.createRunWithEvent({
          record: makeRunRecord('run_over_prio', { tenantId: 't_prio', priority: 6 }),
          enforceTenantQuota: true,
        }),
      ).rejects.toBeInstanceOf(PriorityLimitExceededError);
      expect(await runStore.getRun('run_over_prio')).toBeUndefined();
    });

    it('atomically enforces maxQueuedRuns, maxRunsPerMinute, and dailyTokenQuota under concurrent submits', async () => {
      const { runStore, tenantStore } = getStores();

      // 1. maxQueuedRuns = 3 with 8 concurrent submits -> exactly 3 accepted, 5 rejected
      await tenantStore.createTenant({
        tenantId: 't_qcap',
        maxQueuedRuns: 3,
        maxRunsPerMinute: 100,
      });
      const qResults = await Promise.allSettled(
        Array.from({ length: 8 }, (_, idx) =>
          runStore.createRunWithEvent({
            record: makeRunRecord(`run_qcap_${idx}`, { tenantId: 't_qcap' }),
            enforceTenantQuota: true,
          }),
        ),
      );
      const qAccepted = qResults.filter(r => r.status === 'fulfilled');
      const qRejected = qResults.filter(
        (r): r is PromiseRejectedResult => r.status === 'rejected',
      );
      expect(qAccepted).toHaveLength(3);
      expect(qRejected).toHaveLength(5);
      for (const rej of qRejected) {
        expect(rej.reason).toBeInstanceOf(TenantQuotaExceededError);
        expect((rej.reason as TenantQuotaExceededError).quotaType).toBe('max_queued_runs');
      }

      // 2. maxRunsPerMinute = 2 with 6 concurrent submits -> exactly 2 accepted, 4 rejected
      await tenantStore.createTenant({
        tenantId: 't_rpm',
        maxQueuedRuns: 100,
        maxRunsPerMinute: 2,
      });
      const rpmResults = await Promise.allSettled(
        Array.from({ length: 6 }, (_, idx) =>
          runStore.createRunWithEvent({
            record: makeRunRecord(`run_rpm_${idx}`, { tenantId: 't_rpm' }),
            enforceTenantQuota: true,
          }),
        ),
      );
      expect(rpmResults.filter(r => r.status === 'fulfilled')).toHaveLength(2);
      const rpmRejected = rpmResults.filter(
        (r): r is PromiseRejectedResult => r.status === 'rejected',
      );
      expect(rpmRejected).toHaveLength(4);
      for (const rej of rpmRejected) {
        expect(rej.reason).toBeInstanceOf(TenantQuotaExceededError);
        expect((rej.reason as TenantQuotaExceededError).quotaType).toBe('max_runs_per_minute');
      }

      // 3. dailyTokenQuota = 1000 -> after consuming 1000 tokens today, next submit fails with daily_token_quota
      await tenantStore.createTenant({
        tenantId: 't_tok',
        maxQueuedRuns: 100,
        maxRunsPerMinute: 100,
        dailyTokenQuota: 1000,
      });
      await runStore.createRunWithEvent({
        record: makeRunRecord('run_tok_1', { tenantId: 't_tok' }),
        enforceTenantQuota: true,
      });
      await runStore.transitionRunWithEvent({
        runId: 'run_tok_1',
        to: 'running',
        eventType: 'run.started',
      });
      await runStore.transitionRunWithEvent({
        runId: 'run_tok_1',
        to: 'completed',
        patch: { usage: { inputTokens: 600, outputTokens: 400, totalTokens: 1000 } },
        eventType: 'run.completed',
      });

      let tokenErr: unknown;
      try {
        await runStore.createRunWithEvent({
          record: makeRunRecord('run_tok_2', { tenantId: 't_tok' }),
          enforceTenantQuota: true,
        });
      } catch (err) {
        tokenErr = err;
      }
      expect(tokenErr).toBeInstanceOf(TenantQuotaExceededError);
      expect((tokenErr as TenantQuotaExceededError).quotaType).toBe('daily_token_quota');
      expect(await runStore.getRun('run_tok_2')).toBeUndefined();
    });
  });
}

describe('InMemoryRunStore tenant isolation & quota', () => {
  let tenantStore: InMemoryTenantStore;
  let runStore: InMemoryRunStore;

  beforeEach(() => {
    tenantStore = new InMemoryTenantStore();
    runStore = new InMemoryRunStore({ tenantStore });
  });

  registerRunStoreAndQuotaSuite('InMemory', () => ({ runStore, tenantStore }));
});

describe('PgRunStore + PgScheduler fair scheduling & admission quota (real PG 16)', () => {
  let pool: Pool;
  let tenantStore: PgTenantStore;
  let runStore: PgRunStore;

  beforeAll(async () => {
    pool = new Pool({ connectionString: DATABASE_URL });
    await ensureSchema(pool);
    tenantStore = new PgTenantStore({ pool });
    runStore = new PgRunStore({ pool });
  });

  beforeEach(async () => {
    await truncateAllTables(pool);
  });

  afterAll(async () => {
    await pool.end();
  });

  registerRunStoreAndQuotaSuite('PostgreSQL 16', () => ({ runStore, tenantStore }));

  it('claims higher priority first within the same tenant and records scheduling metadata on event', async () => {
    await tenantStore.createTenant({ tenantId: 't_prio', maxPriority: 20 });
    await runStore.createRunWithEvent({
      record: makeRunRecord('run_p1', { tenantId: 't_prio', priority: 1 }),
    });
    await runStore.createRunWithEvent({
      record: makeRunRecord('run_p10', { tenantId: 't_prio', priority: 10 }),
    });
    await runStore.createRunWithEvent({
      record: makeRunRecord('run_p5', { tenantId: 't_prio', priority: 5 }),
    });

    const first = await runStore.claimNextRun({ workerId: 'w-1', leaseMs: 10_000 });
    expect(first?.run.runId).toBe('run_p10');
    expect(first?.event.payload).toMatchObject({
      tenantId: 't_prio',
      priority: 10,
      effectiveScore: 10,
    });

    const second = await runStore.claimNextRun({ workerId: 'w-2', leaseMs: 10_000 });
    expect(second?.run.runId).toBe('run_p5');
    expect(second?.event.payload).toMatchObject({
      tenantId: 't_prio',
      priority: 5,
    });

    const third = await runStore.claimNextRun({ workerId: 'w-3', leaseMs: 10_000 });
    expect(third?.run.runId).toBe('run_p1');
  });

  it('enforces maxConcurrentRuns with 0 oversell, isolates noisy neighbors, and does not self-lock on expired leases', async () => {
    await tenantStore.createTenant({ tenantId: 't_noisy', maxConcurrentRuns: 2 });
    await tenantStore.createTenant({ tenantId: 't_quiet', maxConcurrentRuns: 2 });

    for (let i = 0; i < 6; i += 1) {
      await runStore.createRunWithEvent({
        record: makeRunRecord(`run_noisy_${i}`, { tenantId: 't_noisy', priority: 10 }),
      });
    }

    // 8 concurrent claimNextRun calls on t_noisy (cap=2) -> strictly 2 claimed
    const claims = await Promise.all(
      Array.from({ length: 8 }, (_, idx) =>
        runStore.claimNextRun({ workerId: `worker_${idx}`, leaseMs: 30_000 }),
      ),
    );
    const won = claims.filter((c): c is NonNullable<typeof c> => c !== null);
    expect(won).toHaveLength(2);
    expect(new Set(won.map(w => w.run.runId)).size).toBe(2);

    // Noisy tenant saturated -> quiet tenant with lower priority is claimed immediately
    await runStore.createRunWithEvent({
      record: makeRunRecord('run_quiet_1', { tenantId: 't_quiet', priority: 0 }),
    });
    const quietClaim = await runStore.claimNextRun({ workerId: 'worker_q', leaseMs: 30_000 });
    expect(quietClaim?.run.runId).toBe('run_quiet_1');

    // Expire one noisy lease -> must NOT count against activeInFlight and must be reclaimable
    await pool.query(
      `UPDATE runs SET lease_expires_at = clock_timestamp() - interval '5 seconds' WHERE run_id = $1`,
      [won[0]!.run.runId],
    );
    const reclaimed = await runStore.claimNextRun({ workerId: 'worker_recover', leaseMs: 30_000 });
    expect(reclaimed?.run.runId).toBe(won[0]!.run.runId);
    expect(reclaimed?.isRecovery).toBe(true);
    expect(reclaimed?.fence.fencingToken).toBeGreaterThan(won[0]!.fence.fencingToken);
  });

  it('favors higher schedulingWeight tenant when activeInFlight is equal', async () => {
    await tenantStore.createTenant({
      tenantId: 't_w2',
      maxConcurrentRuns: 4,
      schedulingWeight: 2,
    });
    await tenantStore.createTenant({
      tenantId: 't_w1',
      maxConcurrentRuns: 4,
      schedulingWeight: 1,
    });

    // Give both tenants 1 active in-flight run
    await runStore.createRunWithEvent({
      record: makeRunRecord('run_w2_active', { tenantId: 't_w2' }),
    });
    await runStore.createRunWithEvent({
      record: makeRunRecord('run_w1_active', { tenantId: 't_w1' }),
    });
    await runStore.claimNextRun({ workerId: 'w-a', leaseMs: 30_000 });
    await runStore.claimNextRun({ workerId: 'w-b', leaseMs: 30_000 });

    // Enqueue one pending run per tenant (t_w1 slightly older to prove weight beats FIFO)
    await runStore.createRunWithEvent({
      record: makeRunRecord('run_w1_next', {
        tenantId: 't_w1',
        priority: 0,
        createdAt: '2026-07-01T10:00:00.000Z',
        updatedAt: '2026-07-01T10:00:00.000Z',
      }),
    });
    await runStore.createRunWithEvent({
      record: makeRunRecord('run_w2_next', {
        tenantId: 't_w2',
        priority: 0,
        createdAt: '2026-07-01T10:00:01.000Z',
        updatedAt: '2026-07-01T10:00:01.000Z',
      }),
    });

    // t_w2 penalty = 10*(1/2) = 5; t_w1 penalty = 10*(1/1) = 10 -> t_w2 wins
    const next = await runStore.claimNextRun({ workerId: 'w-c', leaseMs: 30_000 });
    expect(next?.run.runId).toBe('run_w2_next');
    expect(next?.event.payload.effectiveScore).toBe(-5);
  });

  it('prevents starvation via agingBoost under short agingIntervalMs', async () => {
    const fastAgingStore = new PgRunStore({
      pool,
      fairSchedulingPolicy: {
        agingIntervalMs: 50,
        maxAgingBoost: 100,
        fairSharePenalty: 10,
      },
    });
    await tenantStore.createTenant({ tenantId: 't_age', maxPriority: 10 });

    // Aged priority=0 run waiting 10 seconds -> agingBoost capped at 100 -> score = 100
    const oldTime = new Date(Date.now() - 10_000).toISOString();
    await fastAgingStore.createRunWithEvent({
      record: makeRunRecord('run_old_low', {
        tenantId: 't_age',
        priority: 0,
        createdAt: oldTime,
        updatedAt: oldTime,
        nextAttemptAt: oldTime,
      }),
    });
    // Fresh priority=10 run -> agingBoost = 0 -> score = 10
    await fastAgingStore.createRunWithEvent({
      record: makeRunRecord('run_fresh_high', {
        tenantId: 't_age',
        priority: 10,
      }),
    });

    const claimed = await fastAgingStore.claimNextRun({ workerId: 'w-age', leaseMs: 10_000 });
    expect(claimed?.run.runId).toBe('run_old_low');
    expect(Number(claimed?.event.payload.effectiveScore)).toBeGreaterThan(10);
  });

  it('emits run_available pg_notify on terminal transition, approval suspend, releaseLease, and reapExpiredRuns', async () => {
    await tenantStore.createTenant({ tenantId: 't_wake', maxConcurrentRuns: 1 });
    // Keep one queued run so every slot release must trigger notifyTenantQueueIfAvailable
    await runStore.createRunWithEvent({
      record: makeRunRecord('run_queued_waiter', { tenantId: 't_wake' }),
    });

    const listener = new Client({ connectionString: DATABASE_URL });
    await listener.connect();
    const notifications: string[] = [];
    let waiter: ReturnType<typeof createDeferred<string>> | null = null;
    listener.on('notification', msg => {
      if (msg.channel === 'run_available' && msg.payload) {
        notifications.push(msg.payload);
        if (msg.payload === 't_wake' && waiter) {
          const d = waiter;
          waiter = null;
          d.resolve(msg.payload);
        }
      }
    });
    await listener.query('LISTEN run_available');

    const expectTenantWakeup = async (action: () => Promise<unknown>) => {
      notifications.length = 0;
      const d = createDeferred<string>();
      waiter = d;
      await action();
      const got = await Promise.race([
        d.promise,
        new Promise<string>((_, reject) =>
          setTimeout(() => reject(new Error('Timed out waiting for run_available')), 2_000),
        ),
      ]);
      expect(got).toBe('t_wake');
    };

    try {
      // 1. Terminal transition
      await runStore.createRunWithEvent({
        record: makeRunRecord('run_term', { tenantId: 't_wake', priority: 10 }),
      });
      const cTerm = await runStore.claimNextRun({ workerId: 'w-1', leaseMs: 10_000 });
      expect(cTerm?.run.runId).toBe('run_term');
      await expectTenantWakeup(() =>
        runStore.transitionRunWithEvent({
          runId: 'run_term',
          to: 'completed',
          eventType: 'run.completed',
          fence: cTerm!.fence,
        }),
      );

      // 2. Approval suspend
      await runStore.createRunWithEvent({
        record: makeRunRecord('run_susp', { tenantId: 't_wake', priority: 10 }),
      });
      const cSusp = await runStore.claimNextRun({ workerId: 'w-1', leaseMs: 10_000 });
      expect(cSusp?.run.runId).toBe('run_susp');
      await expectTenantWakeup(() =>
        runStore.suspendRunForApproval({
          runId: 'run_susp',
          step: 1,
          toolCallId: 'tc_susp',
          toolName: 'restart',
          arguments: {},
          fence: cSusp!.fence,
        }),
      );

      // 3. releaseLease
      await runStore.createRunWithEvent({
        record: makeRunRecord('run_rel', { tenantId: 't_wake', priority: 10 }),
      });
      const cRel = await runStore.claimNextRun({ workerId: 'w-1', leaseMs: 10_000 });
      expect(cRel?.run.runId).toBe('run_rel');
      await expectTenantWakeup(() => runStore.releaseLease(cRel!.fence));

      // 4. reapExpiredRuns (poison pill)
      await pool.query(
        `UPDATE runs SET attempt_count = max_attempts, lease_expires_at = clock_timestamp() - interval '5 seconds' WHERE run_id = 'run_rel'`,
      );
      await expectTenantWakeup(() => runStore.reapExpiredRuns());
    } finally {
      await listener.end();
    }
  });

  it('avoids AB-BA deadlock (40P01) when two workers hold different tenant_claim locks for saturated tenants and enter blocking retry', async () => {
    await tenantStore.createTenant({ tenantId: 't_ab_1', maxConcurrentRuns: 1 });
    await tenantStore.createTenant({ tenantId: 't_ab_2', maxConcurrentRuns: 1 });

    await runStore.createRunWithEvent({
      record: makeRunRecord('run_ab_1_q', {
        tenantId: 't_ab_1',
        priority: 10,
        createdAt: '2026-07-01T10:00:00.000Z',
        updatedAt: '2026-07-01T10:00:00.000Z',
      }),
    });
    await runStore.createRunWithEvent({
      record: makeRunRecord('run_ab_2_q', {
        tenantId: 't_ab_2',
        priority: 10,
        createdAt: '2026-07-01T10:00:01.000Z',
        updatedAt: '2026-07-01T10:00:01.000Z',
      }),
    });

    const w1Scanned = createDeferred();
    const w2Scanned = createDeferred();
    const saturated = createDeferred();
    const w1LockedA = createDeferred();
    const w2LockedB = createDeferred();

    const wrapPoolForWorker = (worker: 'w1' | 'w2'): Pool =>
      new Proxy(pool, {
        get(target, prop, receiver) {
          if (prop !== 'connect') {
            return Reflect.get(target, prop, receiver);
          }
          return async () => {
            const client = await target.connect();
            return new Proxy(client, {
              get(cTarget, cProp, cReceiver) {
                if (cProp !== 'query') {
                  return Reflect.get(cTarget, cProp, cReceiver);
                }
                return async (...args: unknown[]) => {
                  const sql = typeof args[0] === 'string' ? args[0] : '';
                  const params = Array.isArray(args[1]) ? args[1] : [];

                  if (sql.includes('FROM claimable')) {
                    const res = await (cTarget.query as (...a: unknown[]) => Promise<unknown>)(...args);
                    if (worker === 'w1') {
                      w1Scanned.resolve();
                    } else {
                      w2Scanned.resolve();
                    }
                    await saturated.promise;
                    return res;
                  }

                  if (sql.includes('pg_try_advisory_xact_lock')) {
                    const tenantId = String(params[0]);
                    if (worker === 'w1' && tenantId === 't_ab_1') {
                      const res = await (cTarget.query as (...a: unknown[]) => Promise<unknown>)(...args);
                      w1LockedA.resolve();
                      return res;
                    }
                    if (worker === 'w2' && tenantId === 't_ab_1') {
                      await w1LockedA.promise;
                      return (cTarget.query as (...a: unknown[]) => Promise<unknown>)(...args);
                    }
                    if (worker === 'w2' && tenantId === 't_ab_2') {
                      const res = await (cTarget.query as (...a: unknown[]) => Promise<unknown>)(...args);
                      w2LockedB.resolve();
                      return res;
                    }
                    if (worker === 'w1' && tenantId === 't_ab_2') {
                      await w2LockedB.promise;
                      return (cTarget.query as (...a: unknown[]) => Promise<unknown>)(...args);
                    }
                  }

                  return (cTarget.query as (...a: unknown[]) => Promise<unknown>)(...args);
                };
              },
            });
          };
        },
      });

    const w1Store = new PgRunStore({ pool: wrapPoolForWorker('w1') });
    const w2Store = new PgRunStore({ pool: wrapPoolForWorker('w2') });

    const p1 = w1Store.claimNextRun({ workerId: 'worker-ab-1', leaseMs: 30_000 });
    const p2 = w2Store.claimNextRun({ workerId: 'worker-ab-2', leaseMs: 30_000 });

    await Promise.all([w1Scanned.promise, w2Scanned.promise]);
    // Saturate both tenants after both workers scanned them as claimable
    await pool.query(
      `INSERT INTO runs (
         run_id, tenant_id, priority, status, user_prompt, last_seq, step_count,
         created_at, updated_at, lease_owner, lease_expires_at, fencing_token, attempt_count, max_attempts
       ) VALUES
         ('run_ab_1_active', 't_ab_1', 0, 'running', 'busy', 1, 0, clock_timestamp(), clock_timestamp(), 'other-1', clock_timestamp() + interval '60 seconds', 1, 1, 3),
         ('run_ab_2_active', 't_ab_2', 0, 'running', 'busy', 1, 0, clock_timestamp(), clock_timestamp(), 'other-2', clock_timestamp() + interval '60 seconds', 1, 1, 3)`,
    );
    saturated.resolve();

    const [r1, r2] = await Promise.all([p1, p2]);
    expect(r1).toBeNull();
    expect(r2).toBeNull();
  });
});
