import { describe, expect, it } from 'vitest';
import {
  DEFAULT_FAIR_SCHEDULING_POLICY,
  DEFAULT_TENANT_QUOTA,
  PriorityLimitExceededError,
  TenantNotFoundError,
  TenantQuotaExceededError,
  TenantSuspendedError,
  computeEffectiveScheduleScore,
  rankFairCandidates,
  resolveFairSchedulingPolicy,
  selectNextFairCandidate,
  type FairScheduleCandidate,
  type FairScheduleTenantState,
} from './fair-scheduling.js';

describe('fair-scheduling defaults and policy validation', () => {
  it('exposes PRD default quota and scheduling policy constants', () => {
    expect(DEFAULT_TENANT_QUOTA).toEqual({
      maxConcurrentRuns: 4,
      maxQueuedRuns: 100,
      maxRunsPerMinute: 60,
      maxPriority: 10,
      defaultPriority: 0,
      schedulingWeight: 1,
    });
    expect(DEFAULT_FAIR_SCHEDULING_POLICY).toEqual({
      agingIntervalMs: 30_000,
      maxAgingBoost: 100,
      fairSharePenalty: 10,
    });
  });

  it('resolves partial policies and allows fairSharePenalty of 0', () => {
    expect(resolveFairSchedulingPolicy()).toEqual(DEFAULT_FAIR_SCHEDULING_POLICY);
    expect(resolveFairSchedulingPolicy({ agingIntervalMs: 1_000, fairSharePenalty: 0 })).toEqual({
      agingIntervalMs: 1_000,
      maxAgingBoost: 100,
      fairSharePenalty: 0,
    });
  });

  it('rejects invalid policy values', () => {
    expect(() => resolveFairSchedulingPolicy({ agingIntervalMs: 0 })).toThrow(RangeError);
    expect(() => resolveFairSchedulingPolicy({ agingIntervalMs: -10 })).toThrow(RangeError);
    expect(() => resolveFairSchedulingPolicy({ agingIntervalMs: 1.5 })).toThrow(RangeError);
    expect(() => resolveFairSchedulingPolicy({ maxAgingBoost: 0 })).toThrow(RangeError);
    expect(() => resolveFairSchedulingPolicy({ maxAgingBoost: 2.2 })).toThrow(RangeError);
    expect(() => resolveFairSchedulingPolicy({ maxAgingBoost: Number.NaN })).toThrow(RangeError);
    expect(() => resolveFairSchedulingPolicy({ fairSharePenalty: -1 })).toThrow(RangeError);
    expect(() => resolveFairSchedulingPolicy({ fairSharePenalty: Number.POSITIVE_INFINITY })).toThrow(
      RangeError,
    );
  });
});

describe('computeEffectiveScheduleScore', () => {
  const baseTime = 1_000_000;

  it('computes priority, aging boost cap, and weighted fair share penalty accurately', () => {
    // Wait = 95s -> floor(95000 / 30000) = 3; penalty = 10 * (2 / 4) = 5
    const score = computeEffectiveScheduleScore({
      priority: 10,
      createdAtMs: baseTime,
      nowMs: baseTime + 95_000,
      activeInFlight: 2,
      schedulingWeight: 4,
    });
    expect(score).toBe(8);

    // Aging boost capped at maxAgingBoost
    const cappedScore = computeEffectiveScheduleScore({
      priority: 0,
      createdAtMs: baseTime,
      nowMs: baseTime + 10_000_000,
      activeInFlight: 0,
      schedulingWeight: 1,
      policy: { agingIntervalMs: 1_000, maxAgingBoost: 15, fairSharePenalty: 10 },
    });
    expect(cappedScore).toBe(15);
  });

  it('uses max(createdAtMs, nextAttemptAtMs) and clamps negative waitMs to 0', () => {
    // Retried task whose nextAttemptAtMs is in the future gets 0 aging boost
    const futureRetryScore = computeEffectiveScheduleScore({
      priority: 3,
      createdAtMs: baseTime - 300_000,
      nextAttemptAtMs: baseTime + 10_000,
      nowMs: baseTime,
      activeInFlight: 0,
      schedulingWeight: 1,
    });
    expect(futureRetryScore).toBe(3);

    // Task waited 60s past nextAttemptAtMs (even though createdAtMs was much earlier)
    const waitedAfterRetryScore = computeEffectiveScheduleScore({
      priority: 3,
      createdAtMs: baseTime - 600_000,
      nextAttemptAtMs: baseTime - 60_000,
      nowMs: baseTime,
      activeInFlight: 0,
      schedulingWeight: 1,
      policy: { agingIntervalMs: 30_000, maxAgingBoost: 100, fairSharePenalty: 10 },
    });
    expect(waitedAfterRetryScore).toBe(5);
  });

  it('validates score input boundaries', () => {
    expect(() =>
      computeEffectiveScheduleScore({
        priority: Number.NaN,
        createdAtMs: baseTime,
        nowMs: baseTime,
        activeInFlight: 0,
        schedulingWeight: 1,
      }),
    ).toThrow(RangeError);
    expect(() =>
      computeEffectiveScheduleScore({
        priority: 1,
        createdAtMs: baseTime,
        nowMs: baseTime,
        activeInFlight: -1,
        schedulingWeight: 1,
      }),
    ).toThrow(RangeError);
    expect(() =>
      computeEffectiveScheduleScore({
        priority: 1,
        createdAtMs: baseTime,
        nowMs: baseTime,
        activeInFlight: 0,
        schedulingWeight: 0,
      }),
    ).toThrow(RangeError);
  });
});

describe('rankFairCandidates and selectNextFairCandidate', () => {
  const nowMs = 500_000;

  it('prioritizes higher priority within same tenant, weighted fair share across tenants, and aging anti-starvation', () => {
    const tenantStates = new Map<string, FairScheduleTenantState>([
      ['t_heavy', { status: 'active', maxConcurrentRuns: 4, schedulingWeight: 2, activeInFlight: 2 }],
      ['t_light', { status: 'active', maxConcurrentRuns: 4, schedulingWeight: 1, activeInFlight: 1 }],
      ['t_idle', { status: 'active', maxConcurrentRuns: 4, schedulingWeight: 1, activeInFlight: 0 }],
    ]);

    const candidates: FairScheduleCandidate[] = [
      // Equal priority=5: t_heavy ratio=1 (score -5), t_light ratio=1 (score -5), t_idle ratio=0 (score 5)
      { runId: 'run_b', tenantId: 't_light', priority: 5, createdAtMs: nowMs },
      { runId: 'run_a', tenantId: 't_heavy', priority: 5, createdAtMs: nowMs },
      { runId: 'run_c', tenantId: 't_idle', priority: 5, createdAtMs: nowMs },
      // Same tenant t_idle higher priority=9 -> score 9
      { runId: 'run_idle_hi', tenantId: 't_idle', priority: 9, createdAtMs: nowMs },
      // Starved priority=0 task waiting 360s -> agingBoost=12 -> score 12 (beats priority=9!)
      { runId: 'run_aged', tenantId: 't_idle', priority: 0, createdAtMs: nowMs - 360_000 },
    ];

    const ranked = rankFairCandidates({ candidates, tenantStates, nowMs });
    expect(ranked.map(r => [r.candidate.runId, r.effectiveScore])).toEqual([
      ['run_aged', 12],
      ['run_idle_hi', 9],
      ['run_c', 5],
      ['run_a', -5],
      ['run_b', -5],
    ]);

    expect(selectNextFairCandidate({ candidates, tenantStates, nowMs })?.candidate.runId).toBe(
      'run_aged',
    );
  });

  it('favors higher-weight tenant when activeInFlight is equal', () => {
    const tenantStates = new Map<string, FairScheduleTenantState>([
      ['t_w2', { status: 'active', maxConcurrentRuns: 4, schedulingWeight: 2, activeInFlight: 1 }],
      ['t_w1', { status: 'active', maxConcurrentRuns: 4, schedulingWeight: 1, activeInFlight: 1 }],
    ]);
    const candidates: FairScheduleCandidate[] = [
      { runId: 'run_w1', tenantId: 't_w1', priority: 0, createdAtMs: nowMs - 10_000 },
      { runId: 'run_w2', tenantId: 't_w2', priority: 0, createdAtMs: nowMs },
    ];
    const ranked = rankFairCandidates({ candidates, tenantStates, nowMs });
    // t_w2: -10 * (1/2) = -5; t_w1: -10 * (1/1) = -10
    expect(ranked.map(r => [r.candidate.runId, r.effectiveScore])).toEqual([
      ['run_w2', -5],
      ['run_w1', -10],
    ]);
  });

  it('filters suspended tenants and tenants at maxConcurrentRuns and breaks ties by createdAt ASC then runId ASC', () => {
    const tenantStates = new Map<string, FairScheduleTenantState>([
      ['t_suspended', { status: 'suspended', maxConcurrentRuns: 4, schedulingWeight: 1, activeInFlight: 0 }],
      ['t_full', { status: 'active', maxConcurrentRuns: 1, schedulingWeight: 1, activeInFlight: 1 }],
      ['t_ok', { status: 'active', maxConcurrentRuns: 2, schedulingWeight: 1, activeInFlight: 0 }],
    ]);
    const candidates: FairScheduleCandidate[] = [
      { runId: 'run_susp', tenantId: 't_suspended', priority: 100, createdAtMs: 0 },
      { runId: 'run_full', tenantId: 't_full', priority: 100, createdAtMs: 0 },
      { runId: 'run_2', tenantId: 't_ok', priority: 5, createdAtMs: nowMs },
      { runId: 'run_1', tenantId: 't_ok', priority: 5, createdAtMs: nowMs },
      { runId: 'run_0', tenantId: 't_ok', priority: 5, createdAtMs: nowMs - 1 },
    ];
    const ranked = rankFairCandidates({ candidates, tenantStates, nowMs });
    expect(ranked.map(r => r.candidate.runId)).toEqual(['run_0', 'run_1', 'run_2']);

    expect(
      selectNextFairCandidate({
        candidates: candidates.slice(0, 2),
        tenantStates,
        nowMs,
      }),
    ).toBeUndefined();
  });

  it('throws TenantNotFoundError when a candidate references a missing tenant state', () => {
    expect(() =>
      rankFairCandidates({
        candidates: [{ runId: 'run_orphan', tenantId: 't_missing', priority: 0, createdAtMs: nowMs }],
        tenantStates: new Map(),
        nowMs,
      }),
    ).toThrow(TenantNotFoundError);
  });
});

describe('admission error classes (PRD §3.5 exact copy)', () => {
  it('formats all 4 error classes verbatim', () => {
    const notFound = new TenantNotFoundError('acme');
    expect(notFound.name).toBe('TenantNotFoundError');
    expect(notFound.tenantId).toBe('acme');
    expect(notFound.message).toBe('Tenant "acme" not found');

    const suspended = new TenantSuspendedError('acme');
    expect(suspended.name).toBe('TenantSuspendedError');
    expect(suspended.tenantId).toBe('acme');
    expect(suspended.message).toBe('Tenant "acme" is suspended and cannot accept new runs');

    const prio = new PriorityLimitExceededError('acme', 25, 10);
    expect(prio.name).toBe('PriorityLimitExceededError');
    expect(prio.tenantId).toBe('acme');
    expect(prio.priority).toBe(25);
    expect(prio.maxPriority).toBe(10);
    expect(prio.message).toBe('Requested priority 25 exceeds tenant "acme" maxPriority (10)');

    const queued = new TenantQuotaExceededError('max_queued_runs', 'acme', 100, 100);
    expect(queued.name).toBe('TenantQuotaExceededError');
    expect(queued.quotaType).toBe('max_queued_runs');
    expect(queued.tenantId).toBe('acme');
    expect(queued.limit).toBe(100);
    expect(queued.current).toBe(100);
    expect(queued.message).toBe('Tenant "acme" exceeded max_queued_runs quota (100/100)');

    const rpm = new TenantQuotaExceededError('max_runs_per_minute', 'acme', 60, 60);
    expect(rpm.quotaType).toBe('max_runs_per_minute');
    expect(rpm.message).toBe('Tenant "acme" exceeded max_runs_per_minute quota (60/60)');

    const tokens = new TenantQuotaExceededError('daily_token_quota', 'acme', 50000, 50123);
    expect(tokens.quotaType).toBe('daily_token_quota');
    expect(tokens.message).toBe('Tenant "acme" exceeded daily_token_quota (50123/50000)');
  });
});
