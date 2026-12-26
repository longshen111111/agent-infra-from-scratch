export interface TenantQuotaConfig {
  maxConcurrentRuns: number;
  maxQueuedRuns: number;
  maxRunsPerMinute: number;
  maxPriority: number;
  defaultPriority: number;
  schedulingWeight: number;
  dailyTokenQuota?: number;
}

export const DEFAULT_TENANT_QUOTA: Readonly<TenantQuotaConfig> = Object.freeze({
  maxConcurrentRuns: 4,
  maxQueuedRuns: 100,
  maxRunsPerMinute: 60,
  maxPriority: 10,
  defaultPriority: 0,
  schedulingWeight: 1,
});

export interface FairSchedulingPolicy {
  agingIntervalMs: number;
  maxAgingBoost: number;
  fairSharePenalty: number;
}

export const DEFAULT_FAIR_SCHEDULING_POLICY: Readonly<FairSchedulingPolicy> = Object.freeze({
  agingIntervalMs: 30_000,
  maxAgingBoost: 100,
  fairSharePenalty: 10,
});

export interface ScheduleScoreInput {
  priority: number;
  createdAtMs: number;
  nextAttemptAtMs?: number;
  nowMs: number;
  activeInFlight: number;
  schedulingWeight: number;
  policy?: Partial<FairSchedulingPolicy>;
}

export interface FairScheduleCandidate {
  runId: string;
  tenantId: string;
  priority: number;
  createdAtMs: number;
  nextAttemptAtMs?: number;
}

export interface FairScheduleTenantState {
  status: 'active' | 'suspended';
  maxConcurrentRuns: number;
  schedulingWeight: number;
  activeInFlight: number;
}

export interface RankedFairCandidate<T extends FairScheduleCandidate = FairScheduleCandidate> {
  candidate: T;
  effectiveScore: number;
}

export type TenantQuotaType = 'max_queued_runs' | 'max_runs_per_minute' | 'daily_token_quota';

export class TenantNotFoundError extends Error {
  readonly tenantId: string;

  constructor(tenantId: string) {
    super(`Tenant "${tenantId}" not found`);
    this.name = 'TenantNotFoundError';
    this.tenantId = tenantId;
  }
}

export class TenantSuspendedError extends Error {
  readonly tenantId: string;

  constructor(tenantId: string) {
    super(`Tenant "${tenantId}" is suspended and cannot accept new runs`);
    this.name = 'TenantSuspendedError';
    this.tenantId = tenantId;
  }
}

export class PriorityLimitExceededError extends Error {
  readonly tenantId: string;
  readonly priority: number;
  readonly maxPriority: number;

  constructor(tenantId: string, priority: number, maxPriority: number) {
    super(`Requested priority ${priority} exceeds tenant "${tenantId}" maxPriority (${maxPriority})`);
    this.name = 'PriorityLimitExceededError';
    this.tenantId = tenantId;
    this.priority = priority;
    this.maxPriority = maxPriority;
  }
}

function formatQuotaExceededMessage(
  quotaType: TenantQuotaType,
  tenantId: string,
  limit: number,
  current: number,
): string {
  switch (quotaType) {
    case 'max_queued_runs':
      return `Tenant "${tenantId}" exceeded max_queued_runs quota (${current}/${limit})`;
    case 'max_runs_per_minute':
      return `Tenant "${tenantId}" exceeded max_runs_per_minute quota (${current}/${limit})`;
    case 'daily_token_quota':
      return `Tenant "${tenantId}" exceeded daily_token_quota (${current}/${limit})`;
  }
}

export class TenantQuotaExceededError extends Error {
  readonly quotaType: TenantQuotaType;
  readonly tenantId: string;
  readonly limit: number;
  readonly current: number;

  constructor(quotaType: TenantQuotaType, tenantId: string, limit: number, current: number) {
    super(formatQuotaExceededMessage(quotaType, tenantId, limit, current));
    this.name = 'TenantQuotaExceededError';
    this.quotaType = quotaType;
    this.tenantId = tenantId;
    this.limit = limit;
    this.current = current;
  }
}

function assertPositiveInteger(name: string, value: number): number {
  if (!Number.isInteger(value) || value < 1) {
    throw new RangeError(`${name} must be a positive integer, got ${value}`);
  }
  return value;
}

function assertNonNegativeFinite(name: string, value: number): number {
  if (typeof value !== 'number' || !Number.isFinite(value) || value < 0) {
    throw new RangeError(`${name} must be a non-negative finite number, got ${value}`);
  }
  return value;
}

/** 校验并补全公平调度策略参数。 */
export function resolveFairSchedulingPolicy(
  partial?: Partial<FairSchedulingPolicy>,
): FairSchedulingPolicy {
  const agingIntervalMs =
    partial?.agingIntervalMs ?? DEFAULT_FAIR_SCHEDULING_POLICY.agingIntervalMs;
  const maxAgingBoost = partial?.maxAgingBoost ?? DEFAULT_FAIR_SCHEDULING_POLICY.maxAgingBoost;
  const fairSharePenalty =
    partial?.fairSharePenalty ?? DEFAULT_FAIR_SCHEDULING_POLICY.fairSharePenalty;

  return {
    agingIntervalMs: assertPositiveInteger('agingIntervalMs', agingIntervalMs),
    maxAgingBoost: assertPositiveInteger('maxAgingBoost', maxAgingBoost),
    fairSharePenalty: assertNonNegativeFinite('fairSharePenalty', fairSharePenalty),
  };
}

/** 计算候选任务的有效公平调度分（优先级 + 老化加分 - 加权公平份额扣分）。 */
export function computeEffectiveScheduleScore(input: ScheduleScoreInput): number {
  const policy = resolveFairSchedulingPolicy(input.policy);
  if (!Number.isFinite(input.priority)) {
    throw new RangeError(`priority must be a finite number, got ${input.priority}`);
  }
  if (!Number.isFinite(input.createdAtMs)) {
    throw new RangeError(`createdAtMs must be a finite number, got ${input.createdAtMs}`);
  }
  if (input.nextAttemptAtMs !== undefined && !Number.isFinite(input.nextAttemptAtMs)) {
    throw new RangeError(`nextAttemptAtMs must be a finite number, got ${input.nextAttemptAtMs}`);
  }
  if (!Number.isFinite(input.nowMs)) {
    throw new RangeError(`nowMs must be a finite number, got ${input.nowMs}`);
  }
  assertNonNegativeFinite('activeInFlight', input.activeInFlight);
  if (!Number.isFinite(input.schedulingWeight) || input.schedulingWeight <= 0) {
    throw new RangeError(
      `schedulingWeight must be a positive finite number, got ${input.schedulingWeight}`,
    );
  }

  const nextAttemptAtMs = input.nextAttemptAtMs ?? input.createdAtMs;
  const waitMs = Math.max(0, input.nowMs - Math.max(input.createdAtMs, nextAttemptAtMs));
  const agingBoost = Math.min(policy.maxAgingBoost, Math.floor(waitMs / policy.agingIntervalMs));
  return input.priority + agingBoost - policy.fairSharePenalty * (input.activeInFlight / input.schedulingWeight);
}

function compareRankedCandidates<T extends FairScheduleCandidate>(
  a: RankedFairCandidate<T>,
  b: RankedFairCandidate<T>,
): number {
  if (b.effectiveScore !== a.effectiveScore) {
    return b.effectiveScore - a.effectiveScore;
  }
  if (a.candidate.createdAtMs !== b.candidate.createdAtMs) {
    return a.candidate.createdAtMs - b.candidate.createdAtMs;
  }
  if (a.candidate.runId < b.candidate.runId) {
    return -1;
  }
  if (a.candidate.runId > b.candidate.runId) {
    return 1;
  }
  return 0;
}

/** 过滤停用与已达并发上限的租户候选任务，并按公平调度分降序、创建时间与 runId 升序排列。 */
export function rankFairCandidates<T extends FairScheduleCandidate>(params: {
  candidates: readonly T[];
  tenantStates: ReadonlyMap<string, FairScheduleTenantState>;
  nowMs: number;
  policy?: Partial<FairSchedulingPolicy>;
}): RankedFairCandidate<T>[] {
  const policy = resolveFairSchedulingPolicy(params.policy);
  const ranked: RankedFairCandidate<T>[] = [];

  for (const candidate of params.candidates) {
    const tenantState = params.tenantStates.get(candidate.tenantId);
    if (!tenantState) {
      throw new TenantNotFoundError(candidate.tenantId);
    }
    if (tenantState.status === 'suspended') {
      continue;
    }
    if (tenantState.activeInFlight >= tenantState.maxConcurrentRuns) {
      continue;
    }
    const effectiveScore = computeEffectiveScheduleScore({
      priority: candidate.priority,
      createdAtMs: candidate.createdAtMs,
      nextAttemptAtMs: candidate.nextAttemptAtMs,
      nowMs: params.nowMs,
      activeInFlight: tenantState.activeInFlight,
      schedulingWeight: tenantState.schedulingWeight,
      policy,
    });
    ranked.push({ candidate, effectiveScore });
  }

  ranked.sort(compareRankedCandidates);
  return ranked;
}

/** 从候选列表中选出当前最应被调度的任务，无可调度任务时返回 undefined。 */
export function selectNextFairCandidate<T extends FairScheduleCandidate>(params: {
  candidates: readonly T[];
  tenantStates: ReadonlyMap<string, FairScheduleTenantState>;
  nowMs: number;
  policy?: Partial<FairSchedulingPolicy>;
}): RankedFairCandidate<T> | undefined {
  return rankFairCandidates(params)[0];
}
