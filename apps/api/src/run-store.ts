import crypto from 'node:crypto';
import { EventEmitter } from 'node:events';
import {
  DEFAULT_TENANT_ID,
  type AuthPrincipal,
  type BudgetConfig,
  type DiagnosticReport,
  type LoopCheckpoint,
  type LoopInitialState,
  type Message,
  type StepCommitData,
  type StopReason,
  type TokenUsage,
} from '@agent-infra/core';
import {
  DEFAULT_TENANT_QUOTA,
  PriorityLimitExceededError,
  TenantNotFoundError,
  TenantQuotaExceededError,
  TenantSuspendedError,
} from './fair-scheduling.js';
import type { TenantStore } from './tenant-store.js';
import type {
  ApprovalRecord,
  DecideApprovalParams,
  DecideApprovalResult,
  ReapExpiredApprovalsResult,
  SuspendRunForApprovalParams,
  SuspendRunForApprovalResult,
} from './approvals.js';
import { assertValidTransition, isTerminalStatus, type RunStatus } from './state-machine.js';
import { LeaseLostError, type RunFence } from './distributed/fencing.js';

export type { RunFence } from './distributed/fencing.js';
export type RunStopReason = StopReason | 'error' | 'cancelled';

export type RunEventType =
  | 'run.queued'
  | 'run.started'
  | 'run.resumed'
  | 'step.started'
  | 'llm.finished'
  | 'retry.scheduled'
  | 'tool.authorization'
  | 'tool.started'
  | 'tool.sandbox_started'
  | 'tool.sandbox_killed'
  | 'tool.sandbox_violation'
  | 'tool.sandbox_finished'
  | 'tool.finished'
  | 'evidence.gate'
  | 'approval.requested'
  | 'run.suspended'
  | 'approval.decided'
  | 'run.cancelling'
  | 'run.cancelled'
  | 'run.completed'
  | 'run.failed'
  | 'context.assembled'
  | 'context.compaction_started'
  | 'context.compacted'
  | 'context.compaction_failed'
  | 'memory.recalled'
  | 'memory.stored';

export const TERMINAL_EVENT_TYPES: ReadonlySet<RunEventType> = new Set<RunEventType>([
  'run.completed',
  'run.failed',
  'run.cancelled',
]);

export function isTerminalEventType(type: RunEventType): boolean {
  return TERMINAL_EVENT_TYPES.has(type);
}

export interface RunEvent {
  /** 单次 Run 内严格单调递增序号（从 1 开始），兼作 SSE id 与断线续传游标 */
  seq: number;
  runId: string;
  type: RunEventType;
  timestamp: string;
  payload: Record<string, unknown>;
}

export interface RunRecord {
  runId: string;
  tenantId?: string;
  priority?: number;
  principal?: AuthPrincipal;
  status: RunStatus;
  userPrompt: string;
  systemPrompt?: string;
  budget?: Partial<BudgetConfig>;
  createdAt: string;
  updatedAt: string;
  startedAt?: string;
  finishedAt?: string;
  report?: DiagnosticReport;
  stopReason?: RunStopReason;
  errorMessage?: string;
  stepCount?: number;
  usage?: TokenUsage;
  /** 模块 5：人工审批挂起与超时元数据 */
  pendingApprovalId?: string;
  approvalTimeoutMs?: number;
  /** 模块 4：分布式租约与抢占调度元数据 */
  leaseOwner?: string;
  leaseExpiresAt?: string;
  fencingToken?: number;
  attemptCount?: number;
  maxAttempts?: number;
  nextAttemptAt?: string;
}

export type RunRecordPatch = Partial<Omit<RunRecord, 'runId' | 'status' | 'createdAt'>>;

export interface CreateRunWithEventParams {
  record: RunRecord;
  eventType?: RunEventType;
  eventPayload?: Record<string, unknown>;
  maxAttempts?: number;
  enforceTenantQuota?: boolean;
}

export interface TransitionRunWithEventParams {
  runId: string;
  /** 若提供，仅当数据库当前状态在 expectedStatuses 内才执行迁移，否则幂等返回 applied=false */
  expectedStatuses?: readonly RunStatus[];
  to: RunStatus;
  patch?: RunRecordPatch;
  eventType: RunEventType;
  eventPayload?: Record<string, unknown>;
  /** 可选分布式围栏：提供时在行锁内校验 lease_owner + fencing_token，不匹配抛出 LeaseLostError */
  fence?: RunFence;
}

export interface TransitionRunWithEventResult {
  applied: boolean;
  run: RunRecord;
  event?: RunEvent;
}

export interface ClaimNextRunParams {
  workerId: string;
  leaseMs: number;
}

export interface ClaimedRun {
  run: RunRecord;
  fence: RunFence;
  isRecovery: boolean;
  event: RunEvent;
}

export interface RenewLeasesParams {
  workerId: string;
  leases: ReadonlyArray<{ runId: string; fencingToken: number }>;
  leaseMs: number;
}

export interface ReapResult {
  failedRunIds: string[];
  cancelledRunIds: string[];
}

export type RunEventListener = (event: RunEvent) => void;

/**
 * 统一的异步持久化 RunStore 契约（同时由 InMemoryRunStore 与 PgRunStore 实现）
 */
export interface RunStore {
  /** 原子创建 Run 记录并写入首条事件（默认 run.queued），事务提交后再广播 */
  createRunWithEvent(
    record: RunRecord,
    eventType?: RunEventType,
    eventPayload?: Record<string, unknown>,
  ): Promise<{ run: RunRecord; event: RunEvent }>;
  createRunWithEvent(
    params: CreateRunWithEventParams,
  ): Promise<{ run: RunRecord; event: RunEvent }>;

  getRun(runId: string, tenantId?: string): Promise<RunRecord | undefined>;

  /** 扫描进程崩溃/重启后尚未进入终态的任务（queued / running / cancelling） */
  listIncompleteRuns(): Promise<RunRecord[]>;

  /** 单事务原子状态迁移 + 追加事件，严格在 COMMIT 成功后广播 */
  transitionRunWithEvent(
    params: TransitionRunWithEventParams,
  ): Promise<TransitionRunWithEventResult | null>;

  /** 单事务原子分配单调递增 seq 并写入事件，严格在 COMMIT 成功后广播 */
  appendEvent(
    runId: string,
    type: RunEventType,
    payload?: Record<string, unknown>,
    fence?: RunFence,
  ): Promise<RunEvent>;

  /** 单事务原子提交单步增量消息（run_messages）与轻量书签（checkpoints） */
  commitStepCheckpoint(data: StepCommitData, fence?: RunFence): Promise<void>;

  /** 读取最新 Checkpoint 书签及对应的 run_messages（seq <= lastMsgSeq）用于断点续跑 */
  loadRecoveryState(runId: string): Promise<LoopInitialState | undefined>;

  /** 单事务将 running 任务挂起为 waiting_approval，清租约并创建 pending 审批单 */
  suspendRunForApproval(params: SuspendRunForApprovalParams): Promise<SuspendRunForApprovalResult>;

  /** 单事务提交审批决策（approved / rejected）并在首次生效时重新入队 */
  decideApproval(params: DecideApprovalParams): Promise<DecideApprovalResult>;

  getApproval(approvalId: string, tenantId?: string): Promise<ApprovalRecord | undefined>;
  listApprovalsByRun(runId: string, tenantId?: string): Promise<ApprovalRecord[]>;

  /** 扫描并收敛已过期的 pending 审批单与对应 waiting_approval 任务 */
  reapExpiredApprovals(now?: Date): Promise<ReapExpiredApprovalsResult>;

  listEventsAfter(runId: string, afterSeq: number): Promise<RunEvent[]>;
  subscribe(runId: string, listener: RunEventListener): () => void;
  getListenerCount(runId: string): number;
}

/**
 * 内存版 RunStore（用于模块 2 单机单测与无数据库本地开发）
 */
export class InMemoryRunStore implements RunStore {
  private readonly runs = new Map<string, RunRecord>();
  private readonly eventLogs = new Map<string, RunEvent[]>();
  private readonly seqCounters = new Map<string, number>();
  private readonly messagesByRun = new Map<string, Map<number, Message>>();
  private readonly checkpointsByRun = new Map<string, LoopCheckpoint[]>();
  private readonly approvals = new Map<string, ApprovalRecord>();
  private readonly tenantLocks = new Map<string, Promise<void>>();
  private readonly bus = new EventEmitter();
  private readonly tenantStore?: TenantStore;

  /** 可选钩子：仅用于测试注入 listEventsAfter 异步延迟，验证补发期间新事件通过 liveBuffer 无缝衔接 */
  private readonly onBeforeListEvents?: (runId: string, afterSeq: number) => Promise<void> | void;

  constructor(options?: {
    onBeforeListEvents?: (runId: string, afterSeq: number) => Promise<void> | void;
    tenantStore?: TenantStore;
  }) {
    this.bus.setMaxListeners(0);
    this.onBeforeListEvents = options?.onBeforeListEvents;
    this.tenantStore = options?.tenantStore;
  }

  private async withTenantLock<T>(tenantId: string, fn: () => Promise<T>): Promise<T> {
    const prev = this.tenantLocks.get(tenantId) ?? Promise.resolve();
    let release!: () => void;
    const next = new Promise<void>(resolve => {
      release = resolve;
    });
    const tail = prev.then(() => next);
    this.tenantLocks.set(tenantId, tail);
    await prev;
    try {
      return await fn();
    } finally {
      release();
      if (this.tenantLocks.get(tenantId) === tail) {
        this.tenantLocks.delete(tenantId);
      }
    }
  }

  private async assertTenantQuota(tenantId: string, requestedPriority?: number): Promise<number> {
    const tenant = this.tenantStore
      ? await this.tenantStore.getEffectiveTenant(tenantId)
      : tenantId === DEFAULT_TENANT_ID
        ? { tenantId: DEFAULT_TENANT_ID, status: 'active' as const, ...DEFAULT_TENANT_QUOTA }
        : undefined;
    if (!tenant) throw new TenantNotFoundError(tenantId);
    if (tenant.status === 'suspended') throw new TenantSuspendedError(tenantId);

    const effectivePriority = requestedPriority ?? tenant.defaultPriority;
    if (effectivePriority > tenant.maxPriority) {
      throw new PriorityLimitExceededError(tenantId, effectivePriority, tenant.maxPriority);
    }

    const nowMs = Date.now();
    const minuteAgoMs = nowMs - 60_000;
    const nowDate = new Date(nowMs);
    const utcDayStartMs = Date.UTC(nowDate.getUTCFullYear(), nowDate.getUTCMonth(), nowDate.getUTCDate());
    let queuedCount = 0;
    let recentCount = 0;
    let usedTokens = 0;

    for (const r of this.runs.values()) {
      if ((r.tenantId ?? DEFAULT_TENANT_ID) !== tenantId) continue;
      if (r.status === 'queued') queuedCount += 1;
      const createdMs = Date.parse(r.createdAt);
      if (createdMs >= minuteAgoMs) recentCount += 1;
      if (createdMs >= utcDayStartMs) usedTokens += r.usage?.totalTokens ?? 0;
    }

    if (queuedCount >= tenant.maxQueuedRuns) {
      throw new TenantQuotaExceededError('max_queued_runs', tenantId, tenant.maxQueuedRuns, queuedCount);
    }
    if (recentCount >= tenant.maxRunsPerMinute) {
      throw new TenantQuotaExceededError('max_runs_per_minute', tenantId, tenant.maxRunsPerMinute, recentCount);
    }
    if (tenant.dailyTokenQuota !== undefined && usedTokens >= tenant.dailyTokenQuota) {
      throw new TenantQuotaExceededError('daily_token_quota', tenantId, tenant.dailyTokenQuota, usedTokens);
    }
    return effectivePriority;
  }

  async createRunWithEvent(
    record: RunRecord,
    eventType?: RunEventType,
    eventPayload?: Record<string, unknown>,
  ): Promise<{ run: RunRecord; event: RunEvent }>;
  async createRunWithEvent(
    params: CreateRunWithEventParams,
  ): Promise<{ run: RunRecord; event: RunEvent }>;
  async createRunWithEvent(
    recordOrParams: RunRecord | CreateRunWithEventParams,
    eventTypeArg?: RunEventType,
    eventPayloadArg?: Record<string, unknown>,
  ): Promise<{ run: RunRecord; event: RunEvent }> {
    const isParamsObj = 'record' in recordOrParams;
    const record = isParamsObj ? recordOrParams.record : recordOrParams;
    const eventType = isParamsObj
      ? (recordOrParams.eventType ?? 'run.queued')
      : (eventTypeArg ?? 'run.queued');
    const eventPayload = isParamsObj
      ? (recordOrParams.eventPayload ?? { status: record.status })
      : (eventPayloadArg ?? { status: record.status });
    const maxAttempts = isParamsObj
      ? (recordOrParams.maxAttempts ?? record.maxAttempts)
      : record.maxAttempts;
    const enforceQuota =
      (isParamsObj ? recordOrParams.enforceTenantQuota : undefined) ?? this.tenantStore !== undefined;
    const tenantId = record.tenantId ?? DEFAULT_TENANT_ID;

    const persist = async (priority: number): Promise<{ run: RunRecord; event: RunEvent }> => {
      const copy: RunRecord = {
        ...record,
        tenantId,
        priority,
        ...(record.principal ? { principal: structuredClone(record.principal) } : {}),
        ...(maxAttempts !== undefined ? { maxAttempts } : {}),
      };
      this.runs.set(record.runId, copy);
      this.eventLogs.set(record.runId, []);
      this.seqCounters.set(record.runId, 0);
      this.messagesByRun.set(record.runId, new Map());
      this.checkpointsByRun.set(record.runId, []);

      const event = await this.appendEvent(record.runId, eventType, eventPayload);
      return { run: this.cloneRunSnapshot(copy), event };
    };

    if (!enforceQuota) {
      return persist(record.priority ?? 0);
    }
    return this.withTenantLock(tenantId, async () => {
      const effectivePriority = await this.assertTenantQuota(tenantId, record.priority);
      return persist(effectivePriority);
    });
  }

  async getRun(runId: string, tenantId?: string): Promise<RunRecord | undefined> {
    const record = this.runs.get(runId);
    if (!record || (tenantId !== undefined && (record.tenantId ?? DEFAULT_TENANT_ID) !== tenantId)) {
      return undefined;
    }
    return this.cloneRunSnapshot(record);
  }

  async listIncompleteRuns(): Promise<RunRecord[]> {
    const result: RunRecord[] = [];
    for (const run of this.runs.values()) {
      if (run.status === 'queued' || run.status === 'running' || run.status === 'cancelling') {
        result.push(this.cloneRunSnapshot(run));
      }
    }
    return result.sort((a, b) => a.createdAt.localeCompare(b.createdAt));
  }

  async transitionRunWithEvent(
    params: TransitionRunWithEventParams,
  ): Promise<TransitionRunWithEventResult | null> {
    const current = this.runs.get(params.runId);
    if (!current) {
      if (params.fence) {
        throw new LeaseLostError(params.fence, `Run "${params.runId}" not found`);
      }
      return null;
    }

    if (params.fence) {
      this.assertFence(current, params.fence);
    }

    if (params.expectedStatuses && !params.expectedStatuses.includes(current.status)) {
      return { applied: false, run: this.cloneRunSnapshot(current) };
    }

    assertValidTransition(params.runId, current.status, params.to);

    const now = new Date().toISOString();
    const updated: RunRecord = {
      ...current,
      ...params.patch,
      status: params.to,
      updatedAt: now,
    };
    if (isTerminalStatus(params.to)) {
      delete updated.leaseExpiresAt;
      delete updated.pendingApprovalId;
    } else if (params.to !== 'waiting_approval') {
      delete updated.pendingApprovalId;
    }
    this.runs.set(params.runId, updated);

    if (current.status === 'waiting_approval' && params.to === 'cancelled') {
      const reason =
        typeof params.eventPayload?.reason === 'string' && params.eventPayload.reason.length > 0
          ? params.eventPayload.reason
          : 'run_cancelled';
      for (const approval of this.approvals.values()) {
        if (approval.runId === params.runId && approval.status === 'pending') {
          const cancelled: ApprovalRecord = {
            ...approval,
            status: 'cancelled',
            decidedAt: now,
          };
          this.approvals.set(approval.approvalId, cancelled);
          await this.appendEvent(params.runId, 'approval.decided', {
            approvalId: cancelled.approvalId,
            decision: 'cancelled',
            reason,
          });
        }
      }
    }

    const event = await this.appendEvent(
      params.runId,
      params.eventType,
      params.eventPayload ?? { status: params.to },
    );

    return { applied: true, run: this.cloneRunSnapshot(updated), event };
  }

  async appendEvent(
    runId: string,
    type: RunEventType,
    payload: Record<string, unknown> = {},
    fence?: RunFence,
  ): Promise<RunEvent> {
    const run = this.runs.get(runId);
    if (fence) {
      if (!run) {
        throw new LeaseLostError(fence, `Run "${runId}" not found`);
      }
      this.assertFence(run, fence);
    }

    const log = this.eventLogs.get(runId);
    if (!log) {
      throw new Error(`Event log for run "${runId}" not found`);
    }

    const nextSeq = (this.seqCounters.get(runId) ?? 0) + 1;
    this.seqCounters.set(runId, nextSeq);

    const event: RunEvent = {
      seq: nextSeq,
      runId,
      type,
      timestamp: new Date().toISOString(),
      payload,
    };
    log.push(event);

    this.bus.emit(this.channel(runId), event);
    return event;
  }

  async commitStepCheckpoint(data: StepCommitData, fence?: RunFence): Promise<void> {
    const run = this.runs.get(data.runId);
    if (!run) {
      if (fence) {
        throw new LeaseLostError(fence, `Run "${data.runId}" not found`);
      }
      throw new Error(`Run "${data.runId}" not found`);
    }

    if (fence) {
      this.assertFence(run, fence);
    }

    const msgMap = this.messagesByRun.get(data.runId) ?? new Map<number, Message>();
    for (const item of data.newMessages) {
      if (!msgMap.has(item.msgSeq)) {
        msgMap.set(item.msgSeq, structuredClone(item.message));
      }
    }
    this.messagesByRun.set(data.runId, msgMap);

    const cps = this.checkpointsByRun.get(data.runId) ?? [];
    const filtered = cps.filter(cp => cp.step !== data.checkpoint.step);
    filtered.push({
      step: data.checkpoint.step,
      lastMsgSeq: data.checkpoint.lastMsgSeq,
      usage: { ...data.checkpoint.usage },
      observedLogLines: [...data.checkpoint.observedLogLines],
      callSignatureCounts: { ...data.checkpoint.callSignatureCounts },
      ...(data.checkpoint.pendingApproval
        ? { pendingApproval: structuredClone(data.checkpoint.pendingApproval) }
        : {}),
    });
    filtered.sort((a, b) => a.step - b.step);
    this.checkpointsByRun.set(data.runId, filtered);

    this.runs.set(data.runId, {
      ...run,
      stepCount: data.checkpoint.step,
      usage: { ...data.checkpoint.usage },
      updatedAt: new Date().toISOString(),
    });
  }

  async loadRecoveryState(runId: string): Promise<LoopInitialState | undefined> {
    const cps = this.checkpointsByRun.get(runId);
    if (!cps || cps.length === 0) {
      return undefined;
    }
    const latest = cps[cps.length - 1]!;
    const msgMap = this.messagesByRun.get(runId) ?? new Map<number, Message>();
    const messages: Message[] = [];
    const sortedSeqs = [...msgMap.keys()]
      .filter(seq => seq <= latest.lastMsgSeq)
      .sort((a, b) => a - b);
    for (const seq of sortedSeqs) {
      messages.push(structuredClone(msgMap.get(seq)!));
    }

    const state: LoopInitialState = {
      stepCount: latest.step,
      messages,
      usage: { ...latest.usage },
      observedLogLines: [...latest.observedLogLines],
      callSignatureCounts: { ...latest.callSignatureCounts },
    };

    if (latest.pendingApproval) {
      const pendingApproval = structuredClone(latest.pendingApproval);
      state.pendingApproval = pendingApproval;
      const approval = this.findApprovalForPending(runId, pendingApproval);
      if (approval && (approval.status === 'approved' || approval.status === 'rejected')) {
        state.approvalResolution = {
          approvalId: approval.approvalId,
          toolCallId: approval.toolCallId,
          decision: approval.status,
          ...(approval.decidedBy !== undefined ? { decidedBy: approval.decidedBy } : {}),
          ...(approval.decisionComment !== undefined ? { comment: approval.decisionComment } : {}),
        };
      }
    }

    return state;
  }

  async suspendRunForApproval(
    params: SuspendRunForApprovalParams,
  ): Promise<SuspendRunForApprovalResult> {
    const current = this.runs.get(params.runId);
    if (!current) {
      if (params.fence) {
        throw new LeaseLostError(params.fence, `Run "${params.runId}" not found`);
      }
      throw new Error(`Run "${params.runId}" not found`);
    }

    if (params.fence) {
      this.assertFence(current, params.fence);
    }

    assertValidTransition(params.runId, current.status, 'waiting_approval');

    for (const existing of this.approvals.values()) {
      if (
        existing.runId === params.runId &&
        existing.step === params.step &&
        existing.toolCallId === params.toolCallId
      ) {
        throw new Error(
          `Approval already exists for run "${params.runId}" step ${params.step} toolCallId "${params.toolCallId}"`,
        );
      }
    }

    const approvalId =
      params.approvalId ?? `apr_${crypto.randomUUID().replace(/-/g, '').slice(0, 12)}`;
    if (this.approvals.has(approvalId)) {
      throw new Error(`Approval "${approvalId}" already exists`);
    }

    const now = new Date().toISOString();
    const approval: ApprovalRecord = {
      approvalId,
      tenantId: current.tenantId ?? DEFAULT_TENANT_ID,
      runId: params.runId,
      step: params.step,
      toolCallId: params.toolCallId,
      toolName: params.toolName,
      arguments: structuredClone(params.arguments),
      status: 'pending',
      ...(params.expiresAt !== undefined ? { expiresAt: params.expiresAt } : {}),
      createdAt: now,
    };

    const updated: RunRecord = {
      ...current,
      status: 'waiting_approval',
      pendingApprovalId: approvalId,
      updatedAt: now,
      ...(current.attemptCount !== undefined
        ? { attemptCount: Math.max(current.attemptCount - 1, 0) }
        : {}),
    };
    delete updated.leaseOwner;
    delete updated.leaseExpiresAt;

    this.approvals.set(approvalId, approval);
    this.runs.set(params.runId, updated);

    await this.appendEvent(params.runId, 'approval.requested', {
      approvalId,
      step: params.step,
      toolCallId: params.toolCallId,
      toolName: params.toolName,
      arguments: structuredClone(params.arguments),
      ...(params.expiresAt !== undefined ? { expiresAt: params.expiresAt } : {}),
    });
    await this.appendEvent(params.runId, 'run.suspended', {
      status: 'waiting_approval',
      approvalId,
      reason: 'tool_approval',
    });

    return {
      approval: this.cloneApproval(approval),
      run: this.cloneRunSnapshot(updated),
    };
  }

  async decideApproval(params: DecideApprovalParams): Promise<DecideApprovalResult> {
    const approval = this.approvals.get(params.approvalId);
    if (!approval || (params.tenantId !== undefined && (approval.tenantId ?? DEFAULT_TENANT_ID) !== params.tenantId)) {
      return { kind: 'not_found' };
    }
    const run = this.runs.get(approval.runId);
    if (!run || (params.tenantId !== undefined && (run.tenantId ?? DEFAULT_TENANT_ID) !== params.tenantId)) {
      return { kind: 'not_found' };
    }

    if (approval.status !== 'pending') {
      if (
        params.idempotencyKey &&
        params.idempotencyKey.length > 0 &&
        params.idempotencyKey === approval.decisionIdempotencyKey &&
        params.decision === approval.status
      ) {
        return {
          kind: 'idempotent',
          approval: this.cloneApproval(approval),
          run: this.cloneRunSnapshot(run),
        };
      }
      return {
        kind: 'conflict',
        approval: this.cloneApproval(approval),
        run: this.cloneRunSnapshot(run),
      };
    }

    if (run.status !== 'waiting_approval') {
      return {
        kind: 'conflict',
        approval: this.cloneApproval(approval),
        run: this.cloneRunSnapshot(run),
      };
    }

    const now = new Date().toISOString();
    const updatedApproval: ApprovalRecord = {
      ...approval,
      status: params.decision,
      ...(params.decidedBy !== undefined ? { decidedBy: params.decidedBy } : {}),
      ...(params.comment !== undefined ? { decisionComment: params.comment } : {}),
      ...(params.idempotencyKey !== undefined
        ? { decisionIdempotencyKey: params.idempotencyKey }
        : {}),
      decidedAt: now,
    };
    this.approvals.set(approval.approvalId, updatedApproval);

    const updatedRun: RunRecord = {
      ...run,
      status: 'queued',
      nextAttemptAt: now,
      updatedAt: now,
    };
    delete updatedRun.pendingApprovalId;
    this.runs.set(run.runId, updatedRun);

    await this.appendEvent(run.runId, 'approval.decided', {
      approvalId: updatedApproval.approvalId,
      decision: params.decision,
      ...(params.decidedBy ? { decidedBy: params.decidedBy } : {}),
      ...(params.comment ? { comment: params.comment } : {}),
    });
    await this.appendEvent(run.runId, 'run.queued', {
      status: 'queued',
      reason: 'approval_decided',
      approvalId: updatedApproval.approvalId,
    });

    return {
      kind: 'applied',
      approval: this.cloneApproval(updatedApproval),
      run: this.cloneRunSnapshot(updatedRun),
    };
  }

  async getApproval(approvalId: string, tenantId?: string): Promise<ApprovalRecord | undefined> {
    const approval = this.approvals.get(approvalId);
    if (!approval || (tenantId !== undefined && (approval.tenantId ?? DEFAULT_TENANT_ID) !== tenantId)) {
      return undefined;
    }
    return this.cloneApproval(approval);
  }

  async listApprovalsByRun(runId: string, tenantId?: string): Promise<ApprovalRecord[]> {
    const list: ApprovalRecord[] = [];
    for (const approval of this.approvals.values()) {
      if (approval.runId === runId && (tenantId === undefined || (approval.tenantId ?? DEFAULT_TENANT_ID) === tenantId)) {
        list.push(this.cloneApproval(approval));
      }
    }
    return list.sort((a, b) => a.createdAt.localeCompare(b.createdAt));
  }

  async reapExpiredApprovals(now: Date = new Date()): Promise<ReapExpiredApprovalsResult> {
    const nowMs = now.getTime();
    const nowIso = now.toISOString();
    const expiredApprovalIds: string[] = [];
    const failedRunIds: string[] = [];

    for (const approval of this.approvals.values()) {
      if (approval.status !== 'pending' || !approval.expiresAt) {
        continue;
      }
      const expiresMs = Date.parse(approval.expiresAt);
      if (Number.isNaN(expiresMs) || expiresMs > nowMs) {
        continue;
      }

      const expired: ApprovalRecord = {
        ...approval,
        status: 'expired',
        decidedAt: nowIso,
      };
      this.approvals.set(approval.approvalId, expired);
      expiredApprovalIds.push(expired.approvalId);

      const run = this.runs.get(expired.runId);
      const shouldFailRun = Boolean(run && run.status === 'waiting_approval');
      const errorMessage = `Approval "${expired.approvalId}" expired`;
      if (shouldFailRun && run) {
        const failedRun: RunRecord = {
          ...run,
          status: 'failed',
          stopReason: 'approval_expired',
          errorMessage,
          finishedAt: nowIso,
          updatedAt: nowIso,
        };
        delete failedRun.pendingApprovalId;
        delete failedRun.leaseExpiresAt;
        this.runs.set(run.runId, failedRun);
        failedRunIds.push(run.runId);
      }

      await this.appendEvent(expired.runId, 'approval.decided', {
        approvalId: expired.approvalId,
        decision: 'expired',
        reason: 'approval_expired',
      });

      if (shouldFailRun && run) {
        await this.appendEvent(run.runId, 'run.failed', {
          status: 'failed',
          stopReason: 'approval_expired',
          approvalId: expired.approvalId,
          errorMessage,
        });
      }
    }

    return { expiredApprovalIds, failedRunIds };
  }

  async listEventsAfter(runId: string, afterSeq: number): Promise<RunEvent[]> {
    if (this.onBeforeListEvents) {
      await this.onBeforeListEvents(runId, afterSeq);
    }
    const log = this.eventLogs.get(runId);
    if (!log) {
      return [];
    }
    return log.filter(e => e.seq > afterSeq);
  }

  subscribe(runId: string, listener: RunEventListener): () => void {
    const ch = this.channel(runId);
    this.bus.on(ch, listener);
    let active = true;
    return () => {
      if (!active) return;
      active = false;
      this.bus.off(ch, listener);
    };
  }

  getListenerCount(runId: string): number {
    return this.bus.listenerCount(this.channel(runId));
  }

  private cloneApproval(approval: ApprovalRecord): ApprovalRecord {
    return {
      ...approval,
      arguments: structuredClone(approval.arguments),
    };
  }

  private cloneRunSnapshot(run: RunRecord): RunRecord {
    const snapshot: RunRecord = {
      ...run,
      tenantId: run.tenantId ?? DEFAULT_TENANT_ID,
      priority: run.priority ?? 0,
      ...(run.principal ? { principal: structuredClone(run.principal) } : {}),
    };
    if (run.status === 'waiting_approval') {
      let pendingId: string | undefined;
      for (const approval of this.approvals.values()) {
        if (approval.runId === run.runId && approval.status === 'pending') {
          pendingId = approval.approvalId;
          break;
        }
      }
      if (pendingId !== undefined) {
        snapshot.pendingApprovalId = pendingId;
      } else {
        delete snapshot.pendingApprovalId;
      }
    } else {
      delete snapshot.pendingApprovalId;
    }
    return snapshot;
  }

  private findApprovalForPending(
    runId: string,
    pending: NonNullable<LoopCheckpoint['pendingApproval']>,
  ): ApprovalRecord | undefined {
    if (pending.approvalId) {
      return this.approvals.get(pending.approvalId);
    }
    for (const approval of this.approvals.values()) {
      if (
        approval.runId === runId &&
        approval.step === pending.step &&
        approval.toolCallId === pending.toolCall.id
      ) {
        return approval;
      }
    }
    return undefined;
  }

  private assertFence(run: RunRecord, fence: RunFence): void {
    const currentToken = run.fencingToken ?? 0;
    if (
      fence.runId !== run.runId ||
      run.leaseOwner !== fence.ownerId ||
      currentToken !== fence.fencingToken ||
      !run.leaseExpiresAt
    ) {
      throw new LeaseLostError(
        fence,
        `Fence mismatch for run "${run.runId}": expected active lease (${fence.ownerId}, token=${fence.fencingToken}), got (${run.leaseOwner ?? 'null'}, token=${currentToken}, leaseExpiresAt=${run.leaseExpiresAt ?? 'null'})`,
      );
    }
  }

  private channel(runId: string): string {
    return `run:${runId}`;
  }
}
