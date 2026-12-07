import { EventEmitter } from 'node:events';
import type {
  BudgetConfig,
  DiagnosticReport,
  LoopCheckpoint,
  LoopInitialState,
  Message,
  StepCommitData,
  StopReason,
  TokenUsage,
} from '@agent-infra/core';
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
  | 'tool.started'
  | 'tool.finished'
  | 'evidence.gate'
  | 'run.cancelling'
  | 'run.cancelled'
  | 'run.completed'
  | 'run.failed';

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

  getRun(runId: string): Promise<RunRecord | undefined>;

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
  private readonly bus = new EventEmitter();

  /** 可选钩子：仅用于测试注入 listEventsAfter 异步延迟，验证补发期间新事件通过 liveBuffer 无缝衔接 */
  private readonly onBeforeListEvents?: (runId: string, afterSeq: number) => Promise<void> | void;

  constructor(options?: {
    onBeforeListEvents?: (runId: string, afterSeq: number) => Promise<void> | void;
  }) {
    this.bus.setMaxListeners(0);
    this.onBeforeListEvents = options?.onBeforeListEvents;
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

    const copy: RunRecord = {
      ...record,
      ...(maxAttempts !== undefined ? { maxAttempts } : {}),
    };
    this.runs.set(record.runId, copy);
    this.eventLogs.set(record.runId, []);
    this.seqCounters.set(record.runId, 0);
    this.messagesByRun.set(record.runId, new Map());
    this.checkpointsByRun.set(record.runId, []);

    const event = await this.appendEvent(record.runId, eventType, eventPayload);
    return { run: { ...copy }, event };
  }

  async getRun(runId: string): Promise<RunRecord | undefined> {
    const record = this.runs.get(runId);
    return record ? { ...record } : undefined;
  }

  async listIncompleteRuns(): Promise<RunRecord[]> {
    const result: RunRecord[] = [];
    for (const run of this.runs.values()) {
      if (run.status === 'queued' || run.status === 'running' || run.status === 'cancelling') {
        result.push({ ...run });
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
      return { applied: false, run: { ...current } };
    }

    assertValidTransition(params.runId, current.status, params.to);

    const updated: RunRecord = {
      ...current,
      ...params.patch,
      status: params.to,
      updatedAt: new Date().toISOString(),
    };
    if (isTerminalStatus(params.to)) {
      delete updated.leaseExpiresAt;
    }
    this.runs.set(params.runId, updated);

    const event = await this.appendEvent(
      params.runId,
      params.eventType,
      params.eventPayload ?? { status: params.to },
    );

    return { applied: true, run: { ...updated }, event };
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
        msgMap.set(item.msgSeq, { ...item.message });
      }
    }
    this.messagesByRun.set(data.runId, msgMap);

    const cps = this.checkpointsByRun.get(data.runId) ?? [];
    const filtered = cps.filter(cp => cp.step !== data.checkpoint.step);
    filtered.push({
      ...data.checkpoint,
      usage: { ...data.checkpoint.usage },
      observedLogLines: [...data.checkpoint.observedLogLines],
      callSignatureCounts: { ...data.checkpoint.callSignatureCounts },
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
      messages.push({ ...msgMap.get(seq)! });
    }

    return {
      stepCount: latest.step,
      messages,
      usage: { ...latest.usage },
      observedLogLines: [...latest.observedLogLines],
      callSignatureCounts: { ...latest.callSignatureCounts },
    };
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
