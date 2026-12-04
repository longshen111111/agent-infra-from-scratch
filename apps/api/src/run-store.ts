import { EventEmitter } from 'node:events';
import type { DiagnosticReport, StopReason, TokenUsage } from '@agent-infra/core';
import { assertValidTransition, type RunStatus } from './state-machine.js';

export type RunEventType =
  | 'run.queued'
  | 'run.started'
  | 'step.started'
  | 'llm.finished'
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
  createdAt: string;
  updatedAt: string;
  startedAt?: string;
  finishedAt?: string;
  report?: DiagnosticReport;
  stopReason?: StopReason;
  errorMessage?: string;
  stepCount?: number;
  usage?: TokenUsage;
}

export type RunEventListener = (event: RunEvent) => void;

export interface RunStore {
  createRun(record: RunRecord): RunRecord;
  getRun(runId: string): RunRecord | undefined;
  transitionRun(
    runId: string,
    to: RunStatus,
    patch?: Partial<Omit<RunRecord, 'runId' | 'status' | 'createdAt'>>,
  ): RunRecord;
  appendEvent(runId: string, type: RunEventType, payload?: Record<string, unknown>): RunEvent;
  listEventsAfter(runId: string, afterSeq: number): Promise<RunEvent[]>;
  subscribe(runId: string, listener: RunEventListener): () => void;
  getListenerCount(runId: string): number;
}

/**
 * 内存版 RunStore（模块 2 单机权威账本 + 实时广播总线）
 *
 * 核心铁律（Write-Ahead）：
 *   appendEvent 必须先分配单调 seq 并写入 eventLogs 账本，再通过 EventEmitter 广播，
 *   确保任何在线订阅者或断线重连者在看到事件时，账本中必然已存在对应记录。
 */
export class InMemoryRunStore implements RunStore {
  private readonly runs = new Map<string, RunRecord>();
  private readonly eventLogs = new Map<string, RunEvent[]>();
  private readonly seqCounters = new Map<string, number>();
  private readonly bus = new EventEmitter();

  /** 可选钩子：仅用于测试注入 listEventsAfter 异步延迟，验证补发期间新事件通过 liveBuffer 无缝衔接 */
  private readonly onBeforeListEvents?: (runId: string, afterSeq: number) => Promise<void> | void;

  constructor(options?: {
    onBeforeListEvents?: (runId: string, afterSeq: number) => Promise<void> | void;
  }) {
    this.bus.setMaxListeners(0);
    this.onBeforeListEvents = options?.onBeforeListEvents;
  }

  createRun(record: RunRecord): RunRecord {
    const copy = { ...record };
    this.runs.set(record.runId, copy);
    this.eventLogs.set(record.runId, []);
    this.seqCounters.set(record.runId, 0);
    return { ...copy };
  }

  getRun(runId: string): RunRecord | undefined {
    const record = this.runs.get(runId);
    return record ? { ...record } : undefined;
  }

  transitionRun(
    runId: string,
    to: RunStatus,
    patch?: Partial<Omit<RunRecord, 'runId' | 'status' | 'createdAt'>>,
  ): RunRecord {
    const current = this.runs.get(runId);
    if (!current) {
      throw new Error(`Run "${runId}" not found`);
    }

    assertValidTransition(runId, current.status, to);

    const updated: RunRecord = {
      ...current,
      ...patch,
      status: to,
      updatedAt: new Date().toISOString(),
    };
    this.runs.set(runId, updated);
    return { ...updated };
  }

  appendEvent(runId: string, type: RunEventType, payload: Record<string, unknown> = {}): RunEvent {
    const log = this.eventLogs.get(runId);
    if (!log) {
      throw new Error(`Event log for run "${runId}" not found`);
    }

    // 1. 先分配严格单调递增的 seq 并持久化到账本（Write-Ahead）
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

    // 2. 账本落盘后再广播给当前在线的 SSE 监听者
    this.bus.emit(this.channel(runId), event);
    return event;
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

  private channel(runId: string): string {
    return `run:${runId}`;
  }
}
