import crypto from 'node:crypto';
import { DEFAULT_TENANT_ID, type CompactionState, type DiagnosticReport } from '@agent-infra/core';
import type { RunFence } from './distributed/fencing.js';
import type { RunRecord, RunStore } from './run-store.js';
import { isTerminalStatus } from './state-machine.js';

export type ThreadStatus = 'active' | 'archived';
export type ThreadSummaryStatus = 'idle' | 'running' | 'failed';
export type ThreadTurnStatus = 'running' | 'completed' | 'failed' | 'cancelled';

export interface ThreadRecord {
  threadId: string;
  tenantId: string;
  resourceId: string;
  title?: string;
  status: ThreadStatus;
  activeRunId?: string;
  summaryText?: string;
  summaryThroughTurnSeq: number;
  summaryStatus: ThreadSummaryStatus;
  summaryError?: string;
  turnCount: number;
  metadata: Record<string, unknown>;
  createdAt: string;
  updatedAt: string;
}

export interface ThreadTurnRecord {
  threadId: string;
  turnSeq: number;
  runId: string;
  userPrompt: string;
  assistantSummary?: string;
  report?: DiagnosticReport;
  status: ThreadTurnStatus;
  createdAt: string;
  completedAt?: string;
}

export type BindThreadRunResult =
  | { kind: 'bound'; thread: ThreadRecord; turn: ThreadTurnRecord }
  | { kind: 'not_found' }
  | { kind: 'archived'; thread: ThreadRecord }
  | { kind: 'conflict_active_run'; thread: ThreadRecord; activeRunId: string };

export type ArchiveThreadResult =
  | { kind: 'archived'; thread: ThreadRecord; changed: boolean }
  | { kind: 'not_found' }
  | { kind: 'conflict_active_run'; thread: ThreadRecord; activeRunId: string };

export interface CompleteThreadTurnInput {
  runId: string;
  status: 'completed' | 'failed' | 'cancelled';
  assistantSummary?: string;
  report?: DiagnosticReport;
  rollingSummary?: {
    summaryText: string;
    throughTurnSeq: number;
  };
}

export interface ThreadStore {
  createThread(input: {
    tenantId?: string;
    resourceId: string;
    title?: string;
    metadata?: Record<string, unknown>;
  }): Promise<ThreadRecord>;
  getThread(threadId: string, tenantId?: string): Promise<ThreadRecord | undefined>;
  getThreadContextByRunId(runId: string): Promise<
    | {
        thread: ThreadRecord;
        turn: ThreadTurnRecord;
      }
    | undefined
  >;
  listTurns(threadId: string, tenantId?: string): Promise<ThreadTurnRecord[]>;
  reserveAndCreateRun(params: {
    threadId: string;
    tenantId?: string;
    userPrompt: string;
    createRun: () => Promise<RunRecord>;
  }): Promise<BindThreadRunResult & { run?: RunRecord }>;
  completeTurn(input: CompleteThreadTurnInput, fence?: RunFence): Promise<ThreadTurnRecord | undefined>;
  archiveThread(threadId: string, tenantId?: string): Promise<ArchiveThreadResult>;
  saveRunCompaction(runId: string, state: CompactionState, fence?: RunFence): Promise<void>;
  getRunCompaction(runId: string): Promise<CompactionState | undefined>;
  updateRollingSummaryCas(params: {
    threadId: string;
    expectedThroughTurnSeq: number;
    nextThroughTurnSeq: number;
    summaryText: string;
  }): Promise<{ applied: boolean; thread?: ThreadRecord }>;
  setSummaryStatus(params: {
    threadId: string;
    status: ThreadSummaryStatus;
    error?: string;
  }): Promise<void>;
}

export interface InMemoryThreadStoreOptions {
  runStore?: Pick<RunStore, 'getRun'>;
}

export function assertValidCompactionState(state: CompactionState): void {
  if (!Number.isInteger(state.compactedThroughMsgIndex) || state.compactedThroughMsgIndex < 1) {
    throw new Error(
      `Invalid compactedThroughMsgIndex: ${state.compactedThroughMsgIndex} (must be an integer >= 1)`,
    );
  }
}

function cloneThread(thread: ThreadRecord): ThreadRecord {
  const cloned: ThreadRecord = {
    threadId: thread.threadId,
    tenantId: thread.tenantId,
    resourceId: thread.resourceId,
    status: thread.status,
    summaryThroughTurnSeq: thread.summaryThroughTurnSeq,
    summaryStatus: thread.summaryStatus,
    turnCount: thread.turnCount,
    metadata: structuredClone(thread.metadata),
    createdAt: thread.createdAt,
    updatedAt: thread.updatedAt,
  };
  if (thread.title !== undefined) {
    cloned.title = thread.title;
  }
  if (thread.activeRunId !== undefined) {
    cloned.activeRunId = thread.activeRunId;
  }
  if (thread.summaryText !== undefined) {
    cloned.summaryText = thread.summaryText;
  }
  if (thread.summaryError !== undefined) {
    cloned.summaryError = thread.summaryError;
  }
  return cloned;
}

function cloneTurn(turn: ThreadTurnRecord): ThreadTurnRecord {
  const cloned: ThreadTurnRecord = {
    threadId: turn.threadId,
    turnSeq: turn.turnSeq,
    runId: turn.runId,
    userPrompt: turn.userPrompt,
    status: turn.status,
    createdAt: turn.createdAt,
  };
  if (turn.assistantSummary !== undefined) {
    cloned.assistantSummary = turn.assistantSummary;
  }
  if (turn.report !== undefined) {
    cloned.report = structuredClone(turn.report);
  }
  if (turn.completedAt !== undefined) {
    cloned.completedAt = turn.completedAt;
  }
  return cloned;
}

function cloneCompaction(state: CompactionState): CompactionState {
  return {
    compactedThroughMsgIndex: state.compactedThroughMsgIndex,
    summary: state.summary,
  };
}

/**
 * 内存版多轮会话存储，使用按 threadId 串行化的异步互斥锁与 PgThreadStore 保持一致的并发和自愈语义。
 */
export class InMemoryThreadStore implements ThreadStore {
  private readonly threads = new Map<string, ThreadRecord>();
  private readonly turnsByThread = new Map<string, ThreadTurnRecord[]>();
  private readonly turnByRunId = new Map<string, ThreadTurnRecord>();
  private readonly compactions = new Map<string, CompactionState>();
  private readonly locks = new Map<string, Promise<void>>();
  private readonly runStore?: Pick<RunStore, 'getRun'>;

  constructor(options: InMemoryThreadStoreOptions = {}) {
    this.runStore = options.runStore;
  }

  private async withThreadLock<T>(threadId: string, fn: () => Promise<T>): Promise<T> {
    const prev = this.locks.get(threadId) ?? Promise.resolve();
    let release!: () => void;
    const next = new Promise<void>(resolve => {
      release = resolve;
    });
    const tail = prev.then(() => next);
    this.locks.set(threadId, tail);
    await prev;
    try {
      return await fn();
    } finally {
      release();
      if (this.locks.get(threadId) === tail) {
        this.locks.delete(threadId);
      }
    }
  }

  private async healStaleActiveRun(thread: ThreadRecord): Promise<void> {
    const activeRunId = thread.activeRunId;
    if (!activeRunId || !this.runStore) {
      return;
    }
    const run = await this.runStore.getRun(activeRunId);
    if (run && !isTerminalStatus(run.status)) {
      return;
    }

    const now = new Date().toISOString();
    const healedStatus: 'completed' | 'failed' | 'cancelled' =
      run && isTerminalStatus(run.status) ? run.status : 'failed';
    const turn = this.turnByRunId.get(activeRunId);
    if (turn && turn.status === 'running') {
      turn.status = healedStatus;
      turn.completedAt = turn.completedAt ?? run?.finishedAt ?? now;
      if (turn.report === undefined && run?.report !== undefined) {
        turn.report = structuredClone(run.report);
      }
      if (turn.assistantSummary === undefined && run?.report?.rootCause !== undefined) {
        turn.assistantSummary = run.report.rootCause;
      }
    }
    delete thread.activeRunId;
    thread.updatedAt = now;
  }

  async createThread(input: {
    tenantId?: string;
    resourceId: string;
    title?: string;
    metadata?: Record<string, unknown>;
  }): Promise<ThreadRecord> {
    const now = new Date().toISOString();
    const threadId = `thr_${crypto.randomUUID().replace(/-/g, '').slice(0, 16)}`;
    const record: ThreadRecord = {
      threadId,
      tenantId: input.tenantId ?? DEFAULT_TENANT_ID,
      resourceId: input.resourceId,
      status: 'active',
      summaryThroughTurnSeq: 0,
      summaryStatus: 'idle',
      turnCount: 0,
      metadata: structuredClone(input.metadata ?? {}),
      createdAt: now,
      updatedAt: now,
      ...(input.title !== undefined ? { title: input.title } : {}),
    };
    this.threads.set(threadId, record);
    this.turnsByThread.set(threadId, []);
    return cloneThread(record);
  }

  async getThread(threadId: string, tenantId?: string): Promise<ThreadRecord | undefined> {
    const thread = this.threads.get(threadId);
    if (!thread || (tenantId !== undefined && thread.tenantId !== tenantId)) {
      return undefined;
    }
    return cloneThread(thread);
  }

  async getThreadContextByRunId(runId: string): Promise<
    | {
        thread: ThreadRecord;
        turn: ThreadTurnRecord;
      }
    | undefined
  > {
    const turn = this.turnByRunId.get(runId);
    if (!turn) {
      return undefined;
    }
    const thread = this.threads.get(turn.threadId);
    if (!thread) {
      return undefined;
    }
    return {
      thread: cloneThread(thread),
      turn: cloneTurn(turn),
    };
  }

  async listTurns(threadId: string, tenantId?: string): Promise<ThreadTurnRecord[]> {
    if (tenantId !== undefined) {
      const thread = this.threads.get(threadId);
      if (!thread || thread.tenantId !== tenantId) {
        return [];
      }
    }
    const turns = this.turnsByThread.get(threadId);
    if (!turns || turns.length === 0) {
      return [];
    }
    return [...turns].sort((a, b) => a.turnSeq - b.turnSeq).map(cloneTurn);
  }

  async reserveAndCreateRun(params: {
    threadId: string;
    tenantId?: string;
    userPrompt: string;
    createRun: () => Promise<RunRecord>;
  }): Promise<BindThreadRunResult & { run?: RunRecord }> {
    return this.withThreadLock(params.threadId, async () => {
      const thread = this.threads.get(params.threadId);
      if (!thread || (params.tenantId !== undefined && thread.tenantId !== params.tenantId)) {
        return { kind: 'not_found' };
      }

      if (thread.activeRunId !== undefined) {
        await this.healStaleActiveRun(thread);
      }

      if (thread.activeRunId !== undefined) {
        return {
          kind: 'conflict_active_run',
          thread: cloneThread(thread),
          activeRunId: thread.activeRunId,
        };
      }

      if (thread.status === 'archived') {
        return {
          kind: 'archived',
          thread: cloneThread(thread),
        };
      }

      const run = await params.createRun();
      const now = new Date().toISOString();
      const turnSeq = thread.turnCount + 1;
      const turn: ThreadTurnRecord = {
        threadId: thread.threadId,
        turnSeq,
        runId: run.runId,
        userPrompt: params.userPrompt,
        status: 'running',
        createdAt: now,
      };

      const turns = this.turnsByThread.get(thread.threadId);
      if (turns) {
        turns.push(turn);
      } else {
        this.turnsByThread.set(thread.threadId, [turn]);
      }
      this.turnByRunId.set(run.runId, turn);

      thread.activeRunId = run.runId;
      thread.turnCount = turnSeq;
      thread.updatedAt = now;

      return {
        kind: 'bound',
        thread: cloneThread(thread),
        turn: cloneTurn(turn),
        run,
      };
    });
  }

  async completeTurn(
    input: CompleteThreadTurnInput,
    _fence?: RunFence,
  ): Promise<ThreadTurnRecord | undefined> {
    const existing = this.turnByRunId.get(input.runId);
    if (!existing) {
      return undefined;
    }

    return this.withThreadLock(existing.threadId, async () => {
      const thread = this.threads.get(existing.threadId);
      const turn = this.turnByRunId.get(input.runId);
      if (!thread || !turn) {
        return undefined;
      }

      const now = new Date().toISOString();
      const canUpdateTurn =
        turn.status === 'running' ||
        (turn.status === 'completed' && input.status === 'cancelled');

      if (canUpdateTurn) {
        turn.status = input.status;
        if (input.assistantSummary !== undefined) {
          turn.assistantSummary = input.assistantSummary;
        }
        if (input.report !== undefined) {
          turn.report = structuredClone(input.report);
        }
        turn.completedAt = turn.completedAt ?? now;
      }

      let threadChanged = false;
      if (thread.activeRunId === input.runId) {
        delete thread.activeRunId;
        threadChanged = true;
      }

      if (
        input.rollingSummary &&
        input.rollingSummary.throughTurnSeq > thread.summaryThroughTurnSeq
      ) {
        thread.summaryText = input.rollingSummary.summaryText;
        thread.summaryThroughTurnSeq = input.rollingSummary.throughTurnSeq;
        thread.summaryStatus = 'idle';
        delete thread.summaryError;
        threadChanged = true;
      }

      if (threadChanged) {
        thread.updatedAt = now;
      }

      return cloneTurn(turn);
    });
  }

  async archiveThread(threadId: string, tenantId?: string): Promise<ArchiveThreadResult> {
    return this.withThreadLock(threadId, async () => {
      const thread = this.threads.get(threadId);
      if (!thread || (tenantId !== undefined && thread.tenantId !== tenantId)) {
        return { kind: 'not_found' };
      }

      if (thread.activeRunId !== undefined) {
        await this.healStaleActiveRun(thread);
      }

      if (thread.activeRunId !== undefined) {
        return {
          kind: 'conflict_active_run',
          thread: cloneThread(thread),
          activeRunId: thread.activeRunId,
        };
      }

      if (thread.status === 'archived') {
        return {
          kind: 'archived',
          thread: cloneThread(thread),
          changed: false,
        };
      }

      thread.status = 'archived';
      thread.updatedAt = new Date().toISOString();
      return {
        kind: 'archived',
        thread: cloneThread(thread),
        changed: true,
      };
    });
  }

  async saveRunCompaction(
    runId: string,
    state: CompactionState,
    _fence?: RunFence,
  ): Promise<void> {
    assertValidCompactionState(state);
    this.compactions.set(runId, cloneCompaction(state));
  }

  async getRunCompaction(runId: string): Promise<CompactionState | undefined> {
    const state = this.compactions.get(runId);
    return state ? cloneCompaction(state) : undefined;
  }

  async updateRollingSummaryCas(params: {
    threadId: string;
    expectedThroughTurnSeq: number;
    nextThroughTurnSeq: number;
    summaryText: string;
  }): Promise<{ applied: boolean; thread?: ThreadRecord }> {
    return this.withThreadLock(params.threadId, async () => {
      const thread = this.threads.get(params.threadId);
      if (!thread) {
        return { applied: false };
      }
      if (
        params.nextThroughTurnSeq <= params.expectedThroughTurnSeq ||
        thread.summaryThroughTurnSeq !== params.expectedThroughTurnSeq
      ) {
        return { applied: false, thread: cloneThread(thread) };
      }

      thread.summaryText = params.summaryText;
      thread.summaryThroughTurnSeq = params.nextThroughTurnSeq;
      thread.summaryStatus = 'idle';
      delete thread.summaryError;
      thread.updatedAt = new Date().toISOString();
      return { applied: true, thread: cloneThread(thread) };
    });
  }

  async setSummaryStatus(params: {
    threadId: string;
    status: ThreadSummaryStatus;
    error?: string;
  }): Promise<void> {
    return this.withThreadLock(params.threadId, async () => {
      const thread = this.threads.get(params.threadId);
      if (!thread) {
        return;
      }
      thread.summaryStatus = params.status;
      if (params.status === 'failed') {
        if (params.error !== undefined) {
          thread.summaryError = params.error;
        } else {
          delete thread.summaryError;
        }
      } else {
        delete thread.summaryError;
      }
      thread.updatedAt = new Date().toISOString();
    });
  }
}
