import {
  DEFAULT_TENANT_ID,
  LlmContextCompactor,
  estimateMessageTokens,
  isAbortError,
  type CompactionState,
  type ContextCompactor,
  type DiagnosticReport,
  type LanguageModel,
  type Message,
  type RecalledMemory,
  type RetryPolicy,
} from '@agent-infra/core';
import type { RunFence } from './distributed/fencing.js';
import type { MemoryStore, UpsertMemoryResult } from './memory-store.js';
import type { RunEventType } from './run-store.js';
import type { ThreadRecord, ThreadStore, ThreadTurnRecord } from './thread-store.js';

export const DEFAULT_MAX_HISTORY_TURNS = 6;
export const DEFAULT_MEMORY_TOP_K = 5;
export const DEFAULT_MEMORY_MIN_SCORE = 0.05;
const DEFAULT_MAX_SUMMARY_CHARS = 1600;
export const MISSING_THREAD_COMPACTOR_ERROR =
  'Thread rolling summary requires a contextCompactor or compactionModel';

export type ThreadSummaryMode = 'async' | 'sync';
export type ContextEventEmitter = (
  type: RunEventType,
  payload: Record<string, unknown>,
) => Promise<void>;

export interface AssembleRunContextParams {
  runId: string;
  tenantId?: string;
  userPrompt: string;
  isRecovery: boolean;
  threadStore?: ThreadStore;
  memoryStore?: MemoryStore;
  maxHistoryTurns?: number;
  memoryTopK?: number;
  memoryMinScore?: number;
  emitEvent?: ContextEventEmitter;
}

export interface AssembledRunContext {
  thread?: ThreadRecord;
  turn?: ThreadTurnRecord;
  priorMessages?: Message[];
  threadSummary?: string;
  recalledMemories?: RecalledMemory[];
  initialCompactionState?: CompactionState;
}

export interface TurnSummaryOutcome {
  status: 'completed' | 'failed' | 'cancelled';
  report?: DiagnosticReport;
  stopReason?: string;
  errorMessage?: string;
}

export interface PersistCompletedRunMemoryParams {
  runId: string;
  tenantId?: string;
  userPrompt: string;
  report: DiagnosticReport;
  thread?: ThreadRecord;
  memoryStore?: MemoryStore;
  fence?: RunFence;
  emitEvent?: ContextEventEmitter;
}

export interface PendingRollingSummarySlice {
  expectedThroughTurnSeq: number;
  nextThroughTurnSeq: number;
  existingSummary?: string;
  turnsToSummarize: ThreadTurnRecord[];
}

export interface CompleteThreadTurnParams {
  runId: string;
  status: 'completed' | 'failed' | 'cancelled';
  assistantSummary?: string;
  report?: DiagnosticReport;
  threadStore?: ThreadStore;
  fence?: RunFence;
  threadSummaryMode?: ThreadSummaryMode;
  maxHistoryTurns?: number;
  maxSummaryChars?: number;
  contextCompactor?: ContextCompactor;
  compactionModel?: LanguageModel;
  llmRetryPolicy?: Partial<RetryPolicy>;
}

export interface CompleteThreadTurnResult {
  turn?: ThreadTurnRecord;
  threadId?: string;
  needsAsyncRollingSummary: boolean;
}

export interface FinalizeRunThreadAndMemoryParams {
  runId: string;
  tenantId?: string;
  userPrompt: string;
  status: 'completed' | 'failed' | 'cancelled';
  report?: DiagnosticReport;
  stopReason?: string;
  errorMessage?: string;
  assistantSummary?: string;
  thread?: ThreadRecord;
  threadStore?: ThreadStore;
  memoryStore?: MemoryStore;
  fence?: RunFence;
  emitEvent?: ContextEventEmitter;
  threadSummaryMode?: ThreadSummaryMode;
  maxHistoryTurns?: number;
  maxSummaryChars?: number;
  contextCompactor?: ContextCompactor;
  compactionModel?: LanguageModel;
  llmRetryPolicy?: Partial<RetryPolicy>;
}

export interface FinalizeRunThreadAndMemoryResult extends CompleteThreadTurnResult {
  storedMemory?: UpsertMemoryResult;
}

export interface AsyncThreadCompactionRunnerOptions {
  threadStore: ThreadStore;
  contextCompactor?: ContextCompactor;
  compactionModel?: LanguageModel;
  llmRetryPolicy?: Partial<RetryPolicy>;
  maxHistoryTurns?: number;
  maxSummaryChars?: number;
  onError?: (err: Error, threadId: string) => void;
}

function uniqueSortedEvidenceLines(report: DiagnosticReport): number[] {
  return [...new Set(report.evidence.map(item => item.lineNumber))].sort((a, b) => a - b);
}

function buildTurnMessages(turns: readonly ThreadTurnRecord[]): Message[] {
  const messages: Message[] = [];
  for (const turn of turns) {
    messages.push({ role: 'user', content: turn.userPrompt });
    messages.push({
      role: 'assistant',
      content: turn.assistantSummary ?? JSON.stringify(turn.report ?? {}),
    });
  }
  return messages;
}

function resolveContextCompactor(options: {
  contextCompactor?: ContextCompactor;
  compactionModel?: LanguageModel;
  llmRetryPolicy?: Partial<RetryPolicy>;
}): ContextCompactor {
  if (options.contextCompactor) {
    return options.contextCompactor;
  }
  if (options.compactionModel) {
    return new LlmContextCompactor({
      model: options.compactionModel,
      retryPolicy: options.llmRetryPolicy,
    });
  }
  throw new Error(MISSING_THREAD_COMPACTOR_ERROR);
}

function estimateAssembledTokens(params: {
  priorMessages: readonly Message[];
  threadSummary?: string;
  recalledMemories?: readonly RecalledMemory[];
  userPrompt: string;
}): number {
  let total = estimateMessageTokens({ role: 'user', content: params.userPrompt });
  for (const message of params.priorMessages) {
    total += estimateMessageTokens(message);
  }
  if (params.threadSummary && params.threadSummary.trim().length > 0) {
    total += estimateMessageTokens({ role: 'system', content: params.threadSummary });
  }
  if (params.recalledMemories && params.recalledMemories.length > 0) {
    total += estimateMessageTokens({
      role: 'system',
      content: params.recalledMemories.map(memory => memory.content).join('\n'),
    });
  }
  return total;
}

export function buildTurnAssistantSummary(outcome: TurnSummaryOutcome): string {
  if (outcome.status === 'completed' && outcome.report) {
    const lines = uniqueSortedEvidenceLines(outcome.report);
    if (lines.length > 0) {
      return `RootCause: ${outcome.report.rootCause} | EvidenceLines: ${lines.join(',')}`;
    }
    if (outcome.report.missingEvidenceReason) {
      return `RootCause: ${outcome.report.rootCause} | MissingEvidence: ${outcome.report.missingEvidenceReason}`;
    }
    return `RootCause: ${outcome.report.rootCause}`;
  }
  if (outcome.status === 'completed') {
    return outcome.stopReason ? `Completed (${outcome.stopReason})` : 'Completed';
  }
  if (outcome.status === 'failed') {
    return `Failed: ${outcome.errorMessage ?? outcome.stopReason ?? 'unknown error'}`;
  }
  return outcome.stopReason ? `Cancelled (${outcome.stopReason})` : 'Cancelled';
}

export function buildEpisodicMemoryContent(userPrompt: string, report: DiagnosticReport): string {
  const lines = uniqueSortedEvidenceLines(report);
  const evidenceText =
    lines.length > 0
      ? lines.join(',')
      : report.missingEvidenceReason
        ? `none (${report.missingEvidenceReason})`
        : 'none';
  return `Prompt: ${userPrompt} | RootCause: ${report.rootCause} | EvidenceLines: ${evidenceText}`;
}

export async function assembleRunContext(
  params: AssembleRunContextParams,
): Promise<AssembledRunContext> {
  const threadCtx = params.threadStore
    ? await params.threadStore.getThreadContextByRunId(params.runId)
    : undefined;

  // 恢复路径仅读取压缩水位锚点，严禁重组装历史或二次召回导致前缀漂移。
  if (params.isRecovery) {
    const initialCompactionState = params.threadStore
      ? await params.threadStore.getRunCompaction(params.runId)
      : undefined;
    const result: AssembledRunContext = {};
    if (threadCtx) {
      result.thread = threadCtx.thread;
      result.turn = threadCtx.turn;
    }
    if (initialCompactionState) {
      result.initialCompactionState = initialCompactionState;
    }
    return result;
  }

  if (!threadCtx) {
    return {};
  }

  const { thread, turn } = threadCtx;
  const tenantId = params.tenantId ?? thread.tenantId ?? DEFAULT_TENANT_ID;
  const maxHistoryTurns = params.maxHistoryTurns ?? DEFAULT_MAX_HISTORY_TURNS;
  const turns = await params.threadStore!.listTurns(thread.threadId, tenantId);
  const completedTurns = turns
    .filter(item => item.status === 'completed' && item.turnSeq < turn.turnSeq)
    .sort((a, b) => a.turnSeq - b.turnSeq);

  const unsummarized = completedTurns.filter(item => item.turnSeq > thread.summaryThroughTurnSeq);
  const selectedTurns =
    unsummarized.length >= maxHistoryTurns
      ? unsummarized
      : completedTurns.slice(-maxHistoryTurns);
  const priorMessages = buildTurnMessages(selectedTurns);

  let recalledMemories: RecalledMemory[] | undefined;
  if (params.memoryStore) {
    const hits = await params.memoryStore.searchMemories({
      tenantId,
      resourceId: thread.resourceId,
      query: params.userPrompt,
      topK: params.memoryTopK ?? DEFAULT_MEMORY_TOP_K,
      minScore: params.memoryMinScore ?? DEFAULT_MEMORY_MIN_SCORE,
    });
    recalledMemories = hits.map(hit => {
      const memory: RecalledMemory = {
        memoryId: hit.record.memoryId,
        resourceId: hit.record.resourceId,
        kind: hit.record.kind,
        content: hit.record.content,
        score: hit.score,
        createdAt: hit.record.createdAt,
      };
      if (hit.record.threadId !== undefined) {
        memory.threadId = hit.record.threadId;
      }
      return memory;
    });

    await params.emitEvent?.('memory.recalled', {
      resourceId: thread.resourceId,
      threadId: thread.threadId,
      queryChars: params.userPrompt.length,
      hitCount: recalledMemories.length,
      topScore: hits[0]?.score ?? 0,
    });
  }

  const estimatedTokens = estimateAssembledTokens({
    priorMessages,
    threadSummary: thread.summaryText,
    recalledMemories,
    userPrompt: params.userPrompt,
  });

  await params.emitEvent?.('context.assembled', {
    threadId: thread.threadId,
    historyTurnCount: selectedTurns.length,
    recalledMemoryCount: recalledMemories?.length ?? 0,
    estimatedTokens,
  });

  const result: AssembledRunContext = {
    thread,
    turn,
    priorMessages,
  };
  if (thread.summaryText !== undefined) {
    result.threadSummary = thread.summaryText;
  }
  if (recalledMemories !== undefined) {
    result.recalledMemories = recalledMemories;
  }
  return result;
}

export async function persistCompletedRunMemory(
  params: PersistCompletedRunMemoryParams,
): Promise<UpsertMemoryResult | undefined> {
  if (!params.memoryStore || !params.thread) {
    return undefined;
  }

  const tenantId = params.tenantId ?? params.thread.tenantId ?? DEFAULT_TENANT_ID;
  const upserted = await params.memoryStore.upsertMemory(
    {
      tenantId,
      resourceId: params.thread.resourceId,
      threadId: params.thread.threadId,
      sourceRunId: params.runId,
      kind: 'episodic',
      content: buildEpisodicMemoryContent(params.userPrompt, params.report),
      importance: 0.7,
      idempotencyKey: `mem:${params.runId}:report`,
    },
    params.fence,
  );

  await params.emitEvent?.('memory.stored', {
    memoryId: upserted.record.memoryId,
    resourceId: upserted.record.resourceId,
    threadId: upserted.record.threadId,
    kind: upserted.record.kind,
    deduplicated: upserted.deduplicated,
  });

  return upserted;
}

export function computePendingRollingSummarySlice(params: {
  thread: ThreadRecord;
  turns: readonly ThreadTurnRecord[];
  maxHistoryTurns?: number;
}): PendingRollingSummarySlice | undefined {
  const maxHistoryTurns = params.maxHistoryTurns ?? DEFAULT_MAX_HISTORY_TURNS;
  const completedTurns = params.turns
    .filter(item => item.status === 'completed')
    .sort((a, b) => a.turnSeq - b.turnSeq);

  if (completedTurns.length <= maxHistoryTurns) {
    return undefined;
  }

  const evictable = completedTurns.slice(0, completedTurns.length - maxHistoryTurns);
  const turnsToSummarize = evictable.filter(
    item => item.turnSeq > params.thread.summaryThroughTurnSeq,
  );
  if (turnsToSummarize.length === 0) {
    return undefined;
  }

  const slice: PendingRollingSummarySlice = {
    expectedThroughTurnSeq: params.thread.summaryThroughTurnSeq,
    nextThroughTurnSeq: turnsToSummarize[turnsToSummarize.length - 1]!.turnSeq,
    turnsToSummarize,
  };
  if (params.thread.summaryText !== undefined) {
    slice.existingSummary = params.thread.summaryText;
  }
  return slice;
}

export async function completeThreadTurnWithOptionalSyncSummary(
  params: CompleteThreadTurnParams,
): Promise<CompleteThreadTurnResult> {
  if (!params.threadStore) {
    return { needsAsyncRollingSummary: false };
  }

  if (params.status !== 'completed') {
    const turn = await params.threadStore.completeTurn(
      {
        runId: params.runId,
        status: params.status,
        assistantSummary: params.assistantSummary,
        report: params.report,
      },
      params.fence,
    );
    return {
      turn,
      threadId: turn?.threadId,
      needsAsyncRollingSummary: false,
    };
  }

  const threadCtx = await params.threadStore.getThreadContextByRunId(params.runId);
  if (!threadCtx) {
    const turn = await params.threadStore.completeTurn(
      {
        runId: params.runId,
        status: params.status,
        assistantSummary: params.assistantSummary,
        report: params.report,
      },
      params.fence,
    );
    return {
      turn,
      threadId: turn?.threadId,
      needsAsyncRollingSummary: false,
    };
  }

  const turns = await params.threadStore.listTurns(threadCtx.thread.threadId);
  const projectedTurns = turns.map(item =>
    item.runId === params.runId
      ? {
          ...item,
          status: 'completed' as const,
          assistantSummary: params.assistantSummary ?? item.assistantSummary,
          report: params.report ?? item.report,
        }
      : item,
  );
  const slice = computePendingRollingSummarySlice({
    thread: threadCtx.thread,
    turns: projectedTurns,
    maxHistoryTurns: params.maxHistoryTurns,
  });

  if (params.threadSummaryMode === 'sync') {
    let rollingSummary: { summaryText: string; throughTurnSeq: number } | undefined;
    if (slice) {
      const compactor = resolveContextCompactor({
        contextCompactor: params.contextCompactor,
        compactionModel: params.compactionModel,
        llmRetryPolicy: params.llmRetryPolicy,
      });
      const output = await compactor.compact({
        droppedMessages: buildTurnMessages(slice.turnsToSummarize),
        existingSummary: slice.existingSummary,
        maxSummaryChars: params.maxSummaryChars ?? DEFAULT_MAX_SUMMARY_CHARS,
      });
      rollingSummary = {
        summaryText: output.summary,
        throughTurnSeq: slice.nextThroughTurnSeq,
      };
    }

    const turn = await params.threadStore.completeTurn(
      {
        runId: params.runId,
        status: params.status,
        assistantSummary: params.assistantSummary,
        report: params.report,
        ...(rollingSummary ? { rollingSummary } : {}),
      },
      params.fence,
    );
    return {
      turn,
      threadId: threadCtx.thread.threadId,
      needsAsyncRollingSummary: false,
    };
  }

  if (slice) {
    resolveContextCompactor({
      contextCompactor: params.contextCompactor,
      compactionModel: params.compactionModel,
      llmRetryPolicy: params.llmRetryPolicy,
    });
  }

  const turn = await params.threadStore.completeTurn(
    {
      runId: params.runId,
      status: params.status,
      assistantSummary: params.assistantSummary,
      report: params.report,
    },
    params.fence,
  );
  return {
    turn,
    threadId: threadCtx.thread.threadId,
    needsAsyncRollingSummary: slice !== undefined,
  };
}

/** 统一终态沉淀入口：completed 路径严格先写 episodic 记忆并发射 memory.stored，再回写轮次。 */
export async function finalizeRunThreadAndMemory(
  params: FinalizeRunThreadAndMemoryParams,
): Promise<FinalizeRunThreadAndMemoryResult> {
  const assistantSummary =
    params.assistantSummary ??
    buildTurnAssistantSummary({
      status: params.status,
      report: params.report,
      stopReason: params.stopReason,
      errorMessage: params.errorMessage,
    });

  let storedMemory: UpsertMemoryResult | undefined;
  if (params.status === 'completed' && params.report && params.memoryStore) {
    const thread =
      params.thread ??
      (params.threadStore
        ? (await params.threadStore.getThreadContextByRunId(params.runId))?.thread
        : undefined);
    if (thread) {
      storedMemory = await persistCompletedRunMemory({
        runId: params.runId,
        tenantId: params.tenantId ?? thread.tenantId ?? DEFAULT_TENANT_ID,
        userPrompt: params.userPrompt,
        report: params.report,
        thread,
        memoryStore: params.memoryStore,
        fence: params.fence,
        emitEvent: params.emitEvent,
      });
    }
  }

  const turnResult = await completeThreadTurnWithOptionalSyncSummary({
    runId: params.runId,
    status: params.status,
    assistantSummary,
    report: params.report,
    threadStore: params.threadStore,
    fence: params.fence,
    threadSummaryMode: params.threadSummaryMode,
    maxHistoryTurns: params.maxHistoryTurns,
    maxSummaryChars: params.maxSummaryChars,
    contextCompactor: params.contextCompactor,
    compactionModel: params.compactionModel,
    llmRetryPolicy: params.llmRetryPolicy,
  });

  const result: FinalizeRunThreadAndMemoryResult = {
    ...turnResult,
  };
  if (storedMemory !== undefined) {
    result.storedMemory = storedMemory;
  }
  return result;
}

/** 跨 Run 后台异步 Thread 滚动摘要协调器（按 threadId Single-Flight 去重与停机排空）。 */
export class AsyncThreadCompactionRunner {
  private readonly threadStore: ThreadStore;
  private readonly contextCompactor?: ContextCompactor;
  private readonly compactionModel?: LanguageModel;
  private readonly llmRetryPolicy?: Partial<RetryPolicy>;
  private readonly maxHistoryTurns: number;
  private readonly maxSummaryChars: number;
  private readonly onError?: (err: Error, threadId: string) => void;
  private readonly inFlightByThread = new Map<string, Promise<void>>();
  private readonly activeControllers = new Set<AbortController>();
  private readonly rerunPending = new Set<string>();
  private closed = false;

  constructor(options: AsyncThreadCompactionRunnerOptions) {
    this.threadStore = options.threadStore;
    this.contextCompactor = options.contextCompactor;
    this.compactionModel = options.compactionModel;
    this.llmRetryPolicy = options.llmRetryPolicy;
    this.maxHistoryTurns = options.maxHistoryTurns ?? DEFAULT_MAX_HISTORY_TURNS;
    this.maxSummaryChars = options.maxSummaryChars ?? DEFAULT_MAX_SUMMARY_CHARS;
    this.onError = options.onError;
  }

  schedule(threadId: string): void {
    if (this.closed) {
      return;
    }
    if (this.inFlightByThread.has(threadId)) {
      this.rerunPending.add(threadId);
      return;
    }
    const task = this.runForThread(threadId).finally(() => {
      this.inFlightByThread.delete(threadId);
    });
    this.inFlightByThread.set(threadId, task);
  }

  async waitForIdle(): Promise<void> {
    while (this.inFlightByThread.size > 0) {
      await Promise.allSettled([...this.inFlightByThread.values()]);
    }
  }

  async close(): Promise<void> {
    this.closed = true;
    this.rerunPending.clear();
    for (const controller of this.activeControllers) {
      controller.abort();
    }
    await this.waitForIdle();
  }

  private async runForThread(threadId: string): Promise<void> {
    while (!this.closed) {
      this.rerunPending.delete(threadId);
      await this.executeSinglePass(threadId);
      if (this.closed || !this.rerunPending.has(threadId)) {
        break;
      }
    }
  }

  private async executeSinglePass(threadId: string): Promise<void> {
    if (this.closed) {
      return;
    }
    const controller = new AbortController();
    this.activeControllers.add(controller);

    try {
      const thread = await this.threadStore.getThread(threadId);
      if (this.closed || controller.signal.aborted || !thread) {
        return;
      }
      const turns = await this.threadStore.listTurns(threadId);
      if (this.closed || controller.signal.aborted) {
        return;
      }
      const slice = computePendingRollingSummarySlice({
        thread,
        turns,
        maxHistoryTurns: this.maxHistoryTurns,
      });
      if (!slice) {
        return;
      }

      const compactor = resolveContextCompactor({
        contextCompactor: this.contextCompactor,
        compactionModel: this.compactionModel,
        llmRetryPolicy: this.llmRetryPolicy,
      });

      await this.threadStore.setSummaryStatus({ threadId, status: 'running' });
      if (this.closed || controller.signal.aborted) {
        return;
      }

      const output = await compactor.compact({
        droppedMessages: buildTurnMessages(slice.turnsToSummarize),
        existingSummary: slice.existingSummary,
        maxSummaryChars: this.maxSummaryChars,
        abortSignal: controller.signal,
      });
      if (this.closed || controller.signal.aborted) {
        return;
      }

      await this.threadStore.updateRollingSummaryCas({
        threadId,
        expectedThroughTurnSeq: slice.expectedThroughTurnSeq,
        nextThroughTurnSeq: slice.nextThroughTurnSeq,
        summaryText: output.summary,
      });
    } catch (err) {
      if (this.closed || controller.signal.aborted || isAbortError(err)) {
        return;
      }
      const normalized = err instanceof Error ? err : new Error(String(err));
      await this.threadStore.setSummaryStatus({
        threadId,
        status: 'failed',
        error: normalized.message,
      });
      this.onError?.(normalized, threadId);
    } finally {
      this.activeControllers.delete(controller);
    }
  }
}
