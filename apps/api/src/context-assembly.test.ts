import { describe, expect, it, vi } from 'vitest';
import { DEFAULT_TENANT_ID, type DiagnosticReport, type LanguageModel } from '@agent-infra/core';
import {
  AsyncThreadCompactionRunner,
  DEFAULT_MAX_HISTORY_TURNS,
  DEFAULT_MEMORY_MIN_SCORE,
  DEFAULT_MEMORY_TOP_K,
  MISSING_THREAD_COMPACTOR_ERROR,
  assembleRunContext,
  buildEpisodicMemoryContent,
  buildTurnAssistantSummary,
  completeThreadTurnWithOptionalSyncSummary,
  computePendingRollingSummarySlice,
  finalizeRunThreadAndMemory,
  persistCompletedRunMemory,
} from './context-assembly.js';
import { LeaseLostError, type RunFence } from './distributed/fencing.js';
import { InMemoryMemoryStore } from './memory-store.js';
import type { RunEventType, RunRecord } from './run-store.js';
import { InMemoryThreadStore } from './thread-store.js';

function makeRun(runId: string, userPrompt: string): RunRecord {
  const now = new Date().toISOString();
  return {
    runId,
    status: 'queued',
    userPrompt,
    createdAt: now,
    updatedAt: now,
  };
}

function makeReport(rootCause: string, lines: number[]): DiagnosticReport {
  return {
    rootCause,
    evidence: lines.map(lineNumber => ({ lineNumber, excerpt: `line ${lineNumber} log` })),
  };
}

async function seedCompletedTurn(
  threadStore: InMemoryThreadStore,
  threadId: string,
  runId: string,
  userPrompt: string,
  report: DiagnosticReport,
) {
  const bound = await threadStore.reserveAndCreateRun({
    threadId,
    userPrompt,
    createRun: async () => makeRun(runId, userPrompt),
  });
  expect(bound.kind).toBe('bound');
  await threadStore.completeTurn({
    runId,
    status: 'completed',
    assistantSummary: buildTurnAssistantSummary({ status: 'completed', report }),
    report,
  });
}

describe('context-assembly', () => {
  it('exports default constants and formats assistant summary & episodic memory content', () => {
    expect(DEFAULT_MAX_HISTORY_TURNS).toBe(6);
    expect(DEFAULT_MEMORY_TOP_K).toBe(5);
    expect(DEFAULT_MEMORY_MIN_SCORE).toBe(0.05);

    const report = makeReport('DB pool exhausted', [42, 17, 42]);
    expect(buildTurnAssistantSummary({ status: 'completed', report })).toBe(
      'RootCause: DB pool exhausted | EvidenceLines: 17,42',
    );
    expect(buildTurnAssistantSummary({ status: 'failed', errorMessage: 'boom' })).toBe(
      'Failed: boom',
    );
    expect(buildTurnAssistantSummary({ status: 'cancelled', stopReason: 'aborted' })).toBe(
      'Cancelled (aborted)',
    );
    expect(buildEpisodicMemoryContent('check db timeout', report)).toBe(
      'Prompt: check db timeout | RootCause: DB pool exhausted | EvidenceLines: 17,42',
    );
  });

  it('assembles gap-free history, recalls memories, emits redacted events, skips non-thread runs, and isolates recovery path', async () => {
    const threadStore = new InMemoryThreadStore();
    const memoryStore = new InMemoryMemoryStore();
    const thread = await threadStore.createThread({ resourceId: 'res_ctx' });

    for (let i = 1; i <= 5; i += 1) {
      await seedCompletedTurn(
        threadStore,
        thread.threadId,
        `run_h_${i}`,
        `Turn ${i} Redis timeout check`,
        makeReport(`Root cause ${i}`, [i]),
      );
    }

    // Seed summary only through turn 1 so turns 2..5 stay unsummarized (gap-free fallback with maxHistoryTurns=2)
    await threadStore.updateRollingSummaryCas({
      threadId: thread.threadId,
      expectedThroughTurnSeq: 0,
      nextThroughTurnSeq: 1,
      summaryText: 'SECRET_SUMMARY_TEXT_MUST_NOT_LEAK_IN_EVENT',
    });

    await memoryStore.upsertMemory({
      resourceId: 'res_ctx',
      kind: 'semantic',
      content: 'SECRET_MEMORY_BODY Redis connection timeout resolved by pool tuning',
      importance: 0.8,
    });
    await memoryStore.upsertMemory({
      resourceId: 'res_other',
      kind: 'semantic',
      content: 'Redis connection timeout from another resource',
      importance: 0.9,
    });

    const currentBound = await threadStore.reserveAndCreateRun({
      threadId: thread.threadId,
      userPrompt: 'Redis connection timeout',
      createRun: async () => makeRun('run_current', 'Redis connection timeout'),
    });
    expect(currentBound.kind).toBe('bound');

    const events: Array<{ type: RunEventType; payload: Record<string, unknown> }> = [];
    const assembled = await assembleRunContext({
      runId: 'run_current',
      userPrompt: 'Redis connection timeout',
      isRecovery: false,
      threadStore,
      memoryStore,
      maxHistoryTurns: 2,
      emitEvent: async (type, payload) => {
        events.push({ type, payload });
      },
    });

    // All unsummarized turns 2..5 must be kept without gap (4 turns -> 8 messages)
    expect(assembled.priorMessages).toHaveLength(8);
    expect(assembled.priorMessages![0]).toEqual({
      role: 'user',
      content: 'Turn 2 Redis timeout check',
    });
    expect(assembled.priorMessages![6]).toEqual({
      role: 'user',
      content: 'Turn 5 Redis timeout check',
    });
    expect(assembled.threadSummary).toBe('SECRET_SUMMARY_TEXT_MUST_NOT_LEAK_IN_EVENT');
    expect(assembled.recalledMemories).toHaveLength(1);
    expect(assembled.recalledMemories![0]?.resourceId).toBe('res_ctx');

    expect(events.map(e => e.type)).toEqual(['memory.recalled', 'context.assembled']);
    const serialized = JSON.stringify(events);
    expect(serialized).not.toContain('SECRET_MEMORY_BODY');
    expect(serialized).not.toContain('SECRET_SUMMARY_TEXT_MUST_NOT_LEAK_IN_EVENT');
    expect(events[1]!.payload).toMatchObject({
      threadId: thread.threadId,
      historyTurnCount: 4,
      recalledMemoryCount: 1,
    });
    expect(typeof events[1]!.payload.estimatedTokens).toBe('number');

    // Non-thread run skips recall and emits no events
    const nonThreadEvents: RunEventType[] = [];
    const nonThread = await assembleRunContext({
      runId: 'run_standalone',
      userPrompt: 'Redis connection timeout',
      isRecovery: false,
      threadStore,
      memoryStore,
      emitEvent: async type => {
        nonThreadEvents.push(type);
      },
    });
    expect(nonThread).toEqual({});
    expect(nonThreadEvents).toEqual([]);

    // Recovery path loads only run_compactions, never re-recalls or emits context/memory events
    await threadStore.saveRunCompaction('run_current', {
      compactedThroughMsgIndex: 3,
      summary: 'saved checkpoint summary',
    });
    const recoveryEvents: RunEventType[] = [];
    const searchSpy = vi.spyOn(memoryStore, 'searchMemories');
    const recovered = await assembleRunContext({
      runId: 'run_current',
      userPrompt: 'Redis connection timeout',
      isRecovery: true,
      threadStore,
      memoryStore,
      emitEvent: async type => {
        recoveryEvents.push(type);
      },
    });
    expect(recovered.initialCompactionState).toEqual({
      compactedThroughMsgIndex: 3,
      summary: 'saved checkpoint summary',
    });
    expect(recovered.priorMessages).toBeUndefined();
    expect(recovered.threadSummary).toBeUndefined();
    expect(recovered.recalledMemories).toBeUndefined();
    expect(searchSpy).not.toHaveBeenCalled();
    expect(recoveryEvents).toEqual([]);
  });

  it('persists episodic memory idempotently with mem:<runId>:report and emits memory.stored', async () => {
    const threadStore = new InMemoryThreadStore();
    const memoryStore = new InMemoryMemoryStore();
    const thread = await threadStore.createThread({ resourceId: 'res_mem' });
    const report = makeReport('DNS timeout', [10, 20]);
    const events: Array<{ type: RunEventType; payload: Record<string, unknown> }> = [];

    const first = await persistCompletedRunMemory({
      runId: 'run_mem_1',
      userPrompt: 'diagnose dns',
      report,
      thread,
      memoryStore,
      emitEvent: async (type, payload) => {
        events.push({ type, payload });
      },
    });
    const second = await persistCompletedRunMemory({
      runId: 'run_mem_1',
      userPrompt: 'diagnose dns',
      report,
      thread,
      memoryStore,
      emitEvent: async (type, payload) => {
        events.push({ type, payload });
      },
    });

    expect(first?.deduplicated).toBe(false);
    expect(second?.deduplicated).toBe(true);
    expect(second?.record.memoryId).toBe(first?.record.memoryId);
    expect(first?.record.idempotencyKey).toBe('mem:run_mem_1:report');
    expect(first?.record.kind).toBe('episodic');
    expect(events.map(e => e.type)).toEqual(['memory.stored', 'memory.stored']);
    expect(events[0]!.payload.deduplicated).toBe(false);
    expect(events[1]!.payload.deduplicated).toBe(true);
  });

  it('enforces Fail-Closed when rolling summary is needed without compactor/model and supports sync rolling summary', async () => {
    const threadStore = new InMemoryThreadStore();
    const thread = await threadStore.createThread({ resourceId: 'res_sync' });
    await seedCompletedTurn(threadStore, thread.threadId, 'run_s1', 'p1', makeReport('rc1', [1]));
    await seedCompletedTurn(threadStore, thread.threadId, 'run_s2', 'p2', makeReport('rc2', [2]));

    await threadStore.reserveAndCreateRun({
      threadId: thread.threadId,
      userPrompt: 'p3',
      createRun: async () => makeRun('run_s3', 'p3'),
    });

    await expect(
      completeThreadTurnWithOptionalSyncSummary({
        runId: 'run_s3',
        status: 'completed',
        assistantSummary: 'RootCause: rc3 | EvidenceLines: 3',
        report: makeReport('rc3', [3]),
        threadStore,
        threadSummaryMode: 'sync',
        maxHistoryTurns: 2,
      }),
    ).rejects.toThrow(MISSING_THREAD_COMPACTOR_ERROR);

    const mockModel: LanguageModel = {
      generate: async () => ({
        text: 'Synced summary covering turn 1',
        finishReason: 'stop',
        usage: { inputTokens: 10, outputTokens: 5, totalTokens: 15 },
      }),
    };
    const res = await completeThreadTurnWithOptionalSyncSummary({
      runId: 'run_s3',
      status: 'completed',
      assistantSummary: 'RootCause: rc3 | EvidenceLines: 3',
      report: makeReport('rc3', [3]),
      threadStore,
      threadSummaryMode: 'sync',
      maxHistoryTurns: 2,
      compactionModel: mockModel,
    });
    expect(res.needsAsyncRollingSummary).toBe(false);
    const updated = await threadStore.getThread(thread.threadId);
    expect(updated?.summaryText).toBe('Synced summary covering turn 1');
    expect(updated?.summaryThroughTurnSeq).toBe(1);
    expect(updated?.summaryStatus).toBe('idle');
  });

  it('supports async mode Fail-Closed, single-flight rerun, failure reporting, and clean close()', async () => {
    const threadStore = new InMemoryThreadStore();
    const thread = await threadStore.createThread({ resourceId: 'res_async' });
    await seedCompletedTurn(threadStore, thread.threadId, 'run_a1', 'p1', makeReport('rc1', [1]));
    await seedCompletedTurn(threadStore, thread.threadId, 'run_a2', 'p2', makeReport('rc2', [2]));

    await threadStore.reserveAndCreateRun({
      threadId: thread.threadId,
      userPrompt: 'p3',
      createRun: async () => makeRun('run_a3', 'p3'),
    });

    await expect(
      completeThreadTurnWithOptionalSyncSummary({
        runId: 'run_a3',
        status: 'completed',
        assistantSummary: 'RootCause: rc3 | EvidenceLines: 3',
        report: makeReport('rc3', [3]),
        threadStore,
        threadSummaryMode: 'async',
        maxHistoryTurns: 2,
      }),
    ).rejects.toThrow(MISSING_THREAD_COMPACTOR_ERROR);

    let activeCalls = 0;
    let maxConcurrentCalls = 0;
    let callCount = 0;
    let releaseFirst!: () => void;
    const firstEntered = new Promise<void>(resolve => {
      releaseFirst = resolve;
    });
    let allowFinishFirst!: () => void;
    const firstGate = new Promise<void>(resolve => {
      allowFinishFirst = resolve;
    });

    const slowCompactor = {
      compact: vi.fn(async ({ existingSummary }: { existingSummary?: string }) => {
        activeCalls += 1;
        maxConcurrentCalls = Math.max(maxConcurrentCalls, activeCalls);
        callCount += 1;
        const currentCall = callCount;
        if (currentCall === 1) {
          releaseFirst();
          await firstGate;
        }
        activeCalls -= 1;
        return {
          summary: `${existingSummary ? `${existingSummary} + ` : ''}summary#${currentCall}`,
        };
      }),
    };

    const completed = await completeThreadTurnWithOptionalSyncSummary({
      runId: 'run_a3',
      status: 'completed',
      assistantSummary: 'RootCause: rc3 | EvidenceLines: 3',
      report: makeReport('rc3', [3]),
      threadStore,
      threadSummaryMode: 'async',
      maxHistoryTurns: 2,
      contextCompactor: slowCompactor,
    });
    expect(completed.needsAsyncRollingSummary).toBe(true);
    expect(slowCompactor.compact).not.toHaveBeenCalled();

    const runner = new AsyncThreadCompactionRunner({
      threadStore,
      contextCompactor: slowCompactor,
      maxHistoryTurns: 2,
    });
    runner.schedule(thread.threadId);
    runner.schedule(thread.threadId);
    await firstEntered;

    // Seed turn 4 while pass 1 is in flight so rerunPending triggers pass 2
    await seedCompletedTurn(threadStore, thread.threadId, 'run_a4', 'p4', makeReport('rc4', [4]));
    runner.schedule(thread.threadId);
    allowFinishFirst();
    await runner.waitForIdle();

    expect(maxConcurrentCalls).toBe(1);
    expect(slowCompactor.compact).toHaveBeenCalledTimes(2);
    const afterAsync = await threadStore.getThread(thread.threadId);
    expect(afterAsync?.summaryThroughTurnSeq).toBe(2);
    expect(afterAsync?.summaryText).toBe('summary#1 + summary#2');
    expect(afterAsync?.summaryStatus).toBe('idle');

    // Verify failure reporting writes summaryStatus='failed' + summaryError and calls onError
    await seedCompletedTurn(threadStore, thread.threadId, 'run_a5', 'p5', makeReport('rc5', [5]));
    const onError = vi.fn();
    const failingRunner = new AsyncThreadCompactionRunner({
      threadStore,
      contextCompactor: {
        compact: async () => {
          throw new Error('upstream 500');
        },
      },
      maxHistoryTurns: 2,
      onError,
    });
    failingRunner.schedule(thread.threadId);
    await failingRunner.waitForIdle();
    const afterFail = await threadStore.getThread(thread.threadId);
    expect(afterFail?.summaryStatus).toBe('failed');
    expect(afterFail?.summaryError).toContain('upstream 500');
    expect(onError).toHaveBeenCalledTimes(1);

    // Verify close() aborts in-flight compaction without writing to store and is idempotent
    const updateSpy = vi.spyOn(threadStore, 'updateRollingSummaryCas');
    const setStatusSpy = vi.spyOn(threadStore, 'setSummaryStatus');
    let enteredAbortTest!: () => void;
    const abortTestEntered = new Promise<void>(resolve => {
      enteredAbortTest = resolve;
    });
    let observedAbort = false;
    const abortableRunner = new AsyncThreadCompactionRunner({
      threadStore,
      contextCompactor: {
        compact: ({ abortSignal }) =>
          new Promise((_resolve, reject) => {
            enteredAbortTest();
            abortSignal?.addEventListener('abort', () => {
              observedAbort = true;
              const abortErr = new Error('aborted');
              abortErr.name = 'AbortError';
              reject(abortErr);
            });
          }),
      },
      maxHistoryTurns: 2,
    });
    abortableRunner.schedule(thread.threadId);
    await abortTestEntered;
    setStatusSpy.mockClear();
    updateSpy.mockClear();

    await abortableRunner.close();
    await abortableRunner.close();
    abortableRunner.schedule(thread.threadId);
    await abortableRunner.waitForIdle();

    expect(observedAbort).toBe(true);
    expect(updateSpy).not.toHaveBeenCalled();
    expect(setStatusSpy).not.toHaveBeenCalled();

    // Verify helper computes empty slice when already summarized
    const latestThread = (await threadStore.getThread(thread.threadId))!;
    const latestTurns = await threadStore.listTurns(thread.threadId);
    expect(
      computePendingRollingSummarySlice({
        thread: latestThread,
        turns: latestTurns,
        maxHistoryTurns: 10,
      }),
    ).toBeUndefined();
  });

  it('finalizes completed run strictly as upsertMemory + memory.stored -> completeTurn, forwards fence, and aborts before completeTurn on error', async () => {
    const threadStore = new InMemoryThreadStore();
    const memoryStore = new InMemoryMemoryStore();
    const thread = await threadStore.createThread({ resourceId: 'res_fin' });
    await threadStore.reserveAndCreateRun({
      threadId: thread.threadId,
      userPrompt: 'diagnose gateway 502',
      createRun: async () => makeRun('run_fin_ok', 'diagnose gateway 502'),
    });

    const fence: RunFence = { runId: 'run_fin_ok', ownerId: 'worker-1', fencingToken: 7 };
    const callOrder: string[] = [];
    const upsertSpy = vi.spyOn(memoryStore, 'upsertMemory').mockImplementationOnce(
      async (input, passedFence) => {
        callOrder.push(`upsertMemory:${passedFence?.ownerId}:${passedFence?.fencingToken}`);
        expect(passedFence).toEqual(fence);
        expect(input.idempotencyKey).toBe('mem:run_fin_ok:report');
        return {
          record: {
            memoryId: 'mem_fin_1',
            tenantId: input.tenantId ?? DEFAULT_TENANT_ID,
            resourceId: input.resourceId,
            threadId: input.threadId,
            sourceRunId: input.sourceRunId,
            kind: input.kind,
            content: input.content,
            embeddingDim: 64,
            importance: input.importance ?? 0.7,
            idempotencyKey: input.idempotencyKey,
            createdAt: new Date().toISOString(),
            updatedAt: new Date().toISOString(),
          },
          deduplicated: false,
        };
      },
    );
    const completeSpy = vi.spyOn(threadStore, 'completeTurn').mockImplementationOnce(
      async (input, passedFence) => {
        callOrder.push(`completeTurn:${passedFence?.ownerId}:${passedFence?.fencingToken}`);
        expect(passedFence).toEqual(fence);
        expect(input.status).toBe('completed');
        return undefined;
      },
    );

    const finalized = await finalizeRunThreadAndMemory({
      runId: 'run_fin_ok',
      userPrompt: 'diagnose gateway 502',
      status: 'completed',
      report: makeReport('upstream reset', [9]),
      thread,
      threadStore,
      memoryStore,
      fence,
      emitEvent: async type => {
        callOrder.push(`event:${type}`);
      },
    });
    expect(finalized.storedMemory?.record.memoryId).toBe('mem_fin_1');
    expect(upsertSpy).toHaveBeenCalledTimes(1);
    expect(completeSpy).toHaveBeenCalledTimes(1);
    expect(callOrder).toEqual([
      'upsertMemory:worker-1:7',
      'event:memory.stored',
      'completeTurn:worker-1:7',
    ]);

    // When upsertMemory throws LeaseLostError, completeTurn must never be invoked
    await threadStore.reserveAndCreateRun({
      threadId: thread.threadId,
      userPrompt: 'stale run',
      createRun: async () => makeRun('run_fin_err', 'stale run'),
    });
    const staleFence: RunFence = { runId: 'run_fin_err', ownerId: 'worker-old', fencingToken: 1 };
    vi.spyOn(memoryStore, 'upsertMemory').mockRejectedValueOnce(
      new LeaseLostError(staleFence, 'stale token'),
    );
    const completeErrSpy = vi.spyOn(threadStore, 'completeTurn');
    completeErrSpy.mockClear();

    await expect(
      finalizeRunThreadAndMemory({
        runId: 'run_fin_err',
        userPrompt: 'stale run',
        status: 'completed',
        report: makeReport('should fail', [1]),
        thread,
        threadStore,
        memoryStore,
        fence: staleFence,
      }),
    ).rejects.toBeInstanceOf(LeaseLostError);
    expect(completeErrSpy).not.toHaveBeenCalled();

    // Failed/cancelled runs skip episodic memory write and still forward fence to completeTurn
    const upsertFailSpy = vi.spyOn(memoryStore, 'upsertMemory');
    upsertFailSpy.mockClear();
    const failFence: RunFence = { runId: 'run_fin_err', ownerId: 'worker-2', fencingToken: 2 };
    await finalizeRunThreadAndMemory({
      runId: 'run_fin_err',
      userPrompt: 'stale run',
      status: 'failed',
      errorMessage: 'boom',
      thread,
      threadStore,
      memoryStore,
      fence: failFence,
    });
    expect(upsertFailSpy).not.toHaveBeenCalled();
    expect(completeErrSpy).toHaveBeenCalledTimes(1);
    expect(completeErrSpy.mock.calls[0]?.[1]).toEqual(failFence);
  });
});
