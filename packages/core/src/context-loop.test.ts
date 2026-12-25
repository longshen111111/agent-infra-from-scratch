import { describe, expect, it, vi } from 'vitest';
import { z } from 'zod';
import {
  CONTEXT_SUMMARY_PREFIX,
  EMPTY_SUMMARY_ERROR,
  RECALLED_MEMORIES_HEADER,
  THREAD_SUMMARY_HEADER,
  estimateMessagesTokens,
  type ContextCompactionOutput,
  type ContextCompactor,
} from './context-manager.js';
import { runAgentLoop } from './loop.js';
import { ScriptedMockModel } from './mock-model.js';
import type {
  CompactionState,
  LoopProgressEvent,
  Message,
  StepCommitData,
  TokenUsage,
  ToolDefinition,
} from './types.js';

interface Deferred<T> {
  promise: Promise<T>;
  resolve: (value: T) => void;
  reject: (reason?: unknown) => void;
}

function createDeferred<T>(): Deferred<T> {
  let resolve!: (value: T) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

function makeUsage(total: number): TokenUsage {
  const input = Math.floor(total * 0.7);
  return { inputTokens: input, outputTokens: total - input, totalTokens: total };
}

function flushMicrotasks(): Promise<void> {
  return new Promise(resolve => {
    queueMicrotask(() => queueMicrotask(resolve));
  });
}

function makeReadLogsTool(content: string, lines: number[]): ToolDefinition {
  return {
    name: 'read_logs',
    description: 'Read service logs',
    inputSchema: z.object({ path: z.string() }),
    execute: (_args, ctx) => {
      ctx.recordObservedLogLines(lines);
      return { content };
    },
  };
}

describe('Module 7 AC-3: runAgentLoop context injection, dual-track compaction & recovery consistency', () => {
  it('injects threadSummary, recalledMemories, and priorMessages in order without polluting observedLogLines', async () => {
    const model = new ScriptedMockModel([
      {
        text: JSON.stringify({
          rootCause: 'DB timeout from memory',
          evidence: [{ lineNumber: 42, excerpt: 'timeout at line 42' }],
        }),
        finishReason: 'stop',
        usage: makeUsage(40),
      },
      {
        text: JSON.stringify({
          rootCause: 'Unverified in current run',
          evidence: [],
          missingEvidenceReason: 'No log tool executed in this run',
        }),
        finishReason: 'stop',
        usage: makeUsage(30),
      },
    ]);

    const events: LoopProgressEvent[] = [];
    const outcome = await runAgentLoop({
      model,
      tools: [],
      systemPrompt: 'BASE_SYSTEM',
      threadId: 'thr_1',
      threadSummary: 'Turn 1 checked gateway line 42.',
      recalledMemories: [
        {
          memoryId: 'mem_42',
          resourceId: 'res_1',
          kind: 'episodic',
          content: 'Historical incident cited line 42 DB timeout.',
          score: 0.92,
          createdAt: '2026-12-26T00:00:00.000Z',
        },
      ],
      priorMessages: [
        { role: 'user', content: 'Previous question about line 42' },
        { role: 'assistant', content: 'Previous answer citing line 42' },
      ],
      userPrompt: 'Current question',
      budget: { maxSteps: 4, maxTotalTokens: 1000, maxRepeatedToolCalls: 2 },
      onEvent: event => {
        events.push(event);
      },
    });

    expect(outcome.status).toBe('completed');
    expect(outcome.observedLogLines).toEqual([]);

    const firstCallMessages = model.recordedCalls[0]!.messages;
    expect(firstCallMessages).toHaveLength(4);
    expect(firstCallMessages[0]!.role).toBe('system');
    const sysText = firstCallMessages[0]!.content ?? '';
    expect(sysText).toContain('BASE_SYSTEM');
    expect(sysText).toContain(`${THREAD_SUMMARY_HEADER}Turn 1 checked gateway line 42.`);
    expect(sysText).toContain(RECALLED_MEMORIES_HEADER);
    expect(sysText.indexOf(THREAD_SUMMARY_HEADER)).toBeLessThan(
      sysText.indexOf(RECALLED_MEMORIES_HEADER),
    );
    expect(firstCallMessages[1]).toEqual({
      role: 'user',
      content: 'Previous question about line 42',
    });
    expect(firstCallMessages[2]).toEqual({
      role: 'assistant',
      content: 'Previous answer citing line 42',
    });
    expect(firstCallMessages[3]).toEqual({ role: 'user', content: 'Current question' });

    const gateEvents = events.filter(e => e.type === 'evidence_gate');
    expect(gateEvents).toHaveLength(2);
    expect(gateEvents[0]?.passed).toBe(false);
    expect(gateEvents[1]?.passed).toBe(true);
  });

  it('compacts synchronously, accounts LLM compaction usage, triggers onCompaction, preserves run_messages ledger, and enforces token budget', async () => {
    const events: LoopProgressEvent[] = [];
    const compactions: Array<{ state: CompactionState; step: number }> = [];
    const checkpoints: StepCommitData[] = [];

    const model = new ScriptedMockModel([
      {
        text: '',
        toolCalls: [{ id: 'c1', name: 'read_logs', arguments: { path: 'a.log' } }],
        finishReason: 'tool_calls',
        usage: makeUsage(30),
      },
      {
        text: JSON.stringify({
          rootCause: 'pool timeout',
          evidence: [{ lineNumber: 7, excerpt: 'timeout' }],
        }),
        finishReason: 'stop',
        usage: makeUsage(30),
      },
    ]);

    const compactionModel = new ScriptedMockModel([
      { text: 'Compacted earlier turns', finishReason: 'stop', usage: makeUsage(50) },
    ]);

    const outcome = await runAgentLoop({
      model,
      tools: [makeReadLogsTool(`log payload ${'e'.repeat(240)}`, [7])],
      systemPrompt: 'SYS',
      priorMessages: [
        { role: 'user', content: `old question ${'q'.repeat(200)}` },
        { role: 'assistant', content: `old answer ${'a'.repeat(200)}` },
      ],
      userPrompt: `current prompt ${'p'.repeat(160)}`,
      budget: { maxSteps: 5, maxTotalTokens: 500, maxRepeatedToolCalls: 2 },
      contextPolicy: {
        maxContextTokens: 180,
        compactionMode: 'sync',
        preserveRecentGroups: 2,
        maxSummaryChars: 300,
      },
      compactionModel,
      onEvent: event => {
        events.push(event);
      },
      onCompaction: (state, step) => {
        compactions.push({ state, step });
      },
      onCheckpoint: data => {
        checkpoints.push(data);
      },
    });

    expect(outcome.status).toBe('completed');
    expect(outcome.usage).toEqual(makeUsage(110));
    expect(compactions).toHaveLength(1);
    expect(compactions[0]!.state.compactedThroughMsgIndex).toBeGreaterThan(1);
    expect(events.some(e => e.type === 'context_compaction_started' && e.mode === 'sync')).toBe(
      true,
    );
    expect(events.some(e => e.type === 'context_compacted' && e.mode === 'sync')).toBe(true);
    expect(model.recordedCalls[1]!.messages[1]!.content).toContain(
      `${CONTEXT_SUMMARY_PREFIX}Compacted earlier turns`,
    );

    const allCommittedMessages = checkpoints
      .flatMap(cp => cp.newMessages)
      .sort((a, b) => a.msgSeq - b.msgSeq);
    expect(allCommittedMessages.some(m => m.message.role === 'user' && m.message.content.includes('old question'))).toBe(true);
    expect(allCommittedMessages.some(m => m.message.role === 'system' && m.message.content.includes(CONTEXT_SUMMARY_PREFIX))).toBe(false);

    const overBudgetOutcome = await runAgentLoop({
      model: new ScriptedMockModel([
        {
          text: JSON.stringify({
            rootCause: 'never reached',
            evidence: [],
            missingEvidenceReason: 'budget hit first',
          }),
          finishReason: 'stop',
          usage: makeUsage(10),
        },
      ]),
      tools: [],
      systemPrompt: 'SYS',
      priorMessages: [
        { role: 'user', content: `old question ${'q'.repeat(200)}` },
        { role: 'assistant', content: `old answer ${'a'.repeat(200)}` },
      ],
      userPrompt: `current prompt ${'p'.repeat(160)}`,
      budget: { maxSteps: 5, maxTotalTokens: 40, maxRepeatedToolCalls: 2 },
      contextPolicy: {
        maxContextTokens: 120,
        compactionMode: 'sync',
        preserveRecentGroups: 2,
      },
      compactionModel: new ScriptedMockModel([
        { text: 'Compacted summary', finishReason: 'stop', usage: makeUsage(50) },
      ]),
    });

    expect(overBudgetOutcome.status).toBe('stopped');
    if (overBudgetOutcome.status === 'stopped') {
      expect(overBudgetOutcome.stopReason).toBe('token_budget_exceeded');
    }
    expect(overBudgetOutcome.usage).toEqual(makeUsage(50));
  });

  it('pre-compacts asynchronously at soft threshold, swaps in next step, records usage and calls onCompaction', async () => {
    const deferred = createDeferred<ContextCompactionOutput>();
    const events: LoopProgressEvent[] = [];
    const compactions: Array<{ state: CompactionState; step: number }> = [];
    let compactCalls = 0;

    const priorMessages: Message[] = [
      { role: 'user', content: `old q ${'a'.repeat(320)}` },
      { role: 'assistant', content: `old a ${'b'.repeat(320)}` },
    ];
    const userPrompt = `current ${'c'.repeat(80)}`;
    const initialTokens = estimateMessagesTokens([
      { role: 'system', content: 'SYS' },
      ...priorMessages,
      { role: 'user', content: userPrompt },
    ]);
    const maxContextTokens = Math.ceil(initialTokens / 0.8);

    const model = new ScriptedMockModel([
      {
        text: '',
        toolCalls: [{ id: 'c1', name: 'read_logs', arguments: { path: 'x.log' } }],
        finishReason: 'tool_calls',
        usage: makeUsage(20),
      },
      async () => {
        deferred.resolve({ summary: 'Async prewarmed summary', usage: makeUsage(35) });
        await flushMicrotasks();
        return {
          text: JSON.stringify({
            rootCause: 'bad config',
            evidence: [{ lineNumber: 9, excerpt: 'bad config' }],
          }),
          finishReason: 'stop',
          usage: makeUsage(20),
        };
      },
    ]);

    const step2ExtraTool = makeReadLogsTool('ok', [9]);
    let resolveStep2Ready!: () => void;
    const step2Ready = new Promise<void>(r => {
      resolveStep2Ready = r;
    });

    const outcome = await runAgentLoop({
      model: {
        async generate(params) {
          if (model.recordedCalls.length === 1) {
            await step2Ready;
          }
          return model.generate(params);
        },
      },
      tools: [
        {
          ...step2ExtraTool,
          execute: (args, ctx) => {
            deferred.resolve({ summary: 'Async prewarmed summary', usage: makeUsage(35) });
            resolveStep2Ready();
            return step2ExtraTool.execute(args, ctx);
          },
        },
      ],
      systemPrompt: 'SYS',
      priorMessages,
      userPrompt,
      budget: { maxSteps: 5, maxTotalTokens: 1000, maxRepeatedToolCalls: 2 },
      contextPolicy: {
        maxContextTokens,
        compactionMode: 'async',
        asyncTriggerRatio: 0.75,
        preserveRecentGroups: 2,
      },
      contextCompactor: {
        compact() {
          compactCalls += 1;
          return deferred.promise;
        },
      },
      onEvent: event => {
        events.push(event);
      },
      onCompaction: (state, step) => {
        compactions.push({ state, step });
      },
    });

    expect(outcome.status).toBe('completed');
    expect(compactCalls).toBe(1);
    expect(compactions).toHaveLength(1);
    expect(compactions[0]?.step).toBe(2);
    expect(outcome.usage).toEqual(makeUsage(75));
    expect(events.some(e => e.type === 'context_compaction_started' && e.mode === 'async')).toBe(
      true,
    );
    expect(events.some(e => e.type === 'context_compacted' && e.mode === 'async')).toBe(true);
    expect(model.recordedCalls[1]!.messages[1]!.content).toContain(
      `${CONTEXT_SUMMARY_PREFIX}Async prewarmed summary`,
    );
  });

  it('fails closed in both sync and async compaction failure paths and emits matching failed events', async () => {
    const syncEvents: LoopProgressEvent[] = [];
    await expect(
      runAgentLoop({
        model: new ScriptedMockModel([]),
        tools: [],
        systemPrompt: 'SYS',
        priorMessages: [
          { role: 'user', content: 'u'.repeat(200) },
          { role: 'assistant', content: 'a'.repeat(200) },
        ],
        userPrompt: 'q'.repeat(200),
        budget: { maxSteps: 3, maxTotalTokens: 1000, maxRepeatedToolCalls: 2 },
        contextPolicy: {
          maxContextTokens: 120,
          compactionMode: 'sync',
          preserveRecentGroups: 2,
        },
        compactionModel: new ScriptedMockModel([
          { text: '   ', finishReason: 'stop', usage: makeUsage(10) },
        ]),
        onEvent: e => {
          syncEvents.push(e);
        },
      }),
    ).rejects.toThrow(EMPTY_SUMMARY_ERROR);
    expect(
      syncEvents.some(e => e.type === 'context_compaction_failed' && e.mode === 'sync'),
    ).toBe(true);

    const asyncEvents: LoopProgressEvent[] = [];
    const asyncBoom = new Error('async compaction backend error');
    const priorMessages: Message[] = [
      { role: 'user', content: `old q ${'a'.repeat(320)}` },
      { role: 'assistant', content: `old a ${'b'.repeat(320)}` },
    ];
    const userPrompt = `current ${'c'.repeat(80)}`;
    const maxContextTokens = Math.ceil(
      estimateMessagesTokens([
        { role: 'system', content: 'SYS' },
        ...priorMessages,
        { role: 'user', content: userPrompt },
      ]) / 0.8,
    );

    await expect(
      runAgentLoop({
        model: new ScriptedMockModel([
          {
            text: '',
            toolCalls: [{ id: 'c1', name: 'read_logs', arguments: { path: 'x.log' } }],
            finishReason: 'tool_calls',
            usage: makeUsage(10),
          },
          {
            text: JSON.stringify({
              rootCause: 'unreachable',
              evidence: [],
              missingEvidenceReason: 'none',
            }),
            finishReason: 'stop',
            usage: makeUsage(10),
          },
        ]),
        tools: [makeReadLogsTool(`huge ${'h'.repeat(1200)}`, [1])],
        systemPrompt: 'SYS',
        priorMessages,
        userPrompt,
        budget: { maxSteps: 4, maxTotalTokens: 1000, maxRepeatedToolCalls: 2 },
        contextPolicy: {
          maxContextTokens,
          compactionMode: 'async',
          asyncTriggerRatio: 0.75,
          preserveRecentGroups: 2,
        },
        contextCompactor: {
          async compact() {
            throw asyncBoom;
          },
        },
        onEvent: e => {
          asyncEvents.push(e);
        },
      }),
    ).rejects.toBe(asyncBoom);
    expect(
      asyncEvents.some(e => e.type === 'context_compaction_failed' && e.mode === 'async'),
    ).toBe(true);
  });

  it('disposes in-flight background compaction cleanly on completion, abort, and HITL suspension', async () => {
    const priorMessages: Message[] = [
      { role: 'user', content: `old q ${'a'.repeat(320)}` },
      { role: 'assistant', content: `old a ${'b'.repeat(320)}` },
    ];
    const userPrompt = `current ${'c'.repeat(80)}`;
    const maxContextTokens = Math.ceil(
      estimateMessagesTokens([
        { role: 'system', content: 'SYS' },
        ...priorMessages,
        { role: 'user', content: userPrompt },
      ]) / 0.8,
    );

    const makeAbortSpyCompactor = () => {
      let aborted = false;
      const started = createDeferred<void>();
      const compactor: ContextCompactor = {
        compact(input) {
          started.resolve();
          return new Promise<ContextCompactionOutput>((_, reject) => {
            input.abortSignal?.addEventListener('abort', () => {
              aborted = true;
              const err = new Error('aborted');
              err.name = 'AbortError';
              reject(err);
            });
          });
        },
      };
      return { compactor, started, isAborted: () => aborted };
    };

    const completeCase = makeAbortSpyCompactor();
    const completeOutcome = await runAgentLoop({
      model: new ScriptedMockModel([
        {
          text: JSON.stringify({
            rootCause: 'ok',
            evidence: [],
            missingEvidenceReason: 'no logs needed',
          }),
          finishReason: 'stop',
          usage: makeUsage(15),
        },
      ]),
      tools: [],
      systemPrompt: 'SYS',
      priorMessages,
      userPrompt,
      budget: { maxSteps: 3, maxTotalTokens: 1000, maxRepeatedToolCalls: 2 },
      contextPolicy: { maxContextTokens, compactionMode: 'async', asyncTriggerRatio: 0.75 },
      contextCompactor: completeCase.compactor,
    });
    expect(completeOutcome.status).toBe('completed');
    expect(completeCase.isAborted()).toBe(true);

    const abortCase = makeAbortSpyCompactor();
    const abortController = new AbortController();
    const abortOutcome = await runAgentLoop({
      model: {
        async generate() {
          await abortCase.started.promise;
          abortController.abort();
          return { text: '', finishReason: 'stop', usage: makeUsage(5) };
        },
      },
      tools: [],
      systemPrompt: 'SYS',
      priorMessages,
      userPrompt,
      abortSignal: abortController.signal,
      budget: { maxSteps: 3, maxTotalTokens: 1000, maxRepeatedToolCalls: 2 },
      contextPolicy: { maxContextTokens, compactionMode: 'async', asyncTriggerRatio: 0.75 },
      contextCompactor: abortCase.compactor,
    });
    expect(abortOutcome.status).toBe('stopped');
    if (abortOutcome.status === 'stopped') {
      expect(abortOutcome.stopReason).toBe('aborted');
    }
    expect(abortCase.isAborted()).toBe(true);

    const suspendCase = makeAbortSpyCompactor();
    const approvalTool: ToolDefinition = {
      name: 'restart_service',
      description: 'Restart service',
      inputSchema: z.object({ service: z.string() }),
      requiresApproval: true,
      execute: () => ({ ok: true }),
    };
    const suspendOutcome = await runAgentLoop({
      model: new ScriptedMockModel([
        {
          text: '',
          toolCalls: [{ id: 'ap1', name: 'restart_service', arguments: { service: 'api' } }],
          finishReason: 'tool_calls',
          usage: makeUsage(15),
        },
      ]),
      tools: [approvalTool],
      systemPrompt: 'SYS',
      priorMessages,
      userPrompt,
      budget: { maxSteps: 3, maxTotalTokens: 1000, maxRepeatedToolCalls: 2 },
      contextPolicy: { maxContextTokens, compactionMode: 'async', asyncTriggerRatio: 0.75 },
      contextCompactor: suspendCase.compactor,
    });
    expect(suspendOutcome.status).toBe('suspended');
    expect(suspendCase.isAborted()).toBe(true);
  });

  it('ignores newly supplied prior context/memories and preserves compaction watermark on checkpoint and HITL resume', async () => {
    const compactSpy = vi.fn<ContextCompactor['compact']>();
    const savedMessages: Message[] = [
      { role: 'system', content: 'ORIGINAL_SYS' },
      { role: 'user', content: 'Old dropped turn 1' },
      { role: 'assistant', content: 'Old dropped reply 1' },
      { role: 'user', content: 'Current turn question' },
    ];
    const initialCompactionState: CompactionState = {
      compactedThroughMsgIndex: 3,
      summary: 'Persisted summary from before crash',
    };

    const resumeModel = new ScriptedMockModel([
      {
        text: JSON.stringify({
          rootCause: 'recovered',
          evidence: [{ lineNumber: 5, excerpt: 'line 5' }],
        }),
        finishReason: 'stop',
        usage: makeUsage(25),
      },
    ]);

    const resumeOutcome = await runAgentLoop({
      model: resumeModel,
      tools: [],
      systemPrompt: 'NEW_IGNORED_SYS',
      threadSummary: 'NEW_IGNORED_SUMMARY',
      recalledMemories: [
        {
          memoryId: 'mem_new',
          resourceId: 'res_1',
          kind: 'semantic',
          content: 'NEW_IGNORED_MEMORY',
          score: 0.99,
          createdAt: '2026-12-26T00:00:00.000Z',
        },
      ],
      priorMessages: [{ role: 'user', content: 'NEW_IGNORED_PRIOR' }],
      userPrompt: 'NEW_IGNORED_USER',
      budget: { maxSteps: 4, maxTotalTokens: 1000, maxRepeatedToolCalls: 2 },
      initialState: {
        stepCount: 1,
        messages: savedMessages,
        usage: makeUsage(20),
        observedLogLines: [5],
        callSignatureCounts: {},
      },
      initialCompactionState,
      contextPolicy: { maxContextTokens: 500, compactionMode: 'sync', preserveRecentGroups: 1 },
      contextCompactor: { compact: compactSpy },
    });

    expect(resumeOutcome.status).toBe('completed');
    expect(compactSpy).not.toHaveBeenCalled();
    const sent = resumeModel.recordedCalls[0]!.messages;
    expect(sent).toEqual([
      { role: 'system', content: 'ORIGINAL_SYS' },
      {
        role: 'system',
        content: `${CONTEXT_SUMMARY_PREFIX}Persisted summary from before crash`,
      },
      { role: 'user', content: 'Current turn question' },
    ]);

    const hitlModel = new ScriptedMockModel([
      {
        text: JSON.stringify({
          rootCause: 'approved action succeeded',
          evidence: [],
          missingEvidenceReason: 'approved restart verified',
        }),
        finishReason: 'stop',
        usage: makeUsage(20),
      },
    ]);
    const hitlMessages: Message[] = [
      { role: 'system', content: 'HITL_ORIG_SYS' },
      { role: 'user', content: 'Restart api' },
      {
        role: 'assistant',
        toolCalls: [{ id: 'tc_hitl', name: 'restart_service', arguments: { service: 'api' } }],
      },
    ];
    const hitlOutcome = await runAgentLoop({
      model: hitlModel,
      tools: [
        {
          name: 'restart_service',
          description: 'Restart service',
          inputSchema: z.object({ service: z.string() }),
          requiresApproval: true,
          execute: () => ({ restarted: true }),
        },
      ],
      systemPrompt: 'SHOULD_BE_IGNORED',
      threadSummary: 'SHOULD_BE_IGNORED',
      recalledMemories: [
        {
          memoryId: 'mem_hitl',
          resourceId: 'res_1',
          kind: 'episodic',
          content: 'SHOULD_BE_IGNORED',
          score: 0.9,
          createdAt: '2026-12-26T00:00:00.000Z',
        },
      ],
      priorMessages: [{ role: 'user', content: 'SHOULD_BE_IGNORED' }],
      userPrompt: 'SHOULD_BE_IGNORED',
      budget: { maxSteps: 4, maxTotalTokens: 1000, maxRepeatedToolCalls: 2 },
      initialState: {
        stepCount: 1,
        messages: hitlMessages,
        usage: makeUsage(15),
        observedLogLines: [],
        callSignatureCounts: {},
        pendingApproval: {
          approvalId: 'apr_1',
          step: 1,
          toolCall: { id: 'tc_hitl', name: 'restart_service', arguments: { service: 'api' } },
          remainingToolCalls: [],
        },
        approvalResolution: {
          approvalId: 'apr_1',
          toolCallId: 'tc_hitl',
          decision: 'approved',
        },
      },
      initialCompactionState: {
        compactedThroughMsgIndex: 2,
        summary: 'HITL persisted summary',
      },
      contextPolicy: { maxContextTokens: 500, compactionMode: 'sync', preserveRecentGroups: 1 },
      contextCompactor: { compact: compactSpy },
    });

    expect(hitlOutcome.status).toBe('completed');
    expect(compactSpy).not.toHaveBeenCalled();
    expect(hitlModel.recordedCalls[0]!.messages[0]).toEqual({
      role: 'system',
      content: 'HITL_ORIG_SYS',
    });
    expect(hitlModel.recordedCalls[0]!.messages[1]).toEqual({
      role: 'system',
      content: `${CONTEXT_SUMMARY_PREFIX}HITL persisted summary`,
    });
  });
});
