import { describe, expect, it } from 'vitest';
import {
  AsyncCompactionCoordinator,
  CONTEXT_SUMMARY_PREFIX,
  EMPTY_SUMMARY_ERROR,
  LlmContextCompactor,
  estimateMessagesTokens,
  type ContextCompactionInput,
  type ContextCompactionOutput,
  type ContextCompactor,
} from './context-manager.js';
import type { LanguageModel, LoopProgressEvent, Message, TokenUsage } from './types.js';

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

function makeSoftThresholdMessages(): Message[] {
  return [
    { role: 'system', content: 'System rules' },
    { role: 'user', content: `old question ${'a'.repeat(160)}` },
    {
      role: 'assistant',
      toolCalls: [{ id: 'c1', name: 'read_logs', arguments: { file: 'a.log' } }],
    },
    {
      role: 'tool',
      toolCallId: 'c1',
      toolName: 'read_logs',
      content: `log output ${'b'.repeat(160)}`,
    },
    { role: 'assistant', content: `analysis ${'c'.repeat(80)}` },
    { role: 'user', content: `follow up ${'d'.repeat(60)}` },
  ];
}

function flushMicrotasks(): Promise<void> {
  return new Promise(resolve => {
    queueMicrotask(() => queueMicrotask(resolve));
  });
}

describe('AsyncCompactionCoordinator', () => {
  it('pre-compacts non-blockingly in the soft-threshold band and swaps in cleanly on the next step', async () => {
    const messages = makeSoftThresholdMessages();
    const totalTokens = estimateMessagesTokens(messages);
    const maxContextTokens = Math.ceil(totalTokens / 0.8);
    const deferred = createDeferred<ContextCompactionOutput>();
    const events: LoopProgressEvent[] = [];
    let compactCalls = 0;

    const compactor: ContextCompactor = {
      compact() {
        compactCalls += 1;
        return deferred.promise;
      },
    };

    const coordinator = new AsyncCompactionCoordinator({
      policy: {
        maxContextTokens,
        compactionMode: 'async',
        asyncTriggerRatio: 0.75,
        preserveRecentGroups: 2,
        maxSummaryChars: 300,
      },
      compactor,
      onEvent: event => {
        events.push(event);
      },
    });

    const step1 = await coordinator.prepareForStep({ messages, step: 1 });
    expect(step1.compacted).toBe(false);
    expect(compactCalls).toBe(1);

    await flushMicrotasks();
    expect(compactCalls).toBe(1);
    expect(events).toHaveLength(1);
    expect(events[0]).toMatchObject({
      type: 'context_compaction_started',
      step: 1,
      mode: 'async',
    });

    const stillInFlight = await coordinator.prepareForStep({ messages, step: 2 });
    expect(stillInFlight.compacted).toBe(false);
    expect(compactCalls).toBe(1);

    deferred.resolve({ summary: 'Prewarmed summary v1', usage: makeUsage(32) });
    await flushMicrotasks();

    const step3 = await coordinator.prepareForStep({ messages, step: 3 });
    expect(step3.compacted).toBe(true);
    expect(step3.compactionMode).toBe('async');
    expect(step3.compactionUsage).toEqual(makeUsage(32));
    expect(step3.compactionState?.compactedThroughMsgIndex).toBeGreaterThan(1);
    expect(step3.messages[1]).toEqual({
      role: 'system',
      content: `${CONTEXT_SUMMARY_PREFIX}Prewarmed summary v1`,
    });
    expect(coordinator.getState()).toEqual(step3.compactionState);
    expect(events.some(e => e.type === 'context_compacted' && e.mode === 'async')).toBe(true);

    const step4 = await coordinator.prepareForStep({ messages, step: 4 });
    expect(step4.compacted).toBe(false);
    expect(compactCalls).toBe(1);

    await coordinator.dispose();
  });

  it('coalesces hard-ceiling prepareForStep with an in-flight background compaction (Single-Flight)', async () => {
    const messages = makeSoftThresholdMessages();
    const baseTokens = estimateMessagesTokens(messages);
    const maxContextTokens = Math.ceil(baseTokens / 0.8);
    const deferred = createDeferred<ContextCompactionOutput>();
    const events: LoopProgressEvent[] = [];
    let compactCalls = 0;

    const compactor: ContextCompactor = {
      compact() {
        compactCalls += 1;
        return deferred.promise;
      },
    };

    const coordinator = new AsyncCompactionCoordinator({
      policy: {
        maxContextTokens,
        compactionMode: 'async',
        asyncTriggerRatio: 0.75,
        preserveRecentGroups: 2,
        maxSummaryChars: 200,
      },
      compactor,
      onEvent: event => {
        events.push(event);
      },
    });

    coordinator.maybeScheduleBackground({ messages, step: 1 });
    await flushMicrotasks();
    expect(compactCalls).toBe(1);

    const grownMessages: Message[] = [
      ...messages,
      { role: 'user', content: `large burst ${'z'.repeat(400)}` },
    ];
    expect(estimateMessagesTokens(grownMessages)).toBeGreaterThan(maxContextTokens);

    const preparePromise = coordinator.prepareForStep({ messages: grownMessages, step: 2 });
    await flushMicrotasks();
    expect(compactCalls).toBe(1);

    deferred.resolve({ summary: 'Coalesced summary', usage: makeUsage(45) });
    const result = await preparePromise;

    expect(compactCalls).toBe(1);
    expect(result.compacted).toBe(true);
    expect(result.compactionMode).toBe('async');
    expect(result.compactionUsage).toEqual(makeUsage(45));
    expect(result.afterEstimatedTokens).toBeLessThanOrEqual(maxContextTokens);
    expect(events.filter(e => e.type === 'context_compaction_started')).toHaveLength(1);
    expect(events.filter(e => e.type === 'context_compacted' && e.mode === 'async')).toHaveLength(1);

    await coordinator.dispose();
  });

  it('fails closed on background compaction failure and exposes the original error at hard ceiling', async () => {
    const messages = makeSoftThresholdMessages();
    const baseTokens = estimateMessagesTokens(messages);
    const maxContextTokens = Math.ceil(baseTokens / 0.8);
    const events: LoopProgressEvent[] = [];
    const boom = new Error(EMPTY_SUMMARY_ERROR);

    const compactor: ContextCompactor = {
      async compact() {
        throw boom;
      },
    };

    const coordinator = new AsyncCompactionCoordinator({
      policy: {
        maxContextTokens,
        compactionMode: 'async',
        asyncTriggerRatio: 0.75,
        preserveRecentGroups: 2,
      },
      compactor,
      onEvent: event => {
        events.push(event);
      },
    });

    coordinator.maybeScheduleBackground({ messages, step: 1 });
    await flushMicrotasks();

    expect(events).toContainEqual({
      type: 'context_compaction_failed',
      step: 1,
      mode: 'async',
      reason: EMPTY_SUMMARY_ERROR,
    });

    const overLimitMessages: Message[] = [
      ...messages,
      { role: 'user', content: `overflow ${'x'.repeat(500)}` },
    ];
    await expect(
      coordinator.prepareForStep({ messages: overLimitMessages, step: 2 }),
    ).rejects.toBe(boom);

    await coordinator.dispose();
  });

  it('fails closed in sync mode and emits started -> failed events', async () => {
    const messages = makeSoftThresholdMessages();
    const events: LoopProgressEvent[] = [];
    const model: LanguageModel = {
      async generate() {
        return { text: '   ', finishReason: 'stop', usage: makeUsage(12) };
      },
    };
    const compactor = new LlmContextCompactor({ model });
    const coordinator = new AsyncCompactionCoordinator({
      policy: {
        maxContextTokens: 120,
        compactionMode: 'sync',
        preserveRecentGroups: 2,
      },
      compactor,
      onEvent: event => {
        events.push(event);
      },
    });

    await expect(coordinator.prepareForStep({ messages, step: 2 })).rejects.toThrow(
      EMPTY_SUMMARY_ERROR,
    );

    expect(events.map(e => `${e.type}:${'mode' in e ? e.mode : ''}`)).toEqual([
      'context_compaction_started:sync',
      'context_compaction_failed:sync',
    ]);

    await coordinator.dispose();
  });

  it('retries 429 inside background LlmContextCompactor and aborts promptly on external AbortSignal', async () => {
    const messages = makeSoftThresholdMessages();
    const baseTokens = estimateMessagesTokens(messages);
    const maxContextTokens = Math.ceil(baseTokens / 0.8);
    let attempts = 0;

    const retryModel: LanguageModel = {
      async generate() {
        attempts += 1;
        if (attempts === 1) {
          throw Object.assign(new Error('rate limited'), { statusCode: 429 });
        }
        return { text: 'Recovered after 429', finishReason: 'stop', usage: makeUsage(28) };
      },
    };

    const coordinator = new AsyncCompactionCoordinator({
      policy: {
        maxContextTokens,
        compactionMode: 'async',
        asyncTriggerRatio: 0.75,
        preserveRecentGroups: 2,
      },
      compactor: new LlmContextCompactor({
        model: retryModel,
        retryPolicy: { maxAttempts: 3, baseDelayMs: 1, maxDelayMs: 5, jitterRatio: 0 },
      }),
    });

    const overLimit: Message[] = [
      ...messages,
      { role: 'user', content: `burst ${'m'.repeat(300)}` },
    ];
    const result = await coordinator.prepareForStep({ messages: overLimit, step: 1 });
    expect(attempts).toBe(2);
    expect(result.compacted).toBe(true);
    expect(result.compactionUsage).toEqual(makeUsage(28));
    await coordinator.dispose();

    const abortController = new AbortController();
    const started = createDeferred<void>();
    let observedAbort = false;
    const blockingCompactor: ContextCompactor = {
      compact(input: ContextCompactionInput) {
        started.resolve();
        return new Promise<ContextCompactionOutput>((_, reject) => {
          input.abortSignal?.addEventListener('abort', () => {
            observedAbort = true;
            const err = new Error('aborted');
            err.name = 'AbortError';
            reject(err);
          });
        });
      },
    };

    const abortCoordinator = new AsyncCompactionCoordinator({
      policy: {
        maxContextTokens,
        compactionMode: 'async',
        asyncTriggerRatio: 0.75,
        preserveRecentGroups: 2,
      },
      compactor: blockingCompactor,
    });

    abortCoordinator.maybeScheduleBackground({
      messages,
      step: 1,
      abortSignal: abortController.signal,
    });
    await started.promise;

    const pendingHard = abortCoordinator.prepareForStep({
      messages: overLimit,
      step: 2,
      abortSignal: abortController.signal,
    });
    abortController.abort();

    await expect(pendingHard).rejects.toMatchObject({ name: 'AbortError' });
    expect(observedAbort).toBe(true);
    await abortCoordinator.dispose();
  });

  it('dispose() aborts in-flight compaction, drains pending onEvent promises, suppresses post-dispose events, and is idempotent', async () => {
    const messages = makeSoftThresholdMessages();
    const baseTokens = estimateMessagesTokens(messages);
    const maxContextTokens = Math.ceil(baseTokens / 0.8);
    const started = createDeferred<void>();
    const eventGate = createDeferred<void>();
    const events: LoopProgressEvent[] = [];
    let aborted = false;
    let eventSettled = false;

    const compactor: ContextCompactor = {
      compact(input) {
        started.resolve();
        return new Promise<ContextCompactionOutput>((_, reject) => {
          input.abortSignal?.addEventListener('abort', () => {
            aborted = true;
            const err = new Error('cancelled');
            err.name = 'AbortError';
            reject(err);
          });
        });
      },
    };

    const coordinator = new AsyncCompactionCoordinator({
      policy: {
        maxContextTokens,
        compactionMode: 'async',
        asyncTriggerRatio: 0.75,
        preserveRecentGroups: 2,
      },
      compactor,
      onEvent: async event => {
        events.push(event);
        await eventGate.promise;
        eventSettled = true;
      },
    });

    coordinator.maybeScheduleBackground({ messages, step: 1 });
    await started.promise;

    const disposePromise = coordinator.dispose();
    await flushMicrotasks();
    expect(aborted).toBe(true);
    expect(eventSettled).toBe(false);

    eventGate.resolve();
    await disposePromise;
    expect(eventSettled).toBe(true);

    const eventCountAtDispose = events.length;
    await coordinator.dispose();
    coordinator.maybeScheduleBackground({ messages, step: 2 });
    await flushMicrotasks();
    expect(events).toHaveLength(eventCountAtDispose);
    expect(events.some(e => e.type === 'context_compaction_failed')).toBe(false);
    expect(events.some(e => e.type === 'context_compacted')).toBe(false);
  });
});
