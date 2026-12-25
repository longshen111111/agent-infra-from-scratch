import type { AddressInfo } from 'node:net';
import type { Server } from 'node:http';
import { afterEach, describe, expect, it } from 'vitest';
import { z } from 'zod';
import {
  CONTEXT_SUMMARY_PREFIX,
  RECALLED_MEMORIES_HEADER,
  type ContextPolicy,
  type LanguageModel,
  type Message,
  type ModelResponse,
  type TokenUsage,
  type ToolDefinition,
} from '@agent-infra/core';
import { InMemoryMemoryStore } from './memory-store.js';
import { RunManager } from './run-manager.js';
import { InMemoryRunStore } from './run-store.js';
import { createRunServer } from './server.js';
import { InMemoryThreadStore } from './thread-store.js';

interface SseEvent {
  id: number;
  event: string;
  data: {
    seq: number;
    runId: string;
    type: string;
    timestamp: string;
    payload: Record<string, unknown>;
  };
}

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

function reportResponse(rootCause: string, missingEvidenceReason = 'verified in test'): ModelResponse {
  return {
    text: JSON.stringify({
      rootCause,
      evidence: [],
      missingEvidenceReason,
    }),
    finishReason: 'stop',
    usage: makeUsage(30),
  };
}

async function readSseEvents(url: string): Promise<SseEvent[]> {
  const res = await fetch(url);
  expect(res.status).toBe(200);
  const text = await res.text();
  const events: SseEvent[] = [];
  for (const chunk of text.split('\n\n')) {
    const trimmed = chunk.trim();
    if (!trimmed || trimmed.startsWith(':')) continue;
    let id = 0;
    let event = '';
    let data = '';
    for (const line of trimmed.split('\n')) {
      if (line.startsWith('id:')) id = Number(line.slice(3).trim());
      if (line.startsWith('event:')) event = line.slice(6).trim();
      if (line.startsWith('data:')) data += line.slice(5).trim();
    }
    if (event) {
      events.push({
        id,
        event,
        data: JSON.parse(data) as SseEvent['data'],
      });
    }
  }
  return events;
}

async function jsonRequest<T>(
  baseUrl: string,
  method: string,
  pathname: string,
  body?: unknown,
): Promise<{ status: number; body: T }> {
  const res = await fetch(`${baseUrl}${pathname}`, {
    method,
    headers: body !== undefined ? { 'Content-Type': 'application/json' } : undefined,
    body: body !== undefined ? JSON.stringify(body) : undefined,
  });
  return { status: res.status, body: (await res.json()) as T };
}

async function startTestServer(options: {
  createModel: (input: { userPrompt: string }) => LanguageModel;
  createTools?: () => ToolDefinition[];
  contextPolicy?: ContextPolicy;
  compactionModel?: LanguageModel;
  threadSummaryMode?: 'async' | 'sync';
  maxHistoryTurns?: number;
  onThreadCompactionError?: (err: Error, threadId: string) => void;
}) {
  const runStore = new InMemoryRunStore();
  const threadStore = new InMemoryThreadStore({ runStore });
  const memoryStore = new InMemoryMemoryStore();
  const manager = new RunManager({
    store: runStore,
    threadStore,
    memoryStore,
    createModel: options.createModel,
    createTools: options.createTools ?? (() => []),
    contextPolicy: options.contextPolicy,
    compactionModel: options.compactionModel,
    threadSummaryMode: options.threadSummaryMode ?? 'async',
    maxHistoryTurns: options.maxHistoryTurns ?? 6,
    onThreadCompactionError: options.onThreadCompactionError,
  });
  const server: Server = createRunServer({
    store: runStore,
    manager,
    threadStore,
    memoryStore,
  });
  await new Promise<void>(resolve => {
    server.listen(0, '127.0.0.1', () => resolve());
  });
  const addr = server.address() as AddressInfo;
  const baseUrl = `http://127.0.0.1:${addr.port}`;
  return { runStore, threadStore, memoryStore, manager, server, baseUrl };
}

async function closeServer(server: Server, manager: RunManager): Promise<void> {
  await manager.close();
  await new Promise<void>((resolve, reject) => {
    server.close(err => (err ? reject(err) : resolve()));
  });
}

describe('Module 7 AC-4: single-node RunManager + Thread + Memory + HTTP/SSE', () => {
  const cleanups: Array<() => Promise<void>> = [];

  afterEach(async () => {
    while (cleanups.length > 0) {
      await cleanups.pop()!();
    }
  });

  it('handles multi-turn history, memory recall/storage, redacted SSE, and non-blocking async rolling summary with gapless history', async () => {
    const recordedPrompts: Message[][] = [];
    const compactionStarted = createDeferred<void>();
    const compactionRelease = createDeferred<ModelResponse>();

    const compactionModel: LanguageModel = {
      async generate() {
        compactionStarted.resolve();
        return compactionRelease.promise;
      },
    };

    const { server, manager, memoryStore, baseUrl } = await startTestServer({
      createModel: ({ userPrompt }) => ({
        async generate({ messages }) {
          recordedPrompts.push(messages.map(m => ({ ...m })));
          return reportResponse(`Root cause for: ${userPrompt}`);
        },
      }),
      compactionModel,
      threadSummaryMode: 'async',
      maxHistoryTurns: 2,
    });
    cleanups.push(() => closeServer(server, manager));

    const created = await jsonRequest<{ thread: { threadId: string; resourceId: string } }>(
      baseUrl,
      'POST',
      '/threads',
      { resourceId: 'svc-payments', title: 'Checkout latency' },
    );
    expect(created.status).toBe(201);
    const threadId = created.body.thread.threadId;

    // Turn 1
    const t1 = await jsonRequest<{ runId: string; turnSeq: number }>(
      baseUrl,
      'POST',
      `/threads/${threadId}/runs`,
      { userPrompt: 'Check postgres connection timeout spike' },
    );
    expect(t1.status).toBe(202);
    expect(t1.body.turnSeq).toBe(1);
    const t1Events = await readSseEvents(`${baseUrl}/runs/${t1.body.runId}/events`);
    expect(t1Events.map(e => e.event)).toContain('context.assembled');
    expect(t1Events.map(e => e.event)).toContain('memory.stored');
    expect(t1Events.map(e => e.event)).toContain('run.completed');

    const storedMemories = await memoryStore.listMemories({ resourceId: 'svc-payments' });
    expect(storedMemories).toHaveLength(1);
    expect(storedMemories[0]!.kind).toBe('episodic');
    expect(storedMemories[0]!.idempotencyKey).toBe(`mem:${t1.body.runId}:report`);

    // Turn 2 recalls Turn 1 memory and inherits Turn 1 history
    const t2 = await jsonRequest<{ runId: string; turnSeq: number }>(
      baseUrl,
      'POST',
      `/threads/${threadId}/runs`,
      { userPrompt: 'Investigate postgres connection timeout retry' },
    );
    expect(t2.status).toBe(202);
    const t2Events = await readSseEvents(`${baseUrl}/runs/${t2.body.runId}/events`);
    const recalledEvt = t2Events.find(e => e.event === 'memory.recalled');
    const assembledEvt = t2Events.find(e => e.event === 'context.assembled');
    expect(recalledEvt).toBeDefined();
    expect(Number(recalledEvt!.data.payload.hitCount)).toBeGreaterThanOrEqual(1);
    expect(assembledEvt!.data.payload.historyTurnCount).toBe(1);
    expect('content' in recalledEvt!.data.payload).toBe(false);
    expect('summary' in assembledEvt!.data.payload).toBe(false);

    const t2Messages = recordedPrompts[1]!;
    expect(t2Messages[0]!.content).toContain(RECALLED_MEMORIES_HEADER);
    expect(t2Messages[0]!.content).toContain('postgres connection timeout spike');
    expect(t2Messages.some(m => m.role === 'user' && m.content.includes('Check postgres'))).toBe(
      true,
    );

    // Turn 3 triggers async rolling summary, but run.completed must not block on compactionRelease
    const t3 = await jsonRequest<{ runId: string; turnSeq: number }>(
      baseUrl,
      'POST',
      `/threads/${threadId}/runs`,
      { userPrompt: 'Verify pool max connections setting' },
    );
    expect(t3.status).toBe(202);
    const t3Events = await readSseEvents(`${baseUrl}/runs/${t3.body.runId}/events`);
    expect(t3Events.map(e => e.event)).toContain('run.completed');
    await compactionStarted.promise;

    // Turn 4 starts before async summary finishes -> must still receive all unsummarized turns (0 lost turns)
    const t4 = await jsonRequest<{ runId: string; turnSeq: number }>(
      baseUrl,
      'POST',
      `/threads/${threadId}/runs`,
      { userPrompt: 'Summarize remaining postgres pool actions' },
    );
    expect(t4.status).toBe(202);
    const t4Events = await readSseEvents(`${baseUrl}/runs/${t4.body.runId}/events`);
    expect(t4Events.map(e => e.event)).toContain('run.completed');
    const t4Messages = recordedPrompts[3]!;
    expect(t4Messages.some(m => m.role === 'user' && m.content.includes('Check postgres'))).toBe(
      true,
    );
    expect(t4Messages.some(m => m.role === 'user' && m.content.includes('Investigate postgres'))).toBe(
      true,
    );
    expect(t4Messages.some(m => m.role === 'user' && m.content.includes('Verify pool max'))).toBe(
      true,
    );

    // Release slow compaction model and wait for background completion
    compactionRelease.resolve({
      text: 'Rolling summary of early postgres pool turns',
      finishReason: 'stop',
      usage: makeUsage(40),
    });
    await manager.waitForBackgroundCompactions();

    const afterThread = await jsonRequest<{
      thread: { summaryText?: string; summaryThroughTurnSeq: number; summaryStatus: string };
    }>(baseUrl, 'GET', `/threads/${threadId}`);
    expect(afterThread.status).toBe(200);
    expect(afterThread.body.thread.summaryText).toBe('Rolling summary of early postgres pool turns');
    expect(afterThread.body.thread.summaryThroughTurnSeq).toBeGreaterThanOrEqual(1);
    expect(afterThread.body.thread.summaryStatus).toBe('idle');

    const turnsResp = await jsonRequest<{ turns: Array<{ turnSeq: number; status: string }> }>(
      baseUrl,
      'GET',
      `/threads/${threadId}/runs`,
    );
    expect(turnsResp.status).toBe(200);
    expect(turnsResp.body.turns.map(t => t.turnSeq)).toEqual([1, 2, 3, 4]);
    expect(turnsResp.body.turns.every(t => t.status === 'completed')).toBe(true);
  });

  it('exposes async rolling summary failure explicitly and invokes onThreadCompactionError', async () => {
    const errors: Array<{ threadId: string; message: string }> = [];
    const { server, manager, baseUrl } = await startTestServer({
      createModel: () => ({
        async generate() {
          return reportResponse('ok');
        },
      }),
      compactionModel: {
        async generate() {
          throw new Error('compaction upstream 400');
        },
      },
      threadSummaryMode: 'async',
      maxHistoryTurns: 1,
      onThreadCompactionError: (err, threadId) => {
        errors.push({ threadId, message: err.message });
      },
    });
    cleanups.push(() => closeServer(server, manager));

    const thread = (
      await jsonRequest<{ thread: { threadId: string } }>(baseUrl, 'POST', '/threads', {
        resourceId: 'svc-err',
      })
    ).body.thread;

    const r1 = await jsonRequest<{ runId: string }>(
      baseUrl,
      'POST',
      `/threads/${thread.threadId}/runs`,
      { userPrompt: 'turn one' },
    );
    await readSseEvents(`${baseUrl}/runs/${r1.body.runId}/events`);

    const r2 = await jsonRequest<{ runId: string }>(
      baseUrl,
      'POST',
      `/threads/${thread.threadId}/runs`,
      { userPrompt: 'turn two' },
    );
    await readSseEvents(`${baseUrl}/runs/${r2.body.runId}/events`);
    await manager.waitForBackgroundCompactions();

    const inspected = await jsonRequest<{
      thread: { summaryStatus: string; summaryError?: string };
    }>(baseUrl, 'GET', `/threads/${thread.threadId}`);
    expect(inspected.body.thread.summaryStatus).toBe('failed');
    expect(inspected.body.thread.summaryError).toContain('compaction upstream 400');
    expect(errors).toEqual([{ threadId: thread.threadId, message: 'compaction upstream 400' }]);
  });

  it('supports sync rolling summary mode and cross-thread memory recall within same resourceId', async () => {
    const promptsByRun: Message[][] = [];
    const { server, manager, baseUrl } = await startTestServer({
      createModel: ({ userPrompt }) => ({
        async generate({ messages }) {
          promptsByRun.push(messages.map(m => ({ ...m })));
          return reportResponse(`Diagnosed ${userPrompt}`);
        },
      }),
      compactionModel: {
        async generate() {
          return { text: 'Sync summary v1', finishReason: 'stop', usage: makeUsage(20) };
        },
      },
      threadSummaryMode: 'sync',
      maxHistoryTurns: 1,
    });
    cleanups.push(() => closeServer(server, manager));

    const tA = (
      await jsonRequest<{ thread: { threadId: string } }>(baseUrl, 'POST', '/threads', {
        resourceId: 'svc-shared',
      })
    ).body.thread;
    const tB = (
      await jsonRequest<{ thread: { threadId: string } }>(baseUrl, 'POST', '/threads', {
        resourceId: 'svc-shared',
      })
    ).body.thread;

    const r1 = await jsonRequest<{ runId: string }>(
      baseUrl,
      'POST',
      `/threads/${tA.threadId}/runs`,
      { userPrompt: 'redis cluster eviction alert' },
    );
    await readSseEvents(`${baseUrl}/runs/${r1.body.runId}/events`);

    const r2 = await jsonRequest<{ runId: string }>(
      baseUrl,
      'POST',
      `/threads/${tA.threadId}/runs`,
      { userPrompt: 'follow up eviction check' },
    );
    await readSseEvents(`${baseUrl}/runs/${r2.body.runId}/events`);

    const tAAfter = await jsonRequest<{
      thread: { summaryText?: string; summaryThroughTurnSeq: number };
    }>(baseUrl, 'GET', `/threads/${tA.threadId}`);
    expect(tAAfter.body.thread.summaryText).toBe('Sync summary v1');
    expect(tAAfter.body.thread.summaryThroughTurnSeq).toBe(1);

    const rB = await jsonRequest<{ runId: string }>(
      baseUrl,
      'POST',
      `/threads/${tB.threadId}/runs`,
      { userPrompt: 'investigate redis eviction again' },
    );
    const rBEvents = await readSseEvents(`${baseUrl}/runs/${rB.body.runId}/events`);
    expect(
      Number(rBEvents.find(e => e.event === 'memory.recalled')!.data.payload.hitCount),
    ).toBeGreaterThanOrEqual(1);
    expect(promptsByRun[2]![0]!.content).toContain('redis cluster eviction alert');
  });

  it('enforces 409 conflicts, releases activeRunId on cancel, rejects archived threads, and supports /memories CRUD/search', async () => {
    const runStarted = createDeferred<void>();
    const runRelease = createDeferred<void>();

    const { server, manager, runStore, baseUrl } = await startTestServer({
      createModel: () => ({
        async generate({ abortSignal }) {
          runStarted.resolve();
          await Promise.race([
            runRelease.promise,
            new Promise<void>((_, reject) => {
              abortSignal?.addEventListener('abort', () => {
                const err = new Error('cancelled');
                err.name = 'AbortError';
                reject(err);
              });
            }),
          ]);
          return reportResponse('done');
        },
      }),
    });
    cleanups.push(() => closeServer(server, manager));

    const thread = (
      await jsonRequest<{ thread: { threadId: string } }>(baseUrl, 'POST', '/threads', {
        resourceId: 'svc-guard',
      })
    ).body.thread;

    const first = await jsonRequest<{ runId: string }>(
      baseUrl,
      'POST',
      `/threads/${thread.threadId}/runs`,
      { userPrompt: 'long running run' },
    );
    expect(first.status).toBe(202);
    await runStarted.promise;

    const concurrent = await jsonRequest<{ error: string; activeRunId: string }>(
      baseUrl,
      'POST',
      `/threads/${thread.threadId}/runs`,
      { userPrompt: 'should conflict' },
    );
    expect(concurrent.status).toBe(409);
    expect(concurrent.body.error).toBe(
      `Thread "${thread.threadId}" already has an active run "${first.body.runId}"`,
    );
    expect(await runStore.listIncompleteRuns()).toHaveLength(1);

    const archiveBusy = await jsonRequest<{ error: string }>(
      baseUrl,
      'POST',
      `/threads/${thread.threadId}/archive`,
    );
    expect(archiveBusy.status).toBe(409);
    expect(archiveBusy.body.error).toBe(
      `Thread "${thread.threadId}" cannot be archived while run "${first.body.runId}" is still active`,
    );

    const cancelled = await jsonRequest<{ run: { status: string } }>(
      baseUrl,
      'POST',
      `/runs/${first.body.runId}/cancel`,
    );
    expect(cancelled.status).toBe(200);
    await manager.waitForRun(first.body.runId);
    expect((await runStore.getRun(first.body.runId))?.status).toBe('cancelled');

    const archived = await jsonRequest<{ thread: { status: string }; changed: boolean }>(
      baseUrl,
      'POST',
      `/threads/${thread.threadId}/archive`,
    );
    expect(archived.status).toBe(200);
    expect(archived.body.thread.status).toBe('archived');
    expect(archived.body.changed).toBe(true);

    const afterArchive = await jsonRequest<{ error: string }>(
      baseUrl,
      'POST',
      `/threads/${thread.threadId}/runs`,
      { userPrompt: 'rejected after archive' },
    );
    expect(afterArchive.status).toBe(409);
    expect(afterArchive.body.error).toBe(
      `Thread "${thread.threadId}" is archived and cannot accept new runs`,
    );

    // /memories CRUD & search
    const upsert1 = await jsonRequest<{ memory: { memoryId: string }; deduplicated: boolean }>(
      baseUrl,
      'POST',
      '/memories',
      {
        resourceId: 'svc-guard',
        kind: 'semantic',
        content: 'Database deadlock resolved by ordered row locks',
        idempotencyKey: 'k1',
      },
    );
    expect(upsert1.status).toBe(201);
    expect(upsert1.body.deduplicated).toBe(false);

    const upsertDup = await jsonRequest<{ memory: { memoryId: string }; deduplicated: boolean }>(
      baseUrl,
      'POST',
      '/memories',
      {
        resourceId: 'svc-guard',
        kind: 'semantic',
        content: 'Duplicate payload',
        idempotencyKey: 'k1',
      },
    );
    expect(upsertDup.status).toBe(201);
    expect(upsertDup.body.deduplicated).toBe(true);
    expect(upsertDup.body.memory.memoryId).toBe(upsert1.body.memory.memoryId);

    const search = await jsonRequest<{ hits: Array<{ record: { memoryId: string } }> }>(
      baseUrl,
      'POST',
      '/memories/search',
      { resourceId: 'svc-guard', query: 'database deadlock ordered locks' },
    );
    expect(search.status).toBe(200);
    expect(search.body.hits[0]?.record.memoryId).toBe(upsert1.body.memory.memoryId);

    const listed = await jsonRequest<{ memories: Array<{ memoryId: string }> }>(
      baseUrl,
      'GET',
      '/memories?resourceId=svc-guard',
    );
    expect(listed.status).toBe(200);
    expect(listed.body.memories).toHaveLength(1);

    const deleted = await jsonRequest<{ memoryId: string; deleted: boolean }>(
      baseUrl,
      'DELETE',
      `/memories/${upsert1.body.memory.memoryId}`,
    );
    expect(deleted.status).toBe(200);
    expect(deleted.body.deleted).toBe(true);

    const listedAfter = await jsonRequest<{ memories: Array<{ memoryId: string }> }>(
      baseUrl,
      'GET',
      '/memories?resourceId=svc-guard',
    );
    expect(listedAfter.body.memories).toHaveLength(0);
  });

  it('clears deferredRuns on queued cancel and releases activeRunId', async () => {
    let modelCalls = 0;
    const { server, manager, runStore, threadStore } = await startTestServer({
      createModel: () => ({
        async generate() {
          modelCalls += 1;
          return reportResponse('should never run');
        },
      }),
    });
    cleanups.push(() => closeServer(server, manager));

    const thread = await threadStore.createThread({ resourceId: 'svc-defer' });
    const bound = await threadStore.reserveAndCreateRun({
      threadId: thread.threadId,
      userPrompt: 'deferred prompt',
      createRun: () => manager.createRun({ userPrompt: 'deferred prompt' }, { deferStart: true }),
    });
    expect(bound.kind).toBe('bound');
    const runId = bound.run!.runId;

    const cancelled = await manager.cancelRun(runId);
    expect(cancelled?.changed).toBe(true);
    expect(cancelled?.run.status).toBe('cancelled');
    expect((await threadStore.getThread(thread.threadId))?.activeRunId).toBeUndefined();
    expect((await threadStore.listTurns(thread.threadId))[0]?.status).toBe('cancelled');

    manager.startDeferredRun(runId);
    await new Promise<void>(resolve => setImmediate(resolve));
    await manager.waitForRun(runId);

    expect(modelCalls).toBe(0);
    expect((await runStore.getRun(runId))?.status).toBe('cancelled');
  });

  it('releases activeRunId when cancelling waiting_approval runs and recovering cancelling runs', async () => {
    const approvalTool: ToolDefinition = {
      name: 'restart_service',
      description: 'Restart a service',
      inputSchema: z.object({ service: z.string() }),
      requiresApproval: true,
      execute: () => ({ ok: true }),
    };

    const { server, manager, runStore, threadStore, baseUrl } = await startTestServer({
      createModel: () => ({
        async generate() {
          return {
            text: '',
            toolCalls: [{ id: 'tc_apr', name: 'restart_service', arguments: { service: 'api' } }],
            finishReason: 'tool_calls',
            usage: makeUsage(20),
          };
        },
      }),
      createTools: () => [approvalTool],
    });
    cleanups.push(() => closeServer(server, manager));

    const thread1 = await threadStore.createThread({ resourceId: 'svc-cancel' });
    const submit1 = await jsonRequest<{ runId: string }>(
      baseUrl,
      'POST',
      `/threads/${thread1.threadId}/runs`,
      { userPrompt: 'needs approval' },
    );
    await manager.waitForRun(submit1.body.runId);
    expect((await runStore.getRun(submit1.body.runId))?.status).toBe('waiting_approval');
    expect((await threadStore.getThread(thread1.threadId))?.activeRunId).toBe(submit1.body.runId);

    const cancelRes = await jsonRequest<{ status: string }>(
      baseUrl,
      'POST',
      `/runs/${submit1.body.runId}/cancel`,
    );
    expect(cancelRes.status).toBe(200);
    expect(cancelRes.body.status).toBe('cancelled');
    expect((await threadStore.getThread(thread1.threadId))?.activeRunId).toBeUndefined();
    expect((await threadStore.listTurns(thread1.threadId))[0]?.status).toBe('cancelled');

    const thread2 = await threadStore.createThread({ resourceId: 'svc-recover' });
    const bound2 = await threadStore.reserveAndCreateRun({
      threadId: thread2.threadId,
      userPrompt: 'crashed while cancelling',
      createRun: () =>
        manager.createRun({ userPrompt: 'crashed while cancelling' }, { deferStart: true }),
    });
    const run2Id = bound2.run!.runId;
    await runStore.transitionRunWithEvent({
      runId: run2Id,
      expectedStatuses: ['queued'],
      to: 'running',
      eventType: 'run.started',
    });
    await runStore.transitionRunWithEvent({
      runId: run2Id,
      expectedStatuses: ['running'],
      to: 'cancelling',
      eventType: 'run.cancelling',
    });

    const recovered = await manager.recoverIncompleteRuns();
    expect(recovered).toContain(run2Id);
    expect((await runStore.getRun(run2Id))?.status).toBe('cancelled');
    expect((await threadStore.getThread(thread2.threadId))?.activeRunId).toBeUndefined();
    expect((await threadStore.listTurns(thread2.threadId))[0]?.status).toBe('cancelled');
  });

  it('persists compaction state via contextPolicy/onCompaction and recovers without re-recalling memories', async () => {
    const seenMessages: Message[][] = [];
    const compactionCalls: number[] = [];

    const { server, manager, runStore, threadStore, memoryStore } = await startTestServer({
      createModel: () => ({
        async generate({ messages }) {
          seenMessages.push(messages.map(m => ({ ...m })));
          return reportResponse('compacted run finished');
        },
      }),
      contextPolicy: {
        maxContextTokens: 120,
        compactionMode: 'sync',
        preserveRecentGroups: 1,
        maxSummaryChars: 300,
      },
      compactionModel: {
        async generate() {
          compactionCalls.push(1);
          return { text: 'Persisted run summary', finishReason: 'stop', usage: makeUsage(25) };
        },
      },
    });
    cleanups.push(() => closeServer(server, manager));

    const thread = await threadStore.createThread({ resourceId: 'svc-compact' });
    await memoryStore.upsertMemory({
      resourceId: 'svc-compact',
      kind: 'semantic',
      content: 'Old postgres incident note',
      importance: 0.9,
    });

    // Turn 1 builds oversized prior history by completing a run
    const r1 = await threadStore.reserveAndCreateRun({
      threadId: thread.threadId,
      userPrompt: `old postgres prompt ${'p'.repeat(240)}`,
      createRun: () =>
        manager.createRun(
          { userPrompt: `old postgres prompt ${'p'.repeat(240)}` },
          { deferStart: true },
        ),
    });
    await threadStore.completeTurn({
      runId: r1.run!.runId,
      status: 'completed',
      assistantSummary: `old summary ${'s'.repeat(240)}`,
    });
    await runStore.transitionRunWithEvent({
      runId: r1.run!.runId,
      expectedStatuses: ['queued'],
      to: 'running',
      eventType: 'run.started',
    });
    await runStore.transitionRunWithEvent({
      runId: r1.run!.runId,
      expectedStatuses: ['running'],
      to: 'completed',
      eventType: 'run.completed',
    });

    // Turn 2 compacts synchronously and persists run_compactions
    const r2 = await threadStore.reserveAndCreateRun({
      threadId: thread.threadId,
      userPrompt: 'check postgres compaction',
      createRun: () =>
        manager.createRun({ userPrompt: 'check postgres compaction' }, { deferStart: true }),
    });
    const run2Id = r2.run!.runId;
    manager.startDeferredRun(run2Id);
    await new Promise<void>(resolve => setImmediate(resolve));
    await manager.waitForRun(run2Id);

    const savedCompaction = await threadStore.getRunCompaction(run2Id);
    expect(savedCompaction).toBeDefined();
    expect(savedCompaction!.summary).toBe('Persisted run summary');
    expect(compactionCalls).toHaveLength(1);
    expect(seenMessages[0]![1]?.content).toContain(`${CONTEXT_SUMMARY_PREFIX}Persisted run summary`);

    // Recovery run with persisted checkpoint + run_compactions must not re-recall memories
    const r3 = await threadStore.reserveAndCreateRun({
      threadId: thread.threadId,
      userPrompt: 'resume postgres incident',
      createRun: () =>
        manager.createRun({ userPrompt: 'resume postgres incident' }, { deferStart: true }),
    });
    const run3Id = r3.run!.runId;
    await runStore.transitionRunWithEvent({
      runId: run3Id,
      expectedStatuses: ['queued'],
      to: 'running',
      eventType: 'run.started',
    });
    await runStore.commitStepCheckpoint({
      runId: run3Id,
      step: 1,
      newMessages: [
        { msgSeq: 1, message: { role: 'system', content: 'ORIG_SYS' } },
        { msgSeq: 2, message: { role: 'user', content: 'Old dropped message' } },
        { msgSeq: 3, message: { role: 'user', content: 'Current step question' } },
      ],
      checkpoint: {
        step: 1,
        lastMsgSeq: 3,
        usage: makeUsage(10),
        observedLogLines: [],
        callSignatureCounts: {},
      },
    });
    await threadStore.saveRunCompaction(run3Id, {
      compactedThroughMsgIndex: 2,
      summary: 'Recovered watermark summary',
    });
    await memoryStore.upsertMemory({
      resourceId: 'svc-compact',
      kind: 'semantic',
      content: 'Brand new memory after crash',
      importance: 1,
    });

    await manager.resumeRunAndWait(run3Id);
    const r3Events = await runStore.listEventsAfter(run3Id, 0);
    expect(r3Events.some(e => e.type === 'memory.recalled')).toBe(false);
    expect(r3Events.some(e => e.type === 'context.assembled')).toBe(false);
    expect(compactionCalls).toHaveLength(1);
    const resumedPrompt = seenMessages[1]!;
    expect(resumedPrompt[0]).toEqual({ role: 'system', content: 'ORIG_SYS' });
    expect(resumedPrompt[1]).toEqual({
      role: 'system',
      content: `${CONTEXT_SUMMARY_PREFIX}Recovered watermark summary`,
    });
    expect(resumedPrompt.some(m => m.content?.includes('Brand new memory'))).toBe(false);
  });

  it('aborts and drains in-flight async rolling summary when manager.close() is called', async () => {
    const started = createDeferred<void>();
    let aborted = false;

    const { server, manager, threadStore, baseUrl } = await startTestServer({
      createModel: () => ({
        async generate() {
          return reportResponse('done');
        },
      }),
      compactionModel: {
        generate({ abortSignal }) {
          started.resolve();
          return new Promise<ModelResponse>((_, reject) => {
            abortSignal?.addEventListener('abort', () => {
              aborted = true;
              const err = new Error('aborted on close');
              err.name = 'AbortError';
              reject(err);
            });
          });
        },
      },
      threadSummaryMode: 'async',
      maxHistoryTurns: 1,
    });

    const thread = await threadStore.createThread({ resourceId: 'svc-close' });
    const r1 = await jsonRequest<{ runId: string }>(
      baseUrl,
      'POST',
      `/threads/${thread.threadId}/runs`,
      { userPrompt: 'turn 1' },
    );
    await readSseEvents(`${baseUrl}/runs/${r1.body.runId}/events`);

    const r2 = await jsonRequest<{ runId: string }>(
      baseUrl,
      'POST',
      `/threads/${thread.threadId}/runs`,
      { userPrompt: 'turn 2' },
    );
    await readSseEvents(`${baseUrl}/runs/${r2.body.runId}/events`);
    await started.promise;

    await manager.close();
    expect(aborted).toBe(true);
    expect((await threadStore.getThread(thread.threadId))?.summaryText).toBeUndefined();

    await new Promise<void>((resolve, reject) => {
      server.close(err => (err ? reject(err) : resolve()));
    });
  });

  it('backfills thread_turn and converges run to cancelled when cancelRun races during sync rolling summary', async () => {
    const summaryStarted = createDeferred<void>();
    const summaryRelease = createDeferred<ModelResponse>();

    const { server, manager, runStore, threadStore, baseUrl } = await startTestServer({
      createModel: () => ({
        async generate() {
          return reportResponse('model completed before cancel');
        },
      }),
      compactionModel: {
        generate() {
          summaryStarted.resolve();
          return summaryRelease.promise;
        },
      },
      threadSummaryMode: 'sync',
      maxHistoryTurns: 1,
    });
    cleanups.push(() => closeServer(server, manager));

    const thread = await threadStore.createThread({ resourceId: 'svc-race' });
    const r1 = await jsonRequest<{ runId: string }>(
      baseUrl,
      'POST',
      `/threads/${thread.threadId}/runs`,
      { userPrompt: 'turn 1' },
    );
    await readSseEvents(`${baseUrl}/runs/${r1.body.runId}/events`);

    const r2 = await jsonRequest<{ runId: string }>(
      baseUrl,
      'POST',
      `/threads/${thread.threadId}/runs`,
      { userPrompt: 'turn 2' },
    );
    await summaryStarted.promise;

    const cancelRes = await jsonRequest<{ status: string }>(
      baseUrl,
      'POST',
      `/runs/${r2.body.runId}/cancel`,
    );
    expect(cancelRes.status).toBe(200);
    expect(cancelRes.body.status).toBe('cancelling');

    summaryRelease.resolve({
      text: 'Late sync summary',
      finishReason: 'stop',
      usage: makeUsage(20),
    });
    await manager.waitForRun(r2.body.runId);

    expect((await runStore.getRun(r2.body.runId))?.status).toBe('cancelled');
    const turns = await threadStore.listTurns(thread.threadId);
    expect(turns.find(t => t.runId === r2.body.runId)?.status).toBe('cancelled');
    expect((await threadStore.getThread(thread.threadId))?.activeRunId).toBeUndefined();
  });
});
