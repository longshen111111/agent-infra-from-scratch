import type { AddressInfo } from 'node:net';
import type { Server } from 'node:http';
import { afterEach, describe, expect, it } from 'vitest';
import {
  RECALLED_MEMORIES_HEADER,
  type LanguageModel,
  type Message,
  type ModelResponse,
  type TokenUsage,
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
    createTools: () => [],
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
});
