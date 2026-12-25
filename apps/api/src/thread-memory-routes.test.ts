import type { Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  DistributedRunManager,
  type CreateRunOptions,
  type RunController,
} from './distributed/distributed-run-manager.js';
import { InMemoryMemoryStore } from './memory-store.js';
import type { CreateRunInput } from './run-manager.js';
import { InMemoryRunStore, type RunRecord } from './run-store.js';
import { createRunServer } from './server.js';
import { InMemoryThreadStore, type ThreadStore } from './thread-store.js';

async function startServer(server: Server): Promise<string> {
  await new Promise<void>(resolve => {
    server.listen(0, '127.0.0.1', () => resolve());
  });
  const addr = server.address() as AddressInfo;
  return `http://127.0.0.1:${addr.port}`;
}

async function stopServer(server: Server): Promise<void> {
  await new Promise<void>(resolve => {
    server.close(() => resolve());
  });
}

function makeFakeController(runStore: InMemoryRunStore) {
  const createRunCalls: Array<{ input: CreateRunInput; options?: CreateRunOptions }> = [];
  const startedDeferred: string[] = [];
  const cancelledIds: string[] = [];
  let seq = 0;

  const controller: RunController = {
    async createRun(input: CreateRunInput, options?: CreateRunOptions): Promise<RunRecord> {
      createRunCalls.push({ input, options });
      seq += 1;
      const now = new Date().toISOString();
      const runId = `run_rt_${seq}`;
      const { run } = await runStore.createRunWithEvent({
        record: {
          runId,
          status: 'queued',
          userPrompt: input.userPrompt,
          systemPrompt: input.systemPrompt,
          budget: input.budget,
          createdAt: now,
          updatedAt: now,
        },
      });
      return run;
    },
    startDeferredRun(runId: string): void {
      startedDeferred.push(runId);
    },
    async cancelRun(runId: string) {
      cancelledIds.push(runId);
      const res = await runStore.transitionRunWithEvent({
        runId,
        expectedStatuses: ['queued', 'running', 'waiting_approval'],
        to: 'cancelled',
        eventType: 'run.cancelled',
        patch: { stopReason: 'cancelled', finishedAt: new Date().toISOString() },
      });
      if (!res) return null;
      return { run: res.run, changed: res.applied, alreadyTerminal: !res.applied };
    },
    async decideApproval(params) {
      return runStore.decideApproval(params);
    },
  };

  return { controller, createRunCalls, startedDeferred, cancelledIds };
}

describe('Thread & Memory HTTP routes', () => {
  const servers: Server[] = [];

  afterEach(async () => {
    while (servers.length > 0) {
      await stopServer(servers.pop()!);
    }
  });

  async function setup(options: {
    withThreadStore?: boolean;
    withMemoryStore?: boolean;
    threadStore?: ThreadStore;
  }) {
    const runStore = new InMemoryRunStore();
    const fake = makeFakeController(runStore);
    const threadStore =
      options.threadStore ??
      (options.withThreadStore ? new InMemoryThreadStore({ runStore }) : undefined);
    const memoryStore = options.withMemoryStore ? new InMemoryMemoryStore() : undefined;

    const server = createRunServer({
      store: runStore,
      manager: fake.controller,
      threadStore,
      memoryStore,
    });
    servers.push(server);
    const baseUrl = await startServer(server);
    return { baseUrl, runStore, threadStore, memoryStore, fake };
  }

  it('returns 501 with exact copy when threadStore or memoryStore is not configured', async () => {
    const { baseUrl } = await setup({ withThreadStore: false, withMemoryStore: false });

    const threadRequests: Array<[string, string, unknown?]> = [
      ['POST', '/threads', { resourceId: 'r1' }],
      ['GET', '/threads/thr_1'],
      ['GET', '/threads/thr_1/runs'],
      ['POST', '/threads/thr_1/runs', { userPrompt: 'hi' }],
      ['POST', '/threads/thr_1/archive'],
    ];
    for (const [method, path, body] of threadRequests) {
      const res = await fetch(`${baseUrl}${path}`, {
        method,
        headers: body ? { 'Content-Type': 'application/json' } : undefined,
        body: body ? JSON.stringify(body) : undefined,
      });
      expect(res.status).toBe(501);
      expect(await res.json()).toEqual({ error: 'Thread store is not configured on this server' });
    }

    const memoryRequests: Array<[string, string, unknown?]> = [
      ['POST', '/memories', { resourceId: 'r1', kind: 'semantic', content: 'note' }],
      ['POST', '/memories/search', { resourceId: 'r1', query: 'note' }],
      ['GET', '/memories?resourceId=r1'],
      ['DELETE', '/memories/mem_1'],
    ];
    for (const [method, path, body] of memoryRequests) {
      const res = await fetch(`${baseUrl}${path}`, {
        method,
        headers: body ? { 'Content-Type': 'application/json' } : undefined,
        body: body ? JSON.stringify(body) : undefined,
      });
      expect(res.status).toBe(501);
      expect(await res.json()).toEqual({ error: 'Memory store is not configured on this server' });
    }
  });

  it('handles all 5 thread routes with deferStart handoff and exact 400/404/409 error copy', async () => {
    const { baseUrl, threadStore, fake } = await setup({ withThreadStore: true });

    // 400 invalid JSON & invalid payload
    const badJson = await fetch(`${baseUrl}/threads`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: '{bad',
    });
    expect(badJson.status).toBe(400);
    expect(await badJson.json()).toEqual({ error: 'Invalid JSON request body' });

    const badPayload = await fetch(`${baseUrl}/threads`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ resourceId: '   ' }),
    });
    expect(badPayload.status).toBe(400);
    expect((await badPayload.json()).error).toBe('Invalid request payload');

    // 404 for unknown thread
    for (const [method, path, body] of [
      ['GET', '/threads/thr_missing'],
      ['GET', '/threads/thr_missing/runs'],
      ['POST', '/threads/thr_missing/runs', { userPrompt: 'check' }],
      ['POST', '/threads/thr_missing/archive'],
    ] as const) {
      const res = await fetch(`${baseUrl}${path}`, {
        method,
        headers: body ? { 'Content-Type': 'application/json' } : undefined,
        body: body ? JSON.stringify(body) : undefined,
      });
      expect(res.status).toBe(404);
      expect(await res.json()).toEqual({ error: 'Thread "thr_missing" not found' });
    }

    // 201 POST /threads
    const createRes = await fetch(`${baseUrl}/threads`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        resourceId: 'tenant_1',
        title: 'API latency spike',
        metadata: { team: 'sre' },
      }),
    });
    expect(createRes.status).toBe(201);
    const { thread } = (await createRes.json()) as { thread: { threadId: string; title: string } };
    expect(thread.title).toBe('API latency spike');

    // 200 GET /threads/:threadId & /runs
    const getRes = await fetch(`${baseUrl}/threads/${thread.threadId}`);
    expect(getRes.status).toBe(200);
    expect((await getRes.json()).thread.threadId).toBe(thread.threadId);

    const emptyRunsRes = await fetch(`${baseUrl}/threads/${thread.threadId}/runs`);
    expect(emptyRunsRes.status).toBe(200);
    expect(await emptyRunsRes.json()).toEqual({ threadId: thread.threadId, turns: [] });

    // 202 POST /threads/:threadId/runs uses deferStart: true then calls startDeferredRun
    const submitRes = await fetch(`${baseUrl}/threads/${thread.threadId}/runs`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'Inspect error logs' }),
    });
    expect(submitRes.status).toBe(202);
    const submitted = (await submitRes.json()) as {
      runId: string;
      threadId: string;
      turnSeq: number;
      status: string;
      createdAt: string;
    };
    expect(submitted).toMatchObject({
      runId: 'run_rt_1',
      threadId: thread.threadId,
      turnSeq: 1,
      status: 'queued',
    });
    expect(typeof submitted.createdAt).toBe('string');
    expect(fake.createRunCalls).toHaveLength(1);
    expect(fake.createRunCalls[0]?.options).toEqual({ deferStart: true });
    expect(fake.startedDeferred).toEqual(['run_rt_1']);

    // 409 active run conflict on submit & archive
    const conflictSubmit = await fetch(`${baseUrl}/threads/${thread.threadId}/runs`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'Second turn while busy' }),
    });
    expect(conflictSubmit.status).toBe(409);
    expect(await conflictSubmit.json()).toEqual({
      error: `Thread "${thread.threadId}" already has an active run "run_rt_1"`,
      activeRunId: 'run_rt_1',
    });
    expect(fake.startedDeferred).toEqual(['run_rt_1']);

    const conflictArchive = await fetch(`${baseUrl}/threads/${thread.threadId}/archive`, {
      method: 'POST',
    });
    expect(conflictArchive.status).toBe(409);
    expect(await conflictArchive.json()).toEqual({
      error: `Thread "${thread.threadId}" cannot be archived while run "run_rt_1" is still active`,
      activeRunId: 'run_rt_1',
    });

    // Complete turn, verify GET /threads/:threadId/runs, archive twice, reject post-archive submit
    await threadStore!.completeTurn({
      runId: 'run_rt_1',
      status: 'completed',
      assistantSummary: 'Fixed pool limit',
    });
    const listRunsRes = await fetch(`${baseUrl}/threads/${thread.threadId}/runs`);
    expect(listRunsRes.status).toBe(200);
    const listRunsBody = (await listRunsRes.json()) as {
      threadId: string;
      turns: Array<{ runId: string; status: string; assistantSummary?: string }>;
    };
    expect(listRunsBody.turns).toHaveLength(1);
    expect(listRunsBody.turns[0]).toMatchObject({
      runId: 'run_rt_1',
      status: 'completed',
      assistantSummary: 'Fixed pool limit',
    });

    const arch1 = await fetch(`${baseUrl}/threads/${thread.threadId}/archive`, { method: 'POST' });
    expect(arch1.status).toBe(200);
    expect(await arch1.json()).toMatchObject({
      changed: true,
      thread: { threadId: thread.threadId, status: 'archived' },
    });

    const arch2 = await fetch(`${baseUrl}/threads/${thread.threadId}/archive`, { method: 'POST' });
    expect(arch2.status).toBe(200);
    expect(await arch2.json()).toMatchObject({
      changed: false,
      thread: { threadId: thread.threadId, status: 'archived' },
    });

    const afterArchiveSubmit = await fetch(`${baseUrl}/threads/${thread.threadId}/runs`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'Should be rejected' }),
    });
    expect(afterArchiveSubmit.status).toBe(409);
    expect(await afterArchiveSubmit.json()).toEqual({
      error: `Thread "${thread.threadId}" is archived and cannot accept new runs`,
    });
  });

  it('cancels orphan run when reserveAndCreateRun throws after createRun', async () => {
    const baseRunStore = new InMemoryRunStore();
    const baseThreadStore = new InMemoryThreadStore({ runStore: baseRunStore });
    const throwingThreadStore: ThreadStore = {
      ...baseThreadStore,
      createThread: baseThreadStore.createThread.bind(baseThreadStore),
      getThread: baseThreadStore.getThread.bind(baseThreadStore),
      getThreadContextByRunId: baseThreadStore.getThreadContextByRunId.bind(baseThreadStore),
      listTurns: baseThreadStore.listTurns.bind(baseThreadStore),
      completeTurn: baseThreadStore.completeTurn.bind(baseThreadStore),
      archiveThread: baseThreadStore.archiveThread.bind(baseThreadStore),
      saveRunCompaction: baseThreadStore.saveRunCompaction.bind(baseThreadStore),
      getRunCompaction: baseThreadStore.getRunCompaction.bind(baseThreadStore),
      updateRollingSummaryCas: baseThreadStore.updateRollingSummaryCas.bind(baseThreadStore),
      setSummaryStatus: baseThreadStore.setSummaryStatus.bind(baseThreadStore),
      reserveAndCreateRun: vi.fn(async params => {
        await params.createRun();
        throw new Error('simulated DB bind failure');
      }),
    };

    const { baseUrl, fake } = await setup({ threadStore: throwingThreadStore });
    const res = await fetch(`${baseUrl}/threads/thr_err/runs`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'trigger bind error' }),
    });

    expect(res.status).toBe(500);
    expect(await res.json()).toEqual({ error: 'simulated DB bind failure' });
    expect(fake.createRunCalls[0]?.options).toEqual({ deferStart: true });
    expect(fake.cancelledIds).toEqual(['run_rt_1']);
    expect(fake.startedDeferred).toEqual([]);
  });

  it('handles all 4 memory routes with validation and exact 400/404 copy', async () => {
    const { baseUrl } = await setup({ withMemoryStore: true });

    // Validation failures
    const badMemory = await fetch(`${baseUrl}/memories`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        resourceId: 'tenant_m',
        kind: 'semantic',
        content: 'invalid expiry',
        expiresAt: 'not-a-date',
      }),
    });
    expect(badMemory.status).toBe(400);
    expect((await badMemory.json()).error).toBe('Invalid request payload');

    const badSearch = await fetch(`${baseUrl}/memories/search`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ resourceId: 'tenant_m', query: 'x', topK: 999 }),
    });
    expect(badSearch.status).toBe(400);
    expect((await badSearch.json()).error).toBe('Invalid request payload');

    const missingResourceId = await fetch(`${baseUrl}/memories?limit=5`);
    expect(missingResourceId.status).toBe(400);
    expect(await missingResourceId.json()).toEqual({
      error: 'Query parameter "resourceId" is required',
    });

    const badLimit = await fetch(`${baseUrl}/memories?resourceId=tenant_m&limit=abc`);
    expect(badLimit.status).toBe(400);
    expect((await badLimit.json()).error).toBe('Invalid request payload');

    const zeroLimit = await fetch(`${baseUrl}/memories?resourceId=tenant_m&limit=0`);
    expect(zeroLimit.status).toBe(400);

    const overMaxLimit = await fetch(`${baseUrl}/memories?resourceId=tenant_m&limit=201`);
    expect(overMaxLimit.status).toBe(400);
    expect((await overMaxLimit.json()).error).toBe('Invalid request payload');

    const maxLimitOk = await fetch(`${baseUrl}/memories?resourceId=tenant_m&limit=200`);
    expect(maxLimitOk.status).toBe(200);

    // 201 POST /memories & idempotent deduplication
    const upsert1 = await fetch(`${baseUrl}/memories`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        resourceId: 'tenant_m',
        kind: 'episodic',
        content: 'Redis OOM triggered fallback timeouts on checkout service',
        importance: 0.9,
        idempotencyKey: 'idem_mem_1',
      }),
    });
    expect(upsert1.status).toBe(201);
    const body1 = (await upsert1.json()) as { memory: { memoryId: string }; deduplicated: boolean };
    expect(body1.deduplicated).toBe(false);

    const upsert2 = await fetch(`${baseUrl}/memories`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        resourceId: 'tenant_m',
        kind: 'episodic',
        content: 'Duplicate payload should return original memory',
        idempotencyKey: 'idem_mem_1',
      }),
    });
    expect(upsert2.status).toBe(201);
    const body2 = (await upsert2.json()) as { memory: { memoryId: string }; deduplicated: boolean };
    expect(body2.deduplicated).toBe(true);
    expect(body2.memory.memoryId).toBe(body1.memory.memoryId);

    // Expired memory filtered by default and included with includeExpired=true
    await fetch(`${baseUrl}/memories`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        resourceId: 'tenant_m',
        kind: 'summary',
        content: 'Old expired incident note',
        expiresAt: '2020-01-01T00:00:00.000Z',
      }),
    });

    const listDefault = await fetch(`${baseUrl}/memories?resourceId=tenant_m&limit=10`);
    expect(listDefault.status).toBe(200);
    const listDefaultBody = (await listDefault.json()) as {
      resourceId: string;
      memories: Array<{ memoryId: string }>;
    };
    expect(listDefaultBody.resourceId).toBe('tenant_m');
    expect(listDefaultBody.memories).toHaveLength(1);

    const listAll = await fetch(`${baseUrl}/memories?resourceId=tenant_m&includeExpired=true`);
    expect(listAll.status).toBe(200);
    expect((await listAll.json()).memories).toHaveLength(2);

    // 200 POST /memories/search
    const searchRes = await fetch(`${baseUrl}/memories/search`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        resourceId: 'tenant_m',
        query: 'Redis OOM checkout',
        topK: 5,
      }),
    });
    expect(searchRes.status).toBe(200);
    const searchBody = (await searchRes.json()) as {
      resourceId: string;
      hits: Array<{ record: { memoryId: string }; score: number }>;
    };
    expect(searchBody.resourceId).toBe('tenant_m');
    expect(searchBody.hits[0]?.record.memoryId).toBe(body1.memory.memoryId);

    // 200 DELETE /memories/:memoryId and 404 when already deleted
    const delOk = await fetch(`${baseUrl}/memories/${body1.memory.memoryId}`, { method: 'DELETE' });
    expect(delOk.status).toBe(200);
    expect(await delOk.json()).toEqual({ memoryId: body1.memory.memoryId, deleted: true });

    const delMissing = await fetch(`${baseUrl}/memories/${body1.memory.memoryId}`, {
      method: 'DELETE',
    });
    expect(delMissing.status).toBe(404);
    expect(await delMissing.json()).toEqual({
      error: `Memory "${body1.memory.memoryId}" not found`,
    });
  });

  it('DistributedRunManager sets future nextAttemptAt when deferStart is true', async () => {
    const store = new InMemoryRunStore();
    const manager = new DistributedRunManager({ store });

    const beforeMs = Date.now();
    const deferred = await manager.createRun(
      { userPrompt: 'deferred run' },
      { deferStart: true },
    );
    expect(deferred.nextAttemptAt).toBeDefined();
    expect(Date.parse(deferred.nextAttemptAt!)).toBeGreaterThan(beforeMs + 20_000);

    const immediate = await manager.createRun({ userPrompt: 'immediate run' });
    expect(immediate.nextAttemptAt).toBeUndefined();
  });
});
