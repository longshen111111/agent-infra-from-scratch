import { spawn, type ChildProcess } from 'node:child_process';
import type { Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { Pool } from 'pg';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { z } from 'zod';
import {
  MISSING_THREAD_COMPACTOR_ERROR,
  type ThreadSummaryMode,
} from './context-assembly.js';
import {
  isAbortError,
  type ContextCompactor,
  type ContextPolicy,
  type LanguageModel,
  type Message,
  type ToolDefinition,
} from '@agent-infra/core';
import { PgMemoryStore } from './db/pg-memory-store.js';
import { PgRunStore } from './db/pg-run-store.js';
import { PgThreadStore } from './db/pg-thread-store.js';
import { ensureSchema, truncateAllTables } from './db/schema.js';
import { DistributedRunManager } from './distributed/distributed-run-manager.js';
import { PgListenEventBus } from './distributed/event-bus.js';
import { LeaseLostError, type RunFence } from './distributed/fencing.js';
import { WorkerRuntime } from './distributed/worker-runtime.js';
import type { RunEvent } from './run-store.js';
import { createRunServer } from './server.js';

const DATABASE_URL =
  process.env.TEST_DATABASE_URL ??
  process.env.DATABASE_URL ??
  'postgresql://agent_infra:agent_infra_dev@127.0.0.1:5432/agent_infra';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const WORKSPACE_ROOT = path.resolve(__dirname, '../../..');
const VITE_NODE_ENTRY = path.resolve(WORKSPACE_ROOT, 'node_modules', 'vite-node', 'vite-node.mjs');
const WORKER_PROC_PATH = path.resolve(__dirname, './test-helpers/distributed-worker-proc.ts');

interface ParsedSseFrame {
  id: number;
  event: string;
  data: RunEvent;
}

function createDeferred<T = void>() {
  let resolve!: (value: T | PromiseLike<T>) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

async function waitFor(
  predicate: () => Promise<boolean> | boolean,
  timeoutMs = 8_000,
  intervalMs = 20,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise(resolve => setTimeout(resolve, intervalMs));
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for condition`);
}

async function startHttpServer(server: Server): Promise<string> {
  await new Promise<void>(resolve => {
    server.listen(0, '127.0.0.1', () => resolve());
  });
  const addr = server.address() as AddressInfo;
  return `http://127.0.0.1:${addr.port}`;
}

async function stopHttpServer(server: Server): Promise<void> {
  await new Promise<void>(resolve => {
    server.close(() => resolve());
  });
}

function parseSseBlock(block: string): ParsedSseFrame | null {
  const lines = block.split('\n').filter(line => line.length > 0 && !line.startsWith(':'));
  if (lines.length === 0) return null;
  let id = 0;
  let event = '';
  let dataRaw = '';
  for (const line of lines) {
    if (line.startsWith('id:')) id = Number.parseInt(line.slice(3).trim(), 10);
    else if (line.startsWith('event:')) event = line.slice(6).trim();
    else if (line.startsWith('data:')) dataRaw += line.slice(5).trim();
  }
  if (!dataRaw) return null;
  return { id, event, data: JSON.parse(dataRaw) as RunEvent };
}

async function collectSseEvents(url: string): Promise<ParsedSseFrame[]> {
  const res = await fetch(url);
  expect(res.status).toBe(200);
  const reader = res.body!.getReader();
  const decoder = new TextDecoder();
  const frames: ParsedSseFrame[] = [];
  let buffer = '';
  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });
      let sep = buffer.indexOf('\n\n');
      while (sep !== -1) {
        const frame = parseSseBlock(buffer.slice(0, sep));
        buffer = buffer.slice(sep + 2);
        if (frame) frames.push(frame);
        sep = buffer.indexOf('\n\n');
      }
    }
  } finally {
    reader.releaseLock();
  }
  return frames;
}

function makeDiagnosticReportText(rootCause: string): string {
  return JSON.stringify({
    rootCause,
    evidence: [
      { lineNumber: 42, excerpt: 'ERROR [db-pool] connection pool exhausted (active=50/50)' },
    ],
  });
}

function createReadLogsTool(): ToolDefinition {
  return {
    name: 'read_logs',
    description: 'Read diagnostic log lines',
    inputSchema: z.object({ keyword: z.string().min(1) }),
    execute: async ({ keyword }, ctx) => {
      ctx.recordObservedLogLines([42]);
      return {
        keyword,
        lines: [{ lineNumber: 42, text: 'ERROR [db-pool] connection pool exhausted (active=50/50)' }],
      };
    },
  };
}

function createTwoStepDiagnosticModel(
  rootCause: string,
  onFirstTurnMessages?: (runId: string, messages: readonly Message[]) => void,
): (ctx: { run: { runId: string } }) => LanguageModel {
  return ({ run }) => {
    let step = 0;
    return {
      generate: async ({ messages }) => {
        step += 1;
        if (step === 1) {
          onFirstTurnMessages?.(run.runId, messages);
          return {
            finishReason: 'tool_calls',
            toolCalls: [{ id: 'tc_tm_1', name: 'read_logs', arguments: { keyword: 'ERROR' } }],
            usage: { inputTokens: 80, outputTokens: 20, totalTokens: 100 },
          };
        }
        return {
          finishReason: 'stop',
          text: makeDiagnosticReportText(rootCause),
          usage: { inputTokens: 120, outputTokens: 40, totalTokens: 160 },
        };
      },
    };
  };
}

function spawnWorkerProcess(mode: string, workerId: string, envOverrides?: NodeJS.ProcessEnv): ChildProcess {
  return spawn(process.execPath, [VITE_NODE_ENTRY, WORKER_PROC_PATH, mode, DATABASE_URL, workerId], {
    cwd: WORKSPACE_ROOT,
    env: { ...process.env, ...envOverrides },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
}

async function waitForChildLine(child: ChildProcess, prefix: string, timeoutMs = 10_000): Promise<string> {
  return new Promise<string>((resolve, reject) => {
    let stdoutBuf = '';
    let stderrBuf = '';
    const timer = setTimeout(() => {
      cleanup();
      reject(new Error(`Timed out waiting for "${prefix}" from child. stderr=${stderrBuf}`));
    }, timeoutMs);

    const onStdout = (chunk: Buffer) => {
      stdoutBuf += chunk.toString('utf8');
      const lines = stdoutBuf.split('\n');
      stdoutBuf = lines.pop() ?? '';
      for (const line of lines) {
        if (line.startsWith(prefix)) {
          cleanup();
          resolve(line);
          return;
        }
      }
    };
    const onStderr = (chunk: Buffer) => {
      stderrBuf += chunk.toString('utf8');
    };
    const onExit = (code: number | null, signal: NodeJS.Signals | null) => {
      cleanup();
      reject(new Error(`Child exited before "${prefix}" (code=${code}, signal=${signal}). stderr=${stderrBuf}`));
    };
    const cleanup = () => {
      clearTimeout(timer);
      child.stdout?.off('data', onStdout);
      child.stderr?.off('data', onStderr);
      child.off('exit', onExit);
    };

    child.stdout?.on('data', onStdout);
    child.stderr?.on('data', onStderr);
    child.on('exit', onExit);
  });
}

describe('AC-5: Distributed Thread, Memory, Fencing & Self-Healing (real PG 16)', () => {
  let pool: Pool;
  const activeWorkers: WorkerRuntime[] = [];
  const activeServers: Server[] = [];
  const activeBuses: PgListenEventBus[] = [];
  const activeChildren: ChildProcess[] = [];

  beforeAll(async () => {
    pool = new Pool({ connectionString: DATABASE_URL });
    await ensureSchema(pool);
  });

  beforeEach(async () => {
    await truncateAllTables(pool);
  });

  afterEach(async () => {
    while (activeChildren.length > 0) {
      const child = activeChildren.pop()!;
      if (child.exitCode === null && child.signalCode === null) {
        child.kill('SIGKILL');
        await new Promise<void>(resolve => child.once('exit', () => resolve()));
      }
    }
    while (activeWorkers.length > 0) {
      await activeWorkers.pop()!.stop();
    }
    while (activeServers.length > 0) {
      await stopHttpServer(activeServers.pop()!);
    }
    while (activeBuses.length > 0) {
      await activeBuses.pop()!.close();
    }
  });

  afterAll(async () => {
    await pool.end();
  });

  async function startApiNode() {
    const runStore = new PgRunStore({ pool });
    const threadStore = new PgThreadStore({ pool });
    const memoryStore = new PgMemoryStore({ pool });
    const manager = new DistributedRunManager({ store: runStore });
    const bus = new PgListenEventBus({
      connectionString: DATABASE_URL,
      channels: ['run_events'],
    });
    await bus.start();
    activeBuses.push(bus);

    const server = createRunServer({
      store: runStore,
      manager,
      threadStore,
      memoryStore,
      eventBus: bus,
      sseFallbackPollMs: 100,
    });
    activeServers.push(server);
    const baseUrl = await startHttpServer(server);
    return { baseUrl, runStore, threadStore, memoryStore, manager };
  }

  async function startWorkerNode(options: {
    workerId: string;
    runStore?: PgRunStore;
    maxConcurrency?: number;
    modelFactory: (ctx: { run: { runId: string }; fence: RunFence; isRecovery: boolean }) => LanguageModel;
    leaseMs?: number;
    heartbeatIntervalMs?: number;
    maxHistoryTurns?: number;
    contextPolicy?: ContextPolicy;
    contextCompactor?: ContextCompactor;
    threadSummaryMode?: ThreadSummaryMode;
    onLeaseLost?: (err: LeaseLostError) => void;
    onError?: (err: Error) => void;
  }) {
    const runStore = options.runStore ?? new PgRunStore({ pool });
    const threadStore = new PgThreadStore({ pool });
    const memoryStore = new PgMemoryStore({ pool });
    const bus = new PgListenEventBus({
      connectionString: DATABASE_URL,
      channels: ['run_available', 'run_cancel'],
    });
    activeBuses.push(bus);

    const worker = new WorkerRuntime({
      workerId: options.workerId,
      store: runStore,
      threadStore,
      memoryStore,
      eventBus: bus,
      modelFactory: options.modelFactory,
      toolsFactory: () => [createReadLogsTool()],
      maxConcurrency: options.maxConcurrency ?? 2,
      leaseMs: options.leaseMs ?? 5_000,
      heartbeatIntervalMs: options.heartbeatIntervalMs ?? 500,
      reaperIntervalMs: 0,
      minBackoffMs: 25,
      maxBackoffMs: 80,
      maxHistoryTurns: options.maxHistoryTurns,
      contextPolicy: options.contextPolicy,
      contextCompactor: options.contextCompactor,
      threadSummaryMode: options.threadSummaryMode,
      onLeaseLost: options.onLeaseLost,
      onError: options.onError,
    });
    await worker.start();
    activeWorkers.push(worker);
    return { worker, runStore, threadStore, memoryStore };
  }

  it('AC-5.1: dual stateless APIs and multi-workers share thread history, episodic memory, SSE events, and async rolling summary', async () => {
    const api1 = await startApiNode();
    const api2 = await startApiNode();
    const seenMessages = new Map<string, readonly Message[]>();
    const workerErrors: Error[] = [];

    const compactor: ContextCompactor = {
      compact: async ({ droppedMessages }) => ({
        summary: `Compacted ${droppedMessages.length} messages across earlier turns`,
        compactedTokens: droppedMessages.length * 10,
      }),
    };

    const modelFactory = createTwoStepDiagnosticModel(
      'DB connection pool exhausted during checkout spike',
      (runId, messages) => {
        seenMessages.set(runId, messages);
      },
    );

    const w1 = await startWorkerNode({
      workerId: 'w-ac51-1',
      modelFactory,
      maxHistoryTurns: 1,
      contextCompactor: compactor,
      onError: err => workerErrors.push(err),
    });
    const w2 = await startWorkerNode({
      workerId: 'w-ac51-2',
      modelFactory,
      maxHistoryTurns: 1,
      contextCompactor: compactor,
      onError: err => workerErrors.push(err),
    });

    // API-1 creates thread and starts Turn 1
    const createRes = await fetch(`${api1.baseUrl}/threads`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ resourceId: 'res_ac51', title: 'Checkout DB incident' }),
    });
    expect(createRes.status).toBe(201);
    const { thread } = (await createRes.json()) as { thread: { threadId: string } };

    const t1Res = await fetch(`${api1.baseUrl}/threads/${thread.threadId}/runs`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'Diagnose checkout DB connection pool spike' }),
    });
    expect(t1Res.status).toBe(202);
    const t1 = (await t1Res.json()) as { runId: string; turnSeq: number };
    expect(t1.turnSeq).toBe(1);

    // API-2 streams SSE events for Turn 1
    const t1Events = await collectSseEvents(`${api2.baseUrl}/runs/${t1.runId}/events`);
    const t1Types = t1Events.map(f => f.event);
    expect(t1Types).toContain('memory.recalled');
    expect(t1Types).toContain('context.assembled');
    expect(t1Types).toContain('memory.stored');
    expect(t1Types[t1Types.length - 1]).toBe('run.completed');

    // API-2 verifies Turn 1 history and searchable episodic memory
    const runsView1 = await (await fetch(`${api2.baseUrl}/threads/${thread.threadId}/runs`)).json() as {
      turns: Array<{ runId: string; status: string }>;
    };
    expect(runsView1.turns).toHaveLength(1);
    expect(runsView1.turns[0]).toMatchObject({ runId: t1.runId, status: 'completed' });

    const memSearch = await (
      await fetch(`${api2.baseUrl}/memories/search`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          resourceId: 'res_ac51',
          query: 'checkout DB connection pool exhausted',
          topK: 5,
        }),
      })
    ).json() as { hits: Array<{ record: { sourceRunId?: string } }> };
    expect(memSearch.hits[0]?.record.sourceRunId).toBe(t1.runId);

    // API-1 submits Turn 2 -> inherits Turn 1 history + recalled memory and triggers async rolling summary
    const t2Res = await fetch(`${api1.baseUrl}/threads/${thread.threadId}/runs`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'Check follow-up on checkout DB connection pool' }),
    });
    expect(t2Res.status).toBe(202);
    const t2 = (await t2Res.json()) as { runId: string; turnSeq: number };
    expect(t2.turnSeq).toBe(2);

    const t2Events = await collectSseEvents(`${api2.baseUrl}/runs/${t2.runId}/events`);
    const recalledFrame = t2Events.find(f => f.event === 'memory.recalled');
    expect(recalledFrame?.data.payload.hitCount).toBeGreaterThanOrEqual(1);
    const assembledFrame = t2Events.find(f => f.event === 'context.assembled');
    expect(assembledFrame?.data.payload.historyTurnCount).toBe(1);
    expect(t2Events.map(f => f.event)).toContain('memory.stored');

    const t2Msgs = seenMessages.get(t2.runId) ?? [];
    const serializedT2 = JSON.stringify(t2Msgs);
    expect(serializedT2).toContain('Diagnose checkout DB connection pool spike');
    expect(serializedT2).toContain('DB connection pool exhausted during checkout spike');

    // Wait for async rolling summary to settle cleanly before stopping workers
    await waitFor(async () => {
      const current = await api2.threadStore.getThread(thread.threadId);
      return (
        current !== undefined &&
        current.summaryStatus === 'idle' &&
        current.summaryThroughTurnSeq >= 1 &&
        Boolean(current.summaryText)
      );
    });

    await w1.worker.stop();
    await w2.worker.stop();
    expect(workerErrors).toEqual([]);
  });

  it('AC-5.2: concurrent POST /threads/:id/runs across API-1 and API-2 returns exactly one 202 and one 409 with zero orphan runs', async () => {
    const api1 = await startApiNode();
    const api2 = await startApiNode();

    const createRes = await fetch(`${api1.baseUrl}/threads`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ resourceId: 'res_ac52' }),
    });
    const { thread } = (await createRes.json()) as { thread: { threadId: string } };

    const [r1, r2] = await Promise.all([
      fetch(`${api1.baseUrl}/threads/${thread.threadId}/runs`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ userPrompt: 'concurrent A' }),
      }),
      fetch(`${api2.baseUrl}/threads/${thread.threadId}/runs`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ userPrompt: 'concurrent B' }),
      }),
    ]);

    const statuses = [r1.status, r2.status].sort();
    expect(statuses).toEqual([202, 409]);

    const winnerBody = (await (r1.status === 202 ? r1 : r2).json()) as { runId: string };
    const loserBody = (await (r1.status === 409 ? r1 : r2).json()) as {
      error: string;
      activeRunId: string;
    };
    expect(loserBody).toEqual({
      error: `Thread "${thread.threadId}" already has an active run "${winnerBody.runId}"`,
      activeRunId: winnerBody.runId,
    });

    const runCount = await pool.query<{ cnt: string }>(`SELECT COUNT(*)::text AS cnt FROM runs`);
    const turnCount = await pool.query<{ cnt: string }>(
      `SELECT COUNT(*)::text AS cnt FROM thread_turns`,
    );
    expect(Number(runCount.rows[0]!.cnt)).toBe(1);
    expect(Number(turnCount.rows[0]!.cnt)).toBe(1);
  });

  it('AC-5.3: fences stale Worker-1 writes across thread_turns/memory_items/run_compactions and Worker-2 persists exactly 1 memory', async () => {
    const api1 = await startApiNode();
    const worker1Entered = createDeferred<RunFence>();
    const releaseWorker1 = createDeferred();
    const worker1LeaseLost = createDeferred<LeaseLostError>();

    await startWorkerNode({
      workerId: 'w-zombie-1',
      maxConcurrency: 1,
      leaseMs: 1_500,
      heartbeatIntervalMs: 5_000,
      onLeaseLost: err => worker1LeaseLost.resolve(err),
      modelFactory: ({ fence }) => ({
        generate: async () => {
          worker1Entered.resolve(fence);
          await releaseWorker1.promise;
          return {
            finishReason: 'stop',
            text: makeDiagnosticReportText('Stale Worker-1 output should be fenced'),
            usage: { inputTokens: 10, outputTokens: 10, totalTokens: 20 },
          };
        },
      }),
    });

    const createRes = await fetch(`${api1.baseUrl}/threads`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ resourceId: 'res_ac53' }),
    });
    const { thread } = (await createRes.json()) as { thread: { threadId: string } };

    const submitRes = await fetch(`${api1.baseUrl}/threads/${thread.threadId}/runs`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'Check pool exhaustion under takeover' }),
    });
    expect(submitRes.status).toBe(202);
    const { runId } = (await submitRes.json()) as { runId: string };

    const staleFence = await worker1Entered.promise;
    expect(staleFence.fencingToken).toBe(1);

    // Expire Worker-1 lease so Worker-2 claims run with fencing_token = 2
    await pool.query(
      `UPDATE runs SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE run_id = $1`,
      [runId],
    );

    await startWorkerNode({
      workerId: 'w-takeover-2',
      modelFactory: createTwoStepDiagnosticModel('Authoritative Worker-2 root cause'),
    });

    // Wait for Worker-2 to complete cleanly
    await waitFor(async () => {
      const latest = await api1.runStore.getRun(runId);
      return latest?.status === 'completed';
    });

    const afterTakeover = await api1.runStore.getRun(runId);
    expect(afterTakeover?.fencingToken).toBe(2);

    // Verify stale fence is rejected across all 3 child tables with zero dirty writes
    await expect(
      api1.threadStore.completeTurn(
        { runId, status: 'failed', assistantSummary: 'stale overwrite' },
        staleFence,
      ),
    ).rejects.toBeInstanceOf(LeaseLostError);

    await expect(
      api1.threadStore.saveRunCompaction(
        runId,
        { compactedThroughMsgIndex: 2, summary: 'stale compaction' },
        staleFence,
      ),
    ).rejects.toBeInstanceOf(LeaseLostError);

    await expect(
      api1.memoryStore.upsertMemory(
        {
          resourceId: 'res_ac53',
          threadId: thread.threadId,
          sourceRunId: runId,
          kind: 'episodic',
          content: 'stale memory write',
          idempotencyKey: `mem:${runId}:stale`,
        },
        staleFence,
      ),
    ).rejects.toBeInstanceOf(LeaseLostError);

    releaseWorker1.resolve();
    const lostErr = await worker1LeaseLost.promise;
    expect(lostErr).toBeInstanceOf(LeaseLostError);

    const memRes = await pool.query<{ idempotency_key: string; content: string }>(
      `SELECT idempotency_key, content FROM memory_items WHERE resource_id = 'res_ac53'`,
    );
    expect(memRes.rows).toHaveLength(1);
    expect(memRes.rows[0]!.idempotency_key).toBe(`mem:${runId}:report`);
    expect(memRes.rows[0]!.content).toContain('Authoritative Worker-2 root cause');
    expect(await api1.threadStore.getRunCompaction(runId)).toBeUndefined();
    expect((await api1.threadStore.getThread(thread.threadId))?.activeRunId).toBeUndefined();
    expect((await api1.threadStore.listTurns(thread.threadId))[0]?.status).toBe('completed');
  });

  it('AC-5.4: auto-heals thread after real child SIGKILL + Reaper failure for both next run submission and archive', async () => {
    const api1 = await startApiNode();

    const createRes = await fetch(`${api1.baseUrl}/threads`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ resourceId: 'res_ac54' }),
    });
    const { thread } = (await createRes.json()) as { thread: { threadId: string } };

    // Turn 1 with maxAttempts=1 stalls in child worker and gets killed by real OS SIGKILL
    const child1 = spawnWorkerProcess('stall-step2', 'w-kill-1', { LEASE_MS: '1500' });
    activeChildren.push(child1);

    const t1Res = await fetch(`${api1.baseUrl}/threads/${thread.threadId}/runs`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'Will be killed in step 2', maxAttempts: 1 }),
    });
    expect(t1Res.status).toBe(202);
    const t1 = (await t1Res.json()) as { runId: string };

    await waitForChildLine(child1, `STEP1_CHECKPOINTED:${t1.runId}:`);
    child1.kill('SIGKILL');
    await new Promise<void>(resolve => child1.once('exit', () => resolve()));

    // Reaper marks expired maxAttempts=1 run as failed (without calling completeTurn)
    await pool.query(
      `UPDATE runs SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE run_id = $1`,
      [t1.runId],
    );
    const reaped1 = await api1.runStore.reapExpiredRuns();
    expect(reaped1.failedRunIds).toContain(t1.runId);
    expect((await api1.threadStore.getThread(thread.threadId))?.activeRunId).toBe(t1.runId);

    // Submitting Turn 2 must self-heal Turn 1 and return 202
    const t2Res = await fetch(`${api1.baseUrl}/threads/${thread.threadId}/runs`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'Recovered turn 2', maxAttempts: 1 }),
    });
    expect(t2Res.status).toBe(202);
    const t2 = (await t2Res.json()) as { runId: string; turnSeq: number };
    expect(t2.turnSeq).toBe(2);

    const turnsAfterHeal = await api1.threadStore.listTurns(thread.threadId);
    expect(turnsAfterHeal[0]).toMatchObject({ runId: t1.runId, status: 'failed' });

    // Kill Turn 2 as well, reap to failed, then verify archiveThread self-heals cleanly
    const child2 = spawnWorkerProcess('stall-step2', 'w-kill-2', { LEASE_MS: '1500' });
    activeChildren.push(child2);
    await waitForChildLine(child2, `STEP1_CHECKPOINTED:${t2.runId}:`);
    child2.kill('SIGKILL');
    await new Promise<void>(resolve => child2.once('exit', () => resolve()));

    await pool.query(
      `UPDATE runs SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE run_id = $1`,
      [t2.runId],
    );
    const reaped2 = await api1.runStore.reapExpiredRuns();
    expect(reaped2.failedRunIds).toContain(t2.runId);

    const archRes = await fetch(`${api1.baseUrl}/threads/${thread.threadId}/archive`, {
      method: 'POST',
    });
    expect(archRes.status).toBe(200);
    const archBody = (await archRes.json()) as {
      changed: boolean;
      thread: { status: string; activeRunId?: string };
    };
    expect(archBody.changed).toBe(true);
    expect(archBody.thread.status).toBe('archived');
    expect(archBody.thread.activeRunId).toBeUndefined();

    const turnsFinal = await api1.threadStore.listTurns(thread.threadId);
    expect(turnsFinal.map(t => t.status)).toEqual(['failed', 'failed']);
  });

  it('Fail-Closed: converges run and turn to failed immediately when finalizeRunThreadAndMemory throws non-lease error', async () => {
    const api1 = await startApiNode();
    const workerErrors: Error[] = [];
    await startWorkerNode({
      workerId: 'w-fail-closed',
      maxHistoryTurns: 1,
      modelFactory: createTwoStepDiagnosticModel('Pool exhausted'),
      onError: err => workerErrors.push(err),
    });

    const { thread } = (await (
      await fetch(`${api1.baseUrl}/threads`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ resourceId: 'res_fc' }),
      })
    ).json()) as { thread: { threadId: string } };

    // Turn 1 succeeds (1 <= maxHistoryTurns=1)
    const t1 = (await (
      await fetch(`${api1.baseUrl}/threads/${thread.threadId}/runs`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ userPrompt: 'Turn 1 ok' }),
      })
    ).json()) as { runId: string };
    await waitFor(async () => (await api1.runStore.getRun(t1.runId))?.status === 'completed');

    // Turn 2 exceeds maxHistoryTurns without compactor -> must immediately fail closed
    const t2 = (await (
      await fetch(`${api1.baseUrl}/threads/${thread.threadId}/runs`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ userPrompt: 'Turn 2 missing compactor' }),
      })
    ).json()) as { runId: string };

    await waitFor(async () => (await api1.runStore.getRun(t2.runId))?.status === 'failed', 4_000);
    const failedRun = await api1.runStore.getRun(t2.runId);
    expect(failedRun?.errorMessage).toContain(MISSING_THREAD_COMPACTOR_ERROR);
    expect((await api1.threadStore.getThread(thread.threadId))?.activeRunId).toBeUndefined();
    const turns = await api1.threadStore.listTurns(thread.threadId);
    expect(turns[1]?.status).toBe('failed');
    expect(workerErrors.some(e => e.message.includes(MISSING_THREAD_COMPACTOR_ERROR))).toBe(true);
  });

  it('persists fenced run_compactions during execution and reuses initialCompactionState on recovery without re-recalling memories', async () => {
    const api1 = await startApiNode();
    const w1Stalled = createDeferred<string>();
    const w1Release = createDeferred();
    const workerErrors: Error[] = [];
    let recoveredSawSummary = false;

    const compactor: ContextCompactor = {
      compact: async () => ({
        summary: 'Persisted run compaction summary marker',
        compactedTokens: 12,
      }),
    };
    const contextPolicy: ContextPolicy = {
      maxContextTokens: 240,
      compactionMode: 'sync',
      preserveRecentGroups: 1,
      maxSummaryChars: 400,
    };

    const { thread } = (await (
      await fetch(`${api1.baseUrl}/threads`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ resourceId: 'res_compact' }),
      })
    ).json()) as { thread: { threadId: string } };

    // Seed a searchable memory to verify recovery skips memory.recalled
    await api1.memoryStore.upsertMemory({
      resourceId: 'res_compact',
      kind: 'semantic',
      content: 'Long diagnostic context about connection pool timeout errors',
    });

    await startWorkerNode({
      workerId: 'w-compact-1',
      maxConcurrency: 1,
      contextPolicy,
      contextCompactor: compactor,
      onError: err => workerErrors.push(err),
      modelFactory: ({ run }) => {
        let step = 0;
        return {
          generate: async () => {
            step += 1;
            if (step === 1 || step === 2) {
              return {
                finishReason: 'tool_calls',
                toolCalls: [
                  {
                    id: `tc_c${step}`,
                    name: 'read_logs',
                    arguments: { keyword: `ERR_${step}_${'k'.repeat(160)}` },
                  },
                ],
                usage: { inputTokens: 60, outputTokens: 20, totalTokens: 80 },
              };
            }
            w1Stalled.resolve(run.runId);
            await w1Release.promise;
            return {
              finishReason: 'stop',
              text: makeDiagnosticReportText('stale'),
              usage: { inputTokens: 10, outputTokens: 10, totalTokens: 20 },
            };
          },
        };
      },
    });

    const submitted = (await (
      await fetch(`${api1.baseUrl}/threads/${thread.threadId}/runs`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ userPrompt: 'Check connection pool timeout errors' }),
      })
    ).json()) as { runId: string };

    try {
      await w1Stalled.promise;
      const savedCompaction = await api1.threadStore.getRunCompaction(submitted.runId);
      expect(savedCompaction?.summary).toBe('Persisted run compaction summary marker');
      expect(savedCompaction?.compactedThroughMsgIndex).toBeGreaterThanOrEqual(1);

      // Expire Worker-1 lease and let Worker-2 recover with initialCompactionState
      await pool.query(
        `UPDATE runs SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE run_id = $1`,
        [submitted.runId],
      );
      await startWorkerNode({
        workerId: 'w-compact-2',
        contextPolicy,
        contextCompactor: compactor,
        onError: err => workerErrors.push(err),
        modelFactory: () => ({
          generate: async ({ messages }) => {
            recoveredSawSummary = JSON.stringify(messages).includes(
              'Persisted run compaction summary marker',
            );
            return {
              finishReason: 'stop',
              text: makeDiagnosticReportText('Recovered with compaction'),
              usage: { inputTokens: 50, outputTokens: 20, totalTokens: 70 },
            };
          },
        }),
      });

      await waitFor(
        async () => (await api1.runStore.getRun(submitted.runId))?.status === 'completed',
      );
    } finally {
      w1Release.resolve();
    }
    expect(workerErrors).toEqual([]);
    expect(recoveredSawSummary).toBe(true);
    const events = await api1.runStore.listEventsAfter(submitted.runId, 0);
    // Exactly 1 memory.recalled from initial attempt; recovery must not re-recall
    expect(events.filter(e => e.type === 'memory.recalled')).toHaveLength(1);
  });

  it('backfills thread_turn from completed to cancelled on concurrent cancelling race and clears active_run_id', async () => {
    const api1 = await startApiNode();
    const raceStore = new PgRunStore({ pool });
    const origTransition = raceStore.transitionRunWithEvent.bind(raceStore);
    let injectedCancel = false;
    raceStore.transitionRunWithEvent = async params => {
      if (!injectedCancel && params.to === 'completed') {
        injectedCancel = true;
        await pool.query(`UPDATE runs SET status = 'cancelling' WHERE run_id = $1`, [params.runId]);
      }
      return origTransition(params);
    };

    await startWorkerNode({
      workerId: 'w-cancel-race',
      runStore: raceStore,
      modelFactory: createTwoStepDiagnosticModel('Completed before cancel race'),
    });

    const { thread } = (await (
      await fetch(`${api1.baseUrl}/threads`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ resourceId: 'res_cancel_race' }),
      })
    ).json()) as { thread: { threadId: string } };

    const submitted = (await (
      await fetch(`${api1.baseUrl}/threads/${thread.threadId}/runs`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ userPrompt: 'Race with cancelling' }),
      })
    ).json()) as { runId: string };

    await waitFor(async () => (await api1.runStore.getRun(submitted.runId))?.status === 'cancelled');
    expect(injectedCancel).toBe(true);
    expect((await api1.threadStore.getThread(thread.threadId))?.activeRunId).toBeUndefined();
    expect((await api1.threadStore.listTurns(thread.threadId))[0]?.status).toBe('cancelled');
  });

  it('WorkerRuntime.stop() aborts and drains an in-flight async rolling summary without errors', async () => {
    const api1 = await startApiNode();
    const compactionStarted = createDeferred();
    const compactionAborted = createDeferred();
    const workerErrors: Error[] = [];

    const slowCompactor: ContextCompactor = {
      compact: async ({ abortSignal }) => {
        compactionStarted.resolve();
        await new Promise<void>((_, reject) => {
          const onAbort = () => {
            compactionAborted.resolve();
            reject(abortSignal?.reason ?? new Error('Aborted'));
          };
          if (abortSignal?.aborted) {
            onAbort();
            return;
          }
          abortSignal?.addEventListener('abort', onAbort, { once: true });
        });
        throw new Error('unreachable');
      },
    };

    const w = await startWorkerNode({
      workerId: 'w-drain-summary',
      maxHistoryTurns: 1,
      contextCompactor: slowCompactor,
      modelFactory: createTwoStepDiagnosticModel('Done'),
      onError: err => {
        if (!isAbortError(err)) workerErrors.push(err);
      },
    });

    const { thread } = (await (
      await fetch(`${api1.baseUrl}/threads`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ resourceId: 'res_drain_sum' }),
      })
    ).json()) as { thread: { threadId: string } };

    for (const prompt of ['turn 1', 'turn 2']) {
      const sub = (await (
        await fetch(`${api1.baseUrl}/threads/${thread.threadId}/runs`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ userPrompt: prompt }),
        })
      ).json()) as { runId: string };
      await waitFor(async () => (await api1.runStore.getRun(sub.runId))?.status === 'completed');
    }

    await compactionStarted.promise;
    await w.worker.stop();
    await compactionAborted.promise;

    expect(workerErrors).toEqual([]);
    const afterStop = await api1.threadStore.getThread(thread.threadId);
    expect(afterStop?.summaryThroughTurnSeq).toBe(0);
  });
});
