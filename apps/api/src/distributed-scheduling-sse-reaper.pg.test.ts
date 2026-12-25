import { spawn, type ChildProcess } from 'node:child_process';
import type { Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { Pool } from 'pg';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { z } from 'zod';
import {
  ScriptedMockModel,
  type LanguageModel,
  type ToolDefinition,
} from '@agent-infra/core';
import { ensureSchema, truncateAllTables } from './db/schema.js';
import { PgRunStore } from './db/pg-run-store.js';
import { DistributedRunManager } from './distributed/distributed-run-manager.js';
import { PgListenEventBus } from './distributed/event-bus.js';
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

function sleep(ms: number): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, ms));
}

async function waitForCondition(
  predicate: () => Promise<boolean> | boolean,
  timeoutMs = 10_000,
  intervalMs = 25,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await sleep(intervalMs);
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

async function collectSseEvents(
  url: string,
  options?: {
    headers?: Record<string, string>;
    stopAfterCount?: number;
  },
): Promise<ParsedSseFrame[]> {
  const controller = new AbortController();
  const res = await fetch(url, {
    headers: options?.headers,
    signal: controller.signal,
  });
  expect(res.status).toBe(200);
  expect(res.headers.get('content-type')).toContain('text/event-stream');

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
        if (frame) {
          frames.push(frame);
          if (options?.stopAfterCount && frames.length >= options.stopAfterCount) {
            controller.abort();
            return frames;
          }
        }
        sep = buffer.indexOf('\n\n');
      }
    }
  } catch (err) {
    if (!(err instanceof Error && err.name === 'AbortError')) {
      throw err;
    }
  } finally {
    reader.releaseLock();
  }

  return frames;
}

function createTwoStepModel(): LanguageModel {
  return new ScriptedMockModel([
    {
      finishReason: 'tool_calls',
      toolCalls: [{ id: 'tc_1', name: 'read_logs', arguments: { keyword: 'ERROR' } }],
      usage: { inputTokens: 100, outputTokens: 25, totalTokens: 125 },
    },
    {
      finishReason: 'stop',
      text: JSON.stringify({
        rootCause: 'DB connection pool exhausted (50/50), causing checkout timeouts.',
        evidence: [
          { lineNumber: 42, excerpt: 'ERROR [db-pool] connection pool exhausted (active=50/50)' },
          { lineNumber: 44, excerpt: 'ERROR [api] checkout request timed out after 5000ms' },
        ],
      }),
      usage: { inputTokens: 180, outputTokens: 55, totalTokens: 235 },
    },
  ]);
}

function createReadLogsTool(options?: {
  gate?: Promise<void>;
  onStart?: (runId: string) => void;
}): ToolDefinition {
  return {
    name: 'read_logs',
    description: 'Read diagnostic log lines',
    inputSchema: z.object({ keyword: z.string().min(1) }),
    execute: async ({ keyword }, ctx) => {
      options?.onStart?.(ctx.runId);
      if (options?.gate) {
        await Promise.race([
          options.gate,
          new Promise<void>((_, reject) => {
            if (ctx.abortSignal?.aborted) {
              reject(new Error('Aborted'));
              return;
            }
            ctx.abortSignal?.addEventListener('abort', () => reject(new Error('Aborted')), {
              once: true,
            });
          }),
        ]);
      }
      ctx.recordObservedLogLines([42, 44]);
      return {
        keyword,
        lines: [
          { lineNumber: 42, text: 'ERROR [db-pool] connection pool exhausted (active=50/50)' },
          { lineNumber: 44, text: 'ERROR [api] checkout request timed out after 5000ms' },
        ],
      };
    },
  };
}

function waitForStdoutMatch(
  child: ChildProcess,
  pattern: RegExp,
  timeoutMs = 15_000,
): Promise<RegExpExecArray> {
  return new Promise((resolve, reject) => {
    let stdoutBuf = '';
    let stderrBuf = '';
    const onStdout = (chunk: Buffer) => {
      stdoutBuf += chunk.toString();
      const match = pattern.exec(stdoutBuf);
      if (match) {
        cleanup();
        resolve(match);
      }
    };
    const onStderr = (chunk: Buffer) => {
      stderrBuf += chunk.toString();
    };
    const onExit = (code: number | null, signal: NodeJS.Signals | null) => {
      cleanup();
      reject(
        new Error(
          `Child exited (code=${code}, signal=${signal}) before matching ${pattern}. stdout=${stdoutBuf} stderr=${stderrBuf}`,
        ),
      );
    };
    const timer = setTimeout(() => {
      cleanup();
      reject(
        new Error(
          `Timed out (${timeoutMs}ms) waiting for ${pattern}. stdout=${stdoutBuf} stderr=${stderrBuf}`,
        ),
      );
    }, timeoutMs);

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

describe('Module 4 Acceptance (Part 2): Cross-Node SSE, Reaper & Graceful Shutdown', () => {
  let pool: Pool;
  const openServers: Server[] = [];
  const openWorkers: WorkerRuntime[] = [];
  const openBuses: PgListenEventBus[] = [];
  const spawnedChildren: ChildProcess[] = [];

  beforeAll(async () => {
    pool = new Pool({ connectionString: DATABASE_URL });
    await ensureSchema(pool);
  });

  beforeEach(async () => {
    await truncateAllTables(pool);
  });

  afterEach(async () => {
    while (openWorkers.length > 0) {
      const w = openWorkers.pop()!;
      await w.stop();
    }
    while (openServers.length > 0) {
      const s = openServers.pop()!;
      await stopHttpServer(s);
    }
    while (openBuses.length > 0) {
      const b = openBuses.pop()!;
      await b.close();
    }
    while (spawnedChildren.length > 0) {
      const child = spawnedChildren.pop()!;
      if (child.exitCode === null && child.signalCode === null) {
        child.kill('SIGKILL');
        await new Promise<void>(resolve => {
          child.once('exit', () => resolve());
          setTimeout(resolve, 1_000);
        });
      }
    }
  });

  afterAll(async () => {
    await pool.end();
  });

  it('AC-5: streams cross-node SSE across 2 stateless API servers (API-1 submit / API-2 SSE), cancels cross-node, and resumes via Last-Event-ID on API-1 with zero gaps or duplicates', async () => {
    // Boot API-1 and API-2 on separate ports with independent PgListenEventBus instances
    const storeApi1 = new PgRunStore({ pool });
    const busApi1 = new PgListenEventBus({
      connectionString: DATABASE_URL,
      channels: ['run_events'],
    });
    await busApi1.start();
    openBuses.push(busApi1);
    const serverApi1 = createRunServer({
      store: storeApi1,
      manager: new DistributedRunManager({ store: storeApi1 }),
      eventBus: busApi1,
      heartbeatMs: 0,
      sseFallbackPollMs: 500,
    });
    openServers.push(serverApi1);
    const api1Url = await startHttpServer(serverApi1);

    const storeApi2 = new PgRunStore({ pool });
    const busApi2 = new PgListenEventBus({
      connectionString: DATABASE_URL,
      channels: ['run_events'],
    });
    await busApi2.start();
    openBuses.push(busApi2);
    const serverApi2 = createRunServer({
      store: storeApi2,
      manager: new DistributedRunManager({ store: storeApi2 }),
      eventBus: busApi2,
      heartbeatMs: 0,
      sseFallbackPollMs: 500,
    });
    openServers.push(serverApi2);
    const api2Url = await startHttpServer(serverApi2);

    // Boot Worker connected via its own PgListenEventBus
    const storeWorker = new PgRunStore({ pool });
    const busWorker = new PgListenEventBus({
      connectionString: DATABASE_URL,
      channels: ['run_available', 'run_cancel'],
    });
    openBuses.push(busWorker);

    const gatesByPrompt = new Map<string, ReturnType<typeof createDeferred<void>>>();
    const cancelGate = createDeferred<void>();
    const reconnectGate = createDeferred<void>();
    gatesByPrompt.set('cross-node-cancel', cancelGate);
    gatesByPrompt.set('cross-node-reconnect', reconnectGate);

    const worker = new WorkerRuntime({
      workerId: 'cluster-worker-1',
      store: storeWorker,
      eventBus: busWorker,
      maxConcurrency: 2,
      leaseMs: 5_000,
      reaperIntervalMs: 0,
      minBackoffMs: 30,
      maxBackoffMs: 150,
      modelFactory: () => createTwoStepModel(),
      toolsFactory: ({ run }) => [
        createReadLogsTool({
          gate: gatesByPrompt.get(run.userPrompt)?.promise,
        }),
      ],
    });
    openWorkers.push(worker);
    await worker.start();

    // 5a: POST /runs on API-1 -> GET /runs/:id/events SSE on API-2
    const submit1 = await fetch(`${api1Url}/runs`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'cross-node-happy' }),
    });
    expect(submit1.status).toBe(202);
    const { runId: runId1 } = (await submit1.json()) as { runId: string };

    const frames1 = await collectSseEvents(`${api2Url}/runs/${runId1}/events`);
    expect(frames1.map(f => f.id)).toEqual(Array.from({ length: frames1.length }, (_, i) => i + 1));
    expect(frames1[0]?.event).toBe('run.queued');
    expect(frames1.some(f => f.event === 'run.started')).toBe(true);
    expect(frames1.some(f => f.event === 'tool.finished')).toBe(true);
    expect(frames1[frames1.length - 1]?.event).toBe('run.completed');

    // 5b: Cross-node POST /runs/:id/cancel on API-1 aborts Worker & delivers run.cancelled over API-2 SSE
    const submit2 = await fetch(`${api1Url}/runs`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'cross-node-cancel' }),
    });
    expect(submit2.status).toBe(202);
    const { runId: runId2 } = (await submit2.json()) as { runId: string };

    const sseCancelPromise = collectSseEvents(`${api2Url}/runs/${runId2}/events`);
    await waitForCondition(async () => {
      const evs = await storeApi2.listEventsAfter(runId2, 0);
      return evs.some(e => e.type === 'tool.started');
    });

    const cancelRes = await fetch(`${api1Url}/runs/${runId2}/cancel`, { method: 'POST' });
    expect(cancelRes.status).toBe(200);
    const cancelBody = (await cancelRes.json()) as {
      status: string;
      changed: boolean;
      alreadyTerminal: boolean;
    };
    expect(cancelBody.status).toBe('cancelling');
    expect(cancelBody.changed).toBe(true);
    expect(cancelBody.alreadyTerminal).toBe(false);

    const cancelFrames = await sseCancelPromise;
    expect(cancelFrames.map(f => f.id)).toEqual(
      Array.from({ length: cancelFrames.length }, (_, i) => i + 1),
    );
    expect(cancelFrames.some(f => f.event === 'run.cancelling')).toBe(true);
    expect(cancelFrames[cancelFrames.length - 1]?.event).toBe('run.cancelled');
    expect((await storeApi1.getRun(runId2))?.status).toBe('cancelled');

    // 5c: Drop API-2 SSE mid-stream and reconnect to API-1 with Last-Event-ID -> zero gaps, zero duplicates
    const submit3 = await fetch(`${api1Url}/runs`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'cross-node-reconnect' }),
    });
    expect(submit3.status).toBe(202);
    const { runId: runId3 } = (await submit3.json()) as { runId: string };

    const part1 = await collectSseEvents(`${api2Url}/runs/${runId3}/events`, {
      stopAfterCount: 3,
    });
    expect(part1.map(f => f.id)).toEqual([1, 2, 3]);

    // While disconnected, let Worker complete the run
    reconnectGate.resolve();
    await waitForCondition(async () => (await storeApi1.getRun(runId3))?.status === 'completed');

    // Reconnect to API-1 (the OTHER API server!) using Last-Event-ID: 3
    const part2 = await collectSseEvents(`${api1Url}/runs/${runId3}/events`, {
      headers: { 'Last-Event-ID': '3' },
    });

    const combined = [...part1, ...part2];
    expect(combined.map(f => f.id)).toEqual(
      Array.from({ length: combined.length }, (_, i) => i + 1),
    );
    expect(combined[combined.length - 1]?.event).toBe('run.completed');
  }, 15_000);

  it('AC-6: reaps poison pills & SIGKILL-orphaned cancelling runs, and handles both SIGTERM drain and grace-timeout lease release + immediate reclaim', async () => {
    const store = new PgRunStore({ pool });
    const manager = new DistributedRunManager({ store });

    // 6a: Poison pill (maxAttempts=2, lease expired twice -> Reaper transitions to failed + emits run.failed)
    const poisonRun = await manager.createRun({
      userPrompt: 'Poison pill test',
      maxAttempts: 2,
    });

    const attempt1 = await store.claimNextRun({ workerId: 'poison-w1', leaseMs: 1_000 });
    expect(attempt1?.run.runId).toBe(poisonRun.runId);
    expect(attempt1?.run.attemptCount).toBe(1);
    await pool.query(
      `UPDATE runs SET lease_expires_at = clock_timestamp() - interval '2 seconds' WHERE run_id = $1`,
      [poisonRun.runId],
    );

    const attempt2 = await store.claimNextRun({ workerId: 'poison-w2', leaseMs: 1_000 });
    expect(attempt2?.run.runId).toBe(poisonRun.runId);
    expect(attempt2?.run.attemptCount).toBe(2);
    await pool.query(
      `UPDATE runs SET lease_expires_at = clock_timestamp() - interval '2 seconds' WHERE run_id = $1`,
      [poisonRun.runId],
    );

    // Should NOT be claimable anymore because attempt_count >= max_attempts
    const attempt3 = await store.claimNextRun({ workerId: 'poison-w3', leaseMs: 1_000 });
    expect(attempt3).toBeNull();

    const reapPoison = await store.reapExpiredRuns();
    expect(reapPoison.failedRunIds).toEqual([poisonRun.runId]);
    const failedRun = await store.getRun(poisonRun.runId);
    expect(failedRun?.status).toBe('failed');
    expect(failedRun?.stopReason).toBe('error');
    expect(failedRun?.leaseExpiresAt).toBeUndefined();
    const poisonEvents = await store.listEventsAfter(poisonRun.runId, 0);
    expect(poisonEvents[poisonEvents.length - 1]?.type).toBe('run.failed');

    // 6b: Orphaned cancelling run whose real child-process Worker gets SIGKILLed -> Reaper transitions to cancelled
    const orphanRun = await manager.createRun({
      userPrompt: 'Orphaned cancelling SIGKILL test',
      maxAttempts: 3,
    });

    const killChild = spawn(
      process.execPath,
      [VITE_NODE_ENTRY, WORKER_PROC_PATH, 'stall-cancelling', DATABASE_URL, 'worker-cancel-kill'],
      {
        cwd: WORKSPACE_ROOT,
        env: { ...process.env, LEASE_MS: '600', HEARTBEAT_MS: '200' },
        stdio: ['ignore', 'pipe', 'pipe'],
      },
    );
    spawnedChildren.push(killChild);

    await waitForStdoutMatch(
      killChild,
      new RegExp(`CLAIMED:${orphanRun.runId}:1`),
      15_000,
    );

    const cancelRes = await manager.cancelRun(orphanRun.runId);
    expect(cancelRes?.run.status).toBe('cancelling');
    expect(cancelRes?.changed).toBe(true);

    const killExit = await new Promise<{ code: number | null; signal: NodeJS.Signals | null }>(resolve => {
      killChild.once('exit', (code, signal) => resolve({ code, signal }));
      killChild.kill('SIGKILL');
    });
    if (process.platform === 'win32') {
      expect(killExit.signal).toBeNull();
      expect(killExit.code).not.toBeNull();
      expect(killExit.code).not.toBe(0);
    } else {
      expect(killExit.signal).toBe('SIGKILL');
    }

    // Wait for the 600ms lease to expire naturally in PostgreSQL, then reap via WorkerRuntime's reaper timer
    const reaperBus = new PgListenEventBus({
      connectionString: DATABASE_URL,
      channels: ['run_available', 'run_cancel'],
    });
    openBuses.push(reaperBus);
    const reaperWorker = new WorkerRuntime({
      workerId: 'reaper-worker',
      store,
      eventBus: reaperBus,
      maxConcurrency: 1,
      leaseMs: 5_000,
      reaperIntervalMs: 100,
      minBackoffMs: 200,
      maxBackoffMs: 500,
      modelFactory: () => createTwoStepModel(),
      toolsFactory: () => [createReadLogsTool()],
    });
    openWorkers.push(reaperWorker);
    await reaperWorker.start();

    await waitForCondition(
      async () => (await store.getRun(orphanRun.runId))?.status === 'cancelled',
      5_000,
    );
    await reaperWorker.stop();
    openWorkers.pop();

    const reapedCancelRun = await store.getRun(orphanRun.runId);
    expect(reapedCancelRun?.status).toBe('cancelled');
    expect(reapedCancelRun?.stopReason).toBe('cancelled');
    expect(reapedCancelRun?.leaseExpiresAt).toBeUndefined();
    const cancelEvents = await store.listEventsAfter(orphanRun.runId, 0);
    expect(cancelEvents[cancelEvents.length - 1]?.type).toBe('run.cancelled');

    // 6c-1: Real OS SIGTERM graceful shutdown -> drains in-flight Run A and refuses to claim queued Run B
    const runA = await manager.createRun({ userPrompt: 'Graceful SIGTERM drain Run A' });
    const drainChild = spawn(
      process.execPath,
      [VITE_NODE_ENTRY, WORKER_PROC_PATH, 'graceful-drain', DATABASE_URL, 'worker-sigterm-drain'],
      {
        cwd: WORKSPACE_ROOT,
        env: {
          ...process.env,
          MAX_CONCURRENCY: '1',
          STEP_DELAY_MS: '300',
          LEASE_MS: '3000',
          GRACEFUL_SHUTDOWN_MS: '3000',
        },
        stdio: ['ignore', 'pipe', 'pipe', 'ipc'],
      },
    );
    spawnedChildren.push(drainChild);

    await waitForStdoutMatch(drainChild, new RegExp(`CLAIMED:${runA.runId}:1`), 15_000);

    // Enqueue Run B while Worker is busy with Run A, then immediately trigger graceful shutdown
    const runB = await manager.createRun({ userPrompt: 'Queued Run B during SIGTERM' });
    const stoppedMatchPromise = waitForStdoutMatch(drainChild, /GRACEFUL_STOPPED:(\{.*\})/, 10_000);
    if (process.platform === 'win32') {
      drainChild.send('shutdown');
    } else {
      drainChild.kill('SIGTERM');
    }

    const stoppedMatch = await stoppedMatchPromise;
    const drainExitCode = await new Promise<number | null>(resolve => {
      if (drainChild.exitCode !== null) {
        resolve(drainChild.exitCode);
      } else {
        drainChild.once('exit', code => resolve(code));
      }
    });
    expect(drainExitCode).toBe(0);

    const drainInfo = JSON.parse(stoppedMatch[1]!) as {
      claimedRuns: Array<{ runId: string }>;
    };
    expect(drainInfo.claimedRuns.map(r => r.runId)).toEqual([runA.runId]);
    expect((await store.getRun(runA.runId))?.status).toBe('completed');
    // Run B was NEVER claimed during graceful shutdown
    const runBState = await store.getRun(runB.runId);
    expect(runBState?.status).toBe('queued');
    expect(runBState?.attemptCount).toBe(0);

    // Clean up Run B (cancel it while queued) before 6c-2
    await manager.cancelRun(runB.runId);

    // 6c-2: WorkerRuntime.stop() grace-timeout -> releases lease (lease_expires_at=NULL, fencing_token preserved) -> Worker-2 IMMEDIATELY reclaims without waiting for 10s TTL!
    const runC = await manager.createRun({
      userPrompt: 'Graceful timeout releaseLease + immediate reclaim',
      maxAttempts: 3,
    });
    const runCGate = createDeferred<void>();
    const runCEntered = createDeferred<void>();

    const busTimeout = new PgListenEventBus({
      connectionString: DATABASE_URL,
      channels: ['run_available', 'run_cancel'],
    });
    openBuses.push(busTimeout);
    const workerTimeout = new WorkerRuntime({
      workerId: 'worker-grace-timeout',
      store,
      eventBus: busTimeout,
      maxConcurrency: 1,
      leaseMs: 10_000, // Long 10s TTL proves reclaim came from releaseLease, NOT TTL expiry!
      reaperIntervalMs: 0,
      gracefulShutdownMs: 150,
      minBackoffMs: 25,
      maxBackoffMs: 100,
      modelFactory: () => createTwoStepModel(),
      toolsFactory: () => [
        createReadLogsTool({
          gate: runCGate.promise,
          onStart: () => runCEntered.resolve(),
        }),
      ],
    });
    openWorkers.push(workerTimeout);
    await workerTimeout.start();

    await runCEntered.promise;
    await workerTimeout.stop();
    openWorkers.pop();

    // After stop() grace timeout: lease_expires_at is NULL, row NOT deleted, fencing_token stays 1
    const afterRelease = await store.getRun(runC.runId);
    expect(afterRelease?.status).toBe('running');
    expect(afterRelease?.fencingToken).toBe(1);
    expect(afterRelease?.leaseOwner).toBe('worker-grace-timeout');
    expect(afterRelease?.leaseExpiresAt).toBeUndefined();

    // Worker-2 starts and IMMEDIATELY reclaims Run C (well under 10s TTL!) with fencing_token=2
    const busTakeover = new PgListenEventBus({
      connectionString: DATABASE_URL,
      channels: ['run_available', 'run_cancel'],
    });
    openBuses.push(busTakeover);
    const workerTakeover = new WorkerRuntime({
      workerId: 'worker-takeover',
      store,
      eventBus: busTakeover,
      maxConcurrency: 1,
      leaseMs: 5_000,
      reaperIntervalMs: 0,
      minBackoffMs: 30,
      maxBackoffMs: 100,
      modelFactory: () => createTwoStepModel(),
      toolsFactory: () => [createReadLogsTool()],
    });
    openWorkers.push(workerTakeover);
    const takeoverStart = Date.now();
    await workerTakeover.start();

    await waitForCondition(
      async () => (await store.getRun(runC.runId))?.status === 'completed',
      3_000,
    );
    expect(Date.now() - takeoverStart).toBeLessThan(3_000);

    const runCFinal = await store.getRun(runC.runId);
    expect(runCFinal?.status).toBe('completed');
    expect(runCFinal?.fencingToken).toBe(2);
    expect(runCFinal?.leaseOwner).toBe('worker-takeover');
  }, 30_000);
});
