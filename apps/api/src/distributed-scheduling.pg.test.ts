import { spawn, type ChildProcess } from 'node:child_process';
import http, { type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { Pool } from 'pg';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { z } from 'zod';
import {
  classifyError,
  ScriptedMockModel,
  type LanguageModel,
  type ToolDefinition,
} from '@agent-infra/core';
import { ensureSchema, truncateAllTables } from './db/schema.js';
import { PgRunStore } from './db/pg-run-store.js';
import { PgActionDraftStore, PgSideEffectStore } from './db/pg-side-effects.js';
import { DistributedRunManager } from './distributed/distributed-run-manager.js';
import { PgListenEventBus } from './distributed/event-bus.js';
import { isLeaseLostError, LeaseLostError, type RunFence } from './distributed/fencing.js';
import { WorkerRuntime } from './distributed/worker-runtime.js';
import { validateRuntimeModeConfig } from './main.js';
import type { ClaimedRun, RunEvent } from './run-store.js';
import { createRunServer } from './server.js';
import {
  createExternalTicketTool,
  type ExternalTicketResult,
} from './tools/durable-tools.js';

const DATABASE_URL =
  process.env.TEST_DATABASE_URL ??
  process.env.DATABASE_URL ??
  'postgresql://agent_infra:agent_infra_dev@127.0.0.1:5432/agent_infra';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const WORKSPACE_ROOT = path.resolve(__dirname, '../../..');
const VITE_NODE_BIN = path.resolve(WORKSPACE_ROOT, 'node_modules/.bin/vite-node');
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
  delayMs?: number;
  gate?: Promise<void>;
  onStart?: (runId: string) => void;
  onFinish?: (runId: string) => void;
}): ToolDefinition {
  return {
    name: 'read_logs',
    description: 'Read diagnostic log lines',
    inputSchema: z.object({ keyword: z.string().min(1) }),
    execute: async ({ keyword }, ctx) => {
      options?.onStart?.(ctx.runId);
      try {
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
        if (options?.delayMs && options.delayMs > 0) {
          await Promise.race([
            sleep(options.delayMs),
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
      } finally {
        options?.onFinish?.(ctx.runId);
      }
    },
  };
}

function createMockExternalTicketServer(config: {
  supportsIdempotencyKey: boolean;
  dropFirstPostResponseAfterCommit?: boolean;
}) {
  const tickets: ExternalTicketResult[] = [];
  const byIdempotencyKey = new Map<string, ExternalTicketResult>();
  let postRequestCount = 0;
  let droppedOnce = false;

  const server = http.createServer(async (req, res) => {
    const url = new URL(req.url ?? '/', 'http://127.0.0.1');

    if (req.method === 'POST' && url.pathname === '/tickets') {
      postRequestCount += 1;
      const chunks: Buffer[] = [];
      for await (const c of req) {
        chunks.push(typeof c === 'string' ? Buffer.from(c) : c);
      }
      const body = JSON.parse(Buffer.concat(chunks).toString('utf8')) as {
        clientRef: string;
        service: string;
        incidentCode: string;
        title: string;
      };

      const idemHeader = req.headers['idempotency-key'];
      const idemKey = Array.isArray(idemHeader) ? idemHeader[0] : idemHeader;

      if (config.supportsIdempotencyKey && idemKey && byIdempotencyKey.has(idemKey)) {
        const existing = byIdempotencyKey.get(idemKey)!;
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ ticket: existing, replayed: true }));
        return;
      }

      const ticket: ExternalTicketResult = {
        ticketId: `TKT-${tickets.length + 1}`,
        clientRef: body.clientRef,
        service: body.service,
        incidentCode: body.incidentCode,
        title: body.title,
        status: 'open',
      };
      tickets.push(ticket);
      if (config.supportsIdempotencyKey && idemKey) {
        byIdempotencyKey.set(idemKey, ticket);
      }

      if (config.dropFirstPostResponseAfterCommit && !droppedOnce) {
        droppedOnce = true;
        return;
      }

      res.writeHead(201, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ ticket }));
      return;
    }

    res.writeHead(404);
    res.end();
  });

  return {
    server,
    getTickets: () => [...tickets],
    getPostCount: () => postRequestCount,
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

describe('Module 4 Acceptance: Real PG 16 Distributed Scheduling, Multi-Process Failover, Fencing & Cross-Node SSE', () => {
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

  it('AC-1: enforces Fail-Fast config validation for MODE=api and MODE=worker without DATABASE_URL', () => {
    expect(validateRuntimeModeConfig({})).toEqual({
      mode: 'single',
      databaseUrl: undefined,
    });
    expect(validateRuntimeModeConfig({ MODE: 'single' })).toEqual({
      mode: 'single',
      databaseUrl: undefined,
    });
    expect(
      validateRuntimeModeConfig({ MODE: 'api', DATABASE_URL: 'postgres://127.0.0.1:5432/db' }),
    ).toEqual({
      mode: 'api',
      databaseUrl: 'postgres://127.0.0.1:5432/db',
    });
    expect(
      validateRuntimeModeConfig({ MODE: 'worker', DATABASE_URL: 'postgres://127.0.0.1:5432/db' }),
    ).toEqual({
      mode: 'worker',
      databaseUrl: 'postgres://127.0.0.1:5432/db',
    });

    expect(() => validateRuntimeModeConfig({ MODE: 'api' })).toThrow(/DATABASE_URL/);
    expect(() => validateRuntimeModeConfig({ MODE: 'api', DATABASE_URL: '   ' })).toThrow(
      /DATABASE_URL/,
    );
    expect(() => validateRuntimeModeConfig({ MODE: 'worker' })).toThrow(/DATABASE_URL/);
    expect(() => validateRuntimeModeConfig({ MODE: 'worker', DATABASE_URL: '' })).toThrow(
      /DATABASE_URL/,
    );
    expect(() => validateRuntimeModeConfig({ MODE: 'hybrid' })).toThrow(/Invalid MODE/);
  });

  it('AC-2: claims 6 queued runs concurrently across 2 Workers via FOR UPDATE SKIP LOCKED with zero duplicate claims and strict maxConcurrency=2', async () => {
    const store = new PgRunStore({ pool });
    const manager = new DistributedRunManager({ store });

    const runIds: string[] = [];
    for (let i = 0; i < 6; i += 1) {
      const run = await manager.createRun({ userPrompt: `Concurrent batch run #${i + 1}` });
      expect(run.status).toBe('queued');
      runIds.push(run.runId);
    }

    const claimedRecords: Array<{ runId: string; workerId: string; fencingToken: number }> = [];
    let activeA = 0;
    let peakA = 0;
    let activeB = 0;
    let peakB = 0;

    const busA = new PgListenEventBus({
      connectionString: DATABASE_URL,
      channels: ['run_available', 'run_cancel'],
    });
    const busB = new PgListenEventBus({
      connectionString: DATABASE_URL,
      channels: ['run_available', 'run_cancel'],
    });
    openBuses.push(busA, busB);

    const workerA = new WorkerRuntime({
      workerId: 'worker-a',
      store,
      eventBus: busA,
      maxConcurrency: 2,
      leaseMs: 5_000,
      reaperIntervalMs: 0,
      minBackoffMs: 25,
      maxBackoffMs: 100,
      onRunClaimed: claimed => {
        claimedRecords.push({
          runId: claimed.run.runId,
          workerId: 'worker-a',
          fencingToken: claimed.fence.fencingToken,
        });
      },
      modelFactory: () => createTwoStepModel(),
      toolsFactory: () => [
        createReadLogsTool({
          delayMs: 90,
          onStart: () => {
            activeA += 1;
            peakA = Math.max(peakA, activeA);
          },
          onFinish: () => {
            activeA -= 1;
          },
        }),
      ],
    });

    const workerB = new WorkerRuntime({
      workerId: 'worker-b',
      store,
      eventBus: busB,
      maxConcurrency: 2,
      leaseMs: 5_000,
      reaperIntervalMs: 0,
      minBackoffMs: 25,
      maxBackoffMs: 100,
      onRunClaimed: claimed => {
        claimedRecords.push({
          runId: claimed.run.runId,
          workerId: 'worker-b',
          fencingToken: claimed.fence.fencingToken,
        });
      },
      modelFactory: () => createTwoStepModel(),
      toolsFactory: () => [
        createReadLogsTool({
          delayMs: 90,
          onStart: () => {
            activeB += 1;
            peakB = Math.max(peakB, activeB);
          },
          onFinish: () => {
            activeB -= 1;
          },
        }),
      ],
    });

    openWorkers.push(workerA, workerB);
    await Promise.all([workerA.start(), workerB.start()]);

    await waitForCondition(async () => {
      const runs = await Promise.all(runIds.map(id => store.getRun(id)));
      return runs.every(r => r?.status === 'completed');
    }, 10_000);

    // Zero duplicate claims across both Workers
    expect(claimedRecords).toHaveLength(6);
    expect(new Set(claimedRecords.map(r => r.runId)).size).toBe(6);
    expect(claimedRecords.every(r => r.fencingToken === 1)).toBe(true);

    // Strict maxConcurrency=2 respected on every Worker
    expect(peakA).toBeLessThanOrEqual(2);
    expect(peakB).toBeLessThanOrEqual(2);
    expect(workerA.activeRunCount).toBe(0);
    expect(workerB.activeRunCount).toBe(0);

    // Both Workers participated in the batch
    expect(claimedRecords.some(r => r.workerId === 'worker-a')).toBe(true);
    expect(claimedRecords.some(r => r.workerId === 'worker-b')).toBe(true);

    for (const id of runIds) {
      const finalRun = await store.getRun(id);
      expect(finalRun?.status).toBe('completed');
      expect(finalRun?.fencingToken).toBe(1);
      expect(finalRun?.attemptCount).toBe(1);
      expect(finalRun?.leaseExpiresAt).toBeUndefined();
    }
  }, 15_000);

  it('AC-3: survives real child-process SIGKILL failover, increments fencing_token 1 -> 2, and reuses Step 1 checkpoint without re-running Step 1', async () => {
    const store = new PgRunStore({ pool });
    const manager = new DistributedRunManager({ store });

    const created = await manager.createRun({
      userPrompt: 'Distributed SIGKILL failover test',
      maxAttempts: 3,
    });
    const runId = created.runId;

    // 1. Spawn real child Worker-1: completes Step 1 checkpoint, stalls in Step 2
    const child1 = spawn(VITE_NODE_BIN, [WORKER_PROC_PATH, 'stall-step2', DATABASE_URL, 'worker-proc-1'], {
      cwd: WORKSPACE_ROOT,
      env: { ...process.env, LEASE_MS: '1000', HEARTBEAT_MS: '300' },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    spawnedChildren.push(child1);

    const cpMatch = await waitForStdoutMatch(
      child1,
      new RegExp(`STEP1_CHECKPOINTED:(${runId}):(\\d+)`),
      15_000,
    );
    expect(Number(cpMatch[2])).toBe(1);

    // Verify DB state before SIGKILL: Step 1 checkpoint persisted, status=running, fencing_token=1
    const runBeforeKill = await store.getRun(runId);
    expect(runBeforeKill?.status).toBe('running');
    expect(runBeforeKill?.fencingToken).toBe(1);
    expect(runBeforeKill?.attemptCount).toBe(1);
    expect(runBeforeKill?.leaseOwner).toBe('worker-proc-1');

    const cpBeforeKill = await pool.query<{ step: number }>(
      `SELECT step FROM checkpoints WHERE run_id = $1 ORDER BY step ASC`,
      [runId],
    );
    expect(cpBeforeKill.rows.map(r => r.step)).toEqual([1]);

    // 2. Kill Worker-1 with real OS SIGKILL
    const killSignal = await new Promise<NodeJS.Signals | null>(resolve => {
      child1.once('exit', (_code, signal) => resolve(signal));
      child1.kill('SIGKILL');
    });
    expect(killSignal).toBe('SIGKILL');

    // 3. Spawn real child Worker-2: waits for lease expiry, reclaims with fencing_token=2, reuses Step 1 checkpoint
    const child2 = spawn(VITE_NODE_BIN, [WORKER_PROC_PATH, 'complete', DATABASE_URL, 'worker-proc-2'], {
      cwd: WORKSPACE_ROOT,
      env: { ...process.env, LEASE_MS: '2000', HEARTBEAT_MS: '500' },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    spawnedChildren.push(child2);

    const completedMatch = await waitForStdoutMatch(child2, /WORKER_COMPLETED:(\{.*\})/, 15_000);
    const exitCode2 = await new Promise<number | null>(resolve => {
      if (child2.exitCode !== null) {
        resolve(child2.exitCode);
      } else {
        child2.once('exit', code => resolve(code));
      }
    });
    expect(exitCode2).toBe(0);

    const worker2Result = JSON.parse(completedMatch[1]!) as {
      workerId: string;
      runId: string;
      claimed: { runId: string; fencingToken: number; isRecovery: boolean };
      readLogsExecuted: number;
      status: string;
      fencingToken: number;
      attemptCount: number;
      stepCount: number;
    };

    expect(worker2Result.runId).toBe(runId);
    expect(worker2Result.claimed.isRecovery).toBe(true);
    expect(worker2Result.claimed.fencingToken).toBe(2);
    // Ironclad proof: Step 1 (read_logs) was NOT re-executed on Worker-2!
    expect(worker2Result.readLogsExecuted).toBe(0);
    expect(worker2Result.status).toBe('completed');
    expect(worker2Result.fencingToken).toBe(2);
    expect(worker2Result.attemptCount).toBe(2);
    expect(worker2Result.stepCount).toBe(2);

    const finalRun = await store.getRun(runId);
    expect(finalRun?.status).toBe('completed');
    expect(finalRun?.fencingToken).toBe(2);
    expect(finalRun?.leaseOwner).toBe('worker-proc-2');
    expect(finalRun?.leaseExpiresAt).toBeUndefined();

    const events = await store.listEventsAfter(runId, 0);
    expect(events.map(e => e.seq)).toEqual(Array.from({ length: events.length }, (_, i) => i + 1));
    expect(events.some(e => e.type === 'run.started' && e.payload.fencingToken === 1)).toBe(true);
    expect(events.some(e => e.type === 'run.resumed' && e.payload.fencingToken === 2)).toBe(true);
    expect(events[events.length - 1]?.type).toBe('run.completed');
  }, 25_000);

  it('AC-4: fences zombie Worker (token=1) across every write path + post-reap, exits silently without corrupting runs.status, and deduplicates external side effects', async () => {
    const store = new PgRunStore({ pool });
    const draftStore = new PgActionDraftStore(pool);
    const sideEffectStore = new PgSideEffectStore(pool);

    // Part A: Live Zombie Worker-1 (token=1) loses lease to Worker-2 (token=2)
    const manager = new DistributedRunManager({ store });
    const created = await manager.createRun({
      userPrompt: 'Zombie fencing live test',
      maxAttempts: 3,
    });
    const runId = created.runId;

    const worker1ToolEntered = createDeferred<void>();
    const worker1ToolRelease = createDeferred<void>();
    const worker1LeaseLostErrors: LeaseLostError[] = [];
    const worker1Claims: ClaimedRun[] = [];

    const bus1 = new PgListenEventBus({
      connectionString: DATABASE_URL,
      channels: ['run_available', 'run_cancel'],
    });
    openBuses.push(bus1);

    const worker1 = new WorkerRuntime({
      workerId: 'zombie-worker-1',
      store,
      eventBus: bus1,
      maxConcurrency: 1,
      leaseMs: 5_000,
      heartbeatIntervalMs: 120,
      reaperIntervalMs: 0,
      minBackoffMs: 25,
      maxBackoffMs: 100,
      onRunClaimed: c => {
        worker1Claims.push(c);
      },
      onLeaseLost: err => {
        worker1LeaseLostErrors.push(err);
      },
      modelFactory: () => createTwoStepModel(),
      toolsFactory: () => [
        createReadLogsTool({
          gate: worker1ToolRelease.promise,
          onStart: () => worker1ToolEntered.resolve(),
        }),
      ],
    });
    openWorkers.push(worker1);
    await worker1.start();

    await worker1ToolEntered.promise;
    expect(worker1Claims).toHaveLength(1);
    expect(worker1Claims[0]!.fence.fencingToken).toBe(1);
    const staleFence: RunFence = worker1Claims[0]!.fence;

    // Simulate network partition / GC pause: expire Worker-1's lease in PG, then Worker-2 immediately claims token=2
    await pool.query(
      `UPDATE runs SET lease_expires_at = clock_timestamp() - interval '5 seconds' WHERE run_id = $1`,
      [runId],
    );
    const claimed2 = await store.claimNextRun({ workerId: 'healthy-worker-2', leaseMs: 10_000 });
    expect(claimed2).not.toBeNull();
    expect(claimed2!.fence).toEqual({
      runId,
      ownerId: 'healthy-worker-2',
      fencingToken: 2,
    });

    // Wait for Worker-1's heartbeat renewLeases to drop stale token=1 and trigger silent abort
    await waitForCondition(
      () => worker1LeaseLostErrors.length > 0 && worker1.activeRunCount === 0,
      5_000,
    );
    const worker1LeaseLost = worker1LeaseLostErrors[0]!;
    expect(isLeaseLostError(worker1LeaseLost)).toBe(true);
    expect(worker1LeaseLost.errorCategory).toBe('non_retryable');
    expect(classifyError(worker1LeaseLost)).toBe('non_retryable');
    expect(worker1LeaseLost.fencingToken).toBe(1);

    // Worker-1's silent exit MUST NOT corrupt Worker-2's active run
    const midRun = await store.getRun(runId);
    expect(midRun?.status).toBe('running');
    expect(midRun?.leaseOwner).toBe('healthy-worker-2');
    expect(midRun?.fencingToken).toBe(2);

    // Stop Worker-1 cleanly so it does not claim subsequent runs in Part C/D
    worker1ToolRelease.resolve();
    await worker1.stop();
    openWorkers.pop();

    // Part B: Exhaustive DB fencing assertions on stale token=1 across EVERY fenced API
    const renewedStale = await store.renewLeases({
      workerId: staleFence.ownerId,
      leases: [{ runId, fencingToken: staleFence.fencingToken }],
      leaseMs: 5_000,
    });
    expect(renewedStale).toEqual([]);

    await expect(
      store.appendEvent(runId, 'step.started', { step: 99 }, staleFence),
    ).rejects.toThrow(LeaseLostError);

    await expect(
      store.commitStepCheckpoint(
        {
          runId,
          step: 99,
          newMessages: [{ msgSeq: 99, message: { role: 'user', content: 'zombie' } }],
          checkpoint: {
            step: 99,
            lastMsgSeq: 99,
            usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
            observedLogLines: [],
            callSignatureCounts: {},
          },
        },
        staleFence,
      ),
    ).rejects.toThrow(LeaseLostError);

    await expect(
      store.transitionRunWithEvent({
        runId,
        expectedStatuses: ['running'],
        to: 'failed',
        fence: staleFence,
        eventType: 'run.failed',
      }),
    ).rejects.toThrow(LeaseLostError);

    await expect(
      draftStore.withFence(staleFence).createDraftIdempotent({
        runId,
        tenantId: 'tenant_acme',
        service: 'checkout-api',
        actionType: 'scale_db_pool',
        summary: 'Zombie draft attempt',
        evidenceLineNumbers: [42],
      }),
    ).rejects.toThrow(LeaseLostError);

    await expect(
      sideEffectStore.withFence(staleFence).claim({
        idempotencyKey: 'zombie-key-1',
        runId,
        toolName: 'create_external_ticket',
        requestPayload: {},
      }),
    ).rejects.toThrow(LeaseLostError);

    await expect(
      sideEffectStore.withFence(staleFence).markSucceeded('zombie-key-1', { ok: true }),
    ).rejects.toThrow(LeaseLostError);

    await expect(
      sideEffectStore.withFence(staleFence).markFailed('zombie-key-1', 'zombie err'),
    ).rejects.toThrow(LeaseLostError);

    // Part C: Deterministic external Idempotency-Key deduplication across Worker-1 -> Worker-2 failover
    const mockExt = createMockExternalTicketServer({
      supportsIdempotencyKey: true,
      dropFirstPostResponseAfterCommit: true,
    });
    openServers.push(mockExt.server);
    const extUrl = await startHttpServer(mockExt.server);

    const extRun = await manager.createRun({
      userPrompt: 'External side-effect failover dedup',
      maxAttempts: 3,
    });
    const claimExt1 = await store.claimNextRun({ workerId: 'ext-worker-1', leaseMs: 5_000 });
    expect(claimExt1?.run.runId).toBe(extRun.runId);
    const fenceExt1 = claimExt1!.fence;

    const ticketArgs = {
      tenantId: 'tenant_acme',
      service: 'checkout-api',
      incidentCode: 'INC-DIST-404',
      title: 'Worker-1 initial title',
      evidenceLineNumbers: [44, 42],
    };

    const toolWorker1 = createExternalTicketTool({
      sideEffectStore: sideEffectStore.withFence(fenceExt1),
      baseUrl: extUrl,
      supportsProviderIdempotencyKey: true,
      requestTimeoutMs: 120,
    });

    // Worker-1 sends POST -> remote commits TKT-1 but drops ack -> timeout UnknownOutcomeError
    await expect(
      toolWorker1.execute(ticketArgs, {
        runId: extRun.runId,
        recordObservedLogLines: () => {},
      }),
    ).rejects.toMatchObject({ name: 'UnknownOutcomeError' });
    expect(mockExt.getTickets()).toHaveLength(1);

    // Expire Worker-1 lease; Worker-2 takes over with fencing_token=2
    await pool.query(
      `UPDATE runs SET lease_expires_at = clock_timestamp() - interval '5 seconds' WHERE run_id = $1`,
      [extRun.runId],
    );
    const claimExt2 = await store.claimNextRun({ workerId: 'ext-worker-2', leaseMs: 5_000 });
    expect(claimExt2?.run.runId).toBe(extRun.runId);
    expect(claimExt2?.fence.fencingToken).toBe(2);

    // Worker-1 (stale fenceExt1) can no longer touch side_effects
    const toolWorker1Stale = createExternalTicketTool({
      sideEffectStore: sideEffectStore.withFence(fenceExt1),
      baseUrl: extUrl,
      supportsProviderIdempotencyKey: true,
      requestTimeoutMs: 300,
    });
    await expect(
      toolWorker1Stale.execute(ticketArgs, {
        runId: extRun.runId,
        recordObservedLogLines: () => {},
      }),
    ).rejects.toThrow(LeaseLostError);

    // Worker-2 (fresh fenceExt2) replays with rephrased title & reordered evidence lines -> remote deduplicates via deterministic Idempotency-Key!
    const toolWorker2 = createExternalTicketTool({
      sideEffectStore: sideEffectStore.withFence(claimExt2!.fence),
      baseUrl: extUrl,
      supportsProviderIdempotencyKey: true,
      requestTimeoutMs: 500,
    });
    const resExt2 = await toolWorker2.execute(
      {
        ...ticketArgs,
        title: 'Worker-2 rephrased title after failover',
        evidenceLineNumbers: [42, 44],
      },
      {
        runId: extRun.runId,
        recordObservedLogLines: () => {},
      },
    );
    expect(resExt2.ticketId).toBe('TKT-1');
    expect(mockExt.getTickets()).toHaveLength(1);
    expect((await sideEffectStore.get(resExt2.idempotencyKey))?.status).toBe('succeeded');

    // Part D: Post-reap zombie fencing (after Reaper marks expired run failed with lease_expires_at=NULL)
    const poisonRun = await manager.createRun({
      userPrompt: 'Post-reap zombie fence check',
      maxAttempts: 1,
    });
    const claimPoison = await store.claimNextRun({ workerId: 'poison-worker', leaseMs: 5_000 });
    expect(claimPoison?.run.runId).toBe(poisonRun.runId);
    const poisonFence = claimPoison!.fence;

    await pool.query(
      `UPDATE runs SET lease_expires_at = clock_timestamp() - interval '5 seconds' WHERE run_id = $1`,
      [poisonRun.runId],
    );
    const reaped = await store.reapExpiredRuns();
    expect(reaped.failedRunIds).toContain(poisonRun.runId);

    // Stale worker waking up after Reaper MUST get LeaseLostError on every fenced write
    await expect(
      store.appendEvent(poisonRun.runId, 'step.started', { step: 2 }, poisonFence),
    ).rejects.toThrow(LeaseLostError);
    await expect(
      draftStore.withFence(poisonFence).createDraftIdempotent({
        runId: poisonRun.runId,
        tenantId: 't1',
        service: 'svc',
        actionType: 'act',
        summary: 'after reap',
        evidenceLineNumbers: [42],
      }),
    ).rejects.toThrow(LeaseLostError);
    await expect(
      sideEffectStore.withFence(poisonFence).claim({
        idempotencyKey: 'after-reap-key',
        runId: poisonRun.runId,
        toolName: 'ext',
        requestPayload: {},
      }),
    ).rejects.toThrow(LeaseLostError);
  }, 15_000);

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
      VITE_NODE_BIN,
      [WORKER_PROC_PATH, 'stall-cancelling', DATABASE_URL, 'worker-cancel-kill'],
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

    const sig = await new Promise<NodeJS.Signals | null>(resolve => {
      killChild.once('exit', (_code, signal) => resolve(signal));
      killChild.kill('SIGKILL');
    });
    expect(sig).toBe('SIGKILL');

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
      VITE_NODE_BIN,
      [WORKER_PROC_PATH, 'graceful-drain', DATABASE_URL, 'worker-sigterm-drain'],
      {
        cwd: WORKSPACE_ROOT,
        env: {
          ...process.env,
          MAX_CONCURRENCY: '1',
          STEP_DELAY_MS: '300',
          LEASE_MS: '3000',
          GRACEFUL_SHUTDOWN_MS: '3000',
        },
        stdio: ['ignore', 'pipe', 'pipe'],
      },
    );
    spawnedChildren.push(drainChild);

    await waitForStdoutMatch(drainChild, new RegExp(`CLAIMED:${runA.runId}:1`), 15_000);

    // Enqueue Run B while Worker is busy with Run A, then immediately send SIGTERM
    const runB = await manager.createRun({ userPrompt: 'Queued Run B during SIGTERM' });
    const stoppedMatchPromise = waitForStdoutMatch(drainChild, /GRACEFUL_STOPPED:(\{.*\})/, 10_000);
    drainChild.kill('SIGTERM');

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
