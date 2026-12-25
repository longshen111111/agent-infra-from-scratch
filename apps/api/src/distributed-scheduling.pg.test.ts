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
import type { ClaimedRun } from './run-store.js';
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
const VITE_NODE_ENTRY = path.resolve(WORKSPACE_ROOT, 'node_modules', 'vite-node', 'vite-node.mjs');
const WORKER_PROC_PATH = path.resolve(__dirname, './test-helpers/distributed-worker-proc.ts');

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
    const child1 = spawn(process.execPath, [VITE_NODE_ENTRY, WORKER_PROC_PATH, 'stall-step2', DATABASE_URL, 'worker-proc-1'], {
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

    // 2. Kill Worker-1 with real OS force kill (POSIX SIGKILL / Windows TerminateProcess)
    const killExit = await new Promise<{ code: number | null; signal: NodeJS.Signals | null }>(resolve => {
      child1.once('exit', (code, signal) => resolve({ code, signal }));
      child1.kill('SIGKILL');
    });
    if (process.platform === 'win32') {
      expect(killExit.signal).toBeNull();
      expect(killExit.code).not.toBeNull();
      expect(killExit.code).not.toBe(0);
    } else {
      expect(killExit.signal).toBe('SIGKILL');
    }

    // 3. Spawn real child Worker-2: waits for lease expiry, reclaims with fencing_token=2, reuses Step 1 checkpoint
    const child2 = spawn(process.execPath, [VITE_NODE_ENTRY, WORKER_PROC_PATH, 'complete', DATABASE_URL, 'worker-proc-2'], {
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
});
