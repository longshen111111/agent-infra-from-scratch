import http, { type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { Pool } from 'pg';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { z } from 'zod';
import {
  defineTool,
  ScriptedMockModel,
  type ToolDefinition,
} from '@agent-infra/core';
import { ensureSchema, truncateAllTables } from './db/schema.js';
import { PgRunStore } from './db/pg-run-store.js';
import { PgSideEffectStore } from './db/pg-side-effects.js';
import { DistributedRunManager } from './distributed/distributed-run-manager.js';
import { PgListenEventBus } from './distributed/event-bus.js';
import { isLeaseLostError, LeaseLostError } from './distributed/fencing.js';
import { WorkerRuntime } from './distributed/worker-runtime.js';
import type { RunEvent, RunRecord } from './run-store.js';
import { createRunServer } from './server.js';
import { createExternalTicketTool, type ExternalTicketResult } from './tools/durable-tools.js';

const DATABASE_URL =
  process.env.TEST_DATABASE_URL ??
  process.env.DATABASE_URL ??
  'postgresql://agent_infra:agent_infra_dev@127.0.0.1:5432/agent_infra';

interface ParsedSseFrame {
  id: number;
  event: string;
  data: RunEvent;
}

function createDeferred<T = void>() {
  let resolve!: (value: T | PromiseLike<T>) => void;
  const promise = new Promise<T>(res => {
    resolve = res;
  });
  return { promise, resolve };
}

function sleep(ms: number): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, ms));
}

async function waitForCondition(
  predicate: () => Promise<boolean> | boolean,
  timeoutMs = 10_000,
  intervalMs = 20,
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

describe('Module 5 HITL Distributed Faults (AC-5 & AC-6, Real PG 16)', () => {
  let pool: Pool;
  const activeWorkers: WorkerRuntime[] = [];
  const activeBuses: PgListenEventBus[] = [];
  const activeServers: Server[] = [];

  beforeAll(async () => {
    pool = new Pool({ connectionString: DATABASE_URL });
    await ensureSchema(pool);
  });

  beforeEach(async () => {
    await truncateAllTables(pool);
  });

  afterEach(async () => {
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

  async function createBus(channels: Array<'run_events' | 'run_available' | 'run_cancel'>) {
    const bus = new PgListenEventBus({ connectionString: DATABASE_URL, channels });
    await bus.start();
    activeBuses.push(bus);
    return bus;
  }

  it('AC-5a: rejects stale-fence suspendRunForApproval with LeaseLostError (direct and via WorkerRuntime) with zero phantom rows', async () => {
    const store = new PgRunStore({ pool });
    const manager = new DistributedRunManager({ store });
    const run = await manager.createRun({ userPrompt: 'FENCE_SUSPEND' });

    const claim1 = await store.claimNextRun({ workerId: 'zombie-1', leaseMs: 100 });
    expect(claim1?.fence.fencingToken).toBe(1);
    const staleFence = claim1!.fence;

    await pool.query(
      `UPDATE runs SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE run_id = $1`,
      [run.runId],
    );
    const claim2 = await store.claimNextRun({ workerId: 'worker-2', leaseMs: 10_000 });
    expect(claim2?.fence.fencingToken).toBe(2);

    await expect(
      store.suspendRunForApproval({
        runId: run.runId,
        step: 1,
        toolCallId: 'tc_stale',
        toolName: 'create_ticket',
        arguments: { title: 'ghost' },
        fence: staleFence,
      }),
    ).rejects.toSatisfy(isLeaseLostError);

    const afterDirect = await pool.query<{ status: string; lease_owner: string | null; fencing_token: number }>(
      `SELECT status, lease_owner, fencing_token FROM runs WHERE run_id = $1`,
      [run.runId],
    );
    expect(afterDirect.rows[0]?.status).toBe('running');
    expect(afterDirect.rows[0]?.lease_owner).toBe('worker-2');
    expect(Number(afterDirect.rows[0]?.fencing_token)).toBe(2);
    expect(await store.listApprovalsByRun(run.runId)).toEqual([]);

    // 验证 WorkerRuntime 在 suspendRunForApproval 遭遇 LeaseLostError 时静默退出，不报未捕获错误
    const bus = await createBus(['run_available', 'run_cancel']);
    const run2 = await manager.createRun({ userPrompt: 'WORKER_STALE_SUSPEND' });
    const lostErrors: LeaseLostError[] = [];
    const runtimeErrors: Error[] = [];
    let hijackedAfterCheckpoint = false;

    const origCommit = store.commitStepCheckpoint.bind(store);
    const racedStore = new Proxy(store, {
      get(target, prop, receiver) {
        if (prop === 'commitStepCheckpoint') {
          return async (...args: Parameters<PgRunStore['commitStepCheckpoint']>) => {
            await origCommit(...args);
            if (!hijackedAfterCheckpoint && args[0].runId === run2.runId) {
              hijackedAfterCheckpoint = true;
              await pool.query(
                `UPDATE runs SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE run_id = $1`,
                [run2.runId],
              );
              const hijacked = await store.claimNextRun({ workerId: 'new-owner', leaseMs: 10_000 });
              expect(hijacked?.fence.fencingToken).toBe(2);
            }
          };
        }
        return Reflect.get(target, prop, receiver);
      },
    });

    const zombieWorker = new WorkerRuntime({
      workerId: 'zombie-runtime',
      store: racedStore,
      eventBus: bus,
      maxConcurrency: 1,
      leaseMs: 10_000,
      heartbeatIntervalMs: 50_000,
      minBackoffMs: 20,
      maxBackoffMs: 100,
      reaperIntervalMs: 0,
      toolsFactory: () => [
        defineTool({
          name: 'slow_gate',
          description: 'gated tool',
          inputSchema: z.object({}),
          requiresApproval: true,
          execute: () => ({ ok: true }),
        }),
      ],
      modelFactory: () =>
        new ScriptedMockModel([
          {
            finishReason: 'tool_calls',
            toolCalls: [{ id: 'tc_z', name: 'slow_gate', arguments: {} }],
            usage: { inputTokens: 10, outputTokens: 5, totalTokens: 15 },
          },
        ]),
      onLeaseLost: err => lostErrors.push(err),
      onError: err => runtimeErrors.push(err),
    });
    activeWorkers.push(zombieWorker);
    await zombieWorker.start();

    await waitForCondition(() => lostErrors.length === 1);
    await zombieWorker.stop();

    expect(hijackedAfterCheckpoint).toBe(true);
    expect(runtimeErrors).toEqual([]);
    const run2Row = await store.getRun(run2.runId);
    expect(run2Row?.status).toBe('running');
    expect(run2Row?.leaseOwner).toBe('new-owner');
    expect(run2Row?.fencingToken).toBe(2);
    expect(await store.listApprovalsByRun(run2.runId)).toEqual([]);
  });

  it('AC-5b: keeps external ticket creation strictly once when Worker-1 loses lease right after external POST succeeds post-approval', async () => {
    const tickets = new Map<string, ExternalTicketResult>();
    const createdByIdemKey = new Map<string, ExternalTicketResult>();
    let postHits = 0;
    let stealOnce = true;
    const postDoneAndStolen = createDeferred<void>();
    const worker2Claimed = createDeferred<void>();

    const mockTicketServer = http.createServer((req, res) => {
      if (req.method === 'POST' && req.url === '/tickets') {
        postHits += 1;
        let raw = '';
        req.on('data', chunk => {
          raw += chunk;
        });
        req.on('end', () => {
          void (async () => {
            const body = JSON.parse(raw) as {
              clientRef: string;
              service: string;
              incidentCode: string;
              title: string;
            };
            const idemKey = String(req.headers['idempotency-key'] ?? body.clientRef);
            const existing = createdByIdemKey.get(idemKey);
            if (existing) {
              res.writeHead(200, { 'content-type': 'application/json' });
              res.end(JSON.stringify({ ticket: existing, deduplicated: true }));
              return;
            }

            const ticket: ExternalTicketResult = {
              ticketId: `EXT-${tickets.size + 1}`,
              clientRef: body.clientRef,
              service: body.service,
              incidentCode: body.incidentCode,
              title: body.title,
              status: 'open',
            };
            tickets.set(ticket.ticketId, ticket);
            createdByIdemKey.set(idemKey, ticket);

            if (stealOnce) {
              stealOnce = false;
              // 模拟外部工单已落库但 Worker-1 在写 Checkpoint 前失租被 Worker-2 取代
              await pool.query(
                `UPDATE runs SET lease_expires_at = clock_timestamp() - interval '1 second'`,
              );
              postDoneAndStolen.resolve();
              await worker2Claimed.promise;
            }

            res.writeHead(201, { 'content-type': 'application/json' });
            res.end(JSON.stringify({ ticket }));
          })();
        });
        return;
      }
      res.writeHead(404);
      res.end();
    });
    activeServers.push(mockTicketServer);
    const ticketBaseUrl = await startHttpServer(mockTicketServer);

    const store = new PgRunStore({ pool });
    const sideEffectStore = new PgSideEffectStore(pool);
    const manager = new DistributedRunManager({ store });
    const leaseLostEvents: LeaseLostError[] = [];

    const makeTools = (fence: { runId: string; ownerId: string; fencingToken: number }): ToolDefinition[] => {
      const baseTool = createExternalTicketTool({
        sideEffectStore: sideEffectStore.withFence(fence),
        baseUrl: ticketBaseUrl,
        supportsProviderIdempotencyKey: true,
      });
      return [{ ...baseTool, requiresApproval: true }];
    };

    const makeModel = () => ({
      generate: async ({ messages }: { messages: readonly { role: string }[] }) => {
        if (messages.some(m => m.role === 'tool')) {
          return {
            finishReason: 'stop' as const,
            text: JSON.stringify({
              rootCause: 'External ticket created exactly once',
              evidence: [],
              missingEvidenceReason: 'side effect idempotency test',
            }),
            usage: { inputTokens: 20, outputTokens: 10, totalTokens: 30 },
          };
        }
        return {
          finishReason: 'tool_calls' as const,
          toolCalls: [
            {
              id: 'tc_ext',
              name: 'create_external_ticket',
              arguments: {
                tenantId: 't1',
                service: 'pay',
                incidentCode: 'DB_POOL',
                title: 'DB exhausted',
                evidenceLineNumbers: [3],
              },
            },
          ],
          usage: { inputTokens: 20, outputTokens: 10, totalTokens: 30 },
        };
      },
    });

    const bus1 = await createBus(['run_available', 'run_cancel']);
    const worker1 = new WorkerRuntime({
      workerId: 'worker-ext-1',
      store,
      eventBus: bus1,
      maxConcurrency: 1,
      leaseMs: 10_000,
      heartbeatIntervalMs: 50_000,
      minBackoffMs: 20,
      maxBackoffMs: 100,
      reaperIntervalMs: 0,
      toolsFactory: ({ fence }) => makeTools(fence),
      modelFactory: () => makeModel(),
      onLeaseLost: err => leaseLostEvents.push(err),
    });
    activeWorkers.push(worker1);
    await worker1.start();

    const run = await manager.createRun({ userPrompt: 'EXT_TICKET_HITL' });
    await waitForCondition(async () => (await store.getRun(run.runId))?.status === 'waiting_approval');
    expect(tickets.size).toBe(0);
    expect(postHits).toBe(0);

    const approvals = await store.listApprovalsByRun(run.runId);
    expect(approvals).toHaveLength(1);
    await manager.decideApproval({
      approvalId: approvals[0]!.approvalId,
      decision: 'approved',
      decidedBy: 'ops',
    });

    await postDoneAndStolen.promise;
    // 启动 Worker-2 立刻抢走过期租约，迫使 Worker-1 遭遇 LeaseLostError 并由 Worker-2 幂等重入完成
    const bus2 = await createBus(['run_available', 'run_cancel']);
    const worker2 = new WorkerRuntime({
      workerId: 'worker-ext-2',
      store,
      eventBus: bus2,
      maxConcurrency: 1,
      leaseMs: 5_000,
      minBackoffMs: 20,
      maxBackoffMs: 100,
      reaperIntervalMs: 0,
      toolsFactory: ({ fence }) => makeTools(fence),
      modelFactory: () => makeModel(),
      onRunClaimed: () => worker2Claimed.resolve(),
    });
    activeWorkers.push(worker2);
    await worker2.start();

    await waitForCondition(async () => (await store.getRun(run.runId))?.status === 'completed');
    const finalRun = await store.getRun(run.runId);
    expect(finalRun?.status).toBe('completed');
    expect(tickets.size).toBe(1);
    expect(postHits).toBeGreaterThanOrEqual(2);
    expect(leaseLostEvents.length).toBeGreaterThanOrEqual(1);
  });

  it('AC-6: WorkerRuntime Reaper expires timed-out approval, emits SSE events, and rejects late decision with 409', async () => {
    const store = new PgRunStore({ pool });
    const apiBus = await createBus(['run_events']);
    const workerBus = await createBus(['run_available', 'run_cancel']);

    const apiServer = createRunServer({
      store,
      manager: new DistributedRunManager({ store }),
      eventBus: apiBus,
      heartbeatMs: 5_000,
      sseFallbackPollMs: 500,
    });
    activeServers.push(apiServer);
    const apiUrl = await startHttpServer(apiServer);

    let gatedExecuted = 0;
    const worker = new WorkerRuntime({
      workerId: 'worker-reaper-ac6',
      store,
      eventBus: workerBus,
      maxConcurrency: 1,
      leaseMs: 5_000,
      minBackoffMs: 20,
      maxBackoffMs: 100,
      reaperIntervalMs: 50,
      toolsFactory: () => [
        defineTool({
          name: 'create_ticket',
          description: 'gated',
          inputSchema: z.object({ title: z.string() }),
          requiresApproval: true,
          execute: () => {
            gatedExecuted += 1;
            return { ticketId: 'INC-EXPIRED' };
          },
        }),
      ],
      modelFactory: () =>
        new ScriptedMockModel([
          {
            finishReason: 'tool_calls',
            toolCalls: [{ id: 'tc_exp', name: 'create_ticket', arguments: { title: 'will expire' } }],
            usage: { inputTokens: 12, outputTokens: 6, totalTokens: 18 },
          },
        ]),
    });
    activeWorkers.push(worker);
    await worker.start();

    const createRes = await fetch(`${apiUrl}/runs`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'APPROVAL_EXPIRY', approvalTimeoutMs: 150 }),
    });
    expect(createRes.status).toBe(202);
    const created = (await createRes.json()) as RunRecord;

    const frames = await collectSseEvents(`${apiUrl}/runs/${created.runId}/events`);
    const types = frames.map(f => f.event);
    expect(types).toContain('approval.requested');
    expect(types).toContain('run.suspended');
    expect(types).toContain('approval.decided');
    expect(types[types.length - 1]).toBe('run.failed');

    const decidedFrame = frames.find(f => f.event === 'approval.decided')!;
    expect(decidedFrame.data.payload.decision).toBe('expired');
    const failedFrame = frames[frames.length - 1]!;
    expect(failedFrame.data.payload.stopReason).toBe('approval_expired');

    const finalRun = await store.getRun(created.runId);
    expect(finalRun?.status).toBe('failed');
    expect(finalRun?.stopReason).toBe('approval_expired');

    const approvals = await store.listApprovalsByRun(created.runId);
    expect(approvals).toHaveLength(1);
    expect(approvals[0]!.status).toBe('expired');

    const lateRes = await fetch(`${apiUrl}/approvals/${approvals[0]!.approvalId}/decision`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ decision: 'approved', decidedBy: 'too-late' }),
    });
    expect(lateRes.status).toBe(409);
    const conflict = (await lateRes.json()) as { approvalStatus: string; runStatus: string };
    expect(conflict).toEqual({
      error: expect.any(String),
      approvalStatus: 'expired',
      runStatus: 'failed',
    });
    expect(gatedExecuted).toBe(0);
    expect((await store.getRun(created.runId))?.status).toBe('failed');
  });

  it('AC-5c: converges suspended run to cancelled when cancelRun wins the race before suspendRunForApproval locks the row', async () => {
    const store = new PgRunStore({ pool });
    const manager = new DistributedRunManager({ store });
    const bus = await createBus(['run_available', 'run_cancel']);
    const runtimeErrors: Error[] = [];
    let cancelledBeforeSuspend = false;

    const origSuspend = store.suspendRunForApproval.bind(store);
    const racedStore = new Proxy(store, {
      get(target, prop, receiver) {
        if (prop === 'suspendRunForApproval') {
          return async (...args: Parameters<PgRunStore['suspendRunForApproval']>) => {
            if (!cancelledBeforeSuspend) {
              cancelledBeforeSuspend = true;
              const cancelRes = await manager.cancelRun(args[0].runId);
              expect(cancelRes?.run.status).toBe('cancelling');
            }
            return origSuspend(...args);
          };
        }
        return Reflect.get(target, prop, receiver);
      },
    });

    let gatedExecuted = 0;
    const worker = new WorkerRuntime({
      workerId: 'worker-cancel-race',
      store: racedStore,
      eventBus: bus,
      maxConcurrency: 1,
      leaseMs: 5_000,
      minBackoffMs: 20,
      maxBackoffMs: 100,
      reaperIntervalMs: 0,
      toolsFactory: () => [
        defineTool({
          name: 'create_ticket',
          description: 'gated',
          inputSchema: z.object({ title: z.string() }),
          requiresApproval: true,
          execute: () => {
            gatedExecuted += 1;
            return { ticketId: 'INC-NEVER' };
          },
        }),
      ],
      modelFactory: () =>
        new ScriptedMockModel([
          {
            finishReason: 'tool_calls',
            toolCalls: [{ id: 'tc_race', name: 'create_ticket', arguments: { title: 'race' } }],
            usage: { inputTokens: 10, outputTokens: 5, totalTokens: 15 },
          },
        ]),
      onError: err => runtimeErrors.push(err),
    });
    activeWorkers.push(worker);
    await worker.start();

    const run = await manager.createRun({ userPrompt: 'CANCEL_SUSPEND_RACE' });
    await waitForCondition(async () => cancelledBeforeSuspend && worker.activeRunCount === 0);

    expect(runtimeErrors).toEqual([]);
    const finalRun = await store.getRun(run.runId);
    expect(finalRun?.status).toBe('cancelled');
    expect(finalRun?.stopReason).toBe('cancelled');
    expect(await store.listApprovalsByRun(run.runId)).toEqual([]);
    expect(gatedExecuted).toBe(0);
    const events = await store.listEventsAfter(run.runId, 0);
    expect(events.at(-1)?.type).toBe('run.cancelled');
  });
});
