import type { Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { Pool } from 'pg';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { z } from 'zod';
import {
  defineTool,
  ScriptedMockModel,
  type LanguageModel,
  type ToolDefinition,
} from '@agent-infra/core';
import { ensureSchema, truncateAllTables } from './db/schema.js';
import { PgRunStore } from './db/pg-run-store.js';
import { DistributedRunManager } from './distributed/distributed-run-manager.js';
import { PgListenEventBus } from './distributed/event-bus.js';
import { WorkerRuntime } from './distributed/worker-runtime.js';
import type { RunEvent, RunRecord } from './run-store.js';
import { createRunServer } from './server.js';
import type { ApprovalRecord } from './approvals.js';

const DATABASE_URL =
  process.env.TEST_DATABASE_URL ??
  process.env.DATABASE_URL ??
  'postgresql://agent_infra:agent_infra_dev@127.0.0.1:5432/agent_infra';

interface ParsedSseFrame {
  id: number;
  event: string;
  data: RunEvent;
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

async function collectSseEvents(
  url: string,
  options?: {
    headers?: Record<string, string>;
    onFrame?: (frame: ParsedSseFrame) => void | Promise<void>;
    stopWhen?: (frames: ParsedSseFrame[]) => boolean;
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
          await options?.onFrame?.(frame);
          if (options?.stopWhen?.(frames)) {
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

function createDiagnosticReport(rootCause: string, lineNumber = 10): string {
  return JSON.stringify({
    rootCause,
    evidence: [{ lineNumber, excerpt: 'ERROR db_pool exhausted' }],
  });
}

describe('Module 5 HITL Distributed Flow (AC-3 & AC-4, Real PG 16)', () => {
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

  it('AC-3a: releases slot & PG lease on suspend, completes Run B while Run A waits, and Worker-2 takes over after approval without re-running step 1', async () => {
    const store = new PgRunStore({ pool });
    const manager = new DistributedRunManager({ store, defaultMaxAttempts: 2 });
    const readLogsCalls: string[] = [];
    const createTicketCalls: string[] = [];
    const postNoticeCalls: string[] = [];
    const llmCalls: string[] = [];
    const claimedBy: Array<{ runId: string; workerId: string; token: number; isRecovery: boolean }> = [];
    const errors: Error[] = [];

    const makeTools = (): ToolDefinition[] => [
      defineTool({
        name: 'read_logs',
        description: 'read logs',
        inputSchema: z.object({ tag: z.string() }),
        execute: ({ tag }, ctx) => {
          readLogsCalls.push(`${ctx.runId}:${tag}`);
          ctx.recordObservedLogLines([10]);
          return { line: 10, text: 'ERROR db_pool exhausted' };
        },
      }),
      defineTool({
        name: 'create_ticket',
        description: 'high-risk ticket creation',
        inputSchema: z.object({ title: z.string() }),
        requiresApproval: true,
        execute: ({ title }, ctx) => {
          createTicketCalls.push(`${ctx.runId}:${title}`);
          return { ticketId: 'INC-300' };
        },
      }),
      defineTool({
        name: 'post_notice',
        description: 'post notice',
        inputSchema: z.object({ text: z.string() }),
        execute: ({ text }, ctx) => {
          postNoticeCalls.push(`${ctx.runId}:${text}`);
          return { ok: true };
        },
      }),
    ];

    const makeModel = (runId: string, isRecovery: boolean, prompt: string): LanguageModel => {
      if (prompt.includes('RUN_B')) {
        return {
          generate: async () => {
            llmCalls.push(`${runId}:b`);
            return {
              finishReason: 'stop',
              text: JSON.stringify({
                rootCause: 'Run B completed immediately',
                evidence: [],
                missingEvidenceReason: 'no logs required',
              }),
              usage: { inputTokens: 10, outputTokens: 10, totalTokens: 20 },
            };
          },
        };
      }
      if (!isRecovery) {
        return {
          generate: async () => {
            llmCalls.push(`${runId}:step1`);
            return {
              finishReason: 'tool_calls',
              toolCalls: [
                { id: 'tc_read', name: 'read_logs', arguments: { tag: 'pay' } },
                { id: 'tc_ticket', name: 'create_ticket', arguments: { title: 'DB down' } },
                { id: 'tc_notice', name: 'post_notice', arguments: { text: 'created' } },
              ],
              usage: { inputTokens: 50, outputTokens: 20, totalTokens: 70 },
            };
          },
        };
      }
      return {
        generate: async () => {
          llmCalls.push(`${runId}:step2`);
          return {
            finishReason: 'stop',
            text: createDiagnosticReport('DB pool exhausted and ticket created'),
            usage: { inputTokens: 40, outputTokens: 15, totalTokens: 55 },
          };
        },
      };
    };

    const bus1 = await createBus(['run_available', 'run_cancel']);
    const worker1 = new WorkerRuntime({
      workerId: 'worker-1',
      store,
      eventBus: bus1,
      maxConcurrency: 1,
      leaseMs: 5_000,
      minBackoffMs: 20,
      maxBackoffMs: 100,
      reaperIntervalMs: 0,
      modelFactory: ({ run, isRecovery }) => makeModel(run.runId, isRecovery, run.userPrompt),
      toolsFactory: () => makeTools(),
      onRunClaimed: c =>
        claimedBy.push({
          runId: c.run.runId,
          workerId: 'worker-1',
          token: c.fence.fencingToken,
          isRecovery: c.isRecovery,
        }),
      onError: err => errors.push(err),
    });
    activeWorkers.push(worker1);
    await worker1.start();

    const runA = await manager.createRun({ userPrompt: 'RUN_A_HITL', maxAttempts: 2 });
    await waitForCondition(async () => (await store.getRun(runA.runId))?.status === 'waiting_approval');

    const pgRow = await pool.query<{
      status: string;
      lease_owner: string | null;
      lease_expires_at: Date | null;
      fencing_token: number;
    }>(`SELECT status, lease_owner, lease_expires_at, fencing_token FROM runs WHERE run_id = $1`, [
      runA.runId,
    ]);
    expect(pgRow.rows[0]?.status).toBe('waiting_approval');
    expect(pgRow.rows[0]?.lease_owner).toBeNull();
    expect(pgRow.rows[0]?.lease_expires_at).toBeNull();
    expect(Number(pgRow.rows[0]?.fencing_token)).toBe(1);
    expect(worker1.activeRunCount).toBe(0);
    expect(readLogsCalls).toEqual([`${runA.runId}:pay`]);
    expect(createTicketCalls).toEqual([]);
    expect(postNoticeCalls).toEqual([]);

    // Run A 仍未审批，同一 maxConcurrency=1 的 Worker-1 应立刻认领并跑完 Run B
    const runB = await manager.createRun({ userPrompt: 'RUN_B_FAST' });
    await waitForCondition(async () => (await store.getRun(runB.runId))?.status === 'completed');
    expect((await store.getRun(runA.runId))?.status).toBe('waiting_approval');

    // 停掉 Worker-1 后启动 Worker-2，确保批准后由 Worker-2 跨节点接管
    await worker1.stop();
    const bus2 = await createBus(['run_available', 'run_cancel']);
    const worker2 = new WorkerRuntime({
      workerId: 'worker-2',
      store,
      eventBus: bus2,
      maxConcurrency: 1,
      leaseMs: 5_000,
      minBackoffMs: 20,
      maxBackoffMs: 100,
      reaperIntervalMs: 0,
      modelFactory: ({ run, isRecovery }) => makeModel(run.runId, isRecovery, run.userPrompt),
      toolsFactory: () => makeTools(),
      onRunClaimed: c =>
        claimedBy.push({
          runId: c.run.runId,
          workerId: 'worker-2',
          token: c.fence.fencingToken,
          isRecovery: c.isRecovery,
        }),
      onError: err => errors.push(err),
    });
    activeWorkers.push(worker2);
    await worker2.start();

    const approvals = await store.listApprovalsByRun(runA.runId);
    expect(approvals).toHaveLength(1);
    const decided = await manager.decideApproval({
      approvalId: approvals[0]!.approvalId,
      decision: 'approved',
      decidedBy: 'oncall',
    });
    expect(decided.kind).toBe('applied');

    await waitForCondition(async () => (await store.getRun(runA.runId))?.status === 'completed');
    const finalA = await store.getRun(runA.runId);
    expect(finalA?.stepCount).toBe(2);
    expect(finalA?.usage?.totalTokens).toBe(125);
    expect(finalA?.fencingToken).toBe(2);
    expect(readLogsCalls).toEqual([`${runA.runId}:pay`]);
    expect(createTicketCalls).toEqual([`${runA.runId}:DB down`]);
    expect(postNoticeCalls).toEqual([`${runA.runId}:created`]);
    expect(llmCalls.filter(c => c.startsWith(`${runA.runId}:`))).toEqual([
      `${runA.runId}:step1`,
      `${runA.runId}:step2`,
    ]);
    const claimsA = claimedBy.filter(c => c.runId === runA.runId);
    expect(claimsA).toEqual([
      { runId: runA.runId, workerId: 'worker-1', token: 1, isRecovery: false },
      { runId: runA.runId, workerId: 'worker-2', token: 2, isRecovery: true },
    ]);
    expect(errors).toEqual([]);
  });

  it('AC-3b: survives 3 consecutive suspend/approve cycles when maxAttempts=2 without poison-pill reaping', async () => {
    const store = new PgRunStore({ pool });
    const manager = new DistributedRunManager({ store, defaultMaxAttempts: 2 });
    const bus = await createBus(['run_available', 'run_cancel']);
    const executedSteps: string[] = [];
    const tokens: number[] = [];

    const gatedTool = defineTool({
      name: 'gated_action',
      description: 'requires approval every time',
      inputSchema: z.object({ stepLabel: z.string() }),
      requiresApproval: true,
      execute: ({ stepLabel }) => {
        executedSteps.push(stepLabel);
        return { done: stepLabel };
      },
    });

    const worker = new WorkerRuntime({
      workerId: 'worker-multi-hitl',
      store,
      eventBus: bus,
      maxConcurrency: 1,
      leaseMs: 5_000,
      minBackoffMs: 20,
      maxBackoffMs: 100,
      reaperIntervalMs: 50,
      toolsFactory: () => [gatedTool],
      modelFactory: () => ({
        generate: async ({ messages }) => {
          const doneCount = messages.filter(m => m.role === 'tool').length;
          if (doneCount < 3) {
            const label = `s${doneCount + 1}`;
            return {
              finishReason: 'tool_calls',
              toolCalls: [{ id: `tc_${label}`, name: 'gated_action', arguments: { stepLabel: label } }],
              usage: { inputTokens: 10, outputTokens: 5, totalTokens: 15 },
            };
          }
          return {
            finishReason: 'stop',
            text: JSON.stringify({
              rootCause: 'Completed 3 approvals',
              evidence: [],
              missingEvidenceReason: 'workflow test',
            }),
            usage: { inputTokens: 10, outputTokens: 5, totalTokens: 15 },
          };
        },
      }),
      onRunClaimed: c => tokens.push(c.fence.fencingToken),
    });
    activeWorkers.push(worker);
    await worker.start();

    const run = await manager.createRun({ userPrompt: 'THREE_APPROVALS', maxAttempts: 2 });

    for (let i = 1; i <= 3; i += 1) {
      await waitForCondition(async () => {
        const current = await store.getRun(run.runId);
        const approvals = await store.listApprovalsByRun(run.runId);
        return current?.status === 'waiting_approval' && approvals.filter(a => a.status === 'pending').length === 1;
      });
      const approvals = await store.listApprovalsByRun(run.runId);
      const pending = approvals.find(a => a.status === 'pending')!;
      const decided = await manager.decideApproval({
        approvalId: pending.approvalId,
        decision: 'approved',
        decidedBy: `reviewer-${i}`,
      });
      expect(decided.kind).toBe('applied');
    }

    await waitForCondition(async () => (await store.getRun(run.runId))?.status === 'completed');
    const finalRun = await store.getRun(run.runId);
    expect(finalRun?.status).toBe('completed');
    expect(finalRun?.attemptCount).toBeLessThanOrEqual(2);
    expect(executedSteps).toEqual(['s1', 's2', 's3']);
    expect(tokens).toEqual([1, 2, 3, 4]);
  });

  it('AC-4a: stateless API-1 & API-2 cross-node approval delivery and Last-Event-ID seamless resume', async () => {
    const store = new PgRunStore({ pool });
    const api1Bus = await createBus(['run_events']);
    const api2Bus = await createBus(['run_events']);
    const workerBus = await createBus(['run_available', 'run_cancel']);

    const api1Server = createRunServer({
      store,
      manager: new DistributedRunManager({ store }),
      eventBus: api1Bus,
      heartbeatMs: 5_000,
      sseFallbackPollMs: 1_000,
    });
    const api2Server = createRunServer({
      store,
      manager: new DistributedRunManager({ store }),
      eventBus: api2Bus,
      heartbeatMs: 5_000,
      sseFallbackPollMs: 1_000,
    });
    activeServers.push(api1Server, api2Server);
    const api1Url = await startHttpServer(api1Server);
    const api2Url = await startHttpServer(api2Server);

    const worker = new WorkerRuntime({
      workerId: 'worker-ac4a',
      store,
      eventBus: workerBus,
      maxConcurrency: 1,
      leaseMs: 5_000,
      minBackoffMs: 20,
      maxBackoffMs: 100,
      reaperIntervalMs: 0,
      toolsFactory: () => [
        defineTool({
          name: 'create_ticket',
          description: 'create ticket',
          inputSchema: z.object({ title: z.string() }),
          requiresApproval: true,
          execute: () => ({ ticketId: 'INC-404' }),
        }),
      ],
      modelFactory: ({ isRecovery }) =>
        new ScriptedMockModel(
          isRecovery
            ? [
                {
                  finishReason: 'stop',
                  text: JSON.stringify({
                    rootCause: 'Approved across API nodes',
                    evidence: [],
                    missingEvidenceReason: 'cross-node SSE test',
                  }),
                  usage: { inputTokens: 20, outputTokens: 10, totalTokens: 30 },
                },
              ]
            : [
                {
                  finishReason: 'tool_calls',
                  toolCalls: [{ id: 'tc_x', name: 'create_ticket', arguments: { title: 'Cross node' } }],
                  usage: { inputTokens: 20, outputTokens: 10, totalTokens: 30 },
                },
              ],
        ),
    });
    activeWorkers.push(worker);
    await worker.start();

    const createRes = await fetch(`${api1Url}/runs`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'CROSS_NODE_APPROVAL' }),
    });
    expect(createRes.status).toBe(202);
    const created = (await createRes.json()) as RunRecord;

    let suspendedSeq = 0;
    let approvalId = '';
    let decidedViaApi1 = false;

    const api2Frames = await collectSseEvents(`${api2Url}/runs/${created.runId}/events`, {
      onFrame: async frame => {
        if (frame.event === 'run.suspended' && !decidedViaApi1) {
          decidedViaApi1 = true;
          suspendedSeq = frame.id;
          approvalId = String(frame.data.payload.approvalId);
          const decideRes = await fetch(`${api1Url}/approvals/${approvalId}/decision`, {
            method: 'POST',
            headers: { 'content-type': 'application/json' },
            body: JSON.stringify({ decision: 'approved', decidedBy: 'api1-reviewer' }),
          });
          expect(decideRes.status).toBe(200);
          const body = (await decideRes.json()) as { changed: boolean; alreadyDecided: boolean };
          expect(body.changed).toBe(true);
          expect(body.alreadyDecided).toBe(false);
        }
      },
    });

    expect(approvalId).toMatch(/^apr_/);
    const types = api2Frames.map(f => f.event);
    expect(types).toContain('approval.requested');
    expect(types).toContain('run.suspended');
    expect(types).toContain('approval.decided');
    expect(types).toContain('run.queued');
    expect(types).toContain('run.resumed');
    expect(types[types.length - 1]).toBe('run.completed');
    const seqs = api2Frames.map(f => f.id);
    expect(seqs).toEqual(Array.from({ length: seqs.length }, (_, i) => i + 1));

    // 从 suspendedSeq 切到 API-1 使用 Last-Event-ID 续传：0 丢失、0 重复
    const api1ResumedFrames = await collectSseEvents(`${api1Url}/runs/${created.runId}/events`, {
      headers: { 'Last-Event-ID': String(suspendedSeq) },
    });
    const expectedTail = api2Frames.filter(f => f.id > suspendedSeq).map(f => `${f.id}:${f.event}`);
    const actualTail = api1ResumedFrames.map(f => `${f.id}:${f.event}`);
    expect(actualTail).toEqual(expectedTail);
  });

  it('AC-4b: cancelling a waiting_approval run atomically cancels its approval and rejects later decisions with 409', async () => {
    const store = new PgRunStore({ pool });
    const apiBus = await createBus(['run_events']);
    const workerBus = await createBus(['run_available', 'run_cancel']);

    const apiServer = createRunServer({
      store,
      manager: new DistributedRunManager({ store }),
      eventBus: apiBus,
      heartbeatMs: 5_000,
    });
    activeServers.push(apiServer);
    const apiUrl = await startHttpServer(apiServer);

    let toolExecuted = 0;
    const worker = new WorkerRuntime({
      workerId: 'worker-ac4b',
      store,
      eventBus: workerBus,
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
            toolExecuted += 1;
            return { ticketId: 'INC-NEVER' };
          },
        }),
      ],
      modelFactory: () =>
        new ScriptedMockModel([
          {
            finishReason: 'tool_calls',
            toolCalls: [{ id: 'tc_cancel', name: 'create_ticket', arguments: { title: 'cancel me' } }],
            usage: { inputTokens: 15, outputTokens: 5, totalTokens: 20 },
          },
        ]),
    });
    activeWorkers.push(worker);
    await worker.start();

    const createRes = await fetch(`${apiUrl}/runs`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'CANCEL_WHILE_WAITING' }),
    });
    expect(createRes.status).toBe(202);
    const created = (await createRes.json()) as RunRecord;

    await waitForCondition(async () => (await store.getRun(created.runId))?.status === 'waiting_approval');
    const approvalsRes = await fetch(`${apiUrl}/runs/${created.runId}/approvals`);
    expect(approvalsRes.status).toBe(200);
    const { approvals } = (await approvalsRes.json()) as { approvals: ApprovalRecord[] };
    expect(approvals).toHaveLength(1);
    const approvalId = approvals[0]!.approvalId;

    const cancelRes = await fetch(`${apiUrl}/runs/${created.runId}/cancel`, { method: 'POST' });
    expect(cancelRes.status).toBe(200);
    const cancelBody = (await cancelRes.json()) as { runId: string; status: string; changed: boolean };
    expect(cancelBody.changed).toBe(true);
    expect(cancelBody.status).toBe('cancelled');

    const storedApproval = await store.getApproval(approvalId);
    expect(storedApproval?.status).toBe('cancelled');
    const events = await store.listEventsAfter(created.runId, 0);
    const tail = events.slice(-2);
    expect(tail.map(e => e.type)).toEqual(['approval.decided', 'run.cancelled']);
    expect(tail[0]!.payload.decision).toBe('cancelled');

    const lateDecideRes = await fetch(`${apiUrl}/approvals/${approvalId}/decision`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ decision: 'approved', decidedBy: 'late-user' }),
    });
    expect(lateDecideRes.status).toBe(409);
    const conflictBody = (await lateDecideRes.json()) as {
      approvalStatus: string;
      runStatus: string;
    };
    expect(conflictBody.approvalStatus).toBe('cancelled');
    expect(conflictBody.runStatus).toBe('cancelled');
    expect((await store.getRun(created.runId))?.status).toBe('cancelled');
    expect(toolExecuted).toBe(0);
  });
});
