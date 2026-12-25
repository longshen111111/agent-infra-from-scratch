import type { AddressInfo } from 'node:net';
import type { Server } from 'node:http';
import { afterEach, describe, expect, it } from 'vitest';
import { z } from 'zod';
import {
  type LanguageModel,
  type Message,
  type ModelResponse,
  type ToolDefinition,
} from '@agent-infra/core';
import type { ApprovalRecord } from './approvals.js';
import { DistributedRunManager } from './distributed/distributed-run-manager.js';
import { InMemoryRunStore, type RunEvent, type RunRecord } from './run-store.js';
import { RunManager } from './run-manager.js';
import { createRunServer } from './server.js';

interface ParsedSseFrame {
  id: number;
  event: string;
  data: RunEvent;
}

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

function parseSseBlock(block: string): ParsedSseFrame | null {
  const lines = block.split('\n').filter(line => line.length > 0 && !line.startsWith(':'));
  if (lines.length === 0) return null;

  let id = 0;
  let event = '';
  let dataRaw = '';
  for (const line of lines) {
    if (line.startsWith('id:')) {
      id = Number.parseInt(line.slice(3).trim(), 10);
    } else if (line.startsWith('event:')) {
      event = line.slice(6).trim();
    } else if (line.startsWith('data:')) {
      dataRaw += line.slice(5).trim();
    }
  }
  if (!dataRaw) return null;
  return { id, event, data: JSON.parse(dataRaw) as RunEvent };
}

async function openSseCollector(url: string) {
  const controller = new AbortController();
  const res = await fetch(url, { signal: controller.signal });
  expect(res.status).toBe(200);
  expect(res.headers.get('content-type')).toContain('text/event-stream');

  const reader = res.body!.getReader();
  const decoder = new TextDecoder();
  const frames: ParsedSseFrame[] = [];
  let closed = false;

  const pump = (async () => {
    let buffer = '';
    try {
      while (true) {
        const { value, done } = await reader.read();
        if (done) break;
        buffer += decoder.decode(value, { stream: true });

        let sepIndex = buffer.indexOf('\n\n');
        while (sepIndex !== -1) {
          const rawBlock = buffer.slice(0, sepIndex);
          buffer = buffer.slice(sepIndex + 2);
          const frame = parseSseBlock(rawBlock);
          if (frame) {
            frames.push(frame);
          }
          sepIndex = buffer.indexOf('\n\n');
        }
      }
    } catch (err) {
      if (!(err instanceof Error && err.name === 'AbortError')) {
        throw err;
      }
    } finally {
      closed = true;
      reader.releaseLock();
    }
    return frames;
  })();

  return {
    frames,
    pump,
    isClosed: () => closed,
    abort: () => controller.abort(),
  };
}

async function waitForCondition(
  predicate: () => boolean | Promise<boolean>,
  timeoutMs = 3000,
  intervalMs = 15,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise(r => setTimeout(r, intervalMs));
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for condition`);
}

function createHitlHarness(options?: { defaultApprovalTimeoutMs?: number }) {
  let llmCalls = 0;
  let readLogsCalls = 0;
  let createTicketCalls = 0;
  let postNoticeCalls = 0;
  const seenMessagesOnTurn2: Message[] = [];

  const model: LanguageModel = {
    generate: async ({ messages }) => {
      llmCalls += 1;
      if (llmCalls === 1) {
        const response: ModelResponse = {
          finishReason: 'tool_calls',
          toolCalls: [
            { id: 'tc_read', name: 'read_logs', arguments: { keyword: 'ERROR' } },
            { id: 'tc_ticket', name: 'create_ticket', arguments: { title: 'Fix pool' } },
            { id: 'tc_notice', name: 'post_notice', arguments: { channel: 'ops' } },
          ],
          usage: { inputTokens: 100, outputTokens: 40, totalTokens: 140 },
        };
        return response;
      }

      seenMessagesOnTurn2.push(...messages);
      return {
        finishReason: 'stop',
        text: JSON.stringify({
          rootCause: 'Database connection pool exhausted',
          evidence: [{ lineNumber: 42, excerpt: 'ERROR db pool exhausted' }],
        }),
        usage: { inputTokens: 150, outputTokens: 50, totalTokens: 200 },
      };
    },
  };

  const tools: ToolDefinition[] = [
    {
      name: 'read_logs',
      description: 'Read log lines',
      inputSchema: z.object({ keyword: z.string().min(1) }),
      execute: async ({ keyword }, ctx) => {
        readLogsCalls += 1;
        ctx.recordObservedLogLines([42]);
        return { keyword, lines: [{ lineNumber: 42, text: 'ERROR db pool exhausted' }] };
      },
    },
    {
      name: 'create_ticket',
      description: 'Create high-risk production ticket',
      inputSchema: z.object({ title: z.string().min(1) }),
      requiresApproval: true,
      execute: async ({ title }) => {
        createTicketCalls += 1;
        return { ticketId: 'INC-101', title };
      },
    },
    {
      name: 'post_notice',
      description: 'Post follow-up notice',
      inputSchema: z.object({ channel: z.string().min(1) }),
      execute: async ({ channel }) => {
        postNoticeCalls += 1;
        return { posted: true, channel };
      },
    },
  ];

  const store = new InMemoryRunStore();
  const manager = new RunManager({
    store,
    createModel: () => model,
    createTools: () => tools,
    defaultApprovalTimeoutMs: options?.defaultApprovalTimeoutMs,
  });

  return {
    store,
    manager,
    getCounts: () => ({ llmCalls, readLogsCalls, createTicketCalls, postNoticeCalls }),
    seenMessagesOnTurn2,
  };
}

describe('Module 5 AC-2: Single-mode HITL HTTP/SSE approval lifecycle', () => {
  const openServers: Server[] = [];

  afterEach(async () => {
    while (openServers.length > 0) {
      await stopServer(openServers.pop()!);
    }
  });

  it('suspends, keeps SSE open, releases active controller, and completes once approved without rerunning prior work', async () => {
    const harness = createHitlHarness();
    const server = createRunServer({ store: harness.store, manager: harness.manager, heartbeatMs: 0 });
    openServers.push(server);
    const baseUrl = await startServer(server);

    const submitRes = await fetch(`${baseUrl}/runs`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'Investigate DB issue', approvalTimeoutMs: 60_000 }),
    });
    expect(submitRes.status).toBe(202);
    const { runId } = (await submitRes.json()) as { runId: string };

    const sse = await openSseCollector(`${baseUrl}/runs/${runId}/events`);
    await waitForCondition(() => sse.frames.some(f => f.event === 'run.suspended'));

    expect(sse.frames.some(f => f.event === 'approval.requested')).toBe(true);
    expect(sse.isClosed()).toBe(false);
    expect(harness.manager.getActiveControllerCount()).toBe(0);
    expect(harness.getCounts()).toEqual({
      llmCalls: 1,
      readLogsCalls: 1,
      createTicketCalls: 0,
      postNoticeCalls: 0,
    });

    const midRun = (await (await fetch(`${baseUrl}/runs/${runId}`)).json()) as RunRecord;
    expect(midRun.status).toBe('waiting_approval');
    expect(midRun.pendingApprovalId).toBeTruthy();
    expect(midRun.approvalTimeoutMs).toBe(60_000);
    const approvalId = midRun.pendingApprovalId!;

    const listRes = await fetch(`${baseUrl}/runs/${runId}/approvals`);
    expect(listRes.status).toBe(200);
    const listBody = (await listRes.json()) as { runId: string; approvals: ApprovalRecord[] };
    expect(listBody.runId).toBe(runId);
    expect(listBody.approvals).toHaveLength(1);
    expect(listBody.approvals[0]?.approvalId).toBe(approvalId);
    expect(listBody.approvals[0]?.status).toBe('pending');
    expect(listBody.approvals[0]?.expiresAt).toBeTruthy();

    const detailRes = await fetch(`${baseUrl}/approvals/${approvalId}`);
    expect(detailRes.status).toBe(200);
    const detail = (await detailRes.json()) as ApprovalRecord;
    expect(detail.toolName).toBe('create_ticket');
    expect(detail.arguments).toEqual({ title: 'Fix pool' });

    const decideRes = await fetch(`${baseUrl}/approvals/${approvalId}/decision`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        decision: 'approved',
        decidedBy: 'alice',
        comment: 'Proceed',
        idempotencyKey: 'idem-approve-1',
      }),
    });
    expect(decideRes.status).toBe(200);
    const decideBody = (await decideRes.json()) as {
      approval: ApprovalRecord;
      run: { runId: string; status: string };
      changed: boolean;
      alreadyDecided: boolean;
    };
    expect(decideBody.changed).toBe(true);
    expect(decideBody.alreadyDecided).toBe(false);
    expect(decideBody.approval.status).toBe('approved');
    expect(decideBody.approval.decidedBy).toBe('alice');
    expect(decideBody.run).toEqual({ runId, status: 'queued' });

    const allFrames = await sse.pump;
    const types = allFrames.map(f => f.event);
    expect(types).toContain('approval.requested');
    expect(types).toContain('run.suspended');
    expect(types).toContain('approval.decided');
    expect(types).toContain('run.resumed');
    expect(types[types.length - 1]).toBe('run.completed');
    expect(allFrames.map(f => f.id)).toEqual(
      Array.from({ length: allFrames.length }, (_, idx) => idx + 1),
    );

    const suspendedIdx = types.indexOf('run.suspended');
    const decidedIdx = types.indexOf('approval.decided');
    const queuedAfterDecisionIdx = types.indexOf('run.queued', decidedIdx);
    const resumedIdx = types.indexOf('run.resumed');
    expect(suspendedIdx).toBeLessThan(decidedIdx);
    expect(decidedIdx).toBeLessThan(queuedAfterDecisionIdx);
    expect(queuedAfterDecisionIdx).toBeLessThan(resumedIdx);

    expect(harness.getCounts()).toEqual({
      llmCalls: 2,
      readLogsCalls: 1,
      createTicketCalls: 1,
      postNoticeCalls: 1,
    });

    const finalRun = (await (await fetch(`${baseUrl}/runs/${runId}`)).json()) as RunRecord;
    expect(finalRun.status).toBe('completed');
    expect(finalRun.pendingApprovalId).toBeUndefined();
    expect(finalRun.stepCount).toBe(2);
    expect(finalRun.usage).toEqual({ inputTokens: 250, outputTokens: 90, totalTokens: 340 });
    expect(harness.manager.getActiveControllerCount()).toBe(0);
    expect(harness.store.getListenerCount(runId)).toBe(0);
  });

  it('skips high-risk tool execution on rejection and injects structured rejection into the model', async () => {
    const harness = createHitlHarness();
    const server = createRunServer({ store: harness.store, manager: harness.manager, heartbeatMs: 0 });
    openServers.push(server);
    const baseUrl = await startServer(server);

    const { runId } = (await (
      await fetch(`${baseUrl}/runs`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ userPrompt: 'Investigate DB issue' }),
      })
    ).json()) as { runId: string };

    await waitForCondition(async () => (await harness.store.getRun(runId))?.status === 'waiting_approval');
    const approvalId = (await harness.store.getRun(runId))!.pendingApprovalId!;

    const decideRes = await fetch(`${baseUrl}/approvals/${approvalId}/decision`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        decision: 'rejected',
        decidedBy: 'bob',
        comment: 'Too risky right now',
      }),
    });
    expect(decideRes.status).toBe(200);

    await waitForCondition(async () => (await harness.store.getRun(runId))?.status === 'completed');
    expect(harness.getCounts()).toEqual({
      llmCalls: 2,
      readLogsCalls: 1,
      createTicketCalls: 0,
      postNoticeCalls: 1,
    });

    const ticketMsg = harness.seenMessagesOnTurn2.find(
      m => m.role === 'tool' && m.toolCallId === 'tc_ticket',
    );
    expect(ticketMsg).toBeDefined();
    expect(JSON.parse(ticketMsg!.role === 'tool' ? ticketMsg!.content : '{}')).toMatchObject({
      ok: false,
      code: 'APPROVAL_REJECTED',
      decidedBy: 'bob',
      comment: 'Too risky right now',
    });
  });

  it('enforces concurrency exclusivity (one 200, one 409) and idempotency key replay semantics', async () => {
    const harness = createHitlHarness();
    const server = createRunServer({ store: harness.store, manager: harness.manager, heartbeatMs: 0 });
    openServers.push(server);
    const baseUrl = await startServer(server);

    const { runId } = (await (
      await fetch(`${baseUrl}/runs`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ userPrompt: 'Concurrent approval test' }),
      })
    ).json()) as { runId: string };

    await waitForCondition(async () => (await harness.store.getRun(runId))?.status === 'waiting_approval');
    const approvalId = (await harness.store.getRun(runId))!.pendingApprovalId!;

    const [resA, resB] = await Promise.all([
      fetch(`${baseUrl}/approvals/${approvalId}/decision`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ decision: 'approved', decidedBy: 'alice', idempotencyKey: 'k-approve' }),
      }),
      fetch(`${baseUrl}/approvals/${approvalId}/decision`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ decision: 'rejected', decidedBy: 'bob', idempotencyKey: 'k-reject' }),
      }),
    ]);

    const statuses = [resA.status, resB.status].sort((a, b) => a - b);
    expect(statuses).toEqual([200, 409]);

    const winnerRes = resA.status === 200 ? resA : resB;
    const loserRes = resA.status === 409 ? resA : resB;
    const winnerBody = (await winnerRes.json()) as {
      approval: ApprovalRecord;
      changed: boolean;
      alreadyDecided: boolean;
    };
    const loserBody = (await loserRes.json()) as {
      error: string;
      approvalStatus: string;
      runStatus: string;
    };

    expect(winnerBody.changed).toBe(true);
    expect(winnerBody.alreadyDecided).toBe(false);
    expect(loserBody.error).toBeTruthy();
    expect(loserBody.approvalStatus).toBe(winnerBody.approval.status);
    expect(loserBody.runStatus).toBeTruthy();

    await waitForCondition(async () => (await harness.store.getRun(runId))?.status === 'completed');

    const winningDecision = winnerBody.approval.status as 'approved' | 'rejected';
    const winningKey = winningDecision === 'approved' ? 'k-approve' : 'k-reject';
    const oppositeDecision = winningDecision === 'approved' ? 'rejected' : 'approved';

    const replayRes = await fetch(`${baseUrl}/approvals/${approvalId}/decision`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ decision: winningDecision, idempotencyKey: winningKey }),
    });
    expect(replayRes.status).toBe(200);
    expect(await replayRes.json()).toMatchObject({
      changed: false,
      alreadyDecided: true,
      approval: { status: winningDecision },
      run: { runId, status: 'completed' },
    });

    const mismatchRes = await fetch(`${baseUrl}/approvals/${approvalId}/decision`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ decision: oppositeDecision, idempotencyKey: winningKey }),
    });
    expect(mismatchRes.status).toBe(409);
  });

  it('validates 400 and 404 error boundaries for approval routes', async () => {
    const harness = createHitlHarness();
    const server = createRunServer({ store: harness.store, manager: harness.manager, heartbeatMs: 0 });
    openServers.push(server);
    const baseUrl = await startServer(server);

    expect((await fetch(`${baseUrl}/runs/run_missing/approvals`)).status).toBe(404);
    expect((await fetch(`${baseUrl}/approvals/apr_missing`)).status).toBe(404);

    const missingDecide = await fetch(`${baseUrl}/approvals/apr_missing/decision`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ decision: 'approved' }),
    });
    expect(missingDecide.status).toBe(404);

    const badJson = await fetch(`${baseUrl}/approvals/apr_any/decision`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: '{not-json',
    });
    expect(badJson.status).toBe(400);

    const emptyBody = await fetch(`${baseUrl}/approvals/apr_any/decision`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: '',
    });
    expect(emptyBody.status).toBe(400);

    const emptyObject = await fetch(`${baseUrl}/approvals/apr_any/decision`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({}),
    });
    expect(emptyObject.status).toBe(400);

    const badDecision = await fetch(`${baseUrl}/approvals/apr_any/decision`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ decision: 'maybe' }),
    });
    expect(badDecision.status).toBe(400);

    const blankDecidedBy = await fetch(`${baseUrl}/approvals/apr_any/decision`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ decision: 'approved', decidedBy: '   ' }),
    });
    expect(blankDecidedBy.status).toBe(400);

    const badTimeout = await fetch(`${baseUrl}/runs`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'test', approvalTimeoutMs: 0 }),
    });
    expect(badTimeout.status).toBe(400);
  });

  it('cancels waiting_approval atomically, cancels pending approval, and rejects late decisions with 409', async () => {
    const harness = createHitlHarness();
    const server = createRunServer({ store: harness.store, manager: harness.manager, heartbeatMs: 0 });
    openServers.push(server);
    const baseUrl = await startServer(server);

    const { runId } = (await (
      await fetch(`${baseUrl}/runs`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ userPrompt: 'Cancel while suspended' }),
      })
    ).json()) as { runId: string };

    const sse = await openSseCollector(`${baseUrl}/runs/${runId}/events`);
    await waitForCondition(() => sse.frames.some(f => f.event === 'run.suspended'));
    const approvalId = (await harness.store.getRun(runId))!.pendingApprovalId!;

    const cancelRes = await fetch(`${baseUrl}/runs/${runId}/cancel`, { method: 'POST' });
    expect(cancelRes.status).toBe(200);
    expect(await cancelRes.json()).toEqual({
      runId,
      status: 'cancelled',
      changed: true,
      alreadyTerminal: false,
    });

    const frames = await sse.pump;
    const types = frames.map(f => f.event);
    expect(types).not.toContain('run.cancelling');
    expect(types).toContain('approval.decided');
    expect(types[types.length - 1]).toBe('run.cancelled');

    const approval = await harness.store.getApproval(approvalId);
    expect(approval?.status).toBe('cancelled');

    const lateDecide = await fetch(`${baseUrl}/approvals/${approvalId}/decision`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ decision: 'approved', decidedBy: 'late-user' }),
    });
    expect(lateDecide.status).toBe(409);
    expect(await lateDecide.json()).toMatchObject({
      approvalStatus: 'cancelled',
      runStatus: 'cancelled',
    });
    expect((await harness.store.getRun(runId))?.status).toBe('cancelled');
    expect(harness.getCounts().createTicketCalls).toBe(0);
  });

  it('supports DistributedRunManager approval delegation, default timeout, and waiting_approval cancellation', async () => {
    const store = new InMemoryRunStore();
    const manager = new DistributedRunManager({
      store,
      defaultApprovalTimeoutMs: 12_345,
    });
    const run = await manager.createRun({ userPrompt: 'distributed approval test' });
    expect(run.approvalTimeoutMs).toBe(12_345);

    await store.transitionRunWithEvent({
      runId: run.runId,
      expectedStatuses: ['queued'],
      to: 'running',
      eventType: 'run.started',
    });
    const { approval } = await store.suspendRunForApproval({
      runId: run.runId,
      step: 1,
      toolCallId: 'tc_dist_1',
      toolName: 'create_ticket',
      arguments: { title: 'dist' },
    });

    const decided = await manager.decideApproval({
      approvalId: approval.approvalId,
      decision: 'approved',
      decidedBy: 'ops',
    });
    expect(decided.kind).toBe('applied');
    expect((await store.getRun(run.runId))?.status).toBe('queued');

    const run2 = await manager.createRun({ userPrompt: 'distributed cancel test' });
    await store.transitionRunWithEvent({
      runId: run2.runId,
      expectedStatuses: ['queued'],
      to: 'running',
      eventType: 'run.started',
    });
    const { approval: approval2 } = await store.suspendRunForApproval({
      runId: run2.runId,
      step: 1,
      toolCallId: 'tc_dist_2',
      toolName: 'create_ticket',
      arguments: { title: 'dist-2' },
    });

    const cancelled = await manager.cancelRun(run2.runId);
    expect(cancelled?.changed).toBe(true);
    expect(cancelled?.run.status).toBe('cancelled');
    expect(cancelled?.run.stopReason).toBe('cancelled');
    expect((await store.getApproval(approval2.approvalId))?.status).toBe('cancelled');
  });
});
