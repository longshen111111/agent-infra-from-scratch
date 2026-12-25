import { spawn } from 'node:child_process';
import http, { type Server } from 'node:http';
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
import { PgActionDraftStore, PgSideEffectStore } from './db/pg-side-effects.js';
import type { RunEvent } from './run-store.js';
import { RunManager } from './run-manager.js';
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
const SIGKILL_WORKER_PATH = path.resolve(__dirname, './test-helpers/sigkill-worker.ts');

interface ParsedSseFrame {
  id: number;
  event: string;
  data: RunEvent;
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
  headers?: Record<string, string>,
): Promise<ParsedSseFrame[]> {
  const res = await fetch(url, { headers });
  expect(res.status).toBe(200);
  const reader = res.body!.getReader();
  const decoder = new TextDecoder();
  const frames: ParsedSseFrame[] = [];
  let buffer = '';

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
  reader.releaseLock();
  return frames;
}

async function waitForCondition(
  predicate: () => Promise<boolean> | boolean,
  timeoutMs = 5000,
  intervalMs = 20,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise(r => setTimeout(r, intervalMs));
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for condition`);
}

function createReadLogsTool(onCall?: () => void): ToolDefinition {
  return {
    name: 'read_logs',
    description: 'Read diagnostic log lines',
    inputSchema: z.object({ keyword: z.string().min(1) }),
    execute: ({ keyword }, ctx) => {
      onCall?.();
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

/**
 * 真实 HTTP 模拟外部非事务工单系统（用于验收标准 #6）
 * 支持注入“远端落库后挂起不回包（Crash-Before-Ack / 写超时）”故障，
 * 并可切换是否支持 HTTP Idempotency-Key 去重。
 */
function createMockExternalTicketServer(config: {
  supportsIdempotencyKey: boolean;
  dropFirstPostResponseAfterCommit?: boolean;
}) {
  const tickets: ExternalTicketResult[] = [];
  const byIdempotencyKey = new Map<string, ExternalTicketResult>();
  let postRequestCount = 0;
  let getRequestCount = 0;
  let droppedOnce = false;

  const server = http.createServer(async (req, res) => {
    const url = new URL(req.url ?? '/', 'http://127.0.0.1');

    if (req.method === 'GET' && url.pathname === '/tickets') {
      getRequestCount += 1;
      const clientRef = url.searchParams.get('clientRef') ?? '';
      const found = tickets.find(t => t.clientRef === clientRef) ?? null;
      const payload = JSON.stringify({ ticket: found });
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(payload);
      return;
    }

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

      // 真实在外部系统创建新工单（若不支持 Idempotency-Key，重复 POST 就会真的产生脏重复工单！）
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

      // 故障注入：远端已真实创建工单，但故意不返回 HTTP 响应，触发客户端写超时（unknown_outcome）
      if (config.dropFirstPostResponseAfterCommit && !droppedOnce) {
        droppedOnce = true;
        // 保持 socket 静默直至客户端超时断开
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
    getGetCount: () => getRequestCount,
  };
}

describe('Module 3 Acceptance: Real PostgreSQL Durable Execution, Crash Recovery & Side-Effect Idempotency', () => {
  let pool: Pool;
  const openServers: Server[] = [];

  beforeAll(async () => {
    pool = new Pool({ connectionString: DATABASE_URL });
    await ensureSchema(pool);
  });

  beforeEach(async () => {
    await truncateAllTables(pool);
  });

  afterEach(async () => {
    while (openServers.length > 0) {
      const s = openServers.pop()!;
      await stopHttpServer(s);
    }
  });

  afterAll(async () => {
    await pool.end();
  });

  it('AC-1: persists runs/events/messages/checkpoints in real PG across full server restart with Last-Event-ID replay and O(N) storage', async () => {
    // 进程实例 #1：提交并跑完 Run
    const store1 = new PgRunStore({ pool });
    const manager1 = new RunManager({
      store: store1,
      createModel: () => createTwoStepModel(),
      createTools: () => [createReadLogsTool()],
    });
    const server1 = createRunServer({ store: store1, manager: manager1, heartbeatMs: 0 });
    openServers.push(server1);
    const baseUrl1 = await startHttpServer(server1);

    const submitRes = await fetch(`${baseUrl1}/runs`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'Diagnose PG restart persistence' }),
    });
    expect(submitRes.status).toBe(202);
    const { runId } = (await submitRes.json()) as { runId: string };

    const liveFrames = await collectSseEvents(`${baseUrl1}/runs/${runId}/events`);
    expect(liveFrames[liveFrames.length - 1]?.event).toBe('run.completed');

    // 彻底关闭实例 #1，启动全新实例 #2（零内存状态，全部从 PostgreSQL 读取）
    await stopHttpServer(openServers.pop()!);

    const store2 = new PgRunStore({ pool });
    const manager2 = new RunManager({
      store: store2,
      createModel: () => createTwoStepModel(),
      createTools: () => [createReadLogsTool()],
    });
    const server2 = createRunServer({ store: store2, manager: manager2, heartbeatMs: 0 });
    openServers.push(server2);
    const baseUrl2 = await startHttpServer(server2);

    // 1. 重启后 GET /runs/:id 完整保留终态与报告
    const getRes = await fetch(`${baseUrl2}/runs/${runId}`);
    expect(getRes.status).toBe(200);
    const runRecord = (await getRes.json()) as {
      status: string;
      stepCount: number;
      report?: { evidence: Array<{ lineNumber: number }> };
    };
    expect(runRecord.status).toBe('completed');
    expect(runRecord.stepCount).toBe(2);
    expect(runRecord.report?.evidence.map(e => e.lineNumber)).toEqual([42, 44]);

    // 2. 重启后 GET /runs/:id/events + Last-Event-ID 断线续传完整无缺无重
    const replayFrames = await collectSseEvents(`${baseUrl2}/runs/${runId}/events`, {
      'Last-Event-ID': '3',
    });
    expect(replayFrames.map(f => f.id)).toEqual(liveFrames.slice(3).map(f => f.id));
    expect(replayFrames.map(f => f.event)).toEqual(liveFrames.slice(3).map(f => f.event));

    // 3. 验证方案 3 的真正 O(N) 存储：run_messages 仅存 5 条（system, user, assistant, tool, assistant），checkpoints 仅存 2 条轻量书签
    const msgCountRes = await pool.query<{ cnt: string }>(
      `SELECT COUNT(*)::text AS cnt FROM run_messages WHERE run_id = $1`,
      [runId],
    );
    const cpRowsRes = await pool.query<{ step: number; last_msg_seq: number }>(
      `SELECT step, last_msg_seq FROM checkpoints WHERE run_id = $1 ORDER BY step ASC`,
      [runId],
    );
    expect(Number(msgCountRes.rows[0]!.cnt)).toBe(5);
    expect(cpRowsRes.rows).toEqual([
      { step: 1, last_msg_seq: 4 },
      { step: 2, last_msg_seq: 5 },
    ]);
  });

  it('AC-2: serializes concurrent appendEvent via FOR UPDATE with zero 23505 collisions and enforces Post-Commit Broadcast on rollback', async () => {
    const store = new PgRunStore({ pool });
    const runId = 'run_pg_concurrency';
    const now = new Date().toISOString();
    await store.createRunWithEvent({
      runId,
      status: 'running',
      userPrompt: 'Concurrency test',
      createdAt: now,
      updatedAt: now,
    });

    // 20 个并发 appendEvent 同时抢写同一个 run_id：依靠 FOR UPDATE 严格串行化 last_seq，0 次 23505 冲突
    const appended = await Promise.all(
      Array.from({ length: 20 }, (_, i) =>
        store.appendEvent(runId, 'step.started', { workerIndex: i }),
      ),
    );
    const seqs = appended.map(e => e.seq).sort((a, b) => a - b);
    expect(seqs).toEqual(Array.from({ length: 20 }, (_, i) => i + 2));

    // Post-Commit Broadcast 验证：在 COMMIT 前注入异常触发 ROLLBACK，在线订阅者必须收到 0 条幻影事件
    let shouldFailCommit = true;
    const failingStore = new PgRunStore({
      pool,
      onBeforeCommit: operation => {
        if (shouldFailCommit && operation === 'appendEvent') {
          throw new Error('INJECTED_COMMIT_FAILURE');
        }
      },
    });
    const receivedBySse: RunEvent[] = [];
    const unsubscribe = failingStore.subscribe(runId, ev => receivedBySse.push(ev));

    await expect(
      failingStore.appendEvent(runId, 'tool.started', { toolName: 'phantom' }),
    ).rejects.toThrow('INJECTED_COMMIT_FAILURE');

    // 事务回滚后：在线订阅者绝未收到任何事件，且数据库依然只有 21 条事件
    expect(receivedBySse).toHaveLength(0);
    const eventsInDb = await failingStore.listEventsAfter(runId, 0);
    expect(eventsInDb).toHaveLength(21);

    // 恢复正常提交后，下一条事件精确接续 seq=22 且正常广播
    shouldFailCommit = false;
    const nextEv = await failingStore.appendEvent(runId, 'tool.started', { toolName: 'real' });
    expect(nextEv.seq).toBe(22);
    expect(receivedBySse).toHaveLength(1);
    expect(receivedBySse[0]!.seq).toBe(22);
    unsubscribe();
  });

  it('AC-3: recovers incomplete running runs from latest checkpoint without re-running Step 1 and finalizes crashed cancelling runs', async () => {
    const store1 = new PgRunStore({ pool });
    let process1ReadLogsCount = 0;

    // 进程 #1：正常跑完 Step 1（提交 Checkpoint），在 Step 2 抛错前模拟崩溃（保留 status='running'）
    const runId = 'run_checkpoint_recover';
    const now = new Date().toISOString();
    await store1.createRunWithEvent({
      runId,
      status: 'running',
      userPrompt: 'Recover from step 1 checkpoint',
      createdAt: now,
      updatedAt: now,
    });
    await store1.appendEvent(runId, 'run.started', { status: 'running' });

    // 手动运行 Step 1 并提交 Checkpoint（模拟进程 #1 在 Step 1 结束后、Step 2 前骤停）
    await store1.commitStepCheckpoint({
      runId,
      step: 1,
      newMessages: [
        { msgSeq: 1, message: { role: 'system', content: 'You are a log diagnostics agent.' } },
        { msgSeq: 2, message: { role: 'user', content: 'Recover from step 1 checkpoint' } },
        {
          msgSeq: 3,
          message: {
            role: 'assistant',
            toolCalls: [{ id: 'tc1', name: 'read_logs', arguments: { keyword: 'ERROR' } }],
          },
        },
        {
          msgSeq: 4,
          message: {
            role: 'tool',
            toolCallId: 'tc1',
            toolName: 'read_logs',
            content: JSON.stringify({
              ok: true,
              data: { lines: [{ lineNumber: 42, text: 'ERROR [db-pool] pool exhausted' }] },
            }),
          },
        },
      ],
      checkpoint: {
        step: 1,
        lastMsgSeq: 4,
        usage: { inputTokens: 100, outputTokens: 25, totalTokens: 125 },
        observedLogLines: [42, 44],
        callSignatureCounts: { 'read_logs:{"keyword":"ERROR"}': 1 },
      },
    });
    process1ReadLogsCount = 1;

    // 同时构造一个在 cancelling 途中进程崩溃的 Run
    const cancellingRunId = 'run_crashed_cancelling';
    await store1.createRunWithEvent({
      runId: cancellingRunId,
      status: 'cancelling',
      userPrompt: 'Was cancelling when crashed',
      createdAt: now,
      updatedAt: now,
    });

    // 进程 #2 启动并调用 recoverIncompleteRuns()
    const store2 = new PgRunStore({ pool });
    let process2ReadLogsCount = 0;
    const manager2 = new RunManager({
      store: store2,
      createModel: () =>
        new ScriptedMockModel([
          {
            finishReason: 'stop',
            text: JSON.stringify({
              rootCause: 'DB connection pool exhausted.',
              evidence: [{ lineNumber: 42, excerpt: 'ERROR [db-pool] pool exhausted' }],
            }),
            usage: { inputTokens: 160, outputTokens: 40, totalTokens: 200 },
          },
        ]),
      createTools: () => [
        createReadLogsTool(() => {
          process2ReadLogsCount += 1;
        }),
      ],
    });

    const recoveredIds = await manager2.recoverIncompleteRuns();
    expect(recoveredIds).toEqual(expect.arrayContaining([runId, cancellingRunId]));
    await manager2.waitForRun(runId);

    const recoveredRun = await store2.getRun(runId);
    expect(recoveredRun?.status).toBe('completed');
    expect(recoveredRun?.stepCount).toBe(2);
    expect(recoveredRun?.usage?.totalTokens).toBe(325);
    // 铁证：进程 #2 绝未重跑 Step 1 的 read_logs！
    expect(process1ReadLogsCount).toBe(1);
    expect(process2ReadLogsCount).toBe(0);

    const events = await store2.listEventsAfter(runId, 0);
    expect(events.some(e => e.type === 'run.resumed' && e.payload.resumedFromStep === 1)).toBe(true);
    expect(events[events.length - 1]?.type).toBe('run.completed');

    // 崩溃前处于 cancelling 的任务也被安全收敛为 cancelled
    const finalizedCancel = await store2.getRun(cancellingRunId);
    expect(finalizedCancel?.status).toBe('cancelled');
  });

  it('AC-4: retries transient LLM 429 errors with persisted retry.scheduled events and cancels immediately during backoff on AbortSignal', async () => {
    const store = new PgRunStore({ pool });

    // 子场景 1：前 2 次 429 限流，第 3 次成功，PG 中应记录 2 条 retry.scheduled 事件
    let attempts = 0;
    const flakyModel: LanguageModel = {
      generate: async () => {
        attempts += 1;
        if (attempts <= 2) {
          throw Object.assign(new Error('429 rate limited'), { statusCode: 429 });
        }
        return {
          finishReason: 'stop',
          text: JSON.stringify({
            rootCause: 'Transient issue diagnosed after retry.',
            evidence: [],
            missingEvidenceReason: 'Logs rotated before capture.',
          }),
          usage: { inputTokens: 50, outputTokens: 30, totalTokens: 80 },
        };
      },
    };

    const manager = new RunManager({
      store,
      createModel: () => flakyModel,
      createTools: () => [],
      llmRetryPolicy: { maxAttempts: 3, baseDelayMs: 10, maxDelayMs: 50, jitterRatio: 0 },
    });

    const run = await manager.createRun({ userPrompt: 'Test transient 429 retry' });
    await waitForCondition(async () => (await store.getRun(run.runId))?.status === 'completed');

    const events = await store.listEventsAfter(run.runId, 0);
    const retryEvents = events.filter(e => e.type === 'retry.scheduled');
    expect(retryEvents).toHaveLength(2);
    expect(attempts).toBe(3);

    // 子场景 2：在 5000ms 重试退避等待期间触发 cancelRun，必须在 < 400ms 内立即中止为 cancelled
    const slowBackoffManager = new RunManager({
      store,
      createModel: () => ({
        generate: async () => {
          throw Object.assign(new Error('503 service unavailable'), { statusCode: 503 });
        },
      }),
      createTools: () => [],
      llmRetryPolicy: { maxAttempts: 3, baseDelayMs: 5_000, maxDelayMs: 5_000, jitterRatio: 0 },
    });

    const slowRun = await slowBackoffManager.createRun({ userPrompt: 'Cancel during retry backoff' });
    await waitForCondition(async () => {
      const evs = await store.listEventsAfter(slowRun.runId, 0);
      return evs.some(e => e.type === 'retry.scheduled');
    });

    const cancelStart = Date.now();
    const cancelRes = await slowBackoffManager.cancelRun(slowRun.runId);
    expect(cancelRes?.changed).toBe(true);
    await waitForCondition(async () => (await store.getRun(slowRun.runId))?.status === 'cancelled');
    expect(Date.now() - cancelStart).toBeLessThan(500);
  });

  it('AC-5: survives real child-process SIGKILL after action_drafts COMMIT and before Checkpoint, retaining exactly 1 draft via PG UNIQUE(idempotency_key)', async () => {
    const runId = `run_sigkill_${Date.now()}`;
    const viteNodeEntry = path.resolve(WORKSPACE_ROOT, 'node_modules', 'vite-node', 'vite-node.mjs');

    // 1. 启动真实独立子进程 #1，跑到 action_drafts COMMIT 后打印 DRAFT_COMMITTED:<draftId>
    const child1 = spawn(process.execPath, [viteNodeEntry, SIGKILL_WORKER_PATH, 'crash', DATABASE_URL, runId], {
      cwd: WORKSPACE_ROOT,
      stdio: ['ignore', 'pipe', 'pipe'],
    });

    let stderr1 = '';
    child1.stderr.on('data', chunk => {
      stderr1 += chunk.toString();
    });

    const originalDraftId = await new Promise<string>((resolve, reject) => {
      let stdoutBuf = '';
      const timer = setTimeout(() => {
        child1.kill('SIGKILL');
        reject(new Error(`Timed out waiting for DRAFT_COMMITTED. stderr=${stderr1}`));
      }, 15_000);

      child1.stdout.on('data', chunk => {
        stdoutBuf += chunk.toString();
        const match = /DRAFT_COMMITTED:(draft_[a-f0-9]+)/.exec(stdoutBuf);
        if (match) {
          clearTimeout(timer);
          resolve(match[1]!);
        }
      });

      child1.on('exit', code => {
        if (!stdoutBuf.includes('DRAFT_COMMITTED:')) {
          clearTimeout(timer);
          reject(new Error(`crash worker exited prematurely (${code}). stderr=${stderr1}`));
        }
      });
    });

    // 确认此刻 PG 状态：action_drafts 已有 1 条真实提交记录，而 checkpoints 只有 Step 1，runs 仍是 running！
    const draftStore = new PgActionDraftStore(pool);
    const draftsBeforeKill = await draftStore.listDraftsByRun(runId);
    expect(draftsBeforeKill).toHaveLength(1);
    expect(draftsBeforeKill[0]!.draftId).toBe(originalDraftId);

    const cpBeforeKill = await pool.query<{ step: number }>(
      `SELECT step FROM checkpoints WHERE run_id = $1 ORDER BY step ASC`,
      [runId],
    );
    expect(cpBeforeKill.rows.map(r => r.step)).toEqual([1]);

    // 2. 向子进程 #1 发送真实操作系统强杀信号 (POSIX SIGKILL / Windows TerminateProcess)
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

    // 3. 启动全新独立子进程 #2 从 PostgreSQL 恢复执行（内部刻意改写 LLM summary 文本重调 create_action_draft）
    const child2 = spawn(process.execPath, [viteNodeEntry, SIGKILL_WORKER_PATH, 'resume', DATABASE_URL, runId], {
      cwd: WORKSPACE_ROOT,
      stdio: ['ignore', 'pipe', 'pipe'],
    });

    let stdout2 = '';
    let stderr2 = '';
    child2.stdout.on('data', chunk => {
      stdout2 += chunk.toString();
    });
    child2.stderr.on('data', chunk => {
      stderr2 += chunk.toString();
    });

    const exitCode2 = await new Promise<number | null>(resolve => {
      child2.once('exit', code => resolve(code));
    });
    expect(exitCode2, `resume worker stderr: ${stderr2}`).toBe(0);

    const match2 = /RESUME_RESULT:(\{.*\})/.exec(stdout2);
    expect(match2, `resume worker stdout: ${stdout2}`).toBeTruthy();
    const resumeResult = JSON.parse(match2![1]!) as {
      status: string;
      stepCount: number;
      readLogsExecuted: number;
      observedDraftResult: { draftId: string; deduplicated: boolean };
    };

    // 4. 核心验收断言：
    // - Run 最终顺利完成；
    // - 子进程 #2 跳过了 Step 1（readLogsExecuted === 0）；
    // - create_action_draft 命中 PG UNIQUE(idempotency_key) + ON CONFLICT DO NOTHING，返回 deduplicated=true 与原 draftId；
    // - PostgreSQL action_drafts 表中严格只保留 1 条草稿！
    expect(resumeResult.status).toBe('completed');
    expect(resumeResult.stepCount).toBe(3);
    expect(resumeResult.readLogsExecuted).toBe(0);
    expect(resumeResult.observedDraftResult).toEqual({
      draftId: originalDraftId,
      deduplicated: true,
    });

    const draftsAfterRecovery = await draftStore.listDraftsByRun(runId);
    expect(draftsAfterRecovery).toHaveLength(1);
    expect(draftsAfterRecovery[0]!.draftId).toBe(originalDraftId);
  }, 25_000);

  it('AC-6: protects non-transactional external ticket tool via both Idempotency-Key pass-through (Mode A) and in_progress + GET reconciliation (Mode B)', async () => {
    const runStore = new PgRunStore({ pool });
    const sideEffectStore = new PgSideEffectStore(pool);

    // ===== 情况 A：外部工单系统支持 HTTP Idempotency-Key 头，首次写超时（远端已落库但断包），重试携带同键零重复 =====
    const mockA = createMockExternalTicketServer({
      supportsIdempotencyKey: true,
      dropFirstPostResponseAfterCommit: true,
    });
    openServers.push(mockA.server);
    const urlA = await startHttpServer(mockA.server);

    const runIdA = 'run_ext_mode_a';
    const now = new Date().toISOString();
    await runStore.createRunWithEvent({
      runId: runIdA,
      status: 'running',
      userPrompt: 'Create external ticket mode A',
      createdAt: now,
      updatedAt: now,
    });

    const toolA = createExternalTicketTool({
      sideEffectStore,
      baseUrl: urlA,
      supportsProviderIdempotencyKey: true,
      requestTimeoutMs: 120,
    });

    const commonArgs = {
      tenantId: 'tenant_acme',
      service: 'checkout-api',
      incidentCode: 'INC-DB-POOL-50',
      title: 'Checkout DB pool exhausted',
      evidenceLineNumbers: [42, 44],
    };

    // 第 1 次调用：外部系统已建单但挂起不回包 -> 客户端写超时，抛 UnknownOutcomeError，PG side_effects 保持 in_progress
    await expect(
      toolA.execute(commonArgs, {
        runId: runIdA,
        recordObservedLogLines: () => {},
      }),
    ).rejects.toMatchObject({ name: 'UnknownOutcomeError' });
    expect(mockA.getTickets()).toHaveLength(1);

    // 第 2 次恢复重入（即便 LLM 改写了 title）：携带完全相同的 Idempotency-Key 重放 -> 远端去重返回 TKT-1，PG 落为 succeeded
    const retryResA = await toolA.execute(
      { ...commonArgs, title: 'Rephrased title after timeout' },
      {
        runId: runIdA,
        recordObservedLogLines: () => {},
      },
    );
    expect(retryResA.ticketId).toBe('TKT-1');
    expect(mockA.getTickets()).toHaveLength(1);
    const ledgerA = await sideEffectStore.get(retryResA.idempotencyKey);
    expect(ledgerA?.status).toBe('succeeded');

    // 第 3 次重入：直接命中本地 PG side_effects 缓存，连 HTTP 请求都不发！
    const postsBeforeCacheHit = mockA.getPostCount();
    const cachedResA = await toolA.execute(commonArgs, {
      runId: runIdA,
      recordObservedLogLines: () => {},
    });
    expect(cachedResA.ticketId).toBe('TKT-1');
    expect(cachedResA.source).toBe('cached_ledger');
    expect(mockA.getPostCount()).toBe(postsBeforeCacheHit);

    // ===== 情况 B1：外部系统不支持 Idempotency-Key，写超时后立刻通过只读 GET 对账找回工单（绝不二次 POST） =====
    const mockB1 = createMockExternalTicketServer({
      supportsIdempotencyKey: false,
      dropFirstPostResponseAfterCommit: true,
    });
    openServers.push(mockB1.server);
    const urlB1 = await startHttpServer(mockB1.server);

    const runIdB1 = 'run_ext_mode_b1';
    await runStore.createRunWithEvent({
      runId: runIdB1,
      status: 'running',
      userPrompt: 'Create external ticket mode B1',
      createdAt: now,
      updatedAt: now,
    });

    const toolB1 = createExternalTicketTool({
      sideEffectStore,
      baseUrl: urlB1,
      supportsProviderIdempotencyKey: false,
      requestTimeoutMs: 120,
    });

    const resB1 = await toolB1.execute(commonArgs, {
      runId: runIdB1,
      recordObservedLogLines: () => {},
    });
    expect(resB1.ticketId).toBe('TKT-1');
    expect(resB1.source).toBe('reconciled');
    // 核心铁证：外部系统仅收到 1 次 POST + 1 次只读 GET 对账，最终严格只有 1 张工单！
    expect(mockB1.getPostCount()).toBe(1);
    expect(mockB1.getGetCount()).toBe(1);
    expect(mockB1.getTickets()).toHaveLength(1);
    expect((await sideEffectStore.get(resB1.idempotencyKey))?.status).toBe('succeeded');

    // ===== 情况 B2：Crash-Before-Ack（上次进程在远端建单后崩溃，PG 遗留 in_progress -> 新进程先 GET 查到已建单，0 次新增 POST） =====
    await pool.query(
      `UPDATE side_effects SET status = 'in_progress', result_json = NULL WHERE idempotency_key = $1`,
      [resB1.idempotencyKey],
    );
    const postsBeforeB2Reconcile = mockB1.getPostCount();
    const getsBeforeB2Reconcile = mockB1.getGetCount();
    const resB2Reconcile = await toolB1.execute(
      { ...commonArgs, title: 'Rephrased title on recovery process' },
      { runId: runIdB1, recordObservedLogLines: () => {} },
    );
    expect(resB2Reconcile.ticketId).toBe('TKT-1');
    expect(resB2Reconcile.source).toBe('reconciled');
    expect(mockB1.getPostCount()).toBe(postsBeforeB2Reconcile); // 绝不重发 POST！
    expect(mockB1.getGetCount()).toBe(getsBeforeB2Reconcile + 1); // 先走只读 GET 对账
    expect(mockB1.getTickets()).toHaveLength(1);
    expect((await sideEffectStore.get(resB1.idempotencyKey))?.status).toBe('succeeded');

    // ===== 情况 B3：Crash-Before-Send（上次进程在 claim 后、POST 前崩溃，PG 遗留 in_progress 且远端无记录 -> GET 确认不存在后安全 POST） =====
    const mockB2 = createMockExternalTicketServer({
      supportsIdempotencyKey: false,
      dropFirstPostResponseAfterCommit: false,
    });
    openServers.push(mockB2.server);
    const urlB2 = await startHttpServer(mockB2.server);

    const runIdB2 = 'run_ext_mode_b2';
    await runStore.createRunWithEvent({
      runId: runIdB2,
      status: 'running',
      userPrompt: 'Create external ticket mode B2',
      createdAt: now,
      updatedAt: now,
    });

    const toolB2 = createExternalTicketTool({
      sideEffectStore,
      baseUrl: urlB2,
      supportsProviderIdempotencyKey: false,
      requestTimeoutMs: 500,
    });

    // 预先写入一条遗留的 in_progress 占位记录（模拟进程在 claim 后、POST 前崩溃）
    const preClaimKey = (await toolB2.execute(commonArgs, {
      runId: runIdB2,
      recordObservedLogLines: () => {},
    })).idempotencyKey;
    // 用新 runId 测试真实的 pre-existing in_progress + 空远端 -> GET -> POST 路径
    const runIdB3 = 'run_ext_mode_b3';
    await runStore.createRunWithEvent({
      runId: runIdB3,
      status: 'running',
      userPrompt: 'Create external ticket mode B3',
      createdAt: now,
      updatedAt: now,
    });
    const keyB3 = preClaimKey.replace(runIdB2, runIdB3);
    await sideEffectStore.claim({
      idempotencyKey: keyB3,
      runId: runIdB3,
      toolName: 'create_external_ticket',
      requestPayload: commonArgs,
    });
    const postsBeforeB3 = mockB2.getPostCount();
    const getsBeforeB3 = mockB2.getGetCount();

    const resB3 = await toolB2.execute(commonArgs, {
      runId: runIdB3,
      recordObservedLogLines: () => {},
    });
    expect(resB3.source).toBe('executed');
    expect(mockB2.getGetCount()).toBe(getsBeforeB3 + 1); // 先只读 GET 确认不存在
    expect(mockB2.getPostCount()).toBe(postsBeforeB3 + 1); // 确认不存在后才安全 POST
    expect((await sideEffectStore.get(keyB3))?.status).toBe('succeeded');
  });
});
