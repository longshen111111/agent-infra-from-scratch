import fs from 'node:fs';
import type { Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { Pool } from 'pg';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { z } from 'zod';
import {
  defineSandboxedTool,
  ProcessSandboxBackend,
  ScriptedMockModel,
  type TokenUsage,
} from '@agent-infra/core';
import { PgRunStore } from './db/pg-run-store.js';
import { PgSandboxAuditStore } from './db/pg-sandbox-audit-store.js';
import { ensureSchema, truncateAllTables } from './db/schema.js';
import { DistributedRunManager } from './distributed/distributed-run-manager.js';
import { PgListenEventBus } from './distributed/event-bus.js';
import type { LeaseLostError } from './distributed/fencing.js';
import { WorkerRuntime } from './distributed/worker-runtime.js';
import type { RunEvent, RunRecord } from './run-store.js';
import type { SandboxExecutionRecord } from './sandbox-audit.js';
import { createRunServer } from './server.js';

const DATABASE_URL =
  process.env.TEST_DATABASE_URL ??
  process.env.DATABASE_URL ??
  'postgresql://agent_infra:agent_infra_dev@127.0.0.1:5432/agent_infra';

const SAMPLE_TOOL_PATH = fileURLToPath(
  new URL('../../../packages/core/src/test-fixtures/sample-sandbox-tool.mjs', import.meta.url),
);

interface ParsedSseFrame {
  id: number;
  event: string;
  data: RunEvent;
}

function usage(total: number): TokenUsage {
  const input = Math.floor(total * 0.7);
  return { inputTokens: input, outputTokens: total - input, totalTokens: total };
}

function isProcessAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    const code = (error as NodeJS.ErrnoException)?.code;
    if (code === 'ESRCH') return false;
    return true;
  }
}

async function waitForCondition(
  predicate: () => Promise<boolean> | boolean,
  timeoutMs = 10_000,
  intervalMs = 20,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise(resolve => setTimeout(resolve, intervalMs));
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for condition`);
}

async function waitForProcessExit(pid: number, timeoutMs = 3000): Promise<void> {
  await waitForCondition(() => !isProcessAlive(pid), timeoutMs, 20);
}

async function waitForWorkspaceFile(
  baseDir: string,
  fileName: string,
  timeoutMs = 10_000,
): Promise<{ workspaceDir: string; content: string }> {
  let found: { workspaceDir: string; content: string } | null = null;
  await waitForCondition(() => {
    let entries: string[];
    try {
      entries = fs.readdirSync(baseDir);
    } catch (error) {
      if ((error as NodeJS.ErrnoException)?.code === 'ENOENT') return false;
      throw error;
    }
    for (const entry of entries) {
      if (!entry.startsWith('sbx-')) continue;
      const workspaceDir = path.join(baseDir, entry);
      const filePath = path.join(workspaceDir, fileName);
      try {
        const content = fs.readFileSync(filePath, 'utf8').trim();
        if (content.length > 0) {
          found = { workspaceDir, content };
          return true;
        }
      } catch (error) {
        if ((error as NodeJS.ErrnoException)?.code === 'ENOENT') continue;
        throw error;
      }
    }
    return false;
  }, timeoutMs, 15);
  return found!;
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

describe('Module 6 Distributed Sandbox Acceptance (AC-5, Real PG 16)', () => {
  let pool: Pool;
  const activeWorkers: WorkerRuntime[] = [];
  const activeServers: Server[] = [];
  const activeBuses: PgListenEventBus[] = [];
  const activeBackends: ProcessSandboxBackend[] = [];
  const dirsToRemove: string[] = [];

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
    while (activeBackends.length > 0) {
      await activeBackends.pop()!.dispose();
    }
    while (dirsToRemove.length > 0) {
      await fs.promises.rm(dirsToRemove.pop()!, { recursive: true, force: true });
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

  function createBackend(): { backend: ProcessSandboxBackend; baseDir: string } {
    const baseDir = path.join(
      process.cwd(),
      '.sandbox-tmp',
      `t6-${process.pid}-${Math.random().toString(36).slice(2, 8)}`,
    );
    const backend = new ProcessSandboxBackend({ workspaceBaseDir: baseDir });
    activeBackends.push(backend);
    dirsToRemove.push(baseDir);
    return { backend, baseDir };
  }

  async function createApiNode(auditStore: PgSandboxAuditStore) {
    const store = new PgRunStore({ pool });
    const manager = new DistributedRunManager({ store });
    const eventBus = await createBus(['run_events']);
    const server = createRunServer({
      store,
      manager,
      sandboxAuditStore: auditStore,
      eventBus,
      sseFallbackPollMs: 100,
    });
    activeServers.push(server);
    const baseUrl = await startHttpServer(server);
    return { store, manager, baseUrl };
  }

  it('AC-5.1: executes sandboxed module tool on Worker, persists PG audit, and streams SSE + HTTP query cross-node', async () => {
    const auditStore = new PgSandboxAuditStore({ pool });
    const api1 = await createApiNode(auditStore);
    const api2 = await createApiNode(auditStore);
    const workerBus = await createBus(['run_available', 'run_cancel']);
    const { backend, baseDir } = createBackend();
    const runtimeErrors: Error[] = [];

    const readLogsTool = defineSandboxedTool({
      name: 'read_logs_sandbox',
      description: 'Read diagnostic log lines in an isolated sandbox process',
      inputSchema: z.object({
        file: z.string().min(1),
        startLine: z.number().int().min(1),
        endLine: z.number().int().min(1),
      }),
      sandbox: {
        policy: { timeoutMs: 5000, maxMemoryMb: 128, fsMode: 'readonly_workspace' },
        entrypoint: { kind: 'module', modulePath: SAMPLE_TOOL_PATH },
        workspaceFiles: {
          'pay.log': [
            '2026-12-26T01:00:01Z INFO boot ok',
            '2026-12-26T01:00:02Z ERROR db_pool exhausted (50/50)',
          ].join('\n'),
        },
      },
    });

    const worker = new WorkerRuntime({
      workerId: 'worker-t6-happy',
      store: new PgRunStore({ pool }),
      eventBus: workerBus,
      sandboxBackend: backend,
      sandboxAuditStore: auditStore,
      maxConcurrency: 1,
      leaseMs: 10_000,
      heartbeatIntervalMs: 2_000,
      minBackoffMs: 20,
      maxBackoffMs: 100,
      reaperIntervalMs: 0,
      tools: [readLogsTool],
      modelFactory: () =>
        new ScriptedMockModel([
          {
            finishReason: 'tool_calls',
            toolCalls: [
              {
                id: 'tc_dist_1',
                name: 'read_logs_sandbox',
                arguments: { file: 'pay.log', startLine: 1, endLine: 2 },
              },
            ],
            usage: usage(120),
          },
          {
            finishReason: 'stop',
            text: JSON.stringify({
              rootCause: 'db_pool exhausted in sandboxed log',
              evidence: [{ lineNumber: 2, excerpt: 'db_pool exhausted (50/50)' }],
            }),
            usage: usage(100),
          },
        ]),
      onError: err => runtimeErrors.push(err),
    });
    activeWorkers.push(worker);
    await worker.start();

    const createRes = await fetch(`${api1.baseUrl}/runs`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'Check pay.log in distributed sandbox' }),
    });
    expect(createRes.status).toBe(202);
    const { runId } = (await createRes.json()) as { runId: string };

    const sseFrames = await collectSseEvents(`${api2.baseUrl}/runs/${runId}/events`);
    const eventTypes = sseFrames.map(frame => frame.event);
    expect(eventTypes).toContain('tool.sandbox_started');
    expect(eventTypes).toContain('tool.sandbox_finished');
    expect(eventTypes).toContain('run.completed');
    expect(eventTypes.indexOf('tool.sandbox_started')).toBeLessThan(
      eventTypes.indexOf('tool.sandbox_finished'),
    );

    const execRes = await fetch(`${api2.baseUrl}/runs/${runId}/sandbox-executions`);
    expect(execRes.status).toBe(200);
    const execBody = (await execRes.json()) as {
      runId: string;
      executions: SandboxExecutionRecord[];
    };
    expect(execBody.runId).toBe(runId);
    expect(execBody.executions).toHaveLength(1);
    expect(execBody.executions[0]).toMatchObject({
      runId,
      step: 1,
      toolCallId: 'tc_dist_1',
      toolName: 'read_logs_sandbox',
      backend: 'process',
      status: 'success',
      killedProcessTree: false,
      policy: {
        timeoutMs: 5000,
        maxMemoryMb: 128,
        fsMode: 'readonly_workspace',
        allowChildProcess: false,
      },
    });
    expect(runtimeErrors).toEqual([]);
    expect(fs.readdirSync(baseDir)).toEqual([]);
  }, 20_000);

  it('AC-5.2: cross-node cancel physically kills non-cooperative infinite-loop sandbox process and converges to cancelled', async () => {
    const auditStore = new PgSandboxAuditStore({ pool });
    const api1 = await createApiNode(auditStore);
    const api2 = await createApiNode(auditStore);
    const workerBus = await createBus(['run_available', 'run_cancel']);
    const { backend, baseDir } = createBackend();
    const runtimeErrors: Error[] = [];

    const spinTool = defineSandboxedTool({
      name: 'spin_cancel_tool',
      description: 'Non-cooperative synchronous infinite loop',
      inputSchema: z.object({}),
      sandbox: {
        policy: { timeoutMs: 20_000, fsMode: 'readwrite_workspace' },
        entrypoint: {
          kind: 'script',
          code: `
            ctx.sandbox.writeFile('cancel-pid.txt', String(process.pid));
            while (true) {}
          `,
        },
      },
    });

    const worker = new WorkerRuntime({
      workerId: 'worker-t6-cancel',
      store: new PgRunStore({ pool }),
      eventBus: workerBus,
      sandboxBackend: backend,
      sandboxAuditStore: auditStore,
      maxConcurrency: 1,
      leaseMs: 10_000,
      heartbeatIntervalMs: 2_000,
      minBackoffMs: 20,
      maxBackoffMs: 100,
      reaperIntervalMs: 0,
      tools: [spinTool],
      modelFactory: () =>
        new ScriptedMockModel([
          {
            finishReason: 'tool_calls',
            toolCalls: [{ id: 'tc_cancel_1', name: 'spin_cancel_tool', arguments: {} }],
            usage: usage(60),
          },
        ]),
      onError: err => runtimeErrors.push(err),
    });
    activeWorkers.push(worker);
    await worker.start();

    const createRes = await fetch(`${api1.baseUrl}/runs`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'Run spinning sandbox tool to cancel cross-node' }),
    });
    expect(createRes.status).toBe(202);
    const { runId } = (await createRes.json()) as { runId: string };

    const pidSignal = await waitForWorkspaceFile(baseDir, 'cancel-pid.txt');
    const childPid = Number(pidSignal.content);
    expect(Number.isInteger(childPid) && childPid > 0).toBe(true);
    expect(isProcessAlive(childPid)).toBe(true);

    const cancelRes = await fetch(`${api2.baseUrl}/runs/${runId}/cancel`, { method: 'POST' });
    expect(cancelRes.status).toBe(200);

    await waitForProcessExit(childPid);
    expect(isProcessAlive(childPid)).toBe(false);

    await waitForCondition(async () => {
      const snapRes = await fetch(`${api2.baseUrl}/runs/${runId}`);
      const snap = (await snapRes.json()) as RunRecord;
      return snap.status === 'cancelled';
    });

    const execRes = await fetch(`${api2.baseUrl}/runs/${runId}/sandbox-executions`);
    expect(execRes.status).toBe(200);
    const execBody = (await execRes.json()) as { executions: SandboxExecutionRecord[] };
    expect(execBody.executions).toHaveLength(1);
    expect(execBody.executions[0]).toMatchObject({
      runId,
      toolCallId: 'tc_cancel_1',
      toolName: 'spin_cancel_tool',
      status: 'aborted',
      killedProcessTree: true,
    });
    expect(runtimeErrors).toEqual([]);
    expect(fs.readdirSync(baseDir)).toEqual([]);
  }, 20_000);

  it('AC-5.3: local TTL deadline physically kills leased-out Worker-1 sandbox with zero stale audit rows, and Worker-2 takes over cleanly on shared backend', async () => {
    const auditStore = new PgSandboxAuditStore({ pool });
    const api = await createApiNode(auditStore);
    const bus1 = await createBus(['run_available', 'run_cancel']);
    const bus2 = await createBus(['run_available', 'run_cancel']);
    const { backend: sharedBackend, baseDir } = createBackend();
    const w1LostErrors: LeaseLostError[] = [];
    const w1RuntimeErrors: Error[] = [];
    const w2RuntimeErrors: Error[] = [];
    const w2ClaimTokens: number[] = [];

    const spinOnWorker1 = defineSandboxedTool({
      name: 'distributed_job',
      description: 'Non-cooperative loop on worker-1',
      inputSchema: z.object({}),
      sandbox: {
        policy: { timeoutMs: 20_000, fsMode: 'readwrite_workspace' },
        entrypoint: {
          kind: 'script',
          code: `
            ctx.sandbox.writeFile('w1-lease.pid', String(process.pid));
            while (true) {}
          `,
        },
      },
    });

    const gatedSuccessOnWorker2 = defineSandboxedTool({
      name: 'distributed_job',
      description: 'Controlled completion on worker-2',
      inputSchema: z.object({}),
      sandbox: {
        policy: { timeoutMs: 10_000, fsMode: 'readwrite_workspace' },
        entrypoint: {
          kind: 'script',
          code: `
            ctx.sandbox.writeFile('w2-takeover.pid', String(process.pid));
            while (!ctx.sandbox.listFiles().includes('release-w2.flag')) {
              await new Promise(resolve => setTimeout(resolve, 15));
            }
            ctx.sandbox.recordObservedLogLines([1, 2]);
            return { worker: 'worker-2', pid: process.pid };
          `,
        },
      },
    });

    const w1Store = new PgRunStore({ pool });
    let w1ClaimedOnce = false;
    const singleClaimW1Store = new Proxy(w1Store, {
      get(target, prop, receiver) {
        if (prop === 'claimNextRun') {
          return async (...args: Parameters<PgRunStore['claimNextRun']>) => {
            if (w1ClaimedOnce) return null;
            const claimed = await target.claimNextRun(...args);
            if (claimed) w1ClaimedOnce = true;
            return claimed;
          };
        }
        return Reflect.get(target, prop, receiver);
      },
    });

    const worker1 = new WorkerRuntime({
      workerId: 'worker-t6-zombie-1',
      store: singleClaimW1Store,
      eventBus: bus1,
      sandboxBackend: sharedBackend,
      sandboxAuditStore: auditStore,
      maxConcurrency: 1,
      leaseMs: 3_000,
      heartbeatIntervalMs: 50_000,
      minBackoffMs: 20,
      maxBackoffMs: 100,
      reaperIntervalMs: 0,
      tools: [spinOnWorker1],
      modelFactory: () =>
        new ScriptedMockModel([
          {
            finishReason: 'tool_calls',
            toolCalls: [{ id: 'tc_lease_1', name: 'distributed_job', arguments: {} }],
            usage: usage(80),
          },
        ]),
      onLeaseLost: err => w1LostErrors.push(err),
      onError: err => w1RuntimeErrors.push(err),
    });
    activeWorkers.push(worker1);
    await worker1.start();

    const createRes = await fetch(`${api.baseUrl}/runs`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'Lease loss fencing sandbox takeover' }),
    });
    expect(createRes.status).toBe(202);
    const { runId } = (await createRes.json()) as { runId: string };

    const w1PidSignal = await waitForWorkspaceFile(baseDir, 'w1-lease.pid');
    const w1ChildPid = Number(w1PidSignal.content);
    expect(isProcessAlive(w1ChildPid)).toBe(true);

    // 等待 Worker-1 本地 TTL 死线触发失租自断并物理强杀沙箱子进程
    await waitForCondition(() => w1LostErrors.length === 1 && worker1.activeRunCount === 0);
    await waitForProcessExit(w1ChildPid);
    expect(isProcessAlive(w1ChildPid)).toBe(false);
    expect(w1LostErrors[0]?.fencingToken).toBe(1);
    expect(await auditStore.listSandboxExecutionsByRun(runId)).toEqual([]);

    // 启动共享同一 backend 的 Worker-2 接管过期 Run（fencingToken: 1 -> 2）
    const worker2 = new WorkerRuntime({
      workerId: 'worker-t6-healthy-2',
      store: new PgRunStore({ pool }),
      eventBus: bus2,
      sandboxBackend: sharedBackend,
      sandboxAuditStore: auditStore,
      maxConcurrency: 1,
      leaseMs: 10_000,
      heartbeatIntervalMs: 1_500,
      minBackoffMs: 20,
      maxBackoffMs: 100,
      reaperIntervalMs: 0,
      tools: [gatedSuccessOnWorker2],
      modelFactory: () =>
        new ScriptedMockModel([
          {
            finishReason: 'tool_calls',
            toolCalls: [{ id: 'tc_lease_2', name: 'distributed_job', arguments: {} }],
            usage: usage(80),
          },
          {
            finishReason: 'stop',
            text: JSON.stringify({
              rootCause: 'Recovered cleanly by worker-2 after worker-1 lease loss',
              evidence: [{ lineNumber: 2, excerpt: 'worker-2 sandbox result' }],
            }),
            usage: usage(90),
          },
        ]),
      onRunClaimed: claimed => w2ClaimTokens.push(claimed.fence.fencingToken),
      onError: err => w2RuntimeErrors.push(err),
    });
    activeWorkers.push(worker2);
    await worker2.start();

    const w2Signal = await waitForWorkspaceFile(baseDir, 'w2-takeover.pid');
    const w2ChildPid = Number(w2Signal.content);
    expect(w2ClaimTokens).toEqual([2]);
    expect(isProcessAlive(w2ChildPid)).toBe(true);

    // 停掉 Worker-1 绝不可 dispose 共享 backend 或误杀 Worker-2 正在运行的沙箱进程
    await worker1.stop();
    expect(isProcessAlive(w2ChildPid)).toBe(true);

    await fs.promises.writeFile(path.join(w2Signal.workspaceDir, 'release-w2.flag'), '1', 'utf8');

    await waitForCondition(async () => {
      const snapRes = await fetch(`${api.baseUrl}/runs/${runId}`);
      const snap = (await snapRes.json()) as RunRecord;
      return snap.status === 'completed';
    });

    const finalRun = (await (await fetch(`${api.baseUrl}/runs/${runId}`)).json()) as RunRecord;
    expect(finalRun.fencingToken).toBe(2);

    const execRes = await fetch(`${api.baseUrl}/runs/${runId}/sandbox-executions`);
    expect(execRes.status).toBe(200);
    const execBody = (await execRes.json()) as { executions: SandboxExecutionRecord[] };
    expect(execBody.executions).toHaveLength(1);
    expect(execBody.executions[0]).toMatchObject({
      runId,
      toolCallId: 'tc_lease_2',
      toolName: 'distributed_job',
      status: 'success',
      killedProcessTree: false,
    });
    expect(w1RuntimeErrors).toEqual([]);
    expect(w2RuntimeErrors).toEqual([]);
    expect(fs.readdirSync(baseDir)).toEqual([]);
  }, 30_000);

  it('AC-5.4: WorkerRuntime.stop() grace timeout kills only its own in-flight sandbox and leaves peer Worker on shared backend intact', async () => {
    const auditStore = new PgSandboxAuditStore({ pool });
    const store = new PgRunStore({ pool });
    const manager = new DistributedRunManager({ store });
    const bus1 = await createBus(['run_available', 'run_cancel']);
    const bus2 = await createBus(['run_available', 'run_cancel']);
    const { backend: sharedBackend, baseDir } = createBackend();
    const w1Errors: Error[] = [];
    const w2Errors: Error[] = [];

    const spinToolW1 = defineSandboxedTool({
      name: 'w1_spin_job',
      description: 'Spinning job on worker-1',
      inputSchema: z.object({}),
      sandbox: {
        policy: { timeoutMs: 20_000, fsMode: 'readwrite_workspace' },
        entrypoint: {
          kind: 'script',
          code: `
            ctx.sandbox.writeFile('stop-w1.pid', String(process.pid));
            while (true) {}
          `,
        },
      },
    });

    const gatedToolW2 = defineSandboxedTool({
      name: 'w2_peer_job',
      description: 'Peer job on worker-2 sharing backend',
      inputSchema: z.object({}),
      sandbox: {
        policy: { timeoutMs: 10_000, fsMode: 'readwrite_workspace' },
        entrypoint: {
          kind: 'script',
          code: `
            ctx.sandbox.writeFile('stop-w2.pid', String(process.pid));
            while (!ctx.sandbox.listFiles().includes('release-peer.flag')) {
              await new Promise(resolve => setTimeout(resolve, 15));
            }
            ctx.sandbox.recordObservedLogLines([1]);
            return { peerOk: true };
          `,
        },
      },
    });

    const worker1 = new WorkerRuntime({
      workerId: 'worker-t6-stop-1',
      store: new PgRunStore({ pool }),
      eventBus: bus1,
      sandboxBackend: sharedBackend,
      sandboxAuditStore: auditStore,
      maxConcurrency: 1,
      leaseMs: 10_000,
      heartbeatIntervalMs: 2_000,
      gracefulShutdownMs: 120,
      minBackoffMs: 20,
      maxBackoffMs: 100,
      reaperIntervalMs: 0,
      tools: [spinToolW1],
      modelFactory: () =>
        new ScriptedMockModel([
          {
            finishReason: 'tool_calls',
            toolCalls: [{ id: 'tc_w1_stop', name: 'w1_spin_job', arguments: {} }],
            usage: usage(60),
          },
        ]),
      onError: err => w1Errors.push(err),
    });
    activeWorkers.push(worker1);
    await worker1.start();

    const run1 = await manager.createRun({ userPrompt: 'RUN_W1_SHUTDOWN' });
    const w1Signal = await waitForWorkspaceFile(baseDir, 'stop-w1.pid');
    const w1Pid = Number(w1Signal.content);
    expect(isProcessAlive(w1Pid)).toBe(true);

    const worker2 = new WorkerRuntime({
      workerId: 'worker-t6-stop-2',
      store: new PgRunStore({ pool }),
      eventBus: bus2,
      sandboxBackend: sharedBackend,
      sandboxAuditStore: auditStore,
      maxConcurrency: 1,
      leaseMs: 10_000,
      heartbeatIntervalMs: 2_000,
      minBackoffMs: 20,
      maxBackoffMs: 100,
      reaperIntervalMs: 0,
      toolsFactory: ctx => (ctx.run.userPrompt === 'RUN_W2_PEER' ? [gatedToolW2] : []),
      modelFactory: ctx =>
        ctx.run.userPrompt === 'RUN_W2_PEER'
          ? new ScriptedMockModel([
              {
                finishReason: 'tool_calls',
                toolCalls: [{ id: 'tc_w2_peer', name: 'w2_peer_job', arguments: {} }],
                usage: usage(60),
              },
              {
                finishReason: 'stop',
                text: JSON.stringify({
                  rootCause: 'Peer worker completed unaffected',
                  evidence: [{ lineNumber: 1, excerpt: 'peerOk' }],
                }),
                usage: usage(60),
              },
            ])
          : new ScriptedMockModel([
              {
                finishReason: 'stop',
                text: JSON.stringify({
                  rootCause: 'Reclaimed after shutdown',
                  missingEvidenceReason: 'Shutdown recovery test',
                }),
                usage: usage(40),
              },
            ]),
      onError: err => w2Errors.push(err),
    });
    activeWorkers.push(worker2);
    await worker2.start();

    const run2 = await manager.createRun({ userPrompt: 'RUN_W2_PEER' });
    const w2Signal = await waitForWorkspaceFile(baseDir, 'stop-w2.pid');
    const w2Pid = Number(w2Signal.content);
    expect(isProcessAlive(w2Pid)).toBe(true);

    // Worker-1 宽限期超时停机：仅强杀 W1 沙箱并释放 Run-1 租约，绝不误杀同 backend 的 W2 沙箱
    await worker1.stop();
    await waitForProcessExit(w1Pid);
    expect(isProcessAlive(w1Pid)).toBe(false);
    expect(isProcessAlive(w2Pid)).toBe(true);

    const run1LeaseRow = await pool.query<{ status: string; lease_expires_at: Date | null }>(
      `SELECT status, lease_expires_at FROM runs WHERE run_id = $1`,
      [run1.runId],
    );
    expect(run1LeaseRow.rows[0]?.status).toBe('running');
    expect(run1LeaseRow.rows[0]?.lease_expires_at).toBeNull();

    // 放行 Worker-2 沙箱，验证其不受影响并正常完成 Run-2，随后还能接管 Run-1
    await fs.promises.writeFile(path.join(w2Signal.workspaceDir, 'release-peer.flag'), '1', 'utf8');
    await waitForCondition(async () => (await store.getRun(run2.runId))?.status === 'completed');
    await waitForCondition(async () => (await store.getRun(run1.runId))?.status === 'completed');

    const run1Recovered = await store.getRun(run1.runId);
    expect(run1Recovered?.fencingToken).toBe(2);

    const run2Execs = await auditStore.listSandboxExecutionsByRun(run2.runId);
    expect(run2Execs).toHaveLength(1);
    expect(run2Execs[0]?.status).toBe('success');
    expect(w1Errors).toEqual([]);
    expect(w2Errors).toEqual([]);
  }, 30_000);

  it('AC-5.5: silently exits via finalizeFromError when PgSandboxAuditStore.recordSandboxExecution throws LeaseLostError with zero dirty rows', async () => {
    const auditStore = new PgSandboxAuditStore({ pool });
    const baseStore = new PgRunStore({ pool });
    const manager = new DistributedRunManager({ store: baseStore });
    const bus = await createBus(['run_available', 'run_cancel']);
    const { backend, baseDir } = createBackend();
    const lostErrors: LeaseLostError[] = [];
    const runtimeErrors: Error[] = [];
    let hijackedBeforeAudit = false;

    const racedStore = new Proxy(baseStore, {
      get(target, prop, receiver) {
        if (prop === 'appendEvent') {
          return async (...args: Parameters<PgRunStore['appendEvent']>) => {
            const res = await target.appendEvent(...args);
            // 在 tool.sandbox_finished 落盘后、onSandboxExecution 写入前模拟租约被其他 Worker 接管
            if (!hijackedBeforeAudit && args[1] === 'tool.sandbox_finished') {
              hijackedBeforeAudit = true;
              await pool.query(
                `UPDATE runs SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE run_id = $1`,
                [args[0]],
              );
              const takeover = await baseStore.claimNextRun({
                workerId: 'worker-t6-hijacker',
                leaseMs: 10_000,
              });
              expect(takeover?.fence.fencingToken).toBe(2);
            }
            return res;
          };
        }
        return Reflect.get(target, prop, receiver);
      },
    });

    const quickTool = defineSandboxedTool({
      name: 'quick_audit_tool',
      description: 'Quick sandbox tool for audit fence test',
      inputSchema: z.object({}),
      sandbox: {
        policy: { timeoutMs: 5000, fsMode: 'none' },
        entrypoint: { kind: 'script', code: 'return { ok: true };' },
      },
    });

    const worker = new WorkerRuntime({
      workerId: 'worker-t6-audit-race',
      store: racedStore,
      eventBus: bus,
      sandboxBackend: backend,
      sandboxAuditStore: auditStore,
      maxConcurrency: 1,
      leaseMs: 10_000,
      heartbeatIntervalMs: 50_000,
      minBackoffMs: 20,
      maxBackoffMs: 100,
      reaperIntervalMs: 0,
      tools: [quickTool],
      modelFactory: () =>
        new ScriptedMockModel([
          {
            finishReason: 'tool_calls',
            toolCalls: [{ id: 'tc_audit_race', name: 'quick_audit_tool', arguments: {} }],
            usage: usage(60),
          },
        ]),
      onLeaseLost: err => lostErrors.push(err),
      onError: err => runtimeErrors.push(err),
    });
    activeWorkers.push(worker);
    await worker.start();

    const run = await manager.createRun({ userPrompt: 'Audit fence race' });

    await waitForCondition(() => lostErrors.length === 1 && worker.activeRunCount === 0);

    expect(hijackedBeforeAudit).toBe(true);
    expect(lostErrors[0]?.fencingToken).toBe(1);
    expect(runtimeErrors).toEqual([]);
    expect(await auditStore.listSandboxExecutionsByRun(run.runId)).toEqual([]);

    const runRow = await baseStore.getRun(run.runId);
    expect(runRow?.status).toBe('running');
    expect(runRow?.leaseOwner).toBe('worker-t6-hijacker');
    expect(runRow?.fencingToken).toBe(2);
    expect(fs.readdirSync(baseDir)).toEqual([]);
  }, 20_000);
});
