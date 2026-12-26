import { spawn, type ChildProcess } from 'node:child_process';
import type { Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { Client, Pool } from 'pg';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { z } from 'zod';
import {
  DefaultToolPolicyEngine,
  ScriptedMockModel,
  type AuthPrincipal,
  type LanguageModel,
  type ToolDefinition,
} from '@agent-infra/core';
import {
  CompositeAuthenticator,
  INVALID_CREDENTIALS_MESSAGE,
  signHs256Token,
} from './auth.js';
import { PgAuthzAuditStore } from './db/pg-authz-audit-store.js';
import { PgRunStore } from './db/pg-run-store.js';
import { PgTenantStore } from './db/pg-tenant-store.js';
import { ensureSchema, truncateAllTables } from './db/schema.js';
import { DistributedRunManager } from './distributed/distributed-run-manager.js';
import { PgListenEventBus } from './distributed/event-bus.js';
import { LeaseLostError, type RunFence } from './distributed/fencing.js';
import { WorkerRuntime } from './distributed/worker-runtime.js';
import type { FairSchedulingPolicy } from './fair-scheduling.js';
import { createRunServer } from './server.js';

const DATABASE_URL =
  process.env.TEST_DATABASE_URL ??
  process.env.DATABASE_URL ??
  'postgresql://agent_infra:agent_infra_dev@127.0.0.1:5432/agent_infra';

const JWT_SECRET = 'test-distributed-jwt-secret-key-at-least-32-chars';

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

function withTimeout<T>(promise: Promise<T>, timeoutMs: number, label: string): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  return Promise.race([
    promise.finally(() => {
      if (timer !== undefined) clearTimeout(timer);
    }),
    new Promise<T>((_, reject) => {
      timer = setTimeout(() => reject(new Error(`Timed out after ${timeoutMs}ms: ${label}`)), timeoutMs);
    }),
  ]);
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
      reject(new Error(`Timed out waiting for ${pattern}. stdout=${stdoutBuf} stderr=${stderrBuf}`));
    }, timeoutMs);
    const cleanup = () => {
      clearTimeout(timer);
      child.stdout?.off('data', onStdout);
      child.stderr?.off('data', onStderr);
      child.off('exit', onExit);
    };
    child.stdout?.on('data', onStdout);
    child.stderr?.on('data', onStderr);
    child.once('exit', onExit);
  });
}

interface ParsedSseEvent {
  id: string;
  event: string;
  data: Record<string, unknown>;
}

async function readSseUntilTerminal(url: string, headers: Record<string, string>): Promise<ParsedSseEvent[]> {
  const res = await fetch(url, { headers });
  if (!res.ok || !res.body) {
    throw new Error(`Expected SSE 200 stream from ${url}, got ${res.status}`);
  }
  const reader = res.body.getReader();
  const decoder = new TextDecoder();
  const events: ParsedSseEvent[] = [];
  let buffer = '';
  const terminal = new Set(['run.completed', 'run.failed', 'run.cancelled']);

  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });
      let sepIdx = buffer.indexOf('\n\n');
      while (sepIdx >= 0) {
        const block = buffer.slice(0, sepIdx);
        buffer = buffer.slice(sepIdx + 2);
        let id = '';
        let event = '';
        let dataLine = '';
        for (const line of block.split(/\r?\n/)) {
          if (line.startsWith('id:')) id = line.slice(3).trim();
          else if (line.startsWith('event:')) event = line.slice(6).trim();
          else if (line.startsWith('data:')) dataLine += line.slice(5).trim();
        }
        if (event && dataLine) {
          events.push({ id, event, data: JSON.parse(dataLine) as Record<string, unknown> });
          if (terminal.has(event)) {
            return events;
          }
        }
        sepIdx = buffer.indexOf('\n\n');
      }
    }
  } finally {
    await reader.cancel().catch(() => undefined);
  }
  return events;
}

function createDiagnosticModel(toolArgs: Record<string, unknown> = { keyword: 'ERROR' }): LanguageModel {
  return new ScriptedMockModel([
    {
      finishReason: 'tool_calls',
      toolCalls: [{ id: 'tc_read', name: 'read_logs', arguments: toolArgs }],
      usage: { inputTokens: 80, outputTokens: 20, totalTokens: 100 },
    },
    {
      finishReason: 'stop',
      text: JSON.stringify({
        rootCause: 'DB connection pool exhausted',
        evidence: [{ lineNumber: 42, excerpt: 'ERROR pool exhausted' }],
      }),
      usage: { inputTokens: 120, outputTokens: 40, totalTokens: 160 },
    },
  ]);
}

function createReadLogsTool(hooks?: {
  onExecute?: (args: { keyword: string; tenantId?: string }, ctx: { runId: string; principal?: AuthPrincipal }) => Promise<void> | void;
}): ToolDefinition {
  return {
    name: 'read_logs',
    description: 'Read diagnostic logs',
    inputSchema: z.object({
      keyword: z.string().min(1),
      tenantId: z.string().optional(),
    }),
    execute: async (args, ctx) => {
      await hooks?.onExecute?.(args, { runId: ctx.runId, principal: ctx.principal });
      ctx.recordObservedLogLines([42]);
      return {
        keyword: args.keyword,
        lines: [{ lineNumber: 42, text: 'ERROR pool exhausted' }],
      };
    },
  };
}

function waitForRunEvent(
  eventBus: PgListenEventBus,
  runStore: PgRunStore,
  runId: string,
  predicate: (eventType: string) => boolean,
  timeoutMs = 15_000,
): Promise<void> {
  const done = createDeferred<void>();
  let settled = false;
  let checking = false;
  let pendingRecheck = false;

  const check = async () => {
    if (settled) return;
    if (checking) {
      pendingRecheck = true;
      return;
    }
    checking = true;
    try {
      const events = await runStore.listEventsAfter(runId, 0);
      if (events.some(e => predicate(e.type))) {
        settled = true;
        done.resolve();
      }
    } catch (err) {
      if (!settled) {
        settled = true;
        done.reject(err);
      }
    } finally {
      checking = false;
      if (pendingRecheck && !settled) {
        pendingRecheck = false;
        void check();
      }
    }
  };

  const unsub = eventBus.subscribe('run_events', payload => {
    if (payload === runId) {
      void check();
    }
  });
  void check();

  return withTimeout(done.promise, timeoutMs, `run event for ${runId}`).finally(() => unsub());
}

describe('Module 8 AC-5: Dual-API + Multi-Worker Distributed Multi-Tenancy & Fair Scheduling (real PG 16)', () => {
  let pool: Pool;
  const servers: Server[] = [];
  const workers: WorkerRuntime[] = [];
  const buses: PgListenEventBus[] = [];
  const clients: Client[] = [];
  const children: ChildProcess[] = [];

  beforeAll(async () => {
    pool = new Pool({ connectionString: DATABASE_URL });
    await ensureSchema(pool);
  });

  beforeEach(async () => {
    await truncateAllTables(pool);
  });

  afterEach(async () => {
    while (children.length > 0) {
      const child = children.pop()!;
      if (child.exitCode === null && child.signalCode === null) {
        const exited = new Promise<void>(resolve => child.once('exit', () => resolve()));
        child.kill('SIGKILL');
        await withTimeout(exited, 5_000, 'kill leftover child');
      }
    }
    while (workers.length > 0) {
      await workers.pop()!.stop();
    }
    while (servers.length > 0) {
      await stopHttpServer(servers.pop()!);
    }
    while (buses.length > 0) {
      await buses.pop()!.close();
    }
    while (clients.length > 0) {
      await clients.pop()!.end().catch(() => undefined);
    }
  });

  afterAll(async () => {
    await pool.end();
  });

  async function createApiPair(options?: { fairSchedulingPolicy?: Partial<FairSchedulingPolicy> }) {
    const tenantStore = new PgTenantStore({ pool });
    const authzAuditStore = new PgAuthzAuditStore({ pool });
    const runStore1 = new PgRunStore({
      pool,
      enforceTenantQuota: true,
      fairSchedulingPolicy: options?.fairSchedulingPolicy,
    });
    const runStore2 = new PgRunStore({
      pool,
      enforceTenantQuota: true,
      fairSchedulingPolicy: options?.fairSchedulingPolicy,
    });
    const bus1 = new PgListenEventBus({
      connectionString: DATABASE_URL,
      channels: ['run_events', 'run_available', 'run_cancel'],
    });
    const bus2 = new PgListenEventBus({
      connectionString: DATABASE_URL,
      channels: ['run_events', 'run_available', 'run_cancel'],
    });
    await bus1.start();
    await bus2.start();
    buses.push(bus1, bus2);

    const server1 = createRunServer({
      store: runStore1,
      manager: new DistributedRunManager({ store: runStore1, tenantStore }),
      authenticator: new CompositeAuthenticator({ tenantStore, jwtSecret: JWT_SECRET }),
      tenantStore,
      authzAuditStore,
      eventBus: bus1,
    });
    const server2 = createRunServer({
      store: runStore2,
      manager: new DistributedRunManager({ store: runStore2, tenantStore }),
      authenticator: new CompositeAuthenticator({ tenantStore, jwtSecret: JWT_SECRET }),
      tenantStore,
      authzAuditStore,
      eventBus: bus2,
    });
    servers.push(server1, server2);
    const api1 = await startHttpServer(server1);
    const api2 = await startHttpServer(server2);
    return { api1, api2, bus1, bus2, runStore1, runStore2, tenantStore, authzAuditStore };
  }

  function platformHeaders(): Record<string, string> {
    const token = signHs256Token(
      { tenantId: 'default', sub: 'platform-ops', roles: ['platform_admin'] },
      JWT_SECRET,
    );
    return { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' };
  }

  function apiKeyHeaders(rawKey: string): Record<string, string> {
    return { 'X-API-Key': rawKey, 'Content-Type': 'application/json' };
  }

  async function postJson<T = Record<string, unknown>>(
    url: string,
    headers: Record<string, string>,
    body: Record<string, unknown>,
  ): Promise<{ status: number; body: T }> {
    const res = await fetch(url, { method: 'POST', headers, body: JSON.stringify(body) });
    return { status: res.status, body: (await res.json()) as T };
  }

  async function provisionTenant(
    apiBase: string,
    tenant: { tenantId: string } & Record<string, unknown>,
  ): Promise<void> {
    const res = await postJson(`${apiBase}/tenants`, platformHeaders(), tenant);
    expect(res.status).toBe(201);
  }

  async function issueApiKey(
    apiBase: string,
    tenantId: string,
    subjectId: string,
    roles: readonly string[],
  ): Promise<{ keyId: string; rawKey: string }> {
    const res = await postJson<{ apiKey: { keyId: string }; rawKey: string }>(
      `${apiBase}/tenants/${tenantId}/api-keys`,
      platformHeaders(),
      { subjectId, roles },
    );
    expect(res.status).toBe(201);
    return { keyId: res.body.apiKey.keyId, rawKey: res.body.rawKey };
  }

  async function addPolicy(
    apiBase: string,
    tenantId: string,
    policy: Record<string, unknown>,
  ): Promise<string> {
    const res = await postJson<{ policy: { policyId: string } }>(
      `${apiBase}/tenants/${tenantId}/policies`,
      platformHeaders(),
      policy,
    );
    expect(res.status).toBe(201);
    return res.body.policy.policyId;
  }

  it('propagates tenant provisioning, API key revocation, and FGA deny policy updates immediately across API-1, API-2, and Worker', async () => {
    const { api1, api2, bus1, runStore1, tenantStore, authzAuditStore } = await createApiPair();

    await provisionTenant(api1, { tenantId: 'tenant_a', maxConcurrentRuns: 2, maxPriority: 10 });
    await provisionTenant(api1, { tenantId: 'tenant_b', maxConcurrentRuns: 2, maxPriority: 10 });
    const keyA1 = await issueApiKey(api1, 'tenant_a', 'alice', ['tenant_admin']);
    const keyA2 = await issueApiKey(api1, 'tenant_a', 'alice-backup', ['operator']);
    const keyB = await issueApiKey(api1, 'tenant_b', 'bob', ['tenant_admin']);
    await addPolicy(api1, 'tenant_a', {
      name: 'allow logs',
      effect: 'allow',
      priority: 10,
      toolPatterns: ['read_logs'],
      enabled: true,
    });

    // API-2 immediately recognizes tenants & keys issued on API-1
    const runA1Submit = await postJson<{ runId: string }>(
      `${api2}/runs`,
      apiKeyHeaders(keyA1.rawKey),
      { userPrompt: 'Check tenant A logs' },
    );
    expect(runA1Submit.status).toBe(202);
    const runA1Id = runA1Submit.body.runId;
    expect((await fetch(`${api2}/runs/${runA1Id}`, { headers: apiKeyHeaders(keyA1.rawKey) })).status).toBe(200);

    const runBSubmit = await postJson<{ runId: string }>(
      `${api2}/runs`,
      apiKeyHeaders(keyB.rawKey),
      { userPrompt: 'Check tenant B logs' },
    );
    expect(runBSubmit.status).toBe(202);
    expect((await fetch(`${api2}/runs/${runBSubmit.body.runId}`, { headers: apiKeyHeaders(keyB.rawKey) })).status).toBe(200);

    // Revoke Tenant A key on API-1 -> API-2 rejects immediately with 401
    expect(
      (
        await fetch(`${api1}/tenants/tenant_a/api-keys/${keyA1.keyId}/revoke`, {
          method: 'POST',
          headers: platformHeaders(),
        })
      ).status,
    ).toBe(200);
    const revokedCheck = await fetch(`${api2}/runs/${runA1Id}`, {
      headers: apiKeyHeaders(keyA1.rawKey),
    });
    expect(revokedCheck.status).toBe(401);
    expect(await revokedCheck.json()).toEqual({ error: INVALID_CREDENTIALS_MESSAGE });

    // Hot-update tenant_b quota/status on API-1 -> API-2 enforces immediately with zero delay
    const putSuspend = await fetch(`${api1}/tenants/tenant_b/quota`, {
      method: 'PUT',
      headers: platformHeaders(),
      body: JSON.stringify({ status: 'suspended' }),
    });
    expect(putSuspend.status).toBe(200);
    const suspendedSubmit = await postJson<{ error: string }>(
      `${api2}/runs`,
      apiKeyHeaders(keyB.rawKey),
      { userPrompt: 'Blocked while suspended' },
    );
    expect(suspendedSubmit.status).toBe(403);
    expect(suspendedSubmit.body).toEqual({
      error: 'Tenant "tenant_b" is suspended and cannot accept new runs',
    });

    const putQuota = await fetch(`${api1}/tenants/tenant_b/quota`, {
      method: 'PUT',
      headers: platformHeaders(),
      body: JSON.stringify({ status: 'active', maxPriority: 3, maxQueuedRuns: 2 }),
    });
    expect(putQuota.status).toBe(200);
    const overPrioSubmit = await postJson<{ error: string }>(
      `${api2}/runs`,
      apiKeyHeaders(keyB.rawKey),
      { userPrompt: 'Priority too high', priority: 4 },
    );
    expect(overPrioSubmit.status).toBe(403);
    expect(overPrioSubmit.body).toEqual({
      error: 'Requested priority 4 exceeds tenant "tenant_b" maxPriority (3)',
    });
    const okPrioSubmit = await postJson<{ runId: string }>(
      `${api2}/runs`,
      apiKeyHeaders(keyB.rawKey),
      { userPrompt: 'Allowed at new maxPriority', priority: 3 },
    );
    expect(okPrioSubmit.status).toBe(202);
    const overQueueSubmit = await postJson<{ error: string }>(
      `${api2}/runs`,
      apiKeyHeaders(keyB.rawKey),
      { userPrompt: 'Exceeds updated maxQueuedRuns', priority: 1 },
    );
    expect(overQueueSubmit.status).toBe(429);
    expect(overQueueSubmit.body).toEqual({
      error: 'Tenant "tenant_b" exceeded max_queued_runs quota (2/2)',
      quotaType: 'max_queued_runs',
      limit: 2,
      current: 2,
    });

    // Hot-add FGA deny policy on API-1 -> Worker immediately denies new Tenant A run
    let toolExecCount = 0;
    const workerBus = new PgListenEventBus({
      connectionString: DATABASE_URL,
      channels: ['run_available', 'run_cancel'],
    });
    buses.push(workerBus);
    const worker = new WorkerRuntime({
      workerId: 'worker-hot-policy',
      store: runStore1,
      eventBus: workerBus,
      maxConcurrency: 2,
      minBackoffMs: 30,
      maxBackoffMs: 100,
      toolPolicyEngine: new DefaultToolPolicyEngine(tenantId =>
        tenantStore.listToolPolicies(tenantId, { enabledOnly: true }),
      ),
      authzAuditStore,
      modelFactory: () => createDiagnosticModel(),
      toolsFactory: () => [createReadLogsTool({ onExecute: () => { toolExecCount += 1; } })],
    });
    workers.push(worker);
    await worker.start();

    await waitForRunEvent(bus1, runStore1, runA1Id, t => t === 'run.completed');
    expect(toolExecCount).toBe(1);

    await addPolicy(api1, 'tenant_a', {
      name: 'deny logs immediately',
      effect: 'deny',
      priority: 100,
      toolPatterns: ['read_logs'],
      enabled: true,
    });
    const deniedSubmit = await postJson<{ runId: string }>(
      `${api2}/runs`,
      apiKeyHeaders(keyA2.rawKey),
      { userPrompt: 'Should be denied' },
    );
    expect(deniedSubmit.status).toBe(202);
    const deniedRunId = deniedSubmit.body.runId;

    await waitForRunEvent(bus1, runStore1, deniedRunId, t => t === 'run.failed');
    expect((await runStore1.getRun(deniedRunId, 'tenant_a'))?.stopReason).toBe('authorization_denied');
    expect(toolExecCount).toBe(1);

    const audits = await authzAuditStore.listAuthzAuditsByRun(deniedRunId, 'tenant_a');
    expect(audits).toHaveLength(1);
    expect(audits[0]).toMatchObject({ decision: 'deny', resource: 'read_logs', subjectId: 'alice-backup' });
  }, 15_000);

  it('enforces burst quotas with 0 penetration across API-1/API-2 and isolates cross-node SSE and authz-audits', async () => {
    const { api1, api2, bus2, runStore1, tenantStore, authzAuditStore } = await createApiPair();

    await provisionTenant(api1, { tenantId: 't_q', maxQueuedRuns: 3, maxRunsPerMinute: 100 });
    await provisionTenant(api1, { tenantId: 't_rpm', maxQueuedRuns: 100, maxRunsPerMinute: 2 });
    await provisionTenant(api1, { tenantId: 't_sse_a', maxQueuedRuns: 10, maxRunsPerMinute: 20 });
    await provisionTenant(api1, { tenantId: 't_sse_b', maxQueuedRuns: 10, maxRunsPerMinute: 20 });
    const qKey = (await issueApiKey(api1, 't_q', 'q-user', ['operator'])).rawKey;
    const rpmKey = (await issueApiKey(api1, 't_rpm', 'rpm-user', ['operator'])).rawKey;
    const keyA = (await issueApiKey(api1, 't_sse_a', 'admin-a', ['tenant_admin'])).rawKey;
    const keyB = (await issueApiKey(api1, 't_sse_b', 'admin-b', ['tenant_admin'])).rawKey;

    // Cross-API burst hitting maxQueuedRuns=3 (4 to API-1 + 4 to API-2)
    const qResponses = await Promise.all(
      Array.from({ length: 8 }, (_, idx) =>
        fetch(`${idx % 2 === 0 ? api1 : api2}/runs`, {
          method: 'POST',
          headers: apiKeyHeaders(qKey),
          body: JSON.stringify({ userPrompt: `q-${idx}` }),
        }),
      ),
    );
    expect(qResponses.filter(r => r.status === 202)).toHaveLength(3);
    expect(qResponses.filter(r => r.status === 429)).toHaveLength(5);
    const qCount = await pool.query<{ cnt: string }>(`SELECT COUNT(*)::text AS cnt FROM runs WHERE tenant_id = 't_q'`);
    expect(Number(qCount.rows[0]!.cnt)).toBe(3);

    // Cross-API burst hitting maxRunsPerMinute=2 (3 to API-1 + 3 to API-2)
    const rpmResponses = await Promise.all(
      Array.from({ length: 6 }, (_, idx) =>
        fetch(`${idx % 2 === 0 ? api1 : api2}/runs`, {
          method: 'POST',
          headers: apiKeyHeaders(rpmKey),
          body: JSON.stringify({ userPrompt: `rpm-${idx}` }),
        }),
      ),
    );
    expect(rpmResponses.filter(r => r.status === 202)).toHaveLength(2);
    expect(rpmResponses.filter(r => r.status === 429)).toHaveLength(4);
    const rpmCount = await pool.query<{ cnt: string }>(`SELECT COUNT(*)::text AS cnt FROM runs WHERE tenant_id = 't_rpm'`);
    expect(Number(rpmCount.rows[0]!.cnt)).toBe(2);

    // Cross-node SSE & authz-audits isolation
    await addPolicy(api1, 't_sse_a', {
      name: 'allow logs',
      effect: 'allow',
      priority: 10,
      toolPatterns: ['read_logs'],
      enabled: true,
    });
    const submitA = await postJson<{ runId: string }>(`${api1}/runs`, apiKeyHeaders(keyA), {
      userPrompt: 'SSE isolation run',
    });
    expect(submitA.status).toBe(202);
    const runAId = submitA.body.runId;

    const workerBus = new PgListenEventBus({
      connectionString: DATABASE_URL,
      channels: ['run_available', 'run_cancel'],
    });
    buses.push(workerBus);
    const worker = new WorkerRuntime({
      workerId: 'worker-sse',
      store: runStore1,
      eventBus: workerBus,
      maxConcurrency: 1,
      minBackoffMs: 30,
      maxBackoffMs: 100,
      toolPolicyEngine: new DefaultToolPolicyEngine(tenantId =>
        tenantStore.listToolPolicies(tenantId, { enabledOnly: true }),
      ),
      authzAuditStore,
      modelFactory: () => createDiagnosticModel(),
      toolsFactory: () => [createReadLogsTool()],
    });
    workers.push(worker);
    await worker.start();

    await waitForRunEvent(bus2, runStore1, runAId, t => t === 'run.completed');

    // Tenant B (tenant_admin) on API-2 gets 404 on both SSE and authz-audits
    const crossSse = await fetch(`${api2}/runs/${runAId}/events`, { headers: apiKeyHeaders(keyB) });
    expect(crossSse.status).toBe(404);
    expect(await crossSse.json()).toEqual({ error: `Run "${runAId}" not found` });
    const crossAudits = await fetch(`${api2}/runs/${runAId}/authz-audits`, { headers: apiKeyHeaders(keyB) });
    expect(crossAudits.status).toBe(404);
    expect(await crossAudits.json()).toEqual({ error: `Run "${runAId}" not found` });

    // Tenant A on API-2 receives complete redacted SSE stream and audit record
    const events = await readSseUntilTerminal(`${api2}/runs/${runAId}/events`, { 'X-API-Key': keyA });
    const authzEvent = events.find(e => e.event === 'tool.authorization');
    expect(authzEvent).toBeDefined();
    const authzPayload = authzEvent?.data.payload as Record<string, unknown>;
    expect(authzPayload).toMatchObject({
      tenantId: 't_sse_a',
      subjectId: 'admin-a',
      toolName: 'read_logs',
      decision: 'allow',
    });
    expect(authzPayload).not.toHaveProperty('args');
    expect(events[events.length - 1]?.event).toBe('run.completed');

    const ownAuditsRes = await fetch(`${api2}/runs/${runAId}/authz-audits`, { headers: apiKeyHeaders(keyA) });
    expect(ownAuditsRes.status).toBe(200);
    const ownAudits = (await ownAuditsRes.json()) as { audits: Array<{ decision: string; resource: string }> };
    expect(ownAudits.audits).toHaveLength(1);
    expect(ownAudits.audits[0]).toMatchObject({ decision: 'allow', resource: 'read_logs' });
  }, 15_000);

  it('isolates noisy neighbor across multi-worker slots and wakes queued same-tenant runs via pg_notify on slot release', async () => {
    const { api1, api2, bus1, runStore1 } = await createApiPair();

    await provisionTenant(api1, { tenantId: 't_noisy', maxConcurrentRuns: 1, maxPriority: 20 });
    await provisionTenant(api1, { tenantId: 't_quiet', maxConcurrentRuns: 2, maxPriority: 20 });
    const noisyKey = (await issueApiKey(api1, 't_noisy', 'noisy-u', ['operator'])).rawKey;
    const quietKey = (await issueApiKey(api1, 't_quiet', 'quiet-u', ['operator'])).rawKey;

    const noisy1Started = createDeferred<void>();
    const noisy1Release = createDeferred<void>();
    const quietStarted = createDeferred<void>();
    const noisy2Started = createDeferred<void>();
    const startedRunIds = new Map<string, string>();

    const startWorker = async (workerId: string) => {
      const bus = new PgListenEventBus({
        connectionString: DATABASE_URL,
        channels: ['run_available', 'run_cancel'],
      });
      buses.push(bus);
      const worker = new WorkerRuntime({
        workerId,
        store: runStore1,
        eventBus: bus,
        maxConcurrency: 1,
        minBackoffMs: 500,
        maxBackoffMs: 1_000,
        modelFactory: () => createDiagnosticModel(),
        toolsFactory: ({ run }) => [
          createReadLogsTool({
            onExecute: async () => {
              startedRunIds.set(run.userPrompt, workerId);
              if (run.userPrompt === 'NOISY-1') {
                noisy1Started.resolve();
                await noisy1Release.promise;
              } else if (run.userPrompt === 'QUIET-1') {
                quietStarted.resolve();
              } else if (run.userPrompt === 'NOISY-2') {
                noisy2Started.resolve();
              }
            },
          }),
        ],
      });
      workers.push(worker);
      await worker.start();
    };

    const noisy1Id = (await postJson<{ runId: string }>(`${api1}/runs`, apiKeyHeaders(noisyKey), { userPrompt: 'NOISY-1', priority: 10 })).body.runId;
    const noisy2Id = (await postJson<{ runId: string }>(`${api2}/runs`, apiKeyHeaders(noisyKey), { userPrompt: 'NOISY-2', priority: 9 })).body.runId;
    const quietId = (await postJson<{ runId: string }>(`${api2}/runs`, apiKeyHeaders(quietKey), { userPrompt: 'QUIET-1', priority: 1 })).body.runId;

    await startWorker('worker-fair-1');
    await startWorker('worker-fair-2');

    await withTimeout(noisy1Started.promise, 10_000, 'NOISY-1 start');
    await withTimeout(quietStarted.promise, 10_000, 'QUIET-1 start');
    await waitForRunEvent(bus1, runStore1, quietId, t => t === 'run.completed');
    expect(startedRunIds.has('NOISY-2')).toBe(false);

    const notifyClient = new Client({ connectionString: DATABASE_URL });
    await notifyClient.connect();
    clients.push(notifyClient);
    const tenantWakeup = createDeferred<string>();
    notifyClient.on('notification', msg => {
      if (msg.channel === 'run_available' && msg.payload === 't_noisy') {
        tenantWakeup.resolve(msg.payload);
      }
    });
    await notifyClient.query('LISTEN run_available');

    noisy1Release.resolve();
    expect(await withTimeout(tenantWakeup.promise, 5_000, 'run_available for t_noisy')).toBe('t_noisy');
    await withTimeout(noisy2Started.promise, 5_000, 'NOISY-2 start');
    await Promise.all([
      waitForRunEvent(bus1, runStore1, noisy1Id, t => t === 'run.completed'),
      waitForRunEvent(bus1, runStore1, noisy2Id, t => t === 'run.completed'),
    ]);
  }, 15_000);

  it('prevents starvation via short agingIntervalMs so aged priority=0 run beats fresh priority=10 runs', async () => {
    const fastAgingStore = new PgRunStore({
      pool,
      fairSchedulingPolicy: { agingIntervalMs: 50, maxAgingBoost: 100, fairSharePenalty: 10 },
    });
    const tenantStore = new PgTenantStore({ pool });
    await tenantStore.createTenant({ tenantId: 't_age', maxConcurrentRuns: 1, maxPriority: 10 });

    const oldTime = new Date(Date.now() - 10_000).toISOString();
    await fastAgingStore.createRunWithEvent({
      record: {
        runId: 'run_aged_low',
        tenantId: 't_age',
        priority: 0,
        status: 'queued',
        userPrompt: 'AGED-LOW',
        createdAt: oldTime,
        updatedAt: oldTime,
        nextAttemptAt: oldTime,
      },
    });
    const freshTime = new Date().toISOString();
    await fastAgingStore.createRunWithEvent({
      record: {
        runId: 'run_fresh_hi',
        tenantId: 't_age',
        priority: 10,
        status: 'queued',
        userPrompt: 'FRESH-HI',
        createdAt: freshTime,
        updatedAt: freshTime,
        nextAttemptAt: freshTime,
      },
    });

    const bus = new PgListenEventBus({
      connectionString: DATABASE_URL,
      channels: ['run_available', 'run_cancel', 'run_events'],
    });
    buses.push(bus);
    const claimedOrder: string[] = [];
    const worker = new WorkerRuntime({
      workerId: 'worker-aging',
      store: fastAgingStore,
      eventBus: bus,
      maxConcurrency: 1,
      minBackoffMs: 30,
      maxBackoffMs: 100,
      onRunClaimed: c => claimedOrder.push(c.run.runId),
      modelFactory: () => createDiagnosticModel(),
      toolsFactory: () => [createReadLogsTool()],
    });
    workers.push(worker);
    await worker.start();

    await Promise.all([
      waitForRunEvent(bus, fastAgingStore, 'run_aged_low', t => t === 'run.completed'),
      waitForRunEvent(bus, fastAgingStore, 'run_fresh_hi', t => t === 'run.completed'),
    ]);
    expect(claimedOrder).toEqual(['run_aged_low', 'run_fresh_hi']);
  }, 15_000);

  it('recovers from real child SIGKILL without self-locking single-slot quota, preserves principal_json for eq_principal_tenant FGA, and fences zombie authz audit writes', async () => {
    const { api1, bus1, runStore1, tenantStore, authzAuditStore } = await createApiPair();

    await provisionTenant(api1, { tenantId: 't_failover', maxConcurrentRuns: 1, maxPriority: 10 });
    const failoverKey = (await issueApiKey(api1, 't_failover', 'failover-user', ['operator'])).rawKey;
    const policyId = await addPolicy(api1, 't_failover', {
      name: 'eq tenant allow',
      effect: 'allow',
      priority: 10,
      toolPatterns: ['read_logs'],
      argConditions: [{ path: 'tenantId', op: 'eq_principal_tenant' }],
      enabled: true,
    });

    const submitRes = await postJson<{ runId: string }>(`${api1}/runs`, apiKeyHeaders(failoverKey), {
      userPrompt: 'Failover with FGA',
      maxAttempts: 3,
    });
    expect(submitRes.status).toBe(202);
    const runId = submitRes.body.runId;

    // 1. Spawn real OS child Worker-1 (stall-step2) with short lease
    const child1 = spawn(
      process.execPath,
      [VITE_NODE_ENTRY, WORKER_PROC_PATH, 'stall-step2', DATABASE_URL, 'worker-sigkill-1'],
      {
        cwd: WORKSPACE_ROOT,
        env: { ...process.env, LEASE_MS: '800', HEARTBEAT_MS: '250' },
        stdio: ['ignore', 'pipe', 'pipe'],
      },
    );
    children.push(child1);

    const cpMatch = await waitForStdoutMatch(
      child1,
      new RegExp(`STEP1_CHECKPOINTED:(${runId}):(\\d+)`),
      15_000,
    );
    expect(Number(cpMatch[2])).toBe(1);

    // Kill Worker-1 with real OS SIGKILL (cross-platform exit check)
    const killExit = await new Promise<{ code: number | null; signal: NodeJS.Signals | null }>(resolve => {
      child1.once('exit', (code, signal) => resolve({ code, signal }));
      child1.kill('SIGKILL');
    });
    expect(killExit.signal === 'SIGKILL' || killExit.code !== 0).toBe(true);

    // 2. Start independent Worker-2 with dynamic FGA policy engine & PgAuthzAuditStore
    let recoveredPrincipal: AuthPrincipal | undefined;
    let recoveredClaimToken: number | undefined;
    let recoveredIsRecovery: boolean | undefined;
    const workerBus2 = new PgListenEventBus({
      connectionString: DATABASE_URL,
      channels: ['run_available', 'run_cancel'],
    });
    buses.push(workerBus2);
    const worker2 = new WorkerRuntime({
      workerId: 'worker-takeover-2',
      store: runStore1,
      eventBus: workerBus2,
      maxConcurrency: 1,
      minBackoffMs: 40,
      maxBackoffMs: 120,
      onRunClaimed: c => {
        if (c.run.runId === runId) {
          recoveredClaimToken = c.fence.fencingToken;
          recoveredIsRecovery = c.isRecovery;
        }
      },
      toolPolicyEngine: new DefaultToolPolicyEngine(tenantId =>
        tenantStore.listToolPolicies(tenantId, { enabledOnly: true }),
      ),
      authzAuditStore,
      // After Step 1 checkpoint, call read_logs with tenantId matching persisted principal_json
      modelFactory: () => createDiagnosticModel({ keyword: 'FGA', tenantId: 't_failover' }),
      toolsFactory: () => [
        createReadLogsTool({
          onExecute: (_args, ctx) => {
            recoveredPrincipal = ctx.principal;
          },
        }),
      ],
    });
    workers.push(worker2);
    await worker2.start();

    await waitForRunEvent(bus1, runStore1, runId, t => t === 'run.completed');

    expect(recoveredIsRecovery).toBe(true);
    expect(recoveredClaimToken).toBe(2);
    expect(recoveredPrincipal).toMatchObject({
      tenantId: 't_failover',
      subjectId: 'failover-user',
      roles: ['operator'],
    });

    const finalRun = await runStore1.getRun(runId, 't_failover');
    expect(finalRun?.status).toBe('completed');
    expect(finalRun?.fencingToken).toBe(2);

    const audits = await authzAuditStore.listAuthzAuditsByRun(runId, 't_failover');
    expect(audits).toHaveLength(1);
    expect(audits[0]).toMatchObject({
      tenantId: 't_failover',
      subjectId: 'failover-user',
      resource: 'read_logs',
      decision: 'allow',
      matchedPolicyId: policyId,
    });

    // 3. Stale zombie fence (worker-sigkill-1, token=1) must fail with LeaseLostError & 0 dirty rows
    const staleFence: RunFence = {
      runId,
      ownerId: 'worker-sigkill-1',
      fencingToken: 1,
    };
    await expect(
      authzAuditStore.recordAuthzAudit(
        {
          tenantId: 't_failover',
          runId,
          step: 2,
          toolCallId: 'tc_zombie',
          subjectId: 'failover-user',
          roles: ['operator'],
          action: 'tool:execute',
          resource: 'read_logs',
          decision: 'deny',
          reason: 'stale zombie write',
        },
        staleFence,
      ),
    ).rejects.toBeInstanceOf(LeaseLostError);

    expect(await authzAuditStore.listAuthzAuditsByRun(runId, 't_failover')).toHaveLength(1);
  }, 20_000);
});
