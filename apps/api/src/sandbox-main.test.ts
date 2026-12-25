import { Pool } from 'pg';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { ProcessSandboxBackend } from '@agent-infra/core';
import { PgRunStore } from './db/pg-run-store.js';
import { PgSandboxAuditStore } from './db/pg-sandbox-audit-store.js';
import { ensureSchema, truncateAllTables } from './db/schema.js';
import type { RunRecord } from './run-store.js';
import type { SandboxExecutionRecord } from './sandbox-audit.js';

let sandboxBackendConstructCount = 0;

vi.mock('@agent-infra/core', async importOriginal => {
  const actual = await importOriginal<typeof import('@agent-infra/core')>();
  class TrackingProcessSandboxBackend extends actual.ProcessSandboxBackend {
    constructor(options?: ConstructorParameters<typeof actual.ProcessSandboxBackend>[0]) {
      super(options);
      sandboxBackendConstructCount += 1;
    }
  }
  return {
    ...actual,
    ProcessSandboxBackend: TrackingProcessSandboxBackend,
  };
});

import { startRuntime, type StartedRuntime } from './main.js';

const DATABASE_URL =
  process.env.TEST_DATABASE_URL ??
  process.env.DATABASE_URL ??
  'postgresql://agent_infra:agent_infra_dev@127.0.0.1:5432/agent_infra';

async function collectSseEventNames(url: string): Promise<string[]> {
  const res = await fetch(url);
  expect(res.status).toBe(200);
  const reader = res.body!.getReader();
  const decoder = new TextDecoder();
  const eventNames: string[] = [];
  let buffer = '';

  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });

      let sep = buffer.indexOf('\n\n');
      while (sep !== -1) {
        const block = buffer.slice(0, sep);
        buffer = buffer.slice(sep + 2);
        for (const line of block.split(/\r?\n/)) {
          if (line.startsWith('event:')) {
            eventNames.push(line.slice(6).trim());
          }
        }
        sep = buffer.indexOf('\n\n');
      }
    }
  } finally {
    reader.releaseLock();
  }

  return eventNames;
}

describe('Module 6 Main Runtime Integration (AC-6)', () => {
  let pool: Pool;
  const activeRuntimes: StartedRuntime[] = [];

  beforeAll(async () => {
    pool = new Pool({ connectionString: DATABASE_URL });
    await ensureSchema(pool);
  });

  beforeEach(async () => {
    sandboxBackendConstructCount = 0;
    await truncateAllTables(pool);
  });

  afterEach(async () => {
    while (activeRuntimes.length > 0) {
      await activeRuntimes.pop()!.close();
    }
    vi.restoreAllMocks();
  });

  afterAll(async () => {
    await pool.end();
  });

  it('starts MODE=single with InMemory and DEMO_SANDBOX=1, completes sandbox E2E via HTTP/SSE, and disposes cleanly', async () => {
    const logSpy = vi.spyOn(console, 'log').mockImplementation(() => {});
    const disposeSpy = vi.spyOn(ProcessSandboxBackend.prototype, 'dispose');

    const runtime = await startRuntime({
      MODE: 'single',
      PORT: '0',
      HOST: '127.0.0.1',
      DATABASE_URL: '',
      DEMO_SANDBOX: '1',
      DEMO_STEP_DELAY_MS: '10',
    });
    activeRuntimes.push(runtime);

    try {
      expect(runtime.mode).toBe('single');
      expect(runtime.address).toMatch(/^http:\/\/127\.0\.0\.1:\d+$/);
      expect(sandboxBackendConstructCount).toBe(1);

      const loggedLines = logSpy.mock.calls.map(args => args.join(' '));
      expect(loggedLines).toContain(`  GET  ${runtime.address}/runs/:id/sandbox-executions`);

      const createRes = await fetch(`${runtime.address}/runs`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ userPrompt: 'Check logs in single sandbox demo' }),
      });
      expect(createRes.status).toBe(202);
      const { runId } = (await createRes.json()) as { runId: string };

      const events = await collectSseEventNames(`${runtime.address}/runs/${runId}/events`);
      expect(events).toContain('tool.sandbox_started');
      expect(events).toContain('tool.sandbox_finished');
      expect(events[events.length - 1]).toBe('run.completed');
      expect(events.indexOf('tool.sandbox_started')).toBeLessThan(
        events.indexOf('tool.sandbox_finished'),
      );

      const execRes = await fetch(`${runtime.address}/runs/${runId}/sandbox-executions`);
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
        toolCallId: 'tc_demo_1',
        toolName: 'read_logs',
        backend: 'process',
        status: 'success',
        killedProcessTree: false,
        policy: { fsMode: 'none', allowChildProcess: false },
      });

      const runSnap = (await (await fetch(`${runtime.address}/runs/${runId}`)).json()) as RunRecord;
      expect(runSnap.status).toBe('completed');
      expect(runSnap.report?.evidence.length).toBeGreaterThan(0);
    } finally {
      await Promise.all([runtime.close(), runtime.close()]);
    }

    expect(disposeSpy).toHaveBeenCalledTimes(1);
  }, 20_000);

  it('keeps default MODE=single (without DEMO_SANDBOX=1) executing in-process with zero sandbox executions', async () => {
    const runtime = await startRuntime({
      MODE: 'single',
      PORT: '0',
      HOST: '127.0.0.1',
      DATABASE_URL: '',
      DEMO_STEP_DELAY_MS: '10',
    });
    activeRuntimes.push(runtime);

    try {
      const createRes = await fetch(`${runtime.address}/runs`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ userPrompt: 'Check default single mode' }),
      });
      expect(createRes.status).toBe(202);
      const { runId } = (await createRes.json()) as { runId: string };

      const events = await collectSseEventNames(`${runtime.address}/runs/${runId}/events`);
      expect(events).not.toContain('tool.sandbox_started');
      expect(events[events.length - 1]).toBe('run.completed');

      const execRes = await fetch(`${runtime.address}/runs/${runId}/sandbox-executions`);
      expect(execRes.status).toBe(200);
      expect(await execRes.json()).toEqual({ runId, executions: [] });
    } finally {
      await runtime.close();
    }
  }, 20_000);

  it('starts MODE=single with PostgreSQL and DEMO_SANDBOX=1, persists audit rows to sandbox_executions', async () => {
    const disposeSpy = vi.spyOn(ProcessSandboxBackend.prototype, 'dispose');
    const auditStore = new PgSandboxAuditStore({ pool });

    const runtime = await startRuntime({
      MODE: 'single',
      PORT: '0',
      HOST: '127.0.0.1',
      DATABASE_URL,
      DEMO_SANDBOX: '1',
      DEMO_STEP_DELAY_MS: '10',
    });
    activeRuntimes.push(runtime);

    try {
      const createRes = await fetch(`${runtime.address}/runs`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ userPrompt: 'Single PG sandbox demo' }),
      });
      expect(createRes.status).toBe(202);
      const { runId } = (await createRes.json()) as { runId: string };

      const events = await collectSseEventNames(`${runtime.address}/runs/${runId}/events`);
      expect(events).toContain('tool.sandbox_started');
      expect(events).toContain('tool.sandbox_finished');
      expect(events[events.length - 1]).toBe('run.completed');

      const httpBody = (await (
        await fetch(`${runtime.address}/runs/${runId}/sandbox-executions`)
      ).json()) as { executions: SandboxExecutionRecord[] };
      const pgRows = await auditStore.listSandboxExecutionsByRun(runId);
      expect(httpBody.executions).toHaveLength(1);
      expect(pgRows).toHaveLength(1);
      expect(pgRows[0]?.toolName).toBe('read_logs');
      expect(pgRows[0]?.status).toBe('success');
    } finally {
      await runtime.close();
    }

    expect(disposeSpy).toHaveBeenCalledTimes(1);
  }, 25_000);

  it('starts MODE=api without creating ProcessSandboxBackend and serves PgSandboxAuditStore + 404 semantics', async () => {
    const logSpy = vi.spyOn(console, 'log').mockImplementation(() => {});
    const runStore = new PgRunStore({ pool });
    const auditStore = new PgSandboxAuditStore({ pool });

    const api = await startRuntime({
      MODE: 'api',
      PORT: '0',
      HOST: '127.0.0.1',
      DATABASE_URL,
      SSE_FALLBACK_POLL_MS: '100',
    });
    activeRuntimes.push(api);

    try {
      expect(api.mode).toBe('api');
      expect(api.address).toMatch(/^http:\/\/127\.0\.0\.1:\d+$/);
      expect(sandboxBackendConstructCount).toBe(0);

      const loggedLines = logSpy.mock.calls.map(args => args.join(' '));
      expect(loggedLines).toContain(`  GET  ${api.address}/runs/:id/sandbox-executions`);

      const missingRes = await fetch(`${api.address}/runs/run_missing/sandbox-executions`);
      expect(missingRes.status).toBe(404);
      expect(await missingRes.json()).toEqual({ error: 'Run "run_missing" not found' });

      const now = new Date().toISOString();
      await runStore.createRunWithEvent(
        {
          runId: 'run_api_audit',
          status: 'queued',
          userPrompt: 'Seeded run for api audit query',
          createdAt: now,
          updatedAt: now,
        },
        'run.queued',
        { status: 'queued' },
      );
      await auditStore.recordSandboxExecution({
        runId: 'run_api_audit',
        step: 1,
        toolCallId: 'tc_seed_1',
        toolName: 'read_logs',
        telemetry: {
          backend: 'process',
          status: 'success',
          startedAt: now,
          finishedAt: now,
          durationMs: 25,
          exitCode: 0,
          signal: null,
          killedProcessTree: false,
          outputBytes: 128,
          policy: {
            timeoutMs: 5000,
            maxMemoryMb: 128,
            maxOutputBytes: 262_144,
            envAllowlistCount: 0,
            fsMode: 'none',
            allowChildProcess: false,
          },
        },
      });

      const foundRes = await fetch(`${api.address}/runs/run_api_audit/sandbox-executions`);
      expect(foundRes.status).toBe(200);
      const body = (await foundRes.json()) as {
        runId: string;
        executions: SandboxExecutionRecord[];
      };
      expect(body.runId).toBe('run_api_audit');
      expect(body.executions).toHaveLength(1);
      expect(body.executions[0]).toMatchObject({
        runId: 'run_api_audit',
        toolCallId: 'tc_seed_1',
        toolName: 'read_logs',
        status: 'success',
      });
    } finally {
      await Promise.all([api.close(), api.close()]);
    }
  }, 20_000);

  it('runs MODE=api + MODE=worker (DEMO_SANDBOX=1) end-to-end on real PG 16 and cleans up worker sandbox resources on close()', async () => {
    const disposeSpy = vi.spyOn(ProcessSandboxBackend.prototype, 'dispose');

    const api = await startRuntime({
      MODE: 'api',
      PORT: '0',
      HOST: '127.0.0.1',
      DATABASE_URL,
      SSE_FALLBACK_POLL_MS: '100',
    });
    activeRuntimes.push(api);
    expect(sandboxBackendConstructCount).toBe(0);

    const worker = await startRuntime({
      MODE: 'worker',
      DATABASE_URL,
      WORKER_ID: 'worker-t7-demo',
      DEMO_SANDBOX: '1',
      DEMO_STEP_DELAY_MS: '10',
      WORKER_REAPER_INTERVAL_MS: '0',
      WORKER_GRACEFUL_SHUTDOWN_MS: '500',
    });
    activeRuntimes.push(worker);

    try {
      expect(worker.mode).toBe('worker');
      expect(worker.address).toBeUndefined();
      expect(sandboxBackendConstructCount).toBe(1);

      const createRes = await fetch(`${api.address}/runs`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ userPrompt: 'Distributed worker sandbox demo' }),
      });
      expect(createRes.status).toBe(202);
      const { runId } = (await createRes.json()) as { runId: string };

      const events = await collectSseEventNames(`${api.address}/runs/${runId}/events`);
      expect(events).toContain('tool.sandbox_started');
      expect(events).toContain('tool.sandbox_finished');
      expect(events[events.length - 1]).toBe('run.completed');

      const execRes = await fetch(`${api.address}/runs/${runId}/sandbox-executions`);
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
        toolCallId: 'tc_demo_1',
        toolName: 'read_logs',
        backend: 'process',
        status: 'success',
        killedProcessTree: false,
        policy: { fsMode: 'none', allowChildProcess: false },
      });
    } finally {
      await Promise.all([worker.close(), worker.close()]);
      await api.close();
    }

    expect(disposeSpy).toHaveBeenCalledTimes(1);
  }, 30_000);
});
