import type { AddressInfo } from 'node:net';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { Pool } from 'pg';
import { z } from 'zod';
import type { LanguageModel, ToolDefinition } from '@agent-infra/core';
import { ensureSchema } from './db/schema.js';
import { PgRunStore } from './db/pg-run-store.js';
import { PgActionDraftStore, PgSideEffectStore } from './db/pg-side-effects.js';
import { DistributedRunManager } from './distributed/distributed-run-manager.js';
import { PgListenEventBus } from './distributed/event-bus.js';
import { WorkerRuntime } from './distributed/worker-runtime.js';
import { InMemoryRunStore, type RunStore } from './run-store.js';
import { RunManager } from './run-manager.js';
import { createRunServer } from './server.js';
import { createActionDraftTool, createExternalTicketTool } from './tools/durable-tools.js';

export type RuntimeMode = 'single' | 'api' | 'worker';

export interface RuntimeModeConfig {
  mode: RuntimeMode;
  databaseUrl?: string;
}

/**
 * 模块 4：运行模式 Fail-Fast 校验
 *
 * - MODE 仅允许 single（默认） / api / worker；非法值立即抛错；
 * - MODE=api 或 MODE=worker 必须配置 DATABASE_URL，绝不静默退化到 InMemoryRunStore。
 */
export function validateRuntimeModeConfig(env: NodeJS.ProcessEnv = process.env): RuntimeModeConfig {
  const rawMode = (env.MODE ?? 'single').trim();
  if (rawMode !== 'single' && rawMode !== 'api' && rawMode !== 'worker') {
    throw new Error(`Invalid MODE="${rawMode}". Expected one of: single, api, worker`);
  }

  const databaseUrl = env.DATABASE_URL?.trim() || undefined;
  if ((rawMode === 'api' || rawMode === 'worker') && !databaseUrl) {
    throw new Error(
      `MODE=${rawMode} requires DATABASE_URL to be set; distributed mode does not silently fall back to InMemoryRunStore`,
    );
  }

  return { mode: rawMode, databaseUrl };
}

function parsePositiveInt(raw: string | undefined, fallback: number): number {
  if (!raw) return fallback;
  const parsed = Number.parseInt(raw, 10);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : fallback;
}

function parsePort(raw: string | undefined, fallback: number): number {
  if (!raw) return fallback;
  const parsed = Number.parseInt(raw, 10);
  return Number.isFinite(parsed) && parsed >= 0 && parsed <= 65_535 ? parsed : fallback;
}

function parseOptionalPositiveInt(raw: string | undefined): number | undefined {
  if (!raw) return undefined;
  const parsed = Number.parseInt(raw, 10);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : undefined;
}

function sleepWithAbort(ms: number, signal?: AbortSignal): Promise<void> {
  if (ms <= 0) return Promise.resolve();
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(new Error('Aborted'));
      return;
    }
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      reject(new Error('Aborted'));
    };
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

function createDemoTools(stepDelayMs: number): ToolDefinition[] {
  return [
    {
      name: 'read_logs',
      description: 'Read diagnostic log lines matching a keyword',
      inputSchema: z.object({
        keyword: z.string().min(1),
      }),
      execute: async ({ keyword }, ctx) => {
        await sleepWithAbort(stepDelayMs, ctx.abortSignal);
        ctx.recordObservedLogLines([42, 43, 44]);
        return {
          keyword,
          lines: [
            { lineNumber: 42, text: 'ERROR [db-pool] connection pool exhausted (active=50/50)' },
            { lineNumber: 43, text: 'WARN  [api] retrying checkout query (attempt=2)' },
            { lineNumber: 44, text: 'ERROR [api] request timed out after 5000ms' },
          ],
        };
      },
    },
  ];
}

function createDemoModel(stepDelayMs: number): LanguageModel {
  let turn = 0;
  return {
    generate: async ({ abortSignal }) => {
      turn += 1;
      await sleepWithAbort(stepDelayMs, abortSignal);

      if (turn === 1) {
        return {
          finishReason: 'tool_calls',
          toolCalls: [
            {
              id: 'tc_demo_1',
              name: 'read_logs',
              arguments: { keyword: 'ERROR' },
            },
          ],
          usage: { inputTokens: 120, outputTokens: 35, totalTokens: 155 },
        };
      }

      return {
        finishReason: 'stop',
        text: JSON.stringify({
          rootCause: 'Database connection pool exhausted (50/50 active connections), causing checkout timeouts.',
          evidence: [
            {
              lineNumber: 42,
              excerpt: 'ERROR [db-pool] connection pool exhausted (active=50/50)',
            },
            {
              lineNumber: 44,
              excerpt: 'ERROR [api] request timed out after 5000ms',
            },
          ],
        }),
        usage: { inputTokens: 210, outputTokens: 70, totalTokens: 280 },
      };
    },
  };
}

function registerSignalHandlers(shutdown: () => Promise<void>): void {
  let shuttingDown = false;
  const trigger = () => {
    if (shuttingDown) return;
    shuttingDown = true;
    void shutdown()
      .then(() => {
        process.exit(0);
      })
      .catch(err => {
        console.error('[agent-infra] shutdown failed:', err);
        process.exit(1);
      });
  };
  process.on('SIGINT', trigger);
  process.on('SIGTERM', trigger);
  process.on('message', msg => {
    if (msg === 'shutdown') trigger();
  });
}

export async function bootstrap(env: NodeJS.ProcessEnv = process.env): Promise<void> {
  const { mode, databaseUrl } = validateRuntimeModeConfig(env);
  const port = parsePort(env.PORT, 3000);
  const host = env.HOST ?? '127.0.0.1';
  const stepDelayMs = parsePositiveInt(env.DEMO_STEP_DELAY_MS, 1200);
  const defaultApprovalTimeoutMs = parseOptionalPositiveInt(env.APPROVAL_TIMEOUT_MS);

  if (mode === 'single') {
    let store: RunStore;
    let pool: Pool | undefined;

    if (databaseUrl) {
      pool = new Pool({ connectionString: databaseUrl });
      await ensureSchema(pool);
      store = new PgRunStore({ pool });
      console.log('[agent-infra-api] mode=single, storage=PostgreSQL (6-table durable mode)');
    } else {
      store = new InMemoryRunStore();
      console.log('[agent-infra-api] mode=single, storage=InMemory (set DATABASE_URL for PostgreSQL durable mode)');
    }

    const manager = new RunManager({
      store,
      createModel: () => createDemoModel(stepDelayMs),
      createTools: () => createDemoTools(stepDelayMs),
      llmRetryPolicy: { maxAttempts: 3, baseDelayMs: 100 },
      defaultApprovalTimeoutMs,
    });

    if (databaseUrl) {
      const recovered = await manager.recoverIncompleteRuns();
      if (recovered.length > 0) {
        console.log(`[agent-infra-api] recovered ${recovered.length} incomplete run(s): ${recovered.join(', ')}`);
      }
    }

    const server = createRunServer({
      store,
      manager,
      heartbeatMs: 10_000,
    });

    server.listen(port, host, () => {
      const address = server.address() as AddressInfo | null;
      const actualPort = address && typeof address === 'object' ? address.port : port;
      console.log(`[agent-infra-api] listening on http://${host}:${actualPort}`);
      console.log('Routes:');
      console.log(`  POST http://${host}:${actualPort}/runs`);
      console.log(`  GET  http://${host}:${actualPort}/runs/:id`);
      console.log(`  GET  http://${host}:${actualPort}/runs/:id/events`);
      console.log(`  POST http://${host}:${actualPort}/runs/:id/cancel`);
      console.log(`  GET  http://${host}:${actualPort}/runs/:id/approvals`);
      console.log(`  GET  http://${host}:${actualPort}/approvals/:approvalId`);
      console.log(`  POST http://${host}:${actualPort}/approvals/:approvalId/decision`);
    });

    registerSignalHandlers(async () => {
      await new Promise<void>(resolve => server.close(() => resolve()));
      if (pool) {
        await pool.end();
      }
    });
    return;
  }

  if (mode === 'api') {
    const pool = new Pool({ connectionString: databaseUrl! });
    await ensureSchema(pool);
    const store = new PgRunStore({ pool });
    const eventBus = new PgListenEventBus({
      connectionString: databaseUrl!,
      channels: ['run_events'],
      onError: err => console.error('[agent-infra-api] eventBus error:', err.message),
    });
    await eventBus.start();

    const manager = new DistributedRunManager({ store, defaultApprovalTimeoutMs });
    const server = createRunServer({
      store,
      manager,
      eventBus,
      heartbeatMs: 10_000,
      sseFallbackPollMs: parsePositiveInt(env.SSE_FALLBACK_POLL_MS, 2_000),
    });

    server.listen(port, host, () => {
      const address = server.address() as AddressInfo | null;
      const actualPort = address && typeof address === 'object' ? address.port : port;
      console.log(`[agent-infra-api] mode=api (stateless) listening on http://${host}:${actualPort}`);
      console.log('Routes:');
      console.log(`  POST http://${host}:${actualPort}/runs`);
      console.log(`  GET  http://${host}:${actualPort}/runs/:id`);
      console.log(`  GET  http://${host}:${actualPort}/runs/:id/events`);
      console.log(`  POST http://${host}:${actualPort}/runs/:id/cancel`);
      console.log(`  GET  http://${host}:${actualPort}/runs/:id/approvals`);
      console.log(`  GET  http://${host}:${actualPort}/approvals/:approvalId`);
      console.log(`  POST http://${host}:${actualPort}/approvals/:approvalId/decision`);
    });

    registerSignalHandlers(async () => {
      await new Promise<void>(resolve => server.close(() => resolve()));
      await eventBus.close();
      await pool.end();
    });
    return;
  }

  // mode === 'worker'
  const pool = new Pool({ connectionString: databaseUrl! });
  await ensureSchema(pool);
  const store = new PgRunStore({ pool });
  const draftStore = new PgActionDraftStore(pool);
  const sideEffectStore = new PgSideEffectStore(pool);
  const externalTicketBaseUrl = env.EXTERNAL_TICKET_BASE_URL?.trim();

  const eventBus = new PgListenEventBus({
    connectionString: databaseUrl!,
    channels: ['run_available', 'run_cancel'],
    onError: err => console.error('[agent-infra-worker] eventBus error:', err.message),
  });
  await eventBus.start();

  const worker = new WorkerRuntime({
    workerId: env.WORKER_ID?.trim() || undefined,
    store,
    eventBus,
    maxConcurrency: parsePositiveInt(env.WORKER_MAX_CONCURRENCY, 4),
    leaseMs: parsePositiveInt(env.WORKER_LEASE_MS, 15_000),
    reaperIntervalMs: parsePositiveInt(env.WORKER_REAPER_INTERVAL_MS, 5_000),
    gracefulShutdownMs: parsePositiveInt(env.WORKER_GRACEFUL_SHUTDOWN_MS, 10_000),
    defaultApprovalTimeoutMs,
    llmRetryPolicy: { maxAttempts: 3, baseDelayMs: 100 },
    modelFactory: () => createDemoModel(stepDelayMs),
    toolsFactory: ({ fence }) => {
      const fencedTools: ToolDefinition[] = [
        ...createDemoTools(stepDelayMs),
        createActionDraftTool({
          draftStore: draftStore.withFence(fence),
        }),
      ];
      if (externalTicketBaseUrl) {
        fencedTools.push(
          createExternalTicketTool({
            sideEffectStore: sideEffectStore.withFence(fence),
            baseUrl: externalTicketBaseUrl,
            supportsProviderIdempotencyKey: true,
          }),
        );
      }
      return fencedTools;
    },
    onRunClaimed: claimed => {
      console.log(
        `[agent-infra-worker] claimed run=${claimed.run.runId} token=${claimed.fence.fencingToken} recovery=${claimed.isRecovery}`,
      );
    },
    onLeaseLost: err => {
      console.warn(`[agent-infra-worker] lease lost: ${err.message}`);
    },
    onError: err => {
      console.error('[agent-infra-worker] runtime error:', err.message);
    },
  });

  await worker.start();
  console.log(`[agent-infra-worker] mode=worker started workerId=${worker.workerId}`);

  registerSignalHandlers(async () => {
    console.log(`[agent-infra-worker] shutting down workerId=${worker.workerId}...`);
    await worker.stop();
    await eventBus.close();
    await pool.end();
  });
}

const isMainModule =
  typeof process.argv[1] === 'string' &&
  path.resolve(process.argv[1]) === path.resolve(fileURLToPath(import.meta.url));

if (isMainModule) {
  void bootstrap().catch(err => {
    console.error('[agent-infra] bootstrap failed:', err instanceof Error ? err.message : err);
    process.exit(1);
  });
}
