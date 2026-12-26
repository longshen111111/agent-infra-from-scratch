import type { Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { Pool } from 'pg';
import { z } from 'zod';
import {
  DefaultToolPolicyEngine,
  DeterministicHashEmbeddingProvider,
  defineSandboxedTool,
  ProcessSandboxBackend,
  type LanguageModel,
  type ToolDefinition,
  type ToolPolicyEngine,
} from '@agent-infra/core';
import { CompositeAuthenticator, type Authenticator, type AuthMode } from './auth.js';
import { InMemoryAuthzAuditStore, type AuthzAuditStore } from './authz-audit.js';
import { ensureSchema } from './db/schema.js';
import { PgAuthzAuditStore } from './db/pg-authz-audit-store.js';
import { PgMemoryStore } from './db/pg-memory-store.js';
import { PgRunStore } from './db/pg-run-store.js';
import { PgSandboxAuditStore } from './db/pg-sandbox-audit-store.js';
import { PgActionDraftStore, PgSideEffectStore } from './db/pg-side-effects.js';
import { PgTenantStore } from './db/pg-tenant-store.js';
import { PgThreadStore } from './db/pg-thread-store.js';
import { DistributedRunManager } from './distributed/distributed-run-manager.js';
import { PgListenEventBus } from './distributed/event-bus.js';
import { WorkerRuntime } from './distributed/worker-runtime.js';
import type { FairSchedulingPolicy } from './fair-scheduling.js';
import { InMemoryMemoryStore, type MemoryStore } from './memory-store.js';
import { InMemoryRunStore, type RunStore } from './run-store.js';
import { RunManager } from './run-manager.js';
import { InMemorySandboxAuditStore, type SandboxAuditStore } from './sandbox-audit.js';
import { createRunServer } from './server.js';
import { InMemoryTenantStore, type TenantStore } from './tenant-store.js';
import { InMemoryThreadStore, type ThreadStore } from './thread-store.js';
import { createActionDraftTool, createExternalTicketTool } from './tools/durable-tools.js';

export type RuntimeMode = 'single' | 'api' | 'worker';

export interface RuntimeModeConfig {
  mode: RuntimeMode;
  databaseUrl?: string;
  authMode: AuthMode;
  authJwtSecret?: string;
  fairSchedulingPolicy?: Partial<FairSchedulingPolicy>;
  singleMaxConcurrency?: number;
}

export interface StartedRuntime {
  mode: RuntimeMode;
  address?: string;
  close(): Promise<void>;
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

  const rawAuthMode = (env.AUTH_MODE ?? 'disabled').trim();
  if (rawAuthMode !== 'disabled' && rawAuthMode !== 'required') {
    throw new Error(`Invalid AUTH_MODE="${rawAuthMode}". Expected one of: disabled, required`);
  }

  const rawJwtSecret = env.AUTH_JWT_SECRET?.trim();
  const authJwtSecret = rawJwtSecret && rawJwtSecret.length > 0 ? rawJwtSecret : undefined;
  if (
    rawAuthMode === 'required' &&
    (rawMode === 'single' || rawMode === 'api') &&
    (!authJwtSecret || authJwtSecret.length < 16)
  ) {
    throw new Error('AUTH_MODE=required requires AUTH_JWT_SECRET with at least 16 characters');
  }

  const agingIntervalMs = parseOptionalPositiveInt(env.FAIR_SCHEDULING_AGING_INTERVAL_MS);
  const maxAgingBoost = parseOptionalNonNegativeInt(env.FAIR_SCHEDULING_MAX_AGING_BOOST);
  const fairSharePenalty = parseOptionalNonNegativeInt(env.FAIR_SCHEDULING_PENALTY);
  const fairSchedulingPolicy: Partial<FairSchedulingPolicy> = {
    ...(agingIntervalMs !== undefined ? { agingIntervalMs } : {}),
    ...(maxAgingBoost !== undefined ? { maxAgingBoost } : {}),
    ...(fairSharePenalty !== undefined ? { fairSharePenalty } : {}),
  };
  const hasFairPolicy = Object.keys(fairSchedulingPolicy).length > 0;
  const singleMaxConcurrency = parseOptionalPositiveInt(env.SINGLE_MAX_CONCURRENCY);

  return {
    mode: rawMode,
    databaseUrl,
    authMode: rawAuthMode,
    ...(authJwtSecret !== undefined ? { authJwtSecret } : {}),
    ...(hasFairPolicy ? { fairSchedulingPolicy } : {}),
    ...(singleMaxConcurrency !== undefined ? { singleMaxConcurrency } : {}),
  };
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
  const trimmed = raw.trim();
  if (!/^\d+$/.test(trimmed)) return undefined;
  const parsed = Number.parseInt(trimmed, 10);
  return Number.isSafeInteger(parsed) && parsed > 0 ? parsed : undefined;
}

function parseOptionalNonNegativeInt(raw: string | undefined): number | undefined {
  if (!raw) return undefined;
  const trimmed = raw.trim();
  if (!/^\d+$/.test(trimmed)) return undefined;
  const parsed = Number.parseInt(trimmed, 10);
  return Number.isSafeInteger(parsed) && parsed >= 0 ? parsed : undefined;
}

function createDynamicToolPolicyEngine(tenantStore: TenantStore): ToolPolicyEngine {
  return new DefaultToolPolicyEngine(tenantId =>
    tenantStore.listToolPolicies(tenantId, { enabledOnly: true }),
  );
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

function createDemoTools(stepDelayMs: number, demoSandbox = false): ToolDefinition[] {
  const inputSchema = z.object({
    keyword: z.string().min(1),
  });

  if (demoSandbox) {
    const delayMs = Math.max(0, Math.floor(stepDelayMs));
    return [
      defineSandboxedTool({
        name: 'read_logs',
        description: 'Read diagnostic log lines in an isolated sandbox process',
        inputSchema,
        sandbox: {
          policy: {
            timeoutMs: Math.max(5_000, delayMs + 5_000),
            fsMode: 'none',
          },
          entrypoint: {
            kind: 'script',
            code: `
              if (${delayMs} > 0) {
                await new Promise(resolve => setTimeout(resolve, ${delayMs}));
              }
              ctx.sandbox.recordObservedLogLines([42, 43, 44]);
              return {
                keyword: args.keyword,
                lines: [
                  { lineNumber: 42, text: 'ERROR [db-pool] connection pool exhausted (active=50/50)' },
                  { lineNumber: 43, text: 'WARN  [api] retrying checkout query (attempt=2)' },
                  { lineNumber: 44, text: 'ERROR [api] request timed out after 5000ms' },
                ],
              };
            `,
          },
        },
      }),
    ];
  }

  return [
    {
      name: 'read_logs',
      description: 'Read diagnostic log lines matching a keyword',
      inputSchema,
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

function createDemoCompactionModel(): LanguageModel {
  return {
    generate: async ({ messages, abortSignal }) => {
      if (abortSignal?.aborted) {
        const err = new Error('Aborted');
        err.name = 'AbortError';
        throw err;
      }

      const contentParts = messages
        .filter(msg => msg.role !== 'system')
        .map(msg => (msg.role === 'tool' ? `${msg.toolName}: ${msg.content}` : (msg.content ?? '')))
        .map(text => text.replace(/\s+/g, ' ').trim())
        .filter(text => text.length > 0);
      const joined = contentParts.join(' | ');
      const text =
        joined.length > 0
          ? `Summary: ${joined.slice(0, 600)}`
          : 'Summary: no prior conversation content.';
      const inputTokens = Math.max(
        1,
        Math.ceil(Buffer.byteLength(JSON.stringify(messages), 'utf8') / 4),
      );
      const outputTokens = Math.max(1, Math.ceil(Buffer.byteLength(text, 'utf8') / 4));
      return {
        finishReason: 'stop',
        text,
        usage: {
          inputTokens,
          outputTokens,
          totalTokens: inputTokens + outputTokens,
        },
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

function logRoutes(host: string, actualPort: number): void {
  console.log('Routes:');
  console.log(`  POST http://${host}:${actualPort}/runs`);
  console.log(`  GET  http://${host}:${actualPort}/runs/:id`);
  console.log(`  GET  http://${host}:${actualPort}/runs/:id/events`);
  console.log(`  POST http://${host}:${actualPort}/runs/:id/cancel`);
  console.log(`  GET  http://${host}:${actualPort}/runs/:id/approvals`);
  console.log(`  GET  http://${host}:${actualPort}/runs/:id/sandbox-executions`);
  console.log(`  GET  http://${host}:${actualPort}/approvals/:approvalId`);
  console.log(`  POST http://${host}:${actualPort}/approvals/:approvalId/decision`);
  console.log(`  POST http://${host}:${actualPort}/threads`);
  console.log(`  GET  http://${host}:${actualPort}/threads/:threadId`);
  console.log(`  GET  http://${host}:${actualPort}/threads/:threadId/runs`);
  console.log(`  POST http://${host}:${actualPort}/threads/:threadId/runs`);
  console.log(`  POST http://${host}:${actualPort}/threads/:threadId/archive`);
  console.log(`  POST http://${host}:${actualPort}/memories`);
  console.log(`  POST http://${host}:${actualPort}/memories/search`);
  console.log(`  GET  http://${host}:${actualPort}/memories`);
  console.log(`  DELETE http://${host}:${actualPort}/memories/:memoryId`);
  console.log(`  POST http://${host}:${actualPort}/tenants`);
  console.log(`  GET  http://${host}:${actualPort}/tenants/:tenantId`);
  console.log(`  PUT  http://${host}:${actualPort}/tenants/:tenantId/quota`);
  console.log(`  POST http://${host}:${actualPort}/tenants/:tenantId/api-keys`);
  console.log(`  GET  http://${host}:${actualPort}/tenants/:tenantId/api-keys`);
  console.log(`  POST http://${host}:${actualPort}/tenants/:tenantId/api-keys/:keyId/revoke`);
  console.log(`  POST http://${host}:${actualPort}/tenants/:tenantId/policies`);
  console.log(`  GET  http://${host}:${actualPort}/tenants/:tenantId/policies`);
  console.log(`  DELETE http://${host}:${actualPort}/tenants/:tenantId/policies/:policyId`);
  console.log(`  GET  http://${host}:${actualPort}/runs/:id/authz-audits`);
}

function listenServer(
  server: Server,
  port: number,
  host: string,
): Promise<{ actualPort: number; address: string }> {
  return new Promise((resolve, reject) => {
    const onError = (err: Error) => {
      server.off('listening', onListening);
      reject(err);
    };
    const onListening = () => {
      server.off('error', onError);
      const addr = server.address() as AddressInfo | null;
      const actualPort = addr && typeof addr === 'object' ? addr.port : port;
      resolve({ actualPort, address: `http://${host}:${actualPort}` });
    };
    server.once('error', onError);
    server.once('listening', onListening);
    server.listen(port, host);
  });
}

function closeServer(server: Server): Promise<void> {
  return new Promise<void>(resolve => {
    server.close(() => resolve());
    server.closeIdleConnections?.();
  });
}

function makeIdempotentClose(performClose: () => Promise<void>): () => Promise<void> {
  let closePromise: Promise<void> | null = null;
  return () => {
    if (!closePromise) {
      closePromise = performClose();
    }
    return closePromise;
  };
}

export async function startRuntime(env: NodeJS.ProcessEnv = process.env): Promise<StartedRuntime> {
  const {
    mode,
    databaseUrl,
    authMode,
    authJwtSecret,
    fairSchedulingPolicy,
    singleMaxConcurrency,
  } = validateRuntimeModeConfig(env);
  const enforceTenantQuota = authMode === 'required';
  const port = parsePort(env.PORT, 3000);
  const host = env.HOST ?? '127.0.0.1';
  const stepDelayMs = parsePositiveInt(env.DEMO_STEP_DELAY_MS, 1200);
  const demoSandbox = env.DEMO_SANDBOX?.trim() === '1';
  const defaultApprovalTimeoutMs = parseOptionalPositiveInt(env.APPROVAL_TIMEOUT_MS);

  if (mode === 'single') {
    let store: RunStore;
    let tenantStore: TenantStore;
    let authzAuditStore: AuthzAuditStore;
    let sandboxAuditStore: SandboxAuditStore;
    let threadStore: ThreadStore;
    let memoryStore: MemoryStore;
    let authenticator: Authenticator | undefined;
    let toolPolicyEngine: ToolPolicyEngine | undefined;
    let manager: RunManager | undefined;
    let pool: Pool | undefined;
    const embeddingProvider = new DeterministicHashEmbeddingProvider();
    const compactionModel = createDemoCompactionModel();
    const sandboxBackend = new ProcessSandboxBackend();

    try {
      if (databaseUrl) {
        pool = new Pool({ connectionString: databaseUrl });
        await ensureSchema(pool);
        tenantStore = new PgTenantStore({ pool });
        authzAuditStore = new PgAuthzAuditStore({ pool });
        store = new PgRunStore({ pool, fairSchedulingPolicy, enforceTenantQuota });
        sandboxAuditStore = new PgSandboxAuditStore({ pool });
        threadStore = new PgThreadStore({ pool });
        memoryStore = new PgMemoryStore({ pool, embeddingProvider });
        console.log('[agent-infra-api] mode=single, storage=PostgreSQL (16-table durable mode)');
      } else {
        tenantStore = new InMemoryTenantStore();
        authzAuditStore = new InMemoryAuthzAuditStore();
        store = new InMemoryRunStore(enforceTenantQuota ? { tenantStore } : undefined);
        sandboxAuditStore = new InMemorySandboxAuditStore();
        threadStore = new InMemoryThreadStore({ runStore: store });
        memoryStore = new InMemoryMemoryStore({ embeddingProvider });
        console.log('[agent-infra-api] mode=single, storage=InMemory (set DATABASE_URL for PostgreSQL durable mode)');
      }

      if (authMode === 'required') {
        authenticator = new CompositeAuthenticator({ tenantStore, jwtSecret: authJwtSecret });
        toolPolicyEngine = createDynamicToolPolicyEngine(tenantStore);
      }

      manager = new RunManager({
        store,
        createModel: () => createDemoModel(stepDelayMs),
        createTools: () => createDemoTools(stepDelayMs, demoSandbox),
        llmRetryPolicy: { maxAttempts: 3, baseDelayMs: 100 },
        defaultApprovalTimeoutMs,
        sandboxBackend,
        sandboxAuditStore,
        threadStore,
        memoryStore,
        compactionModel,
        tenantStore,
        authzAuditStore,
        toolPolicyEngine,
        fairSchedulingPolicy,
        maxConcurrency: singleMaxConcurrency,
        enforceTenantQuota,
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
        authenticator,
        tenantStore,
        authzAuditStore,
        sandboxAuditStore,
        threadStore,
        memoryStore,
        heartbeatMs: 10_000,
      });

      const { actualPort, address } = await listenServer(server, port, host);
      console.log(`[agent-infra-api] listening on ${address}`);
      logRoutes(host, actualPort);

      const startedManager = manager;
      return {
        mode,
        address,
        close: makeIdempotentClose(async () => {
          await closeServer(server);
          await startedManager.close();
          await sandboxBackend.dispose();
          if (pool) {
            await pool.end();
          }
        }),
      };
    } catch (err) {
      if (manager) {
        await manager.close().catch(() => {});
      }
      await sandboxBackend.dispose().catch(() => {});
      if (pool) {
        await pool.end().catch(() => {});
      }
      throw err;
    }
  }

  if (mode === 'api') {
    const pool = new Pool({ connectionString: databaseUrl! });
    let eventBus: PgListenEventBus | undefined;
    try {
      await ensureSchema(pool);
      const embeddingProvider = new DeterministicHashEmbeddingProvider();
      const tenantStore = new PgTenantStore({ pool });
      const authzAuditStore = new PgAuthzAuditStore({ pool });
      const store = new PgRunStore({ pool, fairSchedulingPolicy, enforceTenantQuota });
      const sandboxAuditStore = new PgSandboxAuditStore({ pool });
      const threadStore = new PgThreadStore({ pool });
      const memoryStore = new PgMemoryStore({ pool, embeddingProvider });
      const authenticator =
        authMode === 'required'
          ? new CompositeAuthenticator({ tenantStore, jwtSecret: authJwtSecret })
          : undefined;
      eventBus = new PgListenEventBus({
        connectionString: databaseUrl!,
        channels: ['run_events'],
        onError: err => console.error('[agent-infra-api] eventBus error:', err.message),
      });
      await eventBus.start();

      const manager = new DistributedRunManager({
        store,
        defaultApprovalTimeoutMs,
        tenantStore: enforceTenantQuota ? tenantStore : undefined,
        enforceTenantQuota,
      });
      const server = createRunServer({
        store,
        manager,
        authenticator,
        tenantStore,
        authzAuditStore,
        sandboxAuditStore,
        threadStore,
        memoryStore,
        eventBus,
        heartbeatMs: 10_000,
        sseFallbackPollMs: parsePositiveInt(env.SSE_FALLBACK_POLL_MS, 2_000),
      });

      const { actualPort, address } = await listenServer(server, port, host);
      console.log(`[agent-infra-api] mode=api (stateless) listening on ${address}`);
      logRoutes(host, actualPort);

      const startedBus = eventBus;
      return {
        mode,
        address,
        close: makeIdempotentClose(async () => {
          await closeServer(server);
          await startedBus.close();
          await pool.end();
        }),
      };
    } catch (err) {
      if (eventBus) {
        await eventBus.close().catch(() => {});
      }
      await pool.end().catch(() => {});
      throw err;
    }
  }

  // mode === 'worker'
  const pool = new Pool({ connectionString: databaseUrl! });
  const sandboxBackend = new ProcessSandboxBackend();
  let eventBus: PgListenEventBus | undefined;
  try {
    await ensureSchema(pool);
    const embeddingProvider = new DeterministicHashEmbeddingProvider();
    const compactionModel = createDemoCompactionModel();
    const tenantStore = new PgTenantStore({ pool });
    const authzAuditStore = new PgAuthzAuditStore({ pool });
    const store = new PgRunStore({ pool, fairSchedulingPolicy });
    const toolPolicyEngine =
      authMode === 'required' ? createDynamicToolPolicyEngine(tenantStore) : undefined;
    const sandboxAuditStore = new PgSandboxAuditStore({ pool });
    const threadStore = new PgThreadStore({ pool });
    const memoryStore = new PgMemoryStore({ pool, embeddingProvider });
    const draftStore = new PgActionDraftStore(pool);
    const sideEffectStore = new PgSideEffectStore(pool);
    const externalTicketBaseUrl = env.EXTERNAL_TICKET_BASE_URL?.trim();

    eventBus = new PgListenEventBus({
      connectionString: databaseUrl!,
      channels: ['run_available', 'run_cancel'],
      onError: err => console.error('[agent-infra-worker] eventBus error:', err.message),
    });
    await eventBus.start();

    const worker = new WorkerRuntime({
      workerId: env.WORKER_ID?.trim() || undefined,
      store,
      eventBus,
      sandboxBackend,
      sandboxAuditStore,
      toolPolicyEngine,
      authzAuditStore,
      threadStore,
      memoryStore,
      compactionModel,
      maxConcurrency: parsePositiveInt(env.WORKER_MAX_CONCURRENCY, 4),
      leaseMs: parsePositiveInt(env.WORKER_LEASE_MS, 15_000),
      reaperIntervalMs: parsePositiveInt(env.WORKER_REAPER_INTERVAL_MS, 5_000),
      gracefulShutdownMs: parsePositiveInt(env.WORKER_GRACEFUL_SHUTDOWN_MS, 10_000),
      defaultApprovalTimeoutMs,
      llmRetryPolicy: { maxAttempts: 3, baseDelayMs: 100 },
      modelFactory: () => createDemoModel(stepDelayMs),
      toolsFactory: ({ fence }) => {
        const fencedTools: ToolDefinition[] = [
          ...createDemoTools(stepDelayMs, demoSandbox),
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

    const startedBus = eventBus;
    return {
      mode,
      close: makeIdempotentClose(async () => {
        console.log(`[agent-infra-worker] shutting down workerId=${worker.workerId}...`);
        await worker.stop();
        await sandboxBackend.dispose();
        await startedBus.close();
        await pool.end();
      }),
    };
  } catch (err) {
    await sandboxBackend.dispose().catch(() => {});
    if (eventBus) {
      await eventBus.close().catch(() => {});
    }
    await pool.end().catch(() => {});
    throw err;
  }
}

export async function bootstrap(env: NodeJS.ProcessEnv = process.env): Promise<void> {
  const runtime = await startRuntime(env);
  registerSignalHandlers(() => runtime.close());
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
