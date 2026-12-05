import { Pool } from 'pg';
import { z } from 'zod';
import type { LanguageModel, ToolDefinition } from '@agent-infra/core';
import { ensureSchema } from './db/schema.js';
import { PgRunStore } from './db/pg-run-store.js';
import { InMemoryRunStore, type RunStore } from './run-store.js';
import { RunManager } from './run-manager.js';
import { createRunServer } from './server.js';

const PORT = Number.parseInt(process.env.PORT ?? '3000', 10);
const HOST = process.env.HOST ?? '127.0.0.1';
const STEP_DELAY_MS = Number.parseInt(process.env.DEMO_STEP_DELAY_MS ?? '1200', 10);
const DATABASE_URL = process.env.DATABASE_URL;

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

function createDemoTools(): ToolDefinition[] {
  return [
    {
      name: 'read_logs',
      description: 'Read diagnostic log lines matching a keyword',
      inputSchema: z.object({
        keyword: z.string().min(1),
      }),
      execute: async ({ keyword }, ctx) => {
        await sleepWithAbort(STEP_DELAY_MS, ctx.abortSignal);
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

function createDemoModel(): LanguageModel {
  let turn = 0;
  return {
    generate: async ({ abortSignal }) => {
      turn += 1;
      await sleepWithAbort(STEP_DELAY_MS, abortSignal);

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

async function bootstrap(): Promise<void> {
  let store: RunStore;
  let pool: Pool | undefined;

  if (DATABASE_URL) {
    pool = new Pool({ connectionString: DATABASE_URL });
    await ensureSchema(pool);
    store = new PgRunStore({ pool });
    console.log('[agent-infra-api] storage: PostgreSQL (6-table durable mode)');
  } else {
    store = new InMemoryRunStore();
    console.log('[agent-infra-api] storage: InMemory (set DATABASE_URL for PostgreSQL durable mode)');
  }

  const manager = new RunManager({
    store,
    createModel: () => createDemoModel(),
    createTools: () => createDemoTools(),
    llmRetryPolicy: { maxAttempts: 3, baseDelayMs: 100 },
  });

  if (DATABASE_URL) {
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

  server.listen(PORT, HOST, () => {
    console.log(`[agent-infra-api] listening on http://${HOST}:${PORT}`);
    console.log('Routes:');
    console.log(`  POST http://${HOST}:${PORT}/runs`);
    console.log(`  GET  http://${HOST}:${PORT}/runs/:id`);
    console.log(`  GET  http://${HOST}:${PORT}/runs/:id/events`);
    console.log(`  POST http://${HOST}:${PORT}/runs/:id/cancel`);
  });

  const shutdown = async () => {
    server.close();
    if (pool) {
      await pool.end();
    }
    process.exit(0);
  };
  process.on('SIGINT', () => void shutdown());
  process.on('SIGTERM', () => void shutdown());
}

void bootstrap();
