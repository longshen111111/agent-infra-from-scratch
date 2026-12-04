import { z } from 'zod';
import type { LanguageModel, ToolDefinition } from '@agent-infra/core';
import { InMemoryRunStore } from './run-store.js';
import { RunManager } from './run-manager.js';
import { createRunServer } from './server.js';

const PORT = Number.parseInt(process.env.PORT ?? '3000', 10);
const HOST = process.env.HOST ?? '127.0.0.1';
const STEP_DELAY_MS = Number.parseInt(process.env.DEMO_STEP_DELAY_MS ?? '1200', 10);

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

const store = new InMemoryRunStore();
const manager = new RunManager({
  store,
  createModel: () => createDemoModel(),
  createTools: () => createDemoTools(),
});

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
