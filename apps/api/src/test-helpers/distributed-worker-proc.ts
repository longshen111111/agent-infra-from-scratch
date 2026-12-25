import { Pool } from 'pg';
import { z } from 'zod';
import type { LanguageModel, ToolDefinition } from '@agent-infra/core';
import { ensureSchema } from '../db/schema.js';
import { PgRunStore } from '../db/pg-run-store.js';
import { PgListenEventBus } from '../distributed/event-bus.js';
import { WorkerRuntime } from '../distributed/worker-runtime.js';

/**
 * Real OS child-process Worker harness for Module 4 multi-process acceptance tests.
 *
 * Modes:
 * - `stall-step2`:
 *     Claims a run, completes Step 1 (`read_logs` + Step 1 checkpoint COMMIT),
 *     prints `STEP1_CHECKPOINTED:<runId>:<fencingToken>`, and stalls inside Step 2
 *     awaiting real OS `SIGKILL` (`kill -9`).
 * - `complete`:
 *     Claims and finishes a single run (fresh or resumed from Step 1 checkpoint),
 *     prints `WORKER_COMPLETED:<json>` with `readLogsExecuted` and final `RunRecord` metadata,
 *     and exits cleanly with code 0.
 * - `stall-cancelling`:
 *     Claims a run, prints `CLAIMED:<runId>:<fencingToken>`, and stalls indefinitely
 *     (ignoring abortSignal) so the parent test can issue `cancelRun` (`running -> cancelling`)
 *     and send real OS `SIGKILL` to create an orphaned `cancelling` run for Reaper verification.
 * - `graceful-drain`:
 *     Claims a run with a bounded `STEP_DELAY_MS` delay, prints `CLAIMED:<runId>:<fencingToken>`,
 *     and on `SIGTERM` calls `worker.stop()` -> `eventBus.close()` -> `pool.end()`,
 *     printing `GRACEFUL_STOPPED:<json>` before exiting 0.
 */

function parseIntEnv(name: string, fallback: number): number {
  const raw = process.env[name];
  if (!raw) return fallback;
  const parsed = Number.parseInt(raw, 10);
  return Number.isFinite(parsed) ? parsed : fallback;
}

function sleep(ms: number): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, ms));
}

function createDiagnosticReportJson(): string {
  return JSON.stringify({
    rootCause: 'DB connection pool exhausted (50/50), causing checkout timeouts.',
    evidence: [
      { lineNumber: 42, excerpt: 'ERROR [db-pool] connection pool exhausted (active=50/50)' },
      { lineNumber: 44, excerpt: 'ERROR [api] checkout request timed out after 5000ms' },
    ],
  });
}

async function main(): Promise<void> {
  const [mode, databaseUrl, workerIdArg] = process.argv.slice(2);
  if (!mode || !databaseUrl) {
    console.error(
      'Usage: distributed-worker-proc.ts <stall-step2|complete|stall-cancelling|graceful-drain> <databaseUrl> [workerId]',
    );
    process.exit(2);
  }

  const workerId = workerIdArg ?? process.env.WORKER_ID ?? `worker-proc-${process.pid}`;
  const leaseMs = parseIntEnv('LEASE_MS', 1_200);
  const heartbeatIntervalMs = parseIntEnv('HEARTBEAT_MS', Math.max(100, Math.floor(leaseMs / 3)));
  const stepDelayMs = parseIntEnv('STEP_DELAY_MS', 250);
  const gracefulShutdownMs = parseIntEnv('GRACEFUL_SHUTDOWN_MS', 3_000);
  const maxConcurrency = parseIntEnv('MAX_CONCURRENCY', 1);

  const pool = new Pool({ connectionString: databaseUrl });
  await ensureSchema(pool);
  const store = new PgRunStore({ pool });
  const eventBus = new PgListenEventBus({
    connectionString: databaseUrl,
    channels: ['run_available', 'run_cancel'],
  });

  let readLogsExecuted = 0;
  const claimedRuns: Array<{ runId: string; fencingToken: number; isRecovery: boolean }> = [];

  const createReadLogsTool = (delayMs: number): ToolDefinition => ({
    name: 'read_logs',
    description: 'Read diagnostic log lines',
    inputSchema: z.object({ keyword: z.string().min(1) }),
    execute: async ({ keyword }, ctx) => {
      if (delayMs > 0) {
        await sleep(delayMs);
      }
      readLogsExecuted += 1;
      ctx.recordObservedLogLines([42, 44]);
      return {
        keyword,
        lines: [
          { lineNumber: 42, text: 'ERROR [db-pool] connection pool exhausted (active=50/50)' },
          { lineNumber: 44, text: 'ERROR [api] checkout request timed out after 5000ms' },
        ],
      };
    },
  });

  if (mode === 'stall-step2') {
    const worker = new WorkerRuntime({
      workerId,
      store,
      eventBus,
      maxConcurrency: 1,
      leaseMs,
      heartbeatIntervalMs,
      reaperIntervalMs: 0,
      minBackoffMs: 30,
      maxBackoffMs: 100,
      modelFactory: ({ run, fence }) => {
        let turn = 0;
        const model: LanguageModel = {
          generate: async () => {
            turn += 1;
            if (turn === 1) {
              return {
                finishReason: 'tool_calls',
                toolCalls: [{ id: 'tc_dist_1', name: 'read_logs', arguments: { keyword: 'ERROR' } }],
                usage: { inputTokens: 100, outputTokens: 25, totalTokens: 125 },
              };
            }
            // Step 1 checkpoint has already committed in PG before Step 2 generate() starts.
            process.stdout.write(`STEP1_CHECKPOINTED:${run.runId}:${fence.fencingToken}\n`);
            await new Promise<void>(() => {
              // Hang indefinitely waiting for real SIGKILL from parent test.
            });
            throw new Error('unreachable');
          },
        };
        return model;
      },
      toolsFactory: () => [createReadLogsTool(0)],
    });

    await worker.start();
    // Keep alive until SIGKILL
    await new Promise<void>(() => {});
    return;
  }

  if (mode === 'complete') {
    let completedResolve!: (runId: string) => void;
    const completedPromise = new Promise<string>(resolve => {
      completedResolve = resolve;
    });

    const worker = new WorkerRuntime({
      workerId,
      store,
      eventBus,
      maxConcurrency: 1,
      leaseMs,
      heartbeatIntervalMs,
      reaperIntervalMs: 0,
      minBackoffMs: 30,
      maxBackoffMs: 100,
      onRunClaimed: claimed => {
        claimedRuns.push({
          runId: claimed.run.runId,
          fencingToken: claimed.fence.fencingToken,
          isRecovery: claimed.isRecovery,
        });
      },
      modelFactory: ({ isRecovery }) => {
        let turn = 0;
        const model: LanguageModel = {
          generate: async ({ messages }) => {
            turn += 1;
            // If resumed from Step 1 checkpoint, messages already include the tool output -> finish directly!
            const hasToolOutput = messages.some(m => m.role === 'tool');
            if (!hasToolOutput && !isRecovery && turn === 1) {
              return {
                finishReason: 'tool_calls',
                toolCalls: [{ id: 'tc_dist_1', name: 'read_logs', arguments: { keyword: 'ERROR' } }],
                usage: { inputTokens: 100, outputTokens: 25, totalTokens: 125 },
              };
            }
            return {
              finishReason: 'stop',
              text: createDiagnosticReportJson(),
              usage: { inputTokens: 180, outputTokens: 55, totalTokens: 235 },
            };
          },
        };
        return model;
      },
      toolsFactory: () => [createReadLogsTool(0)],
    });

    await worker.start();

    // Poll locally until the claimed run finishes and leaves activeRuns
    const poll = setInterval(() => {
      if (claimedRuns.length > 0 && worker.activeRunCount === 0) {
        clearInterval(poll);
        completedResolve(claimedRuns[0]!.runId);
      }
    }, 20);

    const finishedRunId = await completedPromise;
    await worker.stop();
    await eventBus.close();
    const finalRun = await store.getRun(finishedRunId);
    await pool.end();

    process.stdout.write(
      `WORKER_COMPLETED:${JSON.stringify({
        workerId,
        runId: finishedRunId,
        claimed: claimedRuns[0],
        readLogsExecuted,
        status: finalRun?.status,
        fencingToken: finalRun?.fencingToken,
        attemptCount: finalRun?.attemptCount,
        stepCount: finalRun?.stepCount,
      })}\n`,
    );
    return;
  }

  if (mode === 'stall-cancelling') {
    const worker = new WorkerRuntime({
      workerId,
      store,
      eventBus,
      maxConcurrency: 1,
      leaseMs,
      heartbeatIntervalMs,
      reaperIntervalMs: 0,
      minBackoffMs: 30,
      maxBackoffMs: 100,
      modelFactory: ({ run, fence }) => ({
        generate: async () => {
          process.stdout.write(`CLAIMED:${run.runId}:${fence.fencingToken}\n`);
          await new Promise<void>(() => {
            // Deliberately ignore abortSignal so parent can SIGKILL while status='cancelling'
          });
          throw new Error('unreachable');
        },
      }),
      toolsFactory: () => [],
    });

    await worker.start();
    await new Promise<void>(() => {});
    return;
  }

  if (mode === 'graceful-drain') {
    const worker = new WorkerRuntime({
      workerId,
      store,
      eventBus,
      maxConcurrency,
      leaseMs,
      heartbeatIntervalMs,
      reaperIntervalMs: 0,
      minBackoffMs: 30,
      maxBackoffMs: 100,
      gracefulShutdownMs,
      onRunClaimed: claimed => {
        claimedRuns.push({
          runId: claimed.run.runId,
          fencingToken: claimed.fence.fencingToken,
          isRecovery: claimed.isRecovery,
        });
        process.stdout.write(`CLAIMED:${claimed.run.runId}:${claimed.fence.fencingToken}\n`);
      },
      modelFactory: () => {
        let turn = 0;
        return {
          generate: async () => {
            turn += 1;
            if (turn === 1) {
              return {
                finishReason: 'tool_calls',
                toolCalls: [{ id: 'tc_drain_1', name: 'read_logs', arguments: { keyword: 'ERROR' } }],
                usage: { inputTokens: 80, outputTokens: 20, totalTokens: 100 },
              };
            }
            return {
              finishReason: 'stop',
              text: createDiagnosticReportJson(),
              usage: { inputTokens: 120, outputTokens: 40, totalTokens: 160 },
            };
          },
        };
      },
      toolsFactory: () => [createReadLogsTool(stepDelayMs)],
    });

    let shuttingDown = false;
    const triggerShutdown = () => {
      if (shuttingDown) return;
      shuttingDown = true;
      void (async () => {
        await worker.stop();
        await eventBus.close();
        await pool.end();
        process.stdout.write(
          `GRACEFUL_STOPPED:${JSON.stringify({
            workerId,
            claimedRuns,
            readLogsExecuted,
          })}\n`,
        );
        process.exit(0);
      })();
    };
    process.on('SIGTERM', triggerShutdown);
    process.on('SIGINT', triggerShutdown);
    process.on('message', msg => {
      if (msg === 'shutdown') triggerShutdown();
    });

    await worker.start();
    await new Promise<void>(() => {});
    return;
  }

  throw new Error(`Unknown mode: ${mode}`);
}

main().catch(err => {
  console.error(err);
  process.exit(1);
});
