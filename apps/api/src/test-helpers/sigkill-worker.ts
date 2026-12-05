import { Pool } from 'pg';
import { z } from 'zod';
import type { LanguageModel, ToolDefinition } from '@agent-infra/core';
import { ensureSchema } from '../db/schema.js';
import { PgRunStore } from '../db/pg-run-store.js';
import { PgActionDraftStore } from '../db/pg-side-effects.js';
import { RunManager } from '../run-manager.js';
import { createActionDraftTool } from '../tools/durable-tools.js';

/**
 * 真实子进程 SIGKILL 故障注入 Worker（模块 3 验收标准 #5）
 *
 * 用法：
 *   node/vite-node sigkill-worker.ts crash  <databaseUrl> <runId>
 *   node/vite-node sigkill-worker.ts resume <databaseUrl> <runId>
 *
 * 执行剧本：
 * - crash 进程：
 *   1. 创建 Run（指定 runId）并启动执行；
 *   2. Step 1 调用 read_logs（读取行号 42/44）-> 提交 Step 1 Checkpoint；
 *   3. Step 2 调用 create_action_draft -> PostgreSQL `action_drafts` 事务 COMMIT 成功后，
 *      立刻打印 `DRAFT_COMMITTED:<draftId>` 并原地挂起，等待父进程发送真实 `SIGKILL (kill -9)`，
 *      此时 Step 2 的 Checkpoint 与 Run 终态均尚未提交！
 * - resume 进程（全新独立 OS 进程）：
 *   1. 连接同一个 PostgreSQL，通过 RunManager.resumeRunAndWait(runId) 从 Step 1 Checkpoint 断点续跑；
 *   2. Step 1 (read_logs) 绝不重跑（readLogsExecuted = 0）；
 *   3. Step 2 重新调用 create_action_draft（且刻意改写 LLM 自由文本 summary 措辞），
 *      命中 PG `UNIQUE(idempotency_key)` + `ON CONFLICT DO NOTHING`，反查返回同一个原 `draftId`；
 *   4. Step 3 提交最终诊断报告并完成 Run，打印 JSON 结果供测试断言。
 */
async function main(): Promise<void> {
  const [mode, databaseUrl, runId] = process.argv.slice(2);
  if (!mode || !databaseUrl || !runId) {
    console.error('Usage: sigkill-worker.ts <crash|resume> <databaseUrl> <runId>');
    process.exit(2);
  }

  const pool = new Pool({ connectionString: databaseUrl });
  await ensureSchema(pool);

  const store = new PgRunStore({ pool });
  const draftStore = new PgActionDraftStore(pool);

  let readLogsExecuted = 0;
  let observedDraftResult: { draftId: string; deduplicated: boolean } | null = null;

  const readLogsTool: ToolDefinition = {
    name: 'read_logs',
    description: 'Read diagnostic log lines',
    inputSchema: z.object({ keyword: z.string().min(1) }),
    execute: async ({ keyword }, ctx) => {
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
  };

  const actionDraftTool = createActionDraftTool({
    draftStore,
    onAfterDraftCommitted: async (draft, deduplicated) => {
      observedDraftResult = { draftId: draft.draftId, deduplicated };
      if (mode === 'crash') {
        // action_drafts 已经真实 COMMIT 落盘，而 Step 2 Checkpoint 尚未提交：
        // 通知父测试进程立刻发送 SIGKILL！
        process.stdout.write(`DRAFT_COMMITTED:${draft.draftId}\n`);
        await new Promise<void>(() => {
          // 永久挂起，等待父进程 kill -9 (SIGKILL)
        });
      }
    },
  });

  if (mode === 'crash') {
    const now = new Date().toISOString();
    await store.createRunWithEvent(
      {
        runId,
        status: 'queued',
        userPrompt: 'Diagnose checkout timeout and draft remediation action',
        createdAt: now,
        updatedAt: now,
      },
      'run.queued',
      { status: 'queued' },
    );

    let turn = 0;
    const crashModel: LanguageModel = {
      generate: async () => {
        turn += 1;
        if (turn === 1) {
          return {
            finishReason: 'tool_calls',
            toolCalls: [{ id: 'tc_read_1', name: 'read_logs', arguments: { keyword: 'ERROR' } }],
            usage: { inputTokens: 100, outputTokens: 25, totalTokens: 125 },
          };
        }
        return {
          finishReason: 'tool_calls',
          toolCalls: [
            {
              id: 'tc_draft_1',
              name: 'create_action_draft',
              arguments: {
                tenantId: 'tenant_acme',
                service: 'checkout-api',
                actionType: 'scale_db_pool',
                summary: 'Initial LLM wording: scale checkout-api DB pool from 50 to 100.',
                evidenceLineNumbers: [44, 42],
              },
            },
          ],
          usage: { inputTokens: 140, outputTokens: 40, totalTokens: 180 },
        };
      },
    };

    const manager = new RunManager({
      store,
      createModel: () => crashModel,
      createTools: () => [readLogsTool, actionDraftTool],
    });

    await manager.resumeRunAndWait(runId);
    await pool.end();
    return;
  }

  if (mode === 'resume') {
    let resumeTurn = 0;
    const resumeModel: LanguageModel = {
      generate: async () => {
        resumeTurn += 1;
        if (resumeTurn === 1) {
          // 恢复后从 Step 2 开始：刻意改变 LLM 自由文本 summary 和行号顺序 [42, 44] vs [44, 42]，
          // 验证确定性幂等键仍与崩溃前完全一致！
          return {
            finishReason: 'tool_calls',
            toolCalls: [
              {
                id: 'tc_draft_retry',
                name: 'create_action_draft',
                arguments: {
                  tenantId: 'tenant_acme',
                  service: 'checkout-api',
                  actionType: 'scale_db_pool',
                  summary: 'Rephrased after crash recovery: expand DB connection pool capacity.',
                  evidenceLineNumbers: [42, 44],
                },
              },
            ],
            usage: { inputTokens: 145, outputTokens: 45, totalTokens: 190 },
          };
        }
        return {
          finishReason: 'stop',
          text: JSON.stringify({
            rootCause: 'DB connection pool exhausted (50/50), causing checkout timeouts.',
            evidence: [
              { lineNumber: 42, excerpt: 'ERROR [db-pool] connection pool exhausted (active=50/50)' },
              { lineNumber: 44, excerpt: 'ERROR [api] checkout request timed out after 5000ms' },
            ],
          }),
          usage: { inputTokens: 200, outputTokens: 60, totalTokens: 260 },
        };
      },
    };

    const manager = new RunManager({
      store,
      createModel: () => resumeModel,
      createTools: () => [readLogsTool, actionDraftTool],
    });

    const finalRun = await manager.resumeRunAndWait(runId);
    process.stdout.write(
      `RESUME_RESULT:${JSON.stringify({
        status: finalRun?.status,
        stepCount: finalRun?.stepCount,
        readLogsExecuted,
        observedDraftResult,
      })}\n`,
    );
    await pool.end();
    return;
  }

  throw new Error(`Unknown mode: ${mode}`);
}

main().catch(err => {
  console.error(err);
  process.exit(1);
});
