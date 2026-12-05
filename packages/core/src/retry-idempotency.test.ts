import { describe, expect, it } from 'vitest';
import { z } from 'zod';
import {
  CategorizedError,
  FGADeniedError,
  ScriptedMockModel,
  buildIdempotencyKey,
  classifyError,
  runAgentLoop,
  sleepWithAbort,
  withRetry,
  type LanguageModel,
  type StepCommitData,
  type ToolDefinition,
} from './index.js';

describe('Module 3 Core: 3-Way Error Classifier, Abort-Aware Retry & Resumable Checkpoints', () => {
  it('classifies retryable, non_retryable, and unknown_outcome errors accurately', () => {
    // 1. 读/LLM 请求的瞬时故障 -> retryable
    expect(classifyError(Object.assign(new Error('rate limit'), { statusCode: 429 }))).toBe('retryable');
    expect(classifyError(Object.assign(new Error('bad gateway'), { statusCode: 502 }))).toBe('retryable');
    expect(classifyError(Object.assign(new Error('conn refused'), { code: 'ECONNREFUSED' }))).toBe('retryable');
    expect(classifyError(Object.assign(new Error('pg deadlock'), { code: '40P01' }))).toBe('retryable');
    expect(classifyError(Object.assign(new Error('read timeout'), { code: 'ETIMEDOUT' }), { isWriteOperation: false })).toBe('retryable');

    // 2. 写操作发送后超时/断链/500/504 -> 严格归类 unknown_outcome（严禁盲目重试）
    expect(classifyError(Object.assign(new Error('write timeout'), { code: 'ETIMEDOUT' }), { isWriteOperation: true })).toBe('unknown_outcome');
    expect(classifyError(Object.assign(new Error('socket reset'), { code: 'ECONNRESET' }), { isWriteOperation: true })).toBe('unknown_outcome');
    expect(classifyError(Object.assign(new Error('gateway timeout'), { statusCode: 504 }), { isWriteOperation: true })).toBe('unknown_outcome');
    expect(classifyError(Object.assign(new Error('internal error'), { statusCode: 500 }), { isWriteOperation: true })).toBe('unknown_outcome');

    // 3. 确定性业务/鉴权/参数错误 -> non_retryable
    expect(classifyError(Object.assign(new Error('bad request'), { statusCode: 400 }))).toBe('non_retryable');
    expect(classifyError(Object.assign(new Error('forbidden'), { statusCode: 403 }))).toBe('non_retryable');
    expect(classifyError(new FGADeniedError('denied'))).toBe('non_retryable');
  });

  it('retries bounded retryable errors but refuses to blindly retry unknown_outcome or non_retryable errors', async () => {
    // Retryable: 前 2 次 429，第 3 次成功
    let retryableAttempts = 0;
    const retryEvents: number[] = [];
    const ok = await withRetry(
      async attempt => {
        retryableAttempts = attempt;
        if (attempt < 3) {
          throw Object.assign(new Error('429 Too Many Requests'), { statusCode: 429 });
        }
        return 'ok';
      },
      {
        policy: { maxAttempts: 3, baseDelayMs: 5, maxDelayMs: 20, jitterRatio: 0 },
        onRetry: info => {
          retryEvents.push(info.attempt);
        },
      },
    );
    expect(ok).toBe('ok');
    expect(retryableAttempts).toBe(3);
    expect(retryEvents).toEqual([1, 2]);

    // Unknown outcome on write: 绝对只执行 1 次，绝不盲目重试
    let writeAttempts = 0;
    await expect(
      withRetry(
        async attempt => {
          writeAttempts = attempt;
          throw Object.assign(new Error('write timed out'), { code: 'ETIMEDOUT' });
        },
        {
          isWriteOperation: true,
          policy: { maxAttempts: 4, baseDelayMs: 5, jitterRatio: 0 },
        },
      ),
    ).rejects.toThrow('write timed out');
    expect(writeAttempts).toBe(1);

    // Non-retryable 400: 绝对只执行 1 次
    let badReqAttempts = 0;
    await expect(
      withRetry(
        async attempt => {
          badReqAttempts = attempt;
          throw new CategorizedError('invalid schema', { category: 'non_retryable', statusCode: 400 });
        },
        { policy: { maxAttempts: 4, baseDelayMs: 5, jitterRatio: 0 } },
      ),
    ).rejects.toThrow('invalid schema');
    expect(badReqAttempts).toBe(1);
  });

  it('interrupts retry backoff immediately when AbortSignal fires (fixing bare setTimeout hang)', async () => {
    const controller = new AbortController();
    const start = Date.now();
    setTimeout(() => controller.abort(), 35);

    await expect(sleepWithAbort(5_000, controller.signal)).rejects.toMatchObject({
      name: 'AbortError',
    });
    expect(Date.now() - start).toBeLessThan(400);
  });

  it('builds deterministic idempotency keys independent of JSON key order', () => {
    const k1 = buildIdempotencyKey({
      runId: 'run_123',
      toolName: 'create_action_draft',
      identityArgs: { tenantId: 't1', service: 'checkout', evidenceLineNumbers: [42, 44] },
    });
    const k2 = buildIdempotencyKey({
      runId: 'run_123',
      toolName: 'create_action_draft',
      identityArgs: { evidenceLineNumbers: [42, 44], service: 'checkout', tenantId: 't1' },
    });
    const k3 = buildIdempotencyKey({
      runId: 'run_123',
      toolName: 'create_action_draft',
      identityArgs: { tenantId: 't1', service: 'payment', evidenceLineNumbers: [42, 44] },
    });
    expect(k1).toBe(k2);
    expect(k1).not.toBe(k3);
  });

  it('emits incremental O(N) step checkpoints and resumes from initialState without re-running step 1', async () => {
    let readLogsCalls = 0;
    const readLogsTool: ToolDefinition = {
      name: 'read_logs',
      description: 'Read logs',
      inputSchema: z.object({ keyword: z.string() }),
      execute: (_args, ctx) => {
        readLogsCalls += 1;
        ctx.recordObservedLogLines([42]);
        return { lines: [{ lineNumber: 42, text: 'ERROR pool exhausted' }] };
      },
    };

    const commits: StepCommitData[] = [];
    // 第 1 次运行只跑完 Step 1 后故意中止（模拟崩溃）
    let firstRunCalls = 0;
    const firstModel: LanguageModel = {
      generate: async () => {
        firstRunCalls += 1;
        if (firstRunCalls === 1) {
          return {
            finishReason: 'tool_calls',
            toolCalls: [{ id: 'tc1', name: 'read_logs', arguments: { keyword: 'ERROR' } }],
            usage: { inputTokens: 100, outputTokens: 20, totalTokens: 120 },
          };
        }
        throw new Error('SIMULATED_CRASH_BEFORE_STEP_2');
      },
    };

    await expect(
      runAgentLoop({
        runId: 'run_resume_unit',
        model: firstModel,
        tools: [readLogsTool],
        userPrompt: 'Diagnose checkout error',
        budget: { maxSteps: 5, maxTotalTokens: 5000, maxRepeatedToolCalls: 2 },
        onCheckpoint: data => {
          commits.push(data);
        },
      }),
    ).rejects.toThrow('SIMULATED_CRASH_BEFORE_STEP_2');

    expect(readLogsCalls).toBe(1);
    expect(commits).toHaveLength(1);
    expect(commits[0]!.step).toBe(1);
    // system + user + assistant(toolCalls) + tool(result) = 4 条严格 1..4 增量消息
    expect(commits[0]!.newMessages.map(m => m.msgSeq)).toEqual([1, 2, 3, 4]);
    expect(commits[0]!.checkpoint.lastMsgSeq).toBe(4);
    expect(commits[0]!.checkpoint.observedLogLines).toEqual([42]);

    // 从 Step 1 Checkpoint 恢复运行 -> 跳过 Step 1，直接跑 Step 2 并通过证据门禁
    const resumedModel = new ScriptedMockModel([
      {
        finishReason: 'stop',
        text: JSON.stringify({
          rootCause: 'Connection pool exhausted',
          evidence: [{ lineNumber: 42, excerpt: 'ERROR pool exhausted' }],
        }),
        usage: { inputTokens: 150, outputTokens: 50, totalTokens: 200 },
      },
    ]);

    const resumedCommits: StepCommitData[] = [];
    const outcome = await runAgentLoop({
      runId: 'run_resume_unit',
      model: resumedModel,
      tools: [readLogsTool],
      userPrompt: 'Diagnose checkout error',
      budget: { maxSteps: 5, maxTotalTokens: 5000, maxRepeatedToolCalls: 2 },
      initialState: {
        stepCount: commits[0]!.checkpoint.step,
        messages: commits[0]!.newMessages.map(m => m.message),
        usage: commits[0]!.checkpoint.usage,
        observedLogLines: commits[0]!.checkpoint.observedLogLines,
        callSignatureCounts: commits[0]!.checkpoint.callSignatureCounts,
      },
      onCheckpoint: data => {
        resumedCommits.push(data);
      },
    });

    expect(outcome.status).toBe('completed');
    // read_logs 绝没有在恢复后重复执行
    expect(readLogsCalls).toBe(1);
    expect(outcome.stepCount).toBe(2);
    expect(outcome.usage.totalTokens).toBe(320);
    // Step 2 仅追加 msgSeq = 5 这一条新消息（纯 O(N) 增量）
    expect(resumedCommits).toHaveLength(1);
    expect(resumedCommits[0]!.step).toBe(2);
    expect(resumedCommits[0]!.newMessages.map(m => m.msgSeq)).toEqual([5]);
    expect(resumedCommits[0]!.checkpoint.lastMsgSeq).toBe(5);
  });
});
