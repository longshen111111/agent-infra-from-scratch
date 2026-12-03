import { describe, expect, it, vi } from 'vitest';
import { z } from 'zod';
import {
  defineTool,
  FGADeniedError,
  runAgentLoop,
  ScriptedMockModel,
  type TokenUsage,
} from './index.js';

const SAMPLE_LOGS = [
  '2026-12-03T01:00:01Z INFO service=pay boot ok',
  '2026-12-03T01:00:02Z WARN service=pay db_pool active=48/50',
  '2026-12-03T01:00:03Z ERROR service=pay db_pool exhausted (active=50/50)',
  '2026-12-03T01:00:04Z ERROR service=pay POST /pay -> 500 timeout',
];

const ReadLogInputSchema = z
  .object({
    file: z.string().min(1),
    startLine: z.number().int().min(1),
    endLine: z.number().int().min(1),
  })
  .superRefine((data, ctx) => {
    if (data.startLine > data.endLine) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        path: ['startLine'],
        message: `startLine (${data.startLine}) must be <= endLine (${data.endLine})`,
      });
    }
  });

function usage(total: number): TokenUsage {
  const input = Math.floor(total * 0.7);
  return { inputTokens: input, outputTokens: total - input, totalTokens: total };
}

function createReadLogTool(options?: { failWith?: Error; delayMs?: number }) {
  const executeSpy = vi.fn(async (args: z.infer<typeof ReadLogInputSchema>, ctx: { recordObservedLogLines: (lines: number[]) => void }) => {
    if (options?.delayMs) {
      await new Promise(resolve => setTimeout(resolve, options.delayMs));
    }
    if (options?.failWith) {
      throw options.failWith;
    }
    const slice = SAMPLE_LOGS.slice(args.startLine - 1, args.endLine).map((content, idx) => ({
      lineNumber: args.startLine + idx,
      content,
    }));
    ctx.recordObservedLogLines(slice.map(l => l.lineNumber));
    return { file: args.file, lines: slice };
  });

  const tool = defineTool({
    name: 'read_log',
    description: 'Read log lines by 1-based inclusive line range [startLine, endLine]',
    inputSchema: ReadLogInputSchema,
    execute: executeSpy,
  });

  return { tool, executeSpy };
}

describe('Module 1: Execution Loop & Tool Contract', () => {
  it('1. 正常闭环：多轮调用工具并产出带真实日志行号的诊断报告', async () => {
    const { tool, executeSpy } = createReadLogTool();
    const model = new ScriptedMockModel([
      {
        finishReason: 'tool_calls',
        toolCalls: [{ id: 'call_1', name: 'read_log', arguments: { file: 'pay.log', startLine: 1, endLine: 4 } }],
        usage: usage(200),
      },
      {
        finishReason: 'stop',
        text: JSON.stringify({
          rootCause: '支付服务数据库连接池耗尽导致 /pay 返回 500',
          evidence: [{ lineNumber: 3, excerpt: 'db_pool exhausted (active=50/50)' }],
        }),
        usage: usage(180),
      },
    ]);

    const outcome = await runAgentLoop({
      runId: 'run_happy_01',
      model,
      tools: [tool],
      userPrompt: '请排查支付 500 错误',
      budget: { maxSteps: 5, maxTotalTokens: 2000, maxRepeatedToolCalls: 2 },
    });

    expect(executeSpy).toHaveBeenCalledTimes(1);
    expect(outcome.status).toBe('completed');
    if (outcome.status === 'completed') {
      expect(outcome.stopReason).toBe('model_finished');
      expect(outcome.report.evidence[0]?.lineNumber).toBe(3);
      expect(outcome.stepCount).toBe(2);
      expect(outcome.usage.totalTokens).toBe(380);
      expect(outcome.observedLogLines).toEqual([1, 2, 3, 4]);
    }
  });

  it('2. 无效参数覆盖：Zod 拦截非法参数（不调用 execute），回喂结构化错误后模型自修成功', async () => {
    const { tool, executeSpy } = createReadLogTool();
    const model = new ScriptedMockModel([
      // Turn 1: 非法参数 startLine(50) > endLine(10)
      {
        finishReason: 'tool_calls',
        toolCalls: [{ id: 'call_bad', name: 'read_log', arguments: { file: 'pay.log', startLine: 50, endLine: 10 } }],
        usage: usage(150),
      },
      // Turn 2: 看到 INVALID_ARGUMENTS 回喂后修正参数
      {
        finishReason: 'tool_calls',
        toolCalls: [{ id: 'call_ok', name: 'read_log', arguments: { file: 'pay.log', startLine: 2, endLine: 4 } }],
        usage: usage(160),
      },
      // Turn 3: 交卷
      {
        finishReason: 'stop',
        text: JSON.stringify({
          rootCause: '数据库连接池耗尽',
          evidence: [{ lineNumber: 3, excerpt: 'db_pool exhausted' }],
        }),
        usage: usage(140),
      },
    ]);

    const outcome = await runAgentLoop({
      model,
      tools: [tool],
      userPrompt: '排查 500',
      budget: { maxSteps: 5, maxTotalTokens: 2000, maxRepeatedToolCalls: 2 },
    });

    // 第 1 轮被拦截，只有第 2 轮真正调用了 execute
    expect(executeSpy).toHaveBeenCalledTimes(1);
    expect(outcome.status).toBe('completed');
    expect(outcome.stepCount).toBe(3);

    // 验证第 2 轮模型确实收到了绑定 call_bad 的 INVALID_ARGUMENTS 错误回喂
    const turn2Messages = model.recordedCalls[1]!.messages;
    const toolErrorMsg = turn2Messages.find(m => m.role === 'tool' && m.toolCallId === 'call_bad');
    expect(toolErrorMsg).toBeDefined();
    expect(toolErrorMsg?.role === 'tool' && toolErrorMsg.content).toContain('INVALID_ARGUMENTS');

    // 验证系统轨迹只记录脱敏字段路径
    const invalidTrace = outcome.trace.find(t => t.detail.includes('INVALID_ARGUMENTS'));
    expect(invalidTrace?.issuePaths).toEqual(['startLine']);
  });

  it('3. 工具失败覆盖：execute 抛异常时不崩溃，回喂错误后模型产出带 missingEvidenceReason 的降级诊断', async () => {
    const { tool, executeSpy } = createReadLogTool({ failWith: new Error('log archive not mounted') });
    const model = new ScriptedMockModel([
      {
        finishReason: 'tool_calls',
        toolCalls: [{ id: 'call_err', name: 'read_log', arguments: { file: 'pay.log', startLine: 1, endLine: 4 } }],
        usage: usage(150),
      },
      {
        finishReason: 'stop',
        text: JSON.stringify({
          rootCause: '当前无法确认支付 500 的根因',
          evidence: [],
          missingEvidenceReason: 'read_log 工具执行失败（log archive not mounted），未能获取到任何日志行',
        }),
        usage: usage(160),
      },
    ]);

    const outcome = await runAgentLoop({
      model,
      tools: [tool],
      userPrompt: '排查昨晚 500',
      budget: { maxSteps: 5, maxTotalTokens: 2000, maxRepeatedToolCalls: 2 },
    });

    expect(executeSpy).toHaveBeenCalledTimes(1);
    expect(outcome.status).toBe('completed');
    if (outcome.status === 'completed') {
      expect(outcome.report.evidence).toEqual([]);
      expect(outcome.report.missingEvidenceReason).toContain('log archive not mounted');
    }
  });

  it('4. 重复调用熔断：参数 key 换序仍能识别，且排在 Zod 校验之前在第 3 次直接熔断', async () => {
    const { tool, executeSpy } = createReadLogTool();
    const model = new ScriptedMockModel([
      {
        finishReason: 'tool_calls',
        toolCalls: [{ id: 'c1', name: 'read_log', arguments: { file: 'pay.log', startLine: 50, endLine: 10 } }],
        usage: usage(100),
      },
      {
        finishReason: 'tool_calls',
        // 字段顺序不同，但语义完全相同
        toolCalls: [{ id: 'c2', name: 'read_log', arguments: { endLine: 10, file: 'pay.log', startLine: 50 } }],
        usage: usage(100),
      },
      {
        finishReason: 'tool_calls',
        toolCalls: [{ id: 'c3', name: 'read_log', arguments: { startLine: 50, endLine: 10, file: 'pay.log' } }],
        usage: usage(100),
      },
    ]);

    const outcome = await runAgentLoop({
      model,
      tools: [tool],
      userPrompt: '排查 500',
      budget: { maxSteps: 10, maxTotalTokens: 5000, maxRepeatedToolCalls: 2 },
    });

    expect(executeSpy).toHaveBeenCalledTimes(0);
    expect(outcome.status).toBe('stopped');
    if (outcome.status === 'stopped') {
      expect(outcome.stopReason).toBe('repeated_tool_call_limit');
      expect(outcome.stepCount).toBe(3); // 远早于 maxSteps=10 熔断
    }
  });

  it('5. 步数上限与 Token 预算硬停：超过预算立即终止不再发下一轮请求', async () => {
    const { tool } = createReadLogTool();

    // 5a: Token 预算超限
    const tokenModel = new ScriptedMockModel([
      {
        finishReason: 'tool_calls',
        toolCalls: [{ id: 'c1', name: 'read_log', arguments: { file: 'pay.log', startLine: 1, endLine: 2 } }],
        usage: usage(600),
      },
      {
        finishReason: 'tool_calls',
        toolCalls: [{ id: 'c2', name: 'read_log', arguments: { file: 'pay.log', startLine: 3, endLine: 4 } }],
        usage: usage(500), // 累计 1100 > 1000
      },
    ]);

    const tokenOutcome = await runAgentLoop({
      model: tokenModel,
      tools: [tool],
      userPrompt: '排查 500',
      budget: { maxSteps: 10, maxTotalTokens: 1000, maxRepeatedToolCalls: 3 },
    });

    expect(tokenOutcome.status).toBe('stopped');
    if (tokenOutcome.status === 'stopped') {
      expect(tokenOutcome.stopReason).toBe('token_budget_exceeded');
      expect(tokenOutcome.usage.totalTokens).toBe(1100);
      expect(tokenOutcome.stepCount).toBe(2);
    }
  });

  it('6. 证据门禁防幻觉：编造未读行号（88 行）被拦截打回，修正为真实行号后通过', async () => {
    const { tool } = createReadLogTool();
    const model = new ScriptedMockModel([
      {
        finishReason: 'tool_calls',
        toolCalls: [{ id: 'c1', name: 'read_log', arguments: { file: 'pay.log', startLine: 1, endLine: 4 } }],
        usage: usage(120),
      },
      // Turn 2: 编造了未读过的第 88 行
      {
        finishReason: 'stop',
        text: JSON.stringify({
          rootCause: 'OOM',
          evidence: [{ lineNumber: 88, excerpt: 'OutOfMemoryError' }],
        }),
        usage: usage(120),
      },
      // Turn 3: 收到 EVIDENCE_GATE_REJECTED 反馈后，改用真实读过的第 3 行
      {
        finishReason: 'stop',
        text: JSON.stringify({
          rootCause: '数据库连接池耗尽',
          evidence: [{ lineNumber: 3, excerpt: 'db_pool exhausted (active=50/50)' }],
        }),
        usage: usage(120),
      },
    ]);

    const outcome = await runAgentLoop({
      model,
      tools: [tool],
      userPrompt: '排查 500',
      budget: { maxSteps: 5, maxTotalTokens: 2000, maxRepeatedToolCalls: 2 },
    });

    expect(outcome.status).toBe('completed');
    expect(outcome.stepCount).toBe(3);
    expect(outcome.trace.some(t => t.type === 'evidence_gate' && t.detail.includes('88'))).toBe(true);
    if (outcome.status === 'completed') {
      expect(outcome.report.evidence[0]?.lineNumber).toBe(3);
    }
  });

  it('7. 倔强模型兜底：既无行号又无缺失证据说明时持续被打回，最终触发 max_steps 安全停机', async () => {
    const { tool } = createReadLogTool();
    const badFinal = {
      finishReason: 'stop' as const,
      text: JSON.stringify({ rootCause: '我猜是网络抖动', evidence: [] }),
      usage: usage(100),
    };
    const model = new ScriptedMockModel([badFinal, badFinal, badFinal]);

    const outcome = await runAgentLoop({
      model,
      tools: [tool],
      userPrompt: '排查 500',
      budget: { maxSteps: 3, maxTotalTokens: 2000, maxRepeatedToolCalls: 2 },
    });

    expect(outcome.status).toBe('stopped');
    if (outcome.status === 'stopped') {
      expect(outcome.stopReason).toBe('max_steps');
      expect(outcome.stepCount).toBe(3);
    }
  });

  it('8. 硬中断：FGADeniedError 与 abortSignal 均直接中断循环，绝不回喂模型', async () => {
    // 8a: FGA 权限拒绝直接硬中断
    const { tool: fgaTool } = createReadLogTool({ failWith: new FGADeniedError('Tenant A cannot read Tenant B logs') });
    const fgaModel = new ScriptedMockModel([
      {
        finishReason: 'tool_calls',
        toolCalls: [{ id: 'c_fga', name: 'read_log', arguments: { file: 'tenant-b.log', startLine: 1, endLine: 2 } }],
        usage: usage(100),
      },
    ]);

    const fgaOutcome = await runAgentLoop({
      model: fgaModel,
      tools: [fgaTool],
      userPrompt: '读租户 B 日志',
      budget: { maxSteps: 5, maxTotalTokens: 2000, maxRepeatedToolCalls: 2 },
    });

    expect(fgaOutcome.status).toBe('stopped');
    if (fgaOutcome.status === 'stopped') {
      expect(fgaOutcome.stopReason).toBe('authorization_denied');
      expect(fgaOutcome.stepCount).toBe(1);
    }

    // 8b: abortSignal 在工具运行中触发取消，走 aborted 而非 error
    const controller = new AbortController();
    const { tool: slowTool } = createReadLogTool({ delayMs: 80 });
    const abortModel = new ScriptedMockModel([
      {
        finishReason: 'tool_calls',
        toolCalls: [{ id: 'c_abort', name: 'read_log', arguments: { file: 'pay.log', startLine: 1, endLine: 2 } }],
        usage: usage(100),
      },
    ]);

    setTimeout(() => controller.abort(), 15);
    const abortOutcome = await runAgentLoop({
      model: abortModel,
      tools: [slowTool],
      userPrompt: '排查 500',
      budget: { maxSteps: 5, maxTotalTokens: 2000, maxRepeatedToolCalls: 2 },
      abortSignal: controller.signal,
    });

    expect(abortOutcome.status).toBe('stopped');
    if (abortOutcome.status === 'stopped') {
      expect(abortOutcome.stopReason).toBe('aborted');
      expect(abortOutcome.stepCount).toBe(1);
    }
  });
});
