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

  it('5. 步数上限与 Token 预算硬停：超过预算立即终止，绝不执行本轮待调工具也不再发下一轮请求', async () => {
    const { tool, executeSpy } = createReadLogTool();

    // 5a: Token 预算超限（第 2 轮模型返回了 tool_calls 且累计 1100 > 1000）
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

    // 护栏 2 位于模型返回之后、工具执行之前：第 2 轮的 tool_call 绝不能被执行
    expect(executeSpy).toHaveBeenCalledTimes(1);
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

  it('9. 幻觉工具名拦截（TOOL_NOT_FOUND）与重复幻觉调用熔断', async () => {
    const { tool, executeSpy } = createReadLogTool();

    // 9a: 模型先调不存在的工具 -> 收到 TOOL_NOT_FOUND 回喂 -> 改调合法工具并闭环
    const recoverModel = new ScriptedMockModel([
      {
        finishReason: 'tool_calls',
        toolCalls: [{ id: 'c_missing', name: 'drop_database', arguments: { force: true } }],
        usage: usage(100),
      },
      {
        finishReason: 'tool_calls',
        toolCalls: [{ id: 'c_real', name: 'read_log', arguments: { file: 'pay.log', startLine: 3, endLine: 3 } }],
        usage: usage(120),
      },
      {
        finishReason: 'stop',
        text: JSON.stringify({
          rootCause: '数据库连接池耗尽',
          evidence: [{ lineNumber: 3, excerpt: 'db_pool exhausted (active=50/50)' }],
        }),
        usage: usage(110),
      },
    ]);

    const recovered = await runAgentLoop({
      model: recoverModel,
      tools: [tool],
      userPrompt: '排查 500',
      budget: { maxSteps: 5, maxTotalTokens: 2000, maxRepeatedToolCalls: 2 },
    });

    expect(executeSpy).toHaveBeenCalledTimes(1);
    expect(recovered.status).toBe('completed');
    const turn2ToolMsg = recoverModel.recordedCalls[1]!.messages.find(
      m => m.role === 'tool' && m.toolCallId === 'c_missing',
    );
    expect(turn2ToolMsg?.role === 'tool' && turn2ToolMsg.content).toContain('TOOL_NOT_FOUND');

    // 9b: 重复调用同一个不存在的幻觉工具，仍被护栏 3 在第 3 次熔断
    const loopGhostModel = new ScriptedMockModel([
      {
        finishReason: 'tool_calls',
        toolCalls: [{ id: 'g1', name: 'ghost_tool', arguments: { a: 1, b: 2 } }],
        usage: usage(80),
      },
      {
        finishReason: 'tool_calls',
        toolCalls: [{ id: 'g2', name: 'ghost_tool', arguments: { b: 2, a: 1 } }],
        usage: usage(80),
      },
      {
        finishReason: 'tool_calls',
        toolCalls: [{ id: 'g3', name: 'ghost_tool', arguments: { a: 1, b: 2 } }],
        usage: usage(80),
      },
    ]);

    const ghostOutcome = await runAgentLoop({
      model: loopGhostModel,
      tools: [tool],
      userPrompt: '排查 500',
      budget: { maxSteps: 8, maxTotalTokens: 2000, maxRepeatedToolCalls: 2 },
    });

    expect(ghostOutcome.status).toBe('stopped');
    if (ghostOutcome.status === 'stopped') {
      expect(ghostOutcome.stopReason).toBe('repeated_tool_call_limit');
      expect(ghostOutcome.stepCount).toBe(3);
    }
  });

  it('10. 工具契约防爆：Nullish 参数自动归一化，循环引用与 BigInt 返回值安全序列化不崩溃', async () => {
    const statusToolSpy = vi.fn((args: { service?: string }) => {
      const circular: Record<string, unknown> = {
        service: args.service ?? 'default-pay',
        uptimeMs: BigInt(9876543210),
      };
      circular.self = circular; // 故意构造循环引用
      return circular;
    });

    const statusTool = defineTool({
      name: 'get_service_status',
      description: 'Inspect service runtime status with optional filter',
      inputSchema: z.object({ service: z.string().optional() }),
      execute: statusToolSpy,
    });

    const model = new ScriptedMockModel([
      {
        finishReason: 'tool_calls',
        // 模型误传 null 给全可选对象 schema，应被 normalizeNullishInput 归一化为 {}
        toolCalls: [{ id: 'c_null', name: 'get_service_status', arguments: null }],
        usage: usage(100),
      },
      {
        finishReason: 'stop',
        text: JSON.stringify({
          rootCause: '服务状态正常但未读取到业务错误日志',
          evidence: [],
          missingEvidenceReason: '仅查询了服务存活状态，未访问业务错误日志文件',
        }),
        usage: usage(100),
      },
    ]);

    const outcome = await runAgentLoop({
      model,
      tools: [statusTool],
      userPrompt: '检查支付服务状态',
      budget: { maxSteps: 4, maxTotalTokens: 2000, maxRepeatedToolCalls: 2 },
    });

    expect(statusToolSpy).toHaveBeenCalledTimes(1);
    expect(outcome.status).toBe('completed');

    // 验证工具结果成功回喂，包含 BigInt 字符串化与 [Circular] 占位符且没有抛 TypeError
    const turn2ToolMsg = model.recordedCalls[1]!.messages.find(
      m => m.role === 'tool' && m.toolCallId === 'c_null',
    );
    expect(turn2ToolMsg?.role === 'tool' && turn2ToolMsg.content).toContain('9876543210');
    expect(turn2ToolMsg?.role === 'tool' && turn2ToolMsg.content).toContain('[Circular]');
  });

  it('11. 证据门禁拦截非 JSON 纯文本最终回复，打回后模型修正为合法结构化诊断通过', async () => {
    const { tool } = createReadLogTool();
    const model = new ScriptedMockModel([
      {
        finishReason: 'tool_calls',
        toolCalls: [{ id: 'c1', name: 'read_log', arguments: { file: 'pay.log', startLine: 3, endLine: 4 } }],
        usage: usage(120),
      },
      // Turn 2: 违规直接输出自然语言纯文本而非 JSON
      {
        finishReason: 'stop',
        text: '看起来像是数据库连接池满了，导致第 4 行超时。',
        usage: usage(100),
      },
      // Turn 3: 被证据门禁打回后修正为合法 JSON + 真实观测行号
      {
        finishReason: 'stop',
        text: JSON.stringify({
          rootCause: '数据库连接池耗尽导致 /pay 请求超时',
          evidence: [{ lineNumber: 4, excerpt: 'POST /pay -> 500 timeout' }],
        }),
        usage: usage(110),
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
    expect(outcome.trace.some(t => t.type === 'evidence_gate' && t.detail.startsWith('rejected:'))).toBe(true);
    if (outcome.status === 'completed') {
      expect(outcome.report.evidence[0]?.lineNumber).toBe(4);
    }
  });

  it('12. 数据面与控制面边界隔离：模型可见消息绝不泄露控制面内部字段，单轮多工具结果精准配对', async () => {
    const { tool, executeSpy } = createReadLogTool();
    const model = new ScriptedMockModel([
      {
        finishReason: 'tool_calls',
        toolCalls: [
          { id: 'c_a', name: 'read_log', arguments: { file: 'pay.log', startLine: 1, endLine: 2 } },
          { id: 'c_b', name: 'read_log', arguments: { file: 'pay.log', startLine: 3, endLine: 4 } },
        ],
        usage: usage(180),
      },
      {
        finishReason: 'stop',
        text: JSON.stringify({
          rootCause: '连接池打满导致超时',
          evidence: [
            { lineNumber: 2, excerpt: 'db_pool active=48/50' },
            { lineNumber: 3, excerpt: 'db_pool exhausted (active=50/50)' },
          ],
        }),
        usage: usage(150),
      },
    ]);

    const outcome = await runAgentLoop({
      runId: 'run_boundary_check',
      model,
      tools: [tool],
      userPrompt: '分段读取日志定位根因',
      budget: { maxSteps: 5, maxTotalTokens: 2000, maxRepeatedToolCalls: 2 },
    });

    expect(executeSpy).toHaveBeenCalledTimes(2);
    expect(outcome.status).toBe('completed');
    if (outcome.status === 'completed') {
      expect(outcome.observedLogLines).toEqual([1, 2, 3, 4]);
    }

    // 检查发给第 2 轮模型的 messages[]：包含精确配对的两条 tool 消息，且绝不泄露控制面内部字段
    const turn2Messages = model.recordedCalls[1]!.messages;
    const toolMsgs = turn2Messages.filter(m => m.role === 'tool');
    expect(toolMsgs.map(m => (m.role === 'tool' ? m.toolCallId : ''))).toEqual(['c_a', 'c_b']);
    const serializedDataPlane = JSON.stringify(turn2Messages);
    expect(serializedDataPlane).not.toContain('callSignatureCounts');
    expect(serializedDataPlane).not.toContain('observedLogLines');
    expect(serializedDataPlane).not.toContain('run_boundary_check');
  });
});
