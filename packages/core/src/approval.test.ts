import { describe, expect, it, vi } from 'vitest';
import { z } from 'zod';
import {
  defineTool,
  FGADeniedError,
  runAgentLoop,
  ScriptedMockModel,
  type LoopInitialState,
  type LoopProgressEvent,
  type Message,
  type StepCommitData,
  type TokenUsage,
} from './index.js';

function usage(total: number): TokenUsage {
  const input = Math.floor(total * 0.7);
  return { inputTokens: input, outputTokens: total - input, totalTokens: total };
}

class InMemoryCheckpointRecorder {
  readonly messages: Message[] = [];
  readonly commits: StepCommitData[] = [];

  record = async (data: StepCommitData): Promise<void> => {
    this.commits.push(structuredClone(data));
    for (const entry of data.newMessages) {
      expect(entry.msgSeq).toBe(this.messages.length + 1);
      this.messages.push(structuredClone(entry.message));
    }
  };

  toInitialState(): LoopInitialState {
    const latest = this.commits.at(-1)!;
    return {
      stepCount: latest.checkpoint.step,
      messages: structuredClone(this.messages.slice(0, latest.checkpoint.lastMsgSeq)),
      usage: { ...latest.checkpoint.usage },
      observedLogLines: [...latest.checkpoint.observedLogLines],
      callSignatureCounts: { ...latest.checkpoint.callSignatureCounts },
      ...(latest.checkpoint.pendingApproval
        ? { pendingApproval: structuredClone(latest.checkpoint.pendingApproval) }
        : {}),
    };
  }
}

function createFixtureTools() {
  const readLogsSpy = vi.fn(
    (
      args: { file: string; line: number },
      ctx: { recordObservedLogLines: (lines: number[]) => void },
    ) => {
      ctx.recordObservedLogLines([args.line]);
      return { file: args.file, line: args.line, content: 'ERROR db_pool exhausted' };
    },
  );
  const createTicketSpy = vi.fn((args: { title: string; severity: 'low' | 'high' }) => ({
    ticketId: 'INC-101',
    title: args.title,
    severity: args.severity,
  }));
  const postNoticeSpy = vi.fn((args: { channel: string; text: string }) => ({
    sent: true,
    channel: args.channel,
    text: args.text,
  }));

  const readLogs = defineTool({
    name: 'readLogs',
    description: 'Read a log line',
    inputSchema: z.object({ file: z.string().min(1), line: z.number().int().min(1) }),
    execute: readLogsSpy,
  });

  const createTicket = defineTool({
    name: 'createTicket',
    description: 'Create an incident ticket',
    inputSchema: z.object({ title: z.string().min(1), severity: z.enum(['low', 'high']) }),
    requiresApproval: true,
    execute: createTicketSpy,
  });

  const postNotice = defineTool({
    name: 'postNotice',
    description: 'Post notice to channel',
    inputSchema: z.object({ channel: z.string().min(1), text: z.string().min(1) }),
    execute: postNoticeSpy,
  });

  return {
    tools: [readLogs, createTicket, postNotice],
    readLogsSpy,
    createTicketSpy,
    postNoticeSpy,
  };
}

describe('Module 5 AC-1: Tool Approval Contract & Exact Loop Suspension/Resume', () => {
  it('1. 同轮 [readLogs, createTicket, postNotice] 挂起后批准恢复：零重跑、零重复计费并闭环', async () => {
    const { tools, readLogsSpy, createTicketSpy, postNoticeSpy } = createFixtureTools();
    const recorder = new InMemoryCheckpointRecorder();
    const events1: LoopProgressEvent[] = [];

    const modelRun1 = new ScriptedMockModel([
      {
        finishReason: 'tool_calls',
        toolCalls: [
          { id: 'c_read', name: 'readLogs', arguments: { file: 'pay.log', line: 3 } },
          { id: 'c_ticket', name: 'createTicket', arguments: { title: 'DB pool full', severity: 'high' } },
          { id: 'c_notice', name: 'postNotice', arguments: { channel: '#ops', text: 'investigating' } },
        ],
        usage: usage(200),
      },
    ]);

    const firstOutcome = await runAgentLoop({
      runId: 'run_hitl_approve',
      model: modelRun1,
      tools,
      userPrompt: '排查并处置支付故障',
      budget: { maxSteps: 4, maxTotalTokens: 2000, maxRepeatedToolCalls: 1 },
      onEvent: e => {
        events1.push(e);
      },
      onCheckpoint: recorder.record,
    });

    expect(readLogsSpy).toHaveBeenCalledTimes(1);
    expect(createTicketSpy).toHaveBeenCalledTimes(0);
    expect(postNoticeSpy).toHaveBeenCalledTimes(0);
    expect(modelRun1.recordedCalls).toHaveLength(1);
    expect(events1.some(e => e.type === 'tool_started' && e.toolCallId === 'c_ticket')).toBe(false);

    expect(firstOutcome.status).toBe('suspended');
    if (firstOutcome.status !== 'suspended') return;

    expect(firstOutcome.suspendReason).toBe('tool_approval');
    expect(firstOutcome.stepCount).toBe(1);
    expect(firstOutcome.usage).toEqual(usage(200));
    expect(firstOutcome.observedLogLines).toEqual([3]);
    expect(firstOutcome.pendingApproval).toEqual({
      step: 1,
      toolCall: { id: 'c_ticket', name: 'createTicket', arguments: { title: 'DB pool full', severity: 'high' } },
      remainingToolCalls: [
        { id: 'c_notice', name: 'postNotice', arguments: { channel: '#ops', text: 'investigating' } },
      ],
    });

    const suspendedCheckpoint = recorder.commits.at(-1)!.checkpoint;
    expect(suspendedCheckpoint.pendingApproval).toEqual(firstOutcome.pendingApproval);
    expect(suspendedCheckpoint.callSignatureCounts['createTicket:{"severity":"high","title":"DB pool full"}']).toBeUndefined();
    expect(recorder.messages.filter(m => m.role === 'tool').map(m => m.role === 'tool' && m.toolCallId)).toEqual(['c_read']);

    const events2: LoopProgressEvent[] = [];
    const modelRun2 = new ScriptedMockModel([
      {
        finishReason: 'stop',
        text: JSON.stringify({
          rootCause: '数据库连接池耗尽',
          evidence: [{ lineNumber: 3, excerpt: 'ERROR db_pool exhausted' }],
        }),
        usage: usage(150),
      },
    ]);

    const initialState: LoopInitialState = {
      ...recorder.toInitialState(),
      approvalResolution: {
        approvalId: 'appr_1',
        toolCallId: 'c_ticket',
        decision: 'approved',
        decidedBy: 'alice',
      },
    };

    const resumedOutcome = await runAgentLoop({
      runId: 'run_hitl_approve',
      model: modelRun2,
      tools,
      userPrompt: '排查并处置支付故障',
      budget: { maxSteps: 4, maxTotalTokens: 2000, maxRepeatedToolCalls: 1 },
      initialState,
      onEvent: e => {
        events2.push(e);
      },
      onCheckpoint: recorder.record,
    });

    expect(readLogsSpy).toHaveBeenCalledTimes(1);
    expect(createTicketSpy).toHaveBeenCalledTimes(1);
    expect(postNoticeSpy).toHaveBeenCalledTimes(1);
    expect(modelRun2.recordedCalls).toHaveLength(1);

    expect(resumedOutcome.status).toBe('completed');
    if (resumedOutcome.status === 'completed') {
      expect(resumedOutcome.stepCount).toBe(2);
      expect(resumedOutcome.usage).toEqual({
        inputTokens: 245,
        outputTokens: 105,
        totalTokens: 350,
      });
      expect(resumedOutcome.observedLogLines).toEqual([3]);
      expect(resumedOutcome.report.evidence[0]?.lineNumber).toBe(3);
    }

    const turn2ToolIds = modelRun2.recordedCalls[0]!.messages
      .filter(m => m.role === 'tool')
      .map(m => (m.role === 'tool' ? m.toolCallId : ''));
    expect(turn2ToolIds).toEqual(['c_read', 'c_ticket', 'c_notice']);

    const clearedCommit = recorder.commits.find(c => c.step === 1 && !c.checkpoint.pendingApproval);
    expect(clearedCommit).toBeDefined();
    expect(clearedCommit!.checkpoint.callSignatureCounts['createTicket:{"severity":"high","title":"DB pool full"}']).toBe(1);
    expect(events2.filter(e => e.type === 'tool_started').map(e => e.toolCallId)).toEqual(['c_ticket', 'c_notice']);
  });

  it('2. 审批拒绝恢复：createTicket 严格 0 次执行，回注含 decidedBy/comment 的 APPROVAL_REJECTED 并继续执行 postNotice', async () => {
    const { tools, readLogsSpy, createTicketSpy, postNoticeSpy } = createFixtureTools();
    const recorder = new InMemoryCheckpointRecorder();

    const modelRun1 = new ScriptedMockModel([
      {
        finishReason: 'tool_calls',
        toolCalls: [
          { id: 'c_read', name: 'readLogs', arguments: { file: 'pay.log', line: 3 } },
          { id: 'c_ticket', name: 'createTicket', arguments: { title: 'DB pool full', severity: 'high' } },
          { id: 'c_notice', name: 'postNotice', arguments: { channel: '#ops', text: 'checking' } },
        ],
        usage: usage(180),
      },
    ]);

    const first = await runAgentLoop({
      runId: 'run_hitl_reject',
      model: modelRun1,
      tools,
      userPrompt: '排查故障',
      budget: { maxSteps: 4, maxTotalTokens: 2000, maxRepeatedToolCalls: 2 },
      onCheckpoint: recorder.record,
    });
    expect(first.status).toBe('suspended');

    const events2: LoopProgressEvent[] = [];
    const modelRun2 = new ScriptedMockModel([
      {
        finishReason: 'stop',
        text: JSON.stringify({
          rootCause: '数据库连接池耗尽（已按审批意见跳过建单）',
          evidence: [{ lineNumber: 3, excerpt: 'ERROR db_pool exhausted' }],
        }),
        usage: usage(120),
      },
    ]);

    const outcome = await runAgentLoop({
      runId: 'run_hitl_reject',
      model: modelRun2,
      tools,
      userPrompt: '排查故障',
      budget: { maxSteps: 4, maxTotalTokens: 2000, maxRepeatedToolCalls: 2 },
      initialState: {
        ...recorder.toInitialState(),
        approvalResolution: {
          approvalId: 'appr_rej',
          toolCallId: 'c_ticket',
          decision: 'rejected',
          decidedBy: 'bob',
          comment: '已有重复工单',
        },
      },
      onEvent: e => {
        events2.push(e);
      },
      onCheckpoint: recorder.record,
    });

    expect(readLogsSpy).toHaveBeenCalledTimes(1);
    expect(createTicketSpy).toHaveBeenCalledTimes(0);
    expect(postNoticeSpy).toHaveBeenCalledTimes(1);
    expect(outcome.status).toBe('completed');
    expect(outcome.stepCount).toBe(2);
    expect(outcome.usage.totalTokens).toBe(300);

    const rejectedEvent = events2.find(e => e.type === 'tool_finished' && e.toolCallId === 'c_ticket');
    expect(rejectedEvent).toEqual({
      type: 'tool_finished',
      step: 1,
      toolCallId: 'c_ticket',
      toolName: 'createTicket',
      status: 'error',
      errorCode: 'APPROVAL_REJECTED',
    });

    const ticketMsg = modelRun2.recordedCalls[0]!.messages.find(
      m => m.role === 'tool' && m.toolCallId === 'c_ticket',
    );
    expect(ticketMsg?.role).toBe('tool');
    const parsed = JSON.parse(ticketMsg?.role === 'tool' ? ticketMsg.content : '{}');
    expect(parsed).toMatchObject({
      ok: false,
      code: 'APPROVAL_REJECTED',
      retryable: false,
      decidedBy: 'bob',
      comment: '已有重复工单',
    });
    expect(typeof parsed.message).toBe('string');
  });

  it('3. 非法参数在 Zod 校验阶段直接拦截，不触发 requiresApproval 与挂起', async () => {
    const predicateSpy = vi.fn(() => true);
    const executeSpy = vi.fn(() => ({ ok: true }));

    const ticketTool = defineTool({
      name: 'createTicket',
      description: 'Create ticket',
      inputSchema: z.object({ title: z.string().min(1), severity: z.enum(['low', 'high']) }),
      requiresApproval: predicateSpy,
      execute: executeSpy,
    });

    const model = new ScriptedMockModel([
      {
        finishReason: 'tool_calls',
        toolCalls: [{ id: 'c_bad', name: 'createTicket', arguments: { title: '', severity: 'critical' } }],
        usage: usage(100),
      },
      {
        finishReason: 'stop',
        text: JSON.stringify({
          rootCause: '参数校验失败',
          evidence: [],
          missingEvidenceReason: '工具参数非法，未执行变更',
        }),
        usage: usage(100),
      },
    ]);

    const outcome = await runAgentLoop({
      model,
      tools: [ticketTool],
      userPrompt: '建单',
      budget: { maxSteps: 4, maxTotalTokens: 2000, maxRepeatedToolCalls: 2 },
    });

    expect(predicateSpy).not.toHaveBeenCalled();
    expect(executeSpy).not.toHaveBeenCalled();
    expect(outcome.status).toBe('completed');
    const msg = model.recordedCalls[1]!.messages.find(m => m.role === 'tool' && m.toolCallId === 'c_bad');
    expect(msg?.role === 'tool' && msg.content).toContain('INVALID_ARGUMENTS');
  });

  it('4. 动态 requiresApproval 函数按参数决定是否挂起，并支持 FGA 硬中断与 Abort 中断', async () => {
    const executeSpy = vi.fn((args: { severity: 'low' | 'high' }) => ({ created: args.severity }));
    const dynamicTool = defineTool({
      name: 'createTicket',
      description: 'Create ticket with risk-based approval',
      inputSchema: z.object({ severity: z.enum(['low', 'high']) }),
      requiresApproval: async args => args.severity === 'high',
      execute: executeSpy,
    });

    const lowModel = new ScriptedMockModel([
      {
        finishReason: 'tool_calls',
        toolCalls: [{ id: 'c_low', name: 'createTicket', arguments: { severity: 'low' } }],
        usage: usage(100),
      },
      {
        finishReason: 'stop',
        text: JSON.stringify({
          rootCause: '低风险工单直接创建',
          evidence: [],
          missingEvidenceReason: '无日志行号',
        }),
        usage: usage(100),
      },
    ]);
    const lowOutcome = await runAgentLoop({
      model: lowModel,
      tools: [dynamicTool],
      userPrompt: '低风险建单',
      budget: { maxSteps: 4, maxTotalTokens: 2000, maxRepeatedToolCalls: 2 },
    });
    expect(lowOutcome.status).toBe('completed');
    expect(executeSpy).toHaveBeenCalledTimes(1);

    const highModel = new ScriptedMockModel([
      {
        finishReason: 'tool_calls',
        toolCalls: [{ id: 'c_high', name: 'createTicket', arguments: { severity: 'high' } }],
        usage: usage(100),
      },
    ]);
    const highOutcome = await runAgentLoop({
      model: highModel,
      tools: [dynamicTool],
      userPrompt: '高风险建单',
      budget: { maxSteps: 4, maxTotalTokens: 2000, maxRepeatedToolCalls: 2 },
    });
    expect(highOutcome.status).toBe('suspended');
    expect(executeSpy).toHaveBeenCalledTimes(1);

    const fgaTool = defineTool({
      name: 'fgaCheck',
      description: 'FGA check in approval hook',
      inputSchema: z.object({}),
      requiresApproval: () => {
        throw new FGADeniedError('denied in approval hook');
      },
      execute: () => ({}),
    });
    const fgaOutcome = await runAgentLoop({
      model: new ScriptedMockModel([
        {
          finishReason: 'tool_calls',
          toolCalls: [{ id: 'c_fga', name: 'fgaCheck', arguments: null }],
          usage: usage(50),
        },
      ]),
      tools: [fgaTool],
      userPrompt: 'check fga',
      budget: { maxSteps: 3, maxTotalTokens: 1000, maxRepeatedToolCalls: 2 },
    });
    expect(fgaOutcome.status).toBe('stopped');
    if (fgaOutcome.status === 'stopped') {
      expect(fgaOutcome.stopReason).toBe('authorization_denied');
    }

    const controller = new AbortController();
    const slowApprovalTool = defineTool({
      name: 'slowCheck',
      description: 'Async approval check',
      inputSchema: z.object({}),
      requiresApproval: () => new Promise<boolean>(resolve => setTimeout(() => resolve(true), 80)),
      execute: () => ({}),
    });
    setTimeout(() => controller.abort(), 15);
    const abortedOutcome = await runAgentLoop({
      model: new ScriptedMockModel([
        {
          finishReason: 'tool_calls',
          toolCalls: [{ id: 'c_slow', name: 'slowCheck', arguments: {} }],
          usage: usage(50),
        },
      ]),
      tools: [slowApprovalTool],
      userPrompt: 'check abort',
      budget: { maxSteps: 3, maxTotalTokens: 1000, maxRepeatedToolCalls: 2 },
      abortSignal: controller.signal,
    });
    expect(abortedOutcome.status).toBe('stopped');
    if (abortedOutcome.status === 'stopped') {
      expect(abortedOutcome.stopReason).toBe('aborted');
    }
  });

  it('5. 同轮连续两个需审批工具：触发两次挂起与恢复且不丢失 remainingToolCalls', async () => {
    const order: string[] = [];
    const safeTool = defineTool({
      name: 'safeStep',
      description: 'safe',
      inputSchema: z.object({ id: z.string() }),
      execute: args => {
        order.push(args.id);
        return { id: args.id };
      },
    });
    const gatedTool = defineTool({
      name: 'gatedStep',
      description: 'gated',
      inputSchema: z.object({ id: z.string() }),
      requiresApproval: true,
      execute: args => {
        order.push(args.id);
        return { id: args.id };
      },
    });
    const tools = [safeTool, gatedTool];
    const recorder = new InMemoryCheckpointRecorder();

    const s1 = await runAgentLoop({
      runId: 'run_double_suspend',
      model: new ScriptedMockModel([
        {
          finishReason: 'tool_calls',
          toolCalls: [
            { id: 'c1', name: 'safeStep', arguments: { id: 'T1' } },
            { id: 'c2', name: 'gatedStep', arguments: { id: 'T2' } },
            { id: 'c3', name: 'gatedStep', arguments: { id: 'T3' } },
            { id: 'c4', name: 'safeStep', arguments: { id: 'T4' } },
          ],
          usage: usage(100),
        },
      ]),
      tools,
      userPrompt: 'multi gate',
      budget: { maxSteps: 4, maxTotalTokens: 2000, maxRepeatedToolCalls: 2 },
      onCheckpoint: recorder.record,
    });
    expect(order).toEqual(['T1']);
    expect(s1.status).toBe('suspended');
    if (s1.status === 'suspended') {
      expect(s1.pendingApproval.toolCall.id).toBe('c2');
      expect(s1.pendingApproval.remainingToolCalls.map(c => c.id)).toEqual(['c3', 'c4']);
    }

    const s2 = await runAgentLoop({
      runId: 'run_double_suspend',
      model: new ScriptedMockModel([]),
      tools,
      userPrompt: 'multi gate',
      budget: { maxSteps: 4, maxTotalTokens: 2000, maxRepeatedToolCalls: 2 },
      initialState: {
        ...recorder.toInitialState(),
        approvalResolution: { approvalId: 'a2', toolCallId: 'c2', decision: 'approved' },
      },
      onCheckpoint: recorder.record,
    });
    expect(order).toEqual(['T1', 'T2']);
    expect(s2.status).toBe('suspended');
    if (s2.status === 'suspended') {
      expect(s2.stepCount).toBe(1);
      expect(s2.pendingApproval.toolCall.id).toBe('c3');
      expect(s2.pendingApproval.remainingToolCalls.map(c => c.id)).toEqual(['c4']);
    }

    const finalModel = new ScriptedMockModel([
      {
        finishReason: 'stop',
        text: JSON.stringify({
          rootCause: '全部执行完成',
          evidence: [],
          missingEvidenceReason: '演示流程无日志行号',
        }),
        usage: usage(80),
      },
    ]);
    const s3 = await runAgentLoop({
      runId: 'run_double_suspend',
      model: finalModel,
      tools,
      userPrompt: 'multi gate',
      budget: { maxSteps: 4, maxTotalTokens: 2000, maxRepeatedToolCalls: 2 },
      initialState: {
        ...recorder.toInitialState(),
        approvalResolution: { approvalId: 'a3', toolCallId: 'c3', decision: 'approved' },
      },
      onCheckpoint: recorder.record,
    });
    expect(order).toEqual(['T1', 'T2', 'T3', 'T4']);
    expect(s3.status).toBe('completed');
    expect(s3.stepCount).toBe(2);
    expect(s3.usage.totalTokens).toBe(180);
    expect(recorder.commits.at(-1)!.checkpoint.pendingApproval).toBeUndefined();
  });

  it('6. 恢复时缺少或不匹配 approvalResolution 必须显式抛错', async () => {
    const { tools } = createFixtureTools();
    const baseState: LoopInitialState = {
      stepCount: 1,
      messages: [
        { role: 'system', content: 'sys' },
        { role: 'user', content: 'usr' },
        {
          role: 'assistant',
          toolCalls: [{ id: 'c_ticket', name: 'createTicket', arguments: { title: 't', severity: 'high' } }],
        },
      ],
      usage: usage(100),
      observedLogLines: [],
      callSignatureCounts: {},
      pendingApproval: {
        approvalId: 'appr_expected',
        step: 1,
        toolCall: { id: 'c_ticket', name: 'createTicket', arguments: { title: 't', severity: 'high' } },
        remainingToolCalls: [],
      },
    };

    await expect(
      runAgentLoop({
        model: new ScriptedMockModel([]),
        tools,
        userPrompt: 'resume',
        budget: { maxSteps: 3, maxTotalTokens: 1000, maxRepeatedToolCalls: 2 },
        initialState: baseState,
      }),
    ).rejects.toThrow(/missing approvalResolution/);

    await expect(
      runAgentLoop({
        model: new ScriptedMockModel([]),
        tools,
        userPrompt: 'resume',
        budget: { maxSteps: 3, maxTotalTokens: 1000, maxRepeatedToolCalls: 2 },
        initialState: {
          ...baseState,
          approvalResolution: {
            approvalId: 'appr_expected',
            toolCallId: 'c_wrong',
            decision: 'approved',
          },
        },
      }),
    ).rejects.toThrow(/toolCallId mismatch/);

    await expect(
      runAgentLoop({
        model: new ScriptedMockModel([]),
        tools,
        userPrompt: 'resume',
        budget: { maxSteps: 3, maxTotalTokens: 1000, maxRepeatedToolCalls: 2 },
        initialState: {
          ...baseState,
          approvalResolution: {
            approvalId: 'appr_wrong',
            toolCallId: 'c_ticket',
            decision: 'approved',
          },
        },
      }),
    ).rejects.toThrow(/approvalId mismatch/);
  });

  it('7. 动态 requiresApproval 抛出非 FGA/非 abort 异常时不吞错直接抛出', async () => {
    const brokenTool = defineTool({
      name: 'brokenApproval',
      description: 'broken hook',
      inputSchema: z.object({}),
      requiresApproval: () => {
        throw new Error('policy engine crashed');
      },
      execute: () => ({}),
    });

    await expect(
      runAgentLoop({
        model: new ScriptedMockModel([
          {
            finishReason: 'tool_calls',
            toolCalls: [{ id: 'c_err', name: 'brokenApproval', arguments: {} }],
            usage: usage(50),
          },
        ]),
        tools: [brokenTool],
        userPrompt: 'trigger broken policy',
        budget: { maxSteps: 3, maxTotalTokens: 1000, maxRepeatedToolCalls: 2 },
      }),
    ).rejects.toThrow('policy engine crashed');
  });
});
