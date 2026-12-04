import crypto from 'node:crypto';
import { stableStringify } from './stable-json.js';
import { executeToolSafely } from './tool.js';
import {
  DiagnosticReportSchema,
  FGADeniedError,
  type BudgetConfig,
  type DiagnosticReport,
  type LanguageModel,
  type LoopOutcome,
  type LoopProgressEvent,
  type LoopState,
  type Message,
  type ToolDefinition,
  type ToolDescriptor,
} from './types.js';

export interface RunAgentLoopParams {
  runId?: string;
  model: LanguageModel;
  tools: ToolDefinition[];
  systemPrompt?: string;
  userPrompt: string;
  budget: BudgetConfig;
  abortSignal?: AbortSignal;
  /** 可选进度回调：供外层 RunManager 实时转发细粒度事件 */
  onEvent?: (event: LoopProgressEvent) => void;
}

const DEFAULT_SYSTEM_PROMPT =
  'You are a log diagnostics agent. Return a JSON object matching { rootCause, evidence: [{ lineNumber, excerpt }], missingEvidenceReason? }.';

/**
 * 护栏 5：最终诊断证据门禁
 * 1. 校验 JSON 可解析且符合 DiagnosticReportSchema（强制 evidence 或 missingEvidenceReason 至少其一）
 * 2. 交叉核验每一条 evidence.lineNumber 必须真实存在于宿主机可信集合 observedLogLines 中（防编造行号）
 */
function verifyDiagnosticOutput(
  rawText: string | undefined,
  observedLogLines: Set<number>,
): { ok: true; report: DiagnosticReport } | { ok: false; reason: string } {
  if (!rawText || rawText.trim().length === 0) {
    return { ok: false, reason: '最终输出为空，必须返回合法的诊断 JSON 对象。' };
  }

  let parsedJson: unknown;
  try {
    parsedJson = JSON.parse(rawText);
  } catch (err) {
    return {
      ok: false,
      reason: `最终输出不是合法 JSON（${err instanceof Error ? err.message : String(err)}），请严格输出 JSON 对象。`,
    };
  }

  const schemaResult = DiagnosticReportSchema.safeParse(parsedJson);
  if (!schemaResult.success) {
    const issues = schemaResult.error.issues
      .map(i => `${i.path.join('.') || 'root'}: ${i.message}`)
      .join('; ');
    return { ok: false, reason: `诊断报告不符合契约要求：${issues}` };
  }

  // 防幻觉核验：模型引用的每个日志行号必须真实被工具读取过
  const fabricatedLines = schemaResult.data.evidence
    .map(item => item.lineNumber)
    .filter(line => !observedLogLines.has(line));

  if (fabricatedLines.length > 0) {
    return {
      ok: false,
      reason: `检测到未曾读取过的日志行号 [${fabricatedLines.join(', ')}]（实际已读行号数：${observedLogLines.size}）。请只引用真实读过的行号，或改用 missingEvidenceReason 说明缺失证据。`,
    };
  }

  return { ok: true, report: schemaResult.data };
}

function buildStoppedOutcome(
  state: LoopState,
  stopReason: Extract<LoopOutcome, { status: 'stopped' }>['stopReason'],
  reasonDetail: string,
): LoopOutcome {
  state.trace.push({ step: state.stepCount, type: 'stop', detail: `${stopReason}: ${reasonDetail}` });
  return {
    status: 'stopped',
    runId: state.runId,
    stopReason,
    reasonDetail,
    stepCount: state.stepCount,
    usage: { ...state.usage },
    observedLogLines: [...state.observedLogLines].sort((a, b) => a - b),
    trace: [...state.trace],
  };
}

/**
 * 模块 1 最小执行循环：
 * 严格隔离不可信数据面（messages[]）与可信控制面（LoopState），依次执行 5 道护栏：
 * 1. maxSteps 前置步数检查
 * 2. maxTotalTokens 真实账单结算检查
 * 3. repeated_tool_call_limit 稳定签名重复调用熔断（排在参数校验之前，防非法参数死循环）
 * 4. Tool Firewall（工具存在性 + Zod safeParse + 安全执行 + FGA/Abort 硬中断）
 * 5. Evidence Gate（诊断报告结构 + 真实日志行号交叉核验，不通过则打回重写）
 */
export async function runAgentLoop(params: RunAgentLoopParams): Promise<LoopOutcome> {
  const { model, tools, userPrompt, budget, abortSignal, onEvent } = params;
  const runId = params.runId ?? crypto.randomUUID();

  // Fail-Fast 配置检查
  if (budget.maxSteps < 1 || budget.maxTotalTokens < 1 || budget.maxRepeatedToolCalls < 1) {
    throw new Error('Budget limits (maxSteps, maxTotalTokens, maxRepeatedToolCalls) must all be >= 1');
  }

  // 只读工具表与发给模型的工具描述
  const toolMap = new Map<string, ToolDefinition>();
  const toolDescriptors: ToolDescriptor[] = [];
  for (const t of tools) {
    toolMap.set(t.name, t);
    toolDescriptors.push({ name: t.name, description: t.description });
  }

  // 1. 不可信数据面：模型可见上下文（append-only）
  const messages: Message[] = [
    { role: 'system', content: params.systemPrompt ?? DEFAULT_SYSTEM_PROMPT },
    { role: 'user', content: userPrompt },
  ];

  // 2. 可信控制面：引擎私有运行态（1:1 绑定本次 runId）
  const state: LoopState = {
    runId,
    stepCount: 0,
    usage: { inputTokens: 0, outputTokens: 0, totalTokens: 0 },
    callSignatureCounts: new Map(),
    observedLogLines: new Set(),
    trace: [],
  };

  while (true) {
    // 取消前置检查
    if (abortSignal?.aborted) {
      return buildStoppedOutcome(state, 'aborted', 'Run aborted before next LLM step');
    }

    // 【护栏 1：步数前置检查】
    if (state.stepCount >= budget.maxSteps) {
      return buildStoppedOutcome(
        state,
        'max_steps',
        `Reached maxSteps limit (${budget.maxSteps}) without valid final diagnostic report`,
      );
    }

    // 执行单轮 LLM 推理
    state.stepCount += 1;
    onEvent?.({ type: 'step_started', step: state.stepCount });
    const response = await model.generate({
      messages,
      tools: toolDescriptors,
      abortSignal,
    });

    // 【护栏 2：真实 Token 账单结算】
    state.usage.inputTokens += response.usage.inputTokens;
    state.usage.outputTokens += response.usage.outputTokens;
    state.usage.totalTokens += response.usage.totalTokens;

    state.trace.push({
      step: state.stepCount,
      type: 'llm',
      detail: `finishReason=${response.finishReason}, toolCalls=${response.toolCalls?.length ?? 0}, totalTokens=${state.usage.totalTokens}`,
    });
    onEvent?.({
      type: 'llm_finished',
      step: state.stepCount,
      finishReason: response.finishReason,
      toolCallCount: response.toolCalls?.length ?? 0,
      totalTokens: state.usage.totalTokens,
    });

    if (abortSignal?.aborted) {
      return buildStoppedOutcome(state, 'aborted', 'Run aborted during LLM generation');
    }

    if (state.usage.totalTokens > budget.maxTotalTokens) {
      return buildStoppedOutcome(
        state,
        'token_budget_exceeded',
        `Total tokens (${state.usage.totalTokens}) exceeded budget (${budget.maxTotalTokens})`,
      );
    }

    // 分支 1：模型发起工具调用
    if (response.toolCalls && response.toolCalls.length > 0) {
      messages.push({
        role: 'assistant',
        content: response.text,
        toolCalls: response.toolCalls,
      });

      for (const call of response.toolCalls) {
        // 【护栏 3：重复调用熔断（必须排在 Zod 参数校验之前，拦住重复非法参数与幻觉工具）】
        const signature = `${call.name}:${stableStringify(call.arguments)}`;
        const count = (state.callSignatureCounts.get(signature) ?? 0) + 1;
        state.callSignatureCounts.set(signature, count);

        if (count > budget.maxRepeatedToolCalls) {
          return buildStoppedOutcome(
            state,
            'repeated_tool_call_limit',
            `Tool call "${signature}" repeated ${count} times (limit: ${budget.maxRepeatedToolCalls})`,
          );
        }

        // 【护栏 4：工具契约防火墙 + 安全执行】
        onEvent?.({
          type: 'tool_started',
          step: state.stepCount,
          toolCallId: call.id,
          toolName: call.name,
        });
        let outcome;
        try {
          outcome = await executeToolSafely({
            tool: toolMap.get(call.name),
            toolName: call.name,
            rawArgs: call.arguments,
            ctx: {
              runId: state.runId,
              abortSignal,
              recordObservedLogLines: lines => {
                for (const line of lines) state.observedLogLines.add(line);
              },
            },
          });
        } catch (err) {
          if (err instanceof FGADeniedError || (err instanceof Error && err.name === 'FGADeniedError')) {
            return buildStoppedOutcome(state, 'authorization_denied', err.message);
          }
          throw err;
        }

        if (outcome.status === 'aborted') {
          onEvent?.({
            type: 'tool_finished',
            step: state.stepCount,
            toolCallId: call.id,
            toolName: call.name,
            status: 'aborted',
          });
          return buildStoppedOutcome(
            state,
            'aborted',
            `Tool "${call.name}" interrupted by abort signal; call left incomplete`,
          );
        }

        if (outcome.status === 'error') {
          onEvent?.({
            type: 'tool_finished',
            step: state.stepCount,
            toolCallId: call.id,
            toolName: call.name,
            status: 'error',
            errorCode: outcome.code,
          });
          state.trace.push({
            step: state.stepCount,
            type: 'tool',
            detail: `${call.name} -> ${outcome.code}`,
            issuePaths: outcome.issuePaths,
          });
          messages.push({
            role: 'tool',
            toolCallId: call.id,
            toolName: call.name,
            content: JSON.stringify({
              ok: false,
              code: outcome.code,
              retryable: outcome.retryable,
              message: outcome.message,
            }),
          });
          continue;
        }

        onEvent?.({
          type: 'tool_finished',
          step: state.stepCount,
          toolCallId: call.id,
          toolName: call.name,
          status: 'success',
        });
        state.trace.push({
          step: state.stepCount,
          type: 'tool',
          detail: `${call.name} -> success`,
        });
        messages.push({
          role: 'tool',
          toolCallId: call.id,
          toolName: call.name,
          content: JSON.stringify({ ok: true, data: outcome.data }),
        });
      }

      // 所有本轮工具结果均已按 toolCallId 写回，进入下一轮
      continue;
    }

    // 分支 2：模型不再调用工具，准备交卷 -> 进入【护栏 5：证据门禁】
    messages.push({ role: 'assistant', content: response.text ?? '' });
    const verification = verifyDiagnosticOutput(response.text, state.observedLogLines);

    if (verification.ok) {
      const detail = `passed (evidence=${verification.report.evidence.length}, hasMissingReason=${Boolean(verification.report.missingEvidenceReason)})`;
      state.trace.push({
        step: state.stepCount,
        type: 'evidence_gate',
        detail,
      });
      onEvent?.({
        type: 'evidence_gate',
        step: state.stepCount,
        passed: true,
        detail,
      });
      return {
        status: 'completed',
        runId: state.runId,
        stopReason: 'model_finished',
        report: verification.report,
        stepCount: state.stepCount,
        usage: { ...state.usage },
        observedLogLines: [...state.observedLogLines].sort((a, b) => a - b),
        trace: [...state.trace],
      };
    }

    // 交卷不达标：记录轨迹并回喂反馈，要求下一轮修正（由 maxSteps 与 maxTotalTokens 自然兜底）
    const detail = `rejected: ${verification.reason}`;
    state.trace.push({
      step: state.stepCount,
      type: 'evidence_gate',
      detail,
    });
    onEvent?.({
      type: 'evidence_gate',
      step: state.stepCount,
      passed: false,
      detail,
    });
    messages.push({
      role: 'user',
      content: `[EVIDENCE_GATE_REJECTED] ${verification.reason}`,
    });
  }
}
