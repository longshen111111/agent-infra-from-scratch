import crypto from 'node:crypto';
import {
  runToolAuthorizationGate,
  type AuthPrincipal,
  type ToolAuthorizationAuditInput,
  type ToolAuthorizationResult,
  type ToolPolicyEngine,
} from './authorization.js';
import {
  AsyncCompactionCoordinator,
  LlmContextCompactor,
  buildSystemPromptWithContext,
  type ContextCompactor,
  type ContextPolicy,
} from './context-manager.js';
import type { RecalledMemory } from './memory.js';
import { isAbortError, withRetry, type RetryPolicy } from './retry.js';
import type { SandboxExecutionAuditInput, ToolSandboxBackend } from './sandbox.js';
import { stableStringify } from './stable-json.js';
import { executeValidatedTool, validateToolArguments } from './tool.js';
import {
  DiagnosticReportSchema,
  FGADeniedError,
  type ApprovalResolution,
  type BudgetConfig,
  type CompactionState,
  type DiagnosticReport,
  type ExecuteToolOutcome,
  type LanguageModel,
  type LoopCheckpoint,
  type LoopInitialState,
  type LoopOutcome,
  type LoopProgressEvent,
  type LoopState,
  type Message,
  type PendingToolApproval,
  type StepCommitData,
  type ToolCallRequest,
  type ToolDefinition,
  type ToolDescriptor,
  type ToolExecutionContext,
} from './types.js';

export interface RunAgentLoopParams {
  runId?: string;
  model: LanguageModel;
  tools: ToolDefinition[];
  systemPrompt?: string;
  userPrompt: string;
  budget: BudgetConfig;
  abortSignal?: AbortSignal;
  /** 模块 3：从持久化恢复时的断点初始态（跳过已提交步骤，从 stepCount + 1 继续） */
  initialState?: LoopInitialState;
  /** 模块 3：LLM 推理层的有界退避重试策略（默认 maxAttempts=1，按需开启） */
  llmRetryPolicy?: Partial<RetryPolicy>;
  /** 可选进度回调：供外层 RunManager 实时持久化并转发细粒度事件 */
  onEvent?: (event: LoopProgressEvent) => Promise<void> | void;
  /** 模块 3：每步完成后的增量 Checkpoint 钩子（在 LLM 与工具执行外部提交短事务） */
  onCheckpoint?: (data: StepCommitData) => Promise<void> | void;
  /** 模块 6：声明 sandbox 的工具所使用的隔离执行后端 */
  sandboxBackend?: ToolSandboxBackend;
  /** 模块 6：沙箱执行完成后的审计持久化钩子 */
  onSandboxExecution?: (input: SandboxExecutionAuditInput) => Promise<void> | void;
  threadId?: string;
  priorMessages?: readonly Message[];
  threadSummary?: string;
  recalledMemories?: readonly RecalledMemory[];
  contextPolicy?: ContextPolicy;
  compactionModel?: LanguageModel;
  contextCompactor?: ContextCompactor;
  initialCompactionState?: CompactionState;
  onCompaction?: (state: CompactionState, step: number) => Promise<void> | void;
  principal?: AuthPrincipal;
  toolPolicyEngine?: ToolPolicyEngine;
  onAuthzAudit?: (audit: ToolAuthorizationAuditInput) => Promise<void> | void;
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

function buildCheckpointSnapshot(
  state: LoopState,
  lastMsgSeq: number,
  pendingApproval?: PendingToolApproval,
): LoopCheckpoint {
  const callSignatureCounts: Record<string, number> = {};
  for (const [k, v] of state.callSignatureCounts.entries()) {
    callSignatureCounts[k] = v;
  }
  return {
    step: state.stepCount,
    lastMsgSeq,
    usage: { ...state.usage },
    observedLogLines: [...state.observedLogLines].sort((a, b) => a - b),
    callSignatureCounts,
    ...(pendingApproval ? { pendingApproval } : {}),
  };
}

function buildSuspendedOutcome(
  state: LoopState,
  pendingApproval: PendingToolApproval,
): LoopOutcome {
  return {
    status: 'suspended',
    runId: state.runId,
    suspendReason: 'tool_approval',
    pendingApproval,
    stepCount: state.stepCount,
    usage: { ...state.usage },
    observedLogLines: [...state.observedLogLines].sort((a, b) => a - b),
    trace: [...state.trace],
  };
}

async function evaluateRequiresApproval(
  tool: ToolDefinition,
  args: unknown,
  ctx: ToolExecutionContext,
): Promise<{ status: 'ok'; requiresApproval: boolean } | { status: 'aborted' }> {
  if (ctx.abortSignal?.aborted) {
    return { status: 'aborted' };
  }
  const spec = tool.requiresApproval;
  if (!spec) {
    return { status: 'ok', requiresApproval: false };
  }
  if (typeof spec === 'boolean') {
    return { status: 'ok', requiresApproval: spec };
  }

  const abortedSentinel = Symbol('approval_check_aborted');
  let onAbort: (() => void) | undefined;

  try {
    const result = ctx.abortSignal
      ? await new Promise<boolean>((resolve, reject) => {
          onAbort = () => reject(abortedSentinel);
          ctx.abortSignal!.addEventListener('abort', onAbort, { once: true });
          Promise.resolve(spec(args, ctx)).then(resolve, reject);
        })
      : await Promise.resolve(spec(args, ctx));
    return { status: 'ok', requiresApproval: Boolean(result) };
  } catch (error) {
    if (error instanceof FGADeniedError || (error instanceof Error && error.name === 'FGADeniedError')) {
      throw error;
    }
    if (error === abortedSentinel || ctx.abortSignal?.aborted) {
      return { status: 'aborted' };
    }
    throw error;
  } finally {
    if (onAbort && ctx.abortSignal) {
      ctx.abortSignal.removeEventListener('abort', onAbort);
    }
  }
}

/**
 * 模块 1 + 模块 3 持久执行循环：
 * 严格隔离不可信数据面（messages[]）与可信控制面（LoopState），依次执行 5 道护栏 + 增量 Checkpoint：
 * 1. maxSteps 前置步数检查
 * 2. maxTotalTokens 真实账单结算检查（LLM 调用支持可中断有界重试）
 * 3. repeated_tool_call_limit 稳定签名重复调用熔断（排在参数校验之前，防非法参数死循环）
 * 4. Tool Firewall（工具存在性 + Zod safeParse + 安全执行 + FGA/Abort 硬中断）
 * 5. Evidence Gate（诊断报告结构 + 真实日志行号交叉核验，不通过则打回重写）
 * 6. Step Checkpoint（每步完成后仅提交新增消息增量与轻量级书签，不持有数据库长事务）
 */
export async function runAgentLoop(params: RunAgentLoopParams): Promise<LoopOutcome> {
  const {
    model,
    tools,
    userPrompt,
    budget,
    abortSignal,
    initialState,
    llmRetryPolicy,
    onEvent,
    onCheckpoint,
    sandboxBackend,
    onSandboxExecution,
    priorMessages,
    threadSummary,
    recalledMemories,
    contextPolicy,
    compactionModel,
    contextCompactor,
    initialCompactionState,
    onCompaction,
    principal,
    toolPolicyEngine,
    onAuthzAudit,
  } = params;
  const runId = params.runId ?? crypto.randomUUID();

  // Fail-Fast 配置检查
  if (budget.maxSteps < 1 || budget.maxTotalTokens < 1 || budget.maxRepeatedToolCalls < 1) {
    throw new Error('Budget limits (maxSteps, maxTotalTokens, maxRepeatedToolCalls) must all be >= 1');
  }
  if (toolPolicyEngine && !principal) {
    throw new Error('runAgentLoop requires "principal" when "toolPolicyEngine" is provided');
  }

  // 只读工具表与发给模型的工具描述（含沙箱 Fail-Closed 前置校验）
  const toolMap = new Map<string, ToolDefinition>();
  const toolDescriptors: ToolDescriptor[] = [];
  for (const t of tools) {
    if (t.sandbox && !sandboxBackend) {
      throw new Error(
        `Tool "${t.name}" declares sandbox execution, but no sandboxBackend was provided to runAgentLoop`,
      );
    }
    toolMap.set(t.name, t);
    toolDescriptors.push({ name: t.name, description: t.description });
  }

  // 1. 不可信数据面：模型可见上下文（append-only；若为恢复执行则接续已持久化消息）
  const messages: Message[] = initialState
    ? initialState.messages.map(m => ({ ...m }))
    : [
        {
          role: 'system',
          content: buildSystemPromptWithContext({
            baseSystemPrompt: params.systemPrompt ?? DEFAULT_SYSTEM_PROMPT,
            threadSummary,
            recalledMemories,
          }),
        },
        ...(priorMessages ?? []).map(m => ({ ...m })),
        { role: 'user', content: userPrompt },
      ];

  const compactionCoordinator = contextPolicy
    ? new AsyncCompactionCoordinator({
        policy: contextPolicy,
        compactor:
          contextCompactor ??
          new LlmContextCompactor({
            model: compactionModel ?? model,
            retryPolicy: llmRetryPolicy,
          }),
        initialState: initialCompactionState,
        onEvent,
      })
    : undefined;

  // 已提交至 run_messages 表的消息数（用于每次 Checkpoint 只写 O(1) 增量，避免 O(N^2) 写放大）
  let committedMessageCount = initialState ? initialState.messages.length : 0;

  // 2. 可信控制面：引擎私有运行态（1:1 绑定本次 runId）
  const state: LoopState = {
    runId,
    stepCount: initialState?.stepCount ?? 0,
    usage: initialState
      ? { ...initialState.usage }
      : { inputTokens: 0, outputTokens: 0, totalTokens: 0 },
    callSignatureCounts: new Map(Object.entries(initialState?.callSignatureCounts ?? {})),
    observedLogLines: new Set(initialState?.observedLogLines ?? []),
    trace: [],
  };

  const commitStep = async (pendingApproval?: PendingToolApproval): Promise<void> => {
    if (!onCheckpoint) {
      committedMessageCount = messages.length;
      return;
    }
    const newMessages: Array<{ msgSeq: number; message: Message }> = [];
    for (let idx = committedMessageCount; idx < messages.length; idx += 1) {
      newMessages.push({
        msgSeq: idx + 1,
        message: messages[idx]!,
      });
    }
    const checkpoint = buildCheckpointSnapshot(state, messages.length, pendingApproval);
    await onCheckpoint({
      runId: state.runId,
      step: state.stepCount,
      newMessages,
      checkpoint,
    });
    committedMessageCount = messages.length;
  };

  const processToolCalls = async (
    calls: ToolCallRequest[],
    resumedResolution?: ApprovalResolution,
  ): Promise<LoopOutcome | null> => {
    for (let idx = 0; idx < calls.length; idx += 1) {
      const call = calls[idx]!;
      const resolution = idx === 0 ? resumedResolution : undefined;

      if (abortSignal?.aborted) {
        return buildStoppedOutcome(
          state,
          'aborted',
          `Tool "${call.name}" skipped because run was aborted`,
        );
      }

      const signature = `${call.name}:${stableStringify(call.arguments)}`;
      const nextCount = (state.callSignatureCounts.get(signature) ?? 0) + 1;
      if (nextCount > budget.maxRepeatedToolCalls) {
        return buildStoppedOutcome(
          state,
          'repeated_tool_call_limit',
          `Tool call "${signature}" repeated ${nextCount} times (limit: ${budget.maxRepeatedToolCalls})`,
        );
      }

      if (resolution?.decision === 'rejected') {
        state.callSignatureCounts.set(signature, nextCount);
        await onEvent?.({
          type: 'tool_finished',
          step: state.stepCount,
          toolCallId: call.id,
          toolName: call.name,
          status: 'error',
          errorCode: 'APPROVAL_REJECTED',
        });
        state.trace.push({
          step: state.stepCount,
          type: 'approval',
          detail: `${call.name} -> APPROVAL_REJECTED`,
        });
        const rejectionPayload: Record<string, unknown> = {
          ok: false,
          code: 'APPROVAL_REJECTED',
          retryable: false,
          message: `Tool call "${call.name}" was rejected by human approval.`,
        };
        if (resolution.decidedBy !== undefined) {
          rejectionPayload.decidedBy = resolution.decidedBy;
        }
        if (resolution.comment !== undefined) {
          rejectionPayload.comment = resolution.comment;
        }
        messages.push({
          role: 'tool',
          toolCallId: call.id,
          toolName: call.name,
          content: JSON.stringify(rejectionPayload),
        });
        continue;
      }

      const tool = toolMap.get(call.name);
      const validation = validateToolArguments({
        tool,
        toolName: call.name,
        rawArgs: call.arguments,
      });

      if (!validation.ok) {
        state.callSignatureCounts.set(signature, nextCount);
        await onEvent?.({
          type: 'tool_started',
          step: state.stepCount,
          toolCallId: call.id,
          toolName: call.name,
        });
        await onEvent?.({
          type: 'tool_finished',
          step: state.stepCount,
          toolCallId: call.id,
          toolName: call.name,
          status: 'error',
          errorCode: validation.code,
        });
        state.trace.push({
          step: state.stepCount,
          type: 'tool',
          detail: `${call.name} -> ${validation.code}`,
          issuePaths: validation.issuePaths,
        });
        messages.push({
          role: 'tool',
          toolCallId: call.id,
          toolName: call.name,
          content: JSON.stringify({
            ok: false,
            code: validation.code,
            retryable: validation.retryable,
            message: validation.message,
          }),
        });
        continue;
      }

      const toolCtx: ToolExecutionContext = {
        runId: state.runId,
        step: state.stepCount,
        abortSignal,
        ...(principal ? { principal } : {}),
        recordObservedLogLines: lines => {
          for (const line of lines) state.observedLogLines.add(line);
        },
      };

      let fgaResult: ToolAuthorizationResult | undefined;
      if (toolPolicyEngine) {
        fgaResult = await runToolAuthorizationGate({
          engine: toolPolicyEngine,
          principal: principal!,
          runId: state.runId,
          step: state.stepCount,
          toolCallId: call.id,
          toolName: call.name,
          args: validation.data,
          emitEvent: onEvent,
          onAuthzAudit,
        });
        if (fgaResult.decision === 'deny') {
          return buildStoppedOutcome(state, 'authorization_denied', fgaResult.reason);
        }
      }

      if (!resolution) {
        let approvalCheck;
        try {
          approvalCheck = await evaluateRequiresApproval(tool!, validation.data, toolCtx);
        } catch (err) {
          if (err instanceof FGADeniedError || (err instanceof Error && err.name === 'FGADeniedError')) {
            return buildStoppedOutcome(state, 'authorization_denied', err.message);
          }
          throw err;
        }
        if (approvalCheck.status === 'aborted') {
          return buildStoppedOutcome(
            state,
            'aborted',
            `Tool "${call.name}" approval check interrupted by abort signal`,
          );
        }
        if (fgaResult?.decision === 'require_approval' || approvalCheck.requiresApproval) {
          const pendingApproval: PendingToolApproval = {
            step: state.stepCount,
            toolCall: call,
            remainingToolCalls: calls.slice(idx + 1),
          };
          state.trace.push({
            step: state.stepCount,
            type: 'approval',
            detail: `${call.name} -> suspended (toolCallId=${call.id})`,
          });
          await commitStep(pendingApproval);
          return buildSuspendedOutcome(state, pendingApproval);
        }
      }

      if (abortSignal?.aborted) {
        return buildStoppedOutcome(
          state,
          'aborted',
          `Tool "${call.name}" skipped because run was aborted`,
        );
      }

      state.callSignatureCounts.set(signature, nextCount);
      await onEvent?.({
        type: 'tool_started',
        step: state.stepCount,
        toolCallId: call.id,
        toolName: call.name,
      });
      let outcome: ExecuteToolOutcome;
      if (tool!.sandbox) {
        const policy = tool!.sandbox.policy;
        await onEvent?.({
          type: 'tool_sandbox_started',
          step: state.stepCount,
          toolCallId: call.id,
          toolName: call.name,
          backend: sandboxBackend!.name,
          timeoutMs: policy.timeoutMs,
          maxMemoryMb: policy.maxMemoryMb ?? 128,
          maxOutputBytes: policy.maxOutputBytes ?? 262_144,
          fsMode: policy.fsMode ?? 'readwrite_workspace',
          allowChildProcess: policy.allowChildProcess ?? false,
        });

        const sandboxResult = await sandboxBackend!.execute({
          runId: state.runId,
          step: state.stepCount,
          toolCallId: call.id,
          toolName: call.name,
          args: validation.data,
          spec: tool!.sandbox,
          abortSignal,
        });

        const { telemetry } = sandboxResult;
        outcome = sandboxResult.outcome;

        if (telemetry.killedProcessTree && telemetry.killReason) {
          await onEvent?.({
            type: 'tool_sandbox_killed',
            step: state.stepCount,
            toolCallId: call.id,
            toolName: call.name,
            backend: telemetry.backend,
            reason: telemetry.killReason,
            durationMs: telemetry.durationMs,
            killedProcessTree: telemetry.killedProcessTree,
            exitCode: telemetry.exitCode,
            signal: telemetry.signal,
          });
        }

        if (telemetry.status === 'policy_violation') {
          await onEvent?.({
            type: 'tool_sandbox_violation',
            step: state.stepCount,
            toolCallId: call.id,
            toolName: call.name,
            backend: telemetry.backend,
            violation: telemetry.violation ?? 'POLICY_VIOLATION',
            detail:
              telemetry.violationDetail ??
              (outcome.status === 'error' ? outcome.message : 'Sandbox policy violation'),
            durationMs: telemetry.durationMs,
          });
        }

        const finishedErrorCode =
          telemetry.errorCode ?? (outcome.status === 'error' ? outcome.code : undefined);
        await onEvent?.({
          type: 'tool_sandbox_finished',
          step: state.stepCount,
          toolCallId: call.id,
          toolName: call.name,
          backend: telemetry.backend,
          status: telemetry.status,
          durationMs: telemetry.durationMs,
          outputBytes: telemetry.outputBytes,
          exitCode: telemetry.exitCode,
          signal: telemetry.signal,
          killedProcessTree: telemetry.killedProcessTree,
          ...(finishedErrorCode ? { errorCode: finishedErrorCode } : {}),
        });

        await onSandboxExecution?.({
          runId: state.runId,
          step: state.stepCount,
          toolCallId: call.id,
          toolName: call.name,
          telemetry,
        });

        if (outcome.status === 'success' && Array.isArray(sandboxResult.observedLogLines)) {
          for (const line of sandboxResult.observedLogLines) {
            if (Number.isInteger(line) && line >= 1) {
              state.observedLogLines.add(line);
            }
          }
        }
      } else {
        try {
          outcome = await executeValidatedTool({
            tool: tool!,
            toolName: call.name,
            args: validation.data,
            ctx: toolCtx,
          });
        } catch (err) {
          if (err instanceof FGADeniedError || (err instanceof Error && err.name === 'FGADeniedError')) {
            return buildStoppedOutcome(state, 'authorization_denied', err.message);
          }
          throw err;
        }
      }

      if (outcome.status === 'aborted') {
        await onEvent?.({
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
        await onEvent?.({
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

      await onEvent?.({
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

    await commitStep();
    return null;
  };

  try {
    if (initialState?.pendingApproval) {
      const { pendingApproval, approvalResolution } = initialState;
      if (!approvalResolution) {
        throw new Error(
          `Cannot resume pending approval for tool call "${pendingApproval.toolCall.id}": missing approvalResolution`,
        );
      }
      if (approvalResolution.toolCallId !== pendingApproval.toolCall.id) {
        throw new Error(
          `Approval resolution toolCallId mismatch: expected "${pendingApproval.toolCall.id}", got "${approvalResolution.toolCallId}"`,
        );
      }
      if (pendingApproval.approvalId && approvalResolution.approvalId !== pendingApproval.approvalId) {
        throw new Error(
          `Approval resolution approvalId mismatch: expected "${pendingApproval.approvalId}", got "${approvalResolution.approvalId}"`,
        );
      }
      const resumedOutcome = await processToolCalls(
        [pendingApproval.toolCall, ...pendingApproval.remainingToolCalls],
        approvalResolution,
      );
      if (resumedOutcome) {
        return resumedOutcome;
      }
      compactionCoordinator?.maybeScheduleBackground({
        messages,
        step: state.stepCount,
        abortSignal,
      });
    }

    while (true) {
      if (abortSignal?.aborted) {
        return buildStoppedOutcome(state, 'aborted', 'Run aborted before next LLM step');
      }

      if (state.stepCount >= budget.maxSteps) {
        return buildStoppedOutcome(
          state,
          'max_steps',
          `Reached maxSteps limit (${budget.maxSteps}) without valid final diagnostic report`,
        );
      }

      state.stepCount += 1;
      await onEvent?.({ type: 'step_started', step: state.stepCount });

      let modelMessages: readonly Message[] = messages;
      if (compactionCoordinator) {
        let prepared;
        try {
          prepared = await compactionCoordinator.prepareForStep({
            messages,
            step: state.stepCount,
            abortSignal,
          });
        } catch (err) {
          if (abortSignal?.aborted || isAbortError(err)) {
            return buildStoppedOutcome(state, 'aborted', 'Run aborted during context compaction');
          }
          throw err;
        }
        if (prepared.compacted) {
          if (prepared.compactionUsage) {
            state.usage.inputTokens += prepared.compactionUsage.inputTokens;
            state.usage.outputTokens += prepared.compactionUsage.outputTokens;
            state.usage.totalTokens += prepared.compactionUsage.totalTokens;
          }
          if (prepared.compactionState) {
            await onCompaction?.(prepared.compactionState, state.stepCount);
          }
          if (state.usage.totalTokens > budget.maxTotalTokens) {
            return buildStoppedOutcome(
              state,
              'token_budget_exceeded',
              `Total tokens (${state.usage.totalTokens}) exceeded budget (${budget.maxTotalTokens})`,
            );
          }
        }
        modelMessages = prepared.messages;
      }

      let response;
      try {
        const effectivePolicy: Partial<RetryPolicy> = llmRetryPolicy
          ? llmRetryPolicy
          : { maxAttempts: 1 };
        response = await withRetry(
          () =>
            model.generate({
              messages: modelMessages,
              tools: toolDescriptors,
              abortSignal,
            }),
          {
            policy: effectivePolicy,
            isWriteOperation: false,
            abortSignal,
            onRetry: async info => {
              await onEvent?.({
                type: 'retry_scheduled',
                step: state.stepCount,
                target: 'llm',
                attempt: info.attempt,
                maxAttempts: info.maxAttempts,
                delayMs: info.delayMs,
                reason: info.error instanceof Error ? info.error.message : String(info.error),
              });
            },
          },
        );
      } catch (err) {
        if (abortSignal?.aborted || isAbortError(err)) {
          return buildStoppedOutcome(state, 'aborted', 'Run aborted during LLM generation or retry wait');
        }
        throw err;
      }

      state.usage.inputTokens += response.usage.inputTokens;
      state.usage.outputTokens += response.usage.outputTokens;
      state.usage.totalTokens += response.usage.totalTokens;

      state.trace.push({
        step: state.stepCount,
        type: 'llm',
        detail: `finishReason=${response.finishReason}, toolCalls=${response.toolCalls?.length ?? 0}, totalTokens=${state.usage.totalTokens}`,
      });
      await onEvent?.({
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

      if (response.toolCalls && response.toolCalls.length > 0) {
        messages.push({
          role: 'assistant',
          content: response.text,
          toolCalls: response.toolCalls,
        });

        const toolOutcome = await processToolCalls(response.toolCalls);
        if (toolOutcome) {
          return toolOutcome;
        }
        compactionCoordinator?.maybeScheduleBackground({
          messages,
          step: state.stepCount,
          abortSignal,
        });
        continue;
      }

      messages.push({ role: 'assistant', content: response.text ?? '' });
      const verification = verifyDiagnosticOutput(response.text, state.observedLogLines);

      if (verification.ok) {
        const detail = `passed (evidence=${verification.report.evidence.length}, hasMissingReason=${Boolean(verification.report.missingEvidenceReason)})`;
        state.trace.push({
          step: state.stepCount,
          type: 'evidence_gate',
          detail,
        });
        await onEvent?.({
          type: 'evidence_gate',
          step: state.stepCount,
          passed: true,
          detail,
        });
        await commitStep();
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

      const detail = `rejected: ${verification.reason}`;
      state.trace.push({
        step: state.stepCount,
        type: 'evidence_gate',
        detail,
      });
      await onEvent?.({
        type: 'evidence_gate',
        step: state.stepCount,
        passed: false,
        detail,
      });
      messages.push({
        role: 'user',
        content: `[EVIDENCE_GATE_REJECTED] ${verification.reason}`,
      });
      await commitStep();
      compactionCoordinator?.maybeScheduleBackground({
        messages,
        step: state.stepCount,
        abortSignal,
      });
    }
  } finally {
    await compactionCoordinator?.dispose();
  }
}
