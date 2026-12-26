import { z } from 'zod';
import type { AuthPrincipal, PolicyEffect } from './authorization.js';
import type { MemoryKind } from './memory.js';
import type {
  SandboxExecutionStatus,
  SandboxFsMode,
  SandboxKillReason,
  ToolSandboxSpec,
} from './sandbox.js';

// ==================== 1. 模型上下文（不可信数据面） ====================

export interface ToolCallRequest {
  id: string;
  name: string;
  arguments: unknown;
}

export type Message =
  | { role: 'system'; content: string }
  | { role: 'user'; content: string }
  | { role: 'assistant'; content?: string; toolCalls?: ToolCallRequest[] }
  | { role: 'tool'; toolCallId: string; toolName: string; content: string };

export interface TokenUsage {
  inputTokens: number;
  outputTokens: number;
  totalTokens: number;
}

export type ProviderFinishReason = 'stop' | 'tool_calls' | 'length';

export interface ModelResponse {
  text?: string;
  toolCalls?: ToolCallRequest[];
  finishReason: ProviderFinishReason;
  usage: TokenUsage;
}

export interface ToolDescriptor {
  name: string;
  description: string;
}

export interface LanguageModel {
  generate(params: {
    messages: readonly Message[];
    tools: readonly ToolDescriptor[];
    abortSignal?: AbortSignal;
  }): Promise<ModelResponse>;
}

// ==================== 2. 工具契约与三态执行结果 ====================

export class FGADeniedError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'FGADeniedError';
  }
}

export interface ToolExecutionContext {
  runId: string;
  step?: number;
  abortSignal?: AbortSignal;
  principal?: AuthPrincipal;
  /** 宿主机私有钩子：当只读日志工具成功返回行号时，登记进引擎可信集合 */
  recordObservedLogLines: (lineNumbers: number[]) => void;
}

export interface ToolDefinition<TInput = any, TOutput = unknown> {
  name: string;
  description: string;
  inputSchema: z.ZodType<TInput>;
  requiresApproval?: boolean | ((args: TInput, ctx: ToolExecutionContext) => boolean | Promise<boolean>);
  sandbox?: ToolSandboxSpec;
  execute: (args: TInput, ctx: ToolExecutionContext) => Promise<TOutput> | TOutput;
}

export type ToolErrorCode =
  | 'TOOL_NOT_FOUND'
  | 'INVALID_ARGUMENTS'
  | 'TOOL_EXECUTION_ERROR'
  | 'APPROVAL_REJECTED'
  | 'TOOL_TIMEOUT'
  | 'SANDBOX_KILLED'
  | 'SANDBOX_POLICY_VIOLATION'
  | 'SANDBOX_OUTPUT_LIMIT';

export interface PendingToolApproval {
  approvalId?: string;
  step: number;
  toolCall: ToolCallRequest;
  remainingToolCalls: ToolCallRequest[];
}

export interface ApprovalResolution {
  approvalId: string;
  toolCallId: string;
  decision: 'approved' | 'rejected';
  decidedBy?: string;
  comment?: string;
}

/** 可区分联合类型：工具安全执行的 3 种互斥结局（对应 Mastra ExecuteToolOutcome） */
export type ExecuteToolOutcome<T = unknown> =
  | { status: 'success'; data: T }
  | { status: 'aborted' }
  | {
      status: 'error';
      code: ToolErrorCode;
      message: string;
      retryable: boolean;
      /** 仅用于系统脱敏日志的出错字段路径（不含原始敏感输入值） */
      issuePaths?: string[];
    };

// ==================== 3. 诊断报告契约（强制证据行号或缺失证据说明） ====================

export const EvidenceItemSchema = z.object({
  lineNumber: z.number().int().min(1),
  excerpt: z.string().min(1),
});

export const DiagnosticReportSchema = z
  .object({
    rootCause: z.string().min(1),
    evidence: z.array(EvidenceItemSchema).default([]),
    missingEvidenceReason: z.string().trim().min(1).optional(),
  })
  .superRefine((data, ctx) => {
    const hasEvidence = data.evidence.length > 0;
    const hasMissingReason = Boolean(data.missingEvidenceReason && data.missingEvidenceReason.length > 0);
    if (!hasEvidence && !hasMissingReason) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        path: ['evidence'],
        message: '诊断报告必须至少包含 1 条真实日志行号证据（evidence），或者提供非空的缺失证据说明（missingEvidenceReason）',
      });
    }
  });

export type DiagnosticReport = z.infer<typeof DiagnosticReportSchema>;

// ==================== 4. 引擎私有运行态（可信控制面）与权威终态 ====================

export interface BudgetConfig {
  /** 最大 LLM 推理步数 */
  maxSteps: number;
  /** 最大累计总 Token 预算（基于模型真实 usage 结算） */
  maxTotalTokens: number;
  /** 同一规范化工具调用（toolName + stableArgs）在单次 Run 内允许的最大次数，超出即熔断 */
  maxRepeatedToolCalls: number;
}

export type StopReason =
  | 'model_finished'
  | 'max_steps'
  | 'token_budget_exceeded'
  | 'repeated_tool_call_limit'
  | 'aborted'
  | 'authorization_denied'
  | 'approval_expired';

export type CompactionMode = 'sync' | 'async';

export interface CompactionState {
  compactedThroughMsgIndex: number;
  summary: string;
}

export interface StepTraceEntry {
  step: number;
  type: 'llm' | 'tool' | 'approval' | 'evidence_gate' | 'stop';
  detail: string;
  issuePaths?: string[];
}

export type LoopProgressEvent =
  | {
      type: 'step_started';
      step: number;
    }
  | {
      type: 'llm_finished';
      step: number;
      finishReason: ProviderFinishReason;
      toolCallCount: number;
      totalTokens: number;
    }
  | {
      type: 'tool_authorization';
      step: number;
      toolCallId: string;
      toolName: string;
      tenantId: string;
      subjectId: string;
      decision: PolicyEffect;
      matchedPolicyId?: string;
      reason: string;
    }
  | {
      type: 'tool_started';
      step: number;
      toolCallId: string;
      toolName: string;
    }
  | {
      type: 'tool_sandbox_started';
      step: number;
      toolCallId: string;
      toolName: string;
      backend: string;
      timeoutMs: number;
      maxMemoryMb: number;
      maxOutputBytes: number;
      fsMode: SandboxFsMode;
      allowChildProcess: boolean;
    }
  | {
      type: 'tool_sandbox_killed';
      step: number;
      toolCallId: string;
      toolName: string;
      backend: string;
      reason: SandboxKillReason;
      durationMs: number;
      killedProcessTree: boolean;
      exitCode: number | null;
      signal: string | null;
    }
  | {
      type: 'tool_sandbox_violation';
      step: number;
      toolCallId: string;
      toolName: string;
      backend: string;
      violation: string;
      detail: string;
      durationMs: number;
    }
  | {
      type: 'tool_sandbox_finished';
      step: number;
      toolCallId: string;
      toolName: string;
      backend: string;
      status: SandboxExecutionStatus;
      durationMs: number;
      outputBytes: number;
      exitCode: number | null;
      signal: string | null;
      killedProcessTree: boolean;
      errorCode?: ToolErrorCode;
    }
  | {
      type: 'tool_finished';
      step: number;
      toolCallId: string;
      toolName: string;
      status: 'success' | 'error' | 'aborted';
      errorCode?: ToolErrorCode;
    }
  | {
      type: 'evidence_gate';
      step: number;
      passed: boolean;
      detail: string;
    }
  | {
      type: 'retry_scheduled';
      step: number;
      target: 'llm' | 'tool';
      attempt: number;
      maxAttempts: number;
      delayMs: number;
      reason: string;
    }
  | {
      type: 'context_assembled';
      threadId?: string;
      historyTurnCount: number;
      recalledMemoryCount: number;
      estimatedTokens: number;
    }
  | {
      type: 'context_compaction_started';
      step: number;
      mode: CompactionMode;
      candidateMessageCount: number;
      estimatedTokens: number;
    }
  | {
      type: 'context_compacted';
      step: number;
      mode: CompactionMode;
      beforeMessageCount: number;
      afterMessageCount: number;
      beforeEstimatedTokens: number;
      afterEstimatedTokens: number;
      droppedGroupCount: number;
      summaryChars: number;
    }
  | {
      type: 'context_compaction_failed';
      step: number;
      mode: CompactionMode;
      reason: string;
    }
  | {
      type: 'memory_recalled';
      resourceId: string;
      threadId?: string;
      queryChars: number;
      hitCount: number;
      topScore: number;
    }
  | {
      type: 'memory_stored';
      memoryId: string;
      resourceId: string;
      threadId?: string;
      kind: MemoryKind;
      deduplicated: boolean;
    };

/** 模块 3：轻量级步骤书签（与 run_messages 表分离，实现 O(N) 增量持久执行） */
export interface LoopCheckpoint {
  step: number;
  /** 截至本步已提交的最后一条消息序号（1-based），崩溃恢复时按 seq <= lastMsgSeq 截取 */
  lastMsgSeq: number;
  usage: TokenUsage;
  observedLogLines: number[];
  callSignatureCounts: Record<string, number>;
  pendingApproval?: PendingToolApproval;
}

/** 模块 3：从持久化 Checkpoint 恢复执行循环的初始态 */
export interface LoopInitialState {
  stepCount: number;
  messages: Message[];
  usage: TokenUsage;
  observedLogLines: number[];
  callSignatureCounts: Record<string, number>;
  pendingApproval?: PendingToolApproval;
  approvalResolution?: ApprovalResolution;
}

/** 模块 3：单步完成后提交给持久化层的增量数据包 */
export interface StepCommitData {
  runId: string;
  step: number;
  /** 本步新追加的消息增量（含严格 1-based msgSeq），仅 append-only 写入 run_messages */
  newMessages: Array<{ msgSeq: number; message: Message }>;
  checkpoint: LoopCheckpoint;
}

export interface LoopState {
  runId: string;
  stepCount: number;
  usage: TokenUsage;
  callSignatureCounts: Map<string, number>;
  observedLogLines: Set<number>;
  trace: StepTraceEntry[];
}

export type LoopOutcome =
  | {
      status: 'completed';
      runId: string;
      stopReason: 'model_finished';
      report: DiagnosticReport;
      stepCount: number;
      usage: TokenUsage;
      observedLogLines: number[];
      trace: StepTraceEntry[];
    }
  | {
      status: 'stopped';
      runId: string;
      stopReason: Exclude<StopReason, 'model_finished'>;
      reasonDetail: string;
      stepCount: number;
      usage: TokenUsage;
      observedLogLines: number[];
      trace: StepTraceEntry[];
    }
  | {
      status: 'suspended';
      runId: string;
      suspendReason: 'tool_approval';
      pendingApproval: PendingToolApproval;
      stepCount: number;
      usage: TokenUsage;
      observedLogLines: number[];
      trace: StepTraceEntry[];
    };
