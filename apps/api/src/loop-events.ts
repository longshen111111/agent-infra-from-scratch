import type { LoopProgressEvent } from '@agent-infra/core';
import type { RunEventType } from './run-store.js';

export function mapLoopEvent(event: LoopProgressEvent): {
  type: RunEventType;
  payload: Record<string, unknown>;
} {
  switch (event.type) {
    case 'step_started':
      return { type: 'step.started', payload: { step: event.step } };
    case 'llm_finished':
      return {
        type: 'llm.finished',
        payload: {
          step: event.step,
          finishReason: event.finishReason,
          toolCallCount: event.toolCallCount,
          totalTokens: event.totalTokens,
        },
      };
    case 'retry_scheduled':
      return {
        type: 'retry.scheduled',
        payload: {
          step: event.step,
          target: event.target,
          attempt: event.attempt,
          maxAttempts: event.maxAttempts,
          delayMs: event.delayMs,
          reason: event.reason,
        },
      };
    case 'tool_authorization':
      return {
        type: 'tool.authorization',
        payload: {
          step: event.step,
          toolCallId: event.toolCallId,
          toolName: event.toolName,
          tenantId: event.tenantId,
          subjectId: event.subjectId,
          decision: event.decision,
          ...(event.matchedPolicyId !== undefined
            ? { matchedPolicyId: event.matchedPolicyId }
            : {}),
          reason: event.reason,
        },
      };
    case 'tool_started':
      return {
        type: 'tool.started',
        payload: {
          step: event.step,
          toolCallId: event.toolCallId,
          toolName: event.toolName,
        },
      };
    case 'tool_sandbox_started':
      return {
        type: 'tool.sandbox_started',
        payload: {
          step: event.step,
          toolCallId: event.toolCallId,
          toolName: event.toolName,
          backend: event.backend,
          timeoutMs: event.timeoutMs,
          maxMemoryMb: event.maxMemoryMb,
          maxOutputBytes: event.maxOutputBytes,
          fsMode: event.fsMode,
          allowChildProcess: event.allowChildProcess,
        },
      };
    case 'tool_sandbox_killed':
      return {
        type: 'tool.sandbox_killed',
        payload: {
          step: event.step,
          toolCallId: event.toolCallId,
          toolName: event.toolName,
          backend: event.backend,
          reason: event.reason,
          durationMs: event.durationMs,
          killedProcessTree: event.killedProcessTree,
          exitCode: event.exitCode,
          signal: event.signal,
        },
      };
    case 'tool_sandbox_violation':
      return {
        type: 'tool.sandbox_violation',
        payload: {
          step: event.step,
          toolCallId: event.toolCallId,
          toolName: event.toolName,
          backend: event.backend,
          violation: event.violation,
          detail: event.detail,
          durationMs: event.durationMs,
        },
      };
    case 'tool_sandbox_finished':
      return {
        type: 'tool.sandbox_finished',
        payload: {
          step: event.step,
          toolCallId: event.toolCallId,
          toolName: event.toolName,
          backend: event.backend,
          status: event.status,
          durationMs: event.durationMs,
          outputBytes: event.outputBytes,
          exitCode: event.exitCode,
          signal: event.signal,
          killedProcessTree: event.killedProcessTree,
          ...(event.errorCode ? { errorCode: event.errorCode } : {}),
        },
      };
    case 'tool_finished':
      return {
        type: 'tool.finished',
        payload: {
          step: event.step,
          toolCallId: event.toolCallId,
          toolName: event.toolName,
          status: event.status,
          ...(event.errorCode ? { errorCode: event.errorCode } : {}),
        },
      };
    case 'evidence_gate':
      return {
        type: 'evidence.gate',
        payload: {
          step: event.step,
          passed: event.passed,
          detail: event.detail,
        },
      };
    case 'context_assembled':
      return {
        type: 'context.assembled',
        payload: {
          ...(event.threadId !== undefined ? { threadId: event.threadId } : {}),
          historyTurnCount: event.historyTurnCount,
          recalledMemoryCount: event.recalledMemoryCount,
          estimatedTokens: event.estimatedTokens,
        },
      };
    case 'context_compaction_started':
      return {
        type: 'context.compaction_started',
        payload: {
          step: event.step,
          mode: event.mode,
          candidateMessageCount: event.candidateMessageCount,
          estimatedTokens: event.estimatedTokens,
        },
      };
    case 'context_compacted':
      return {
        type: 'context.compacted',
        payload: {
          step: event.step,
          mode: event.mode,
          beforeMessageCount: event.beforeMessageCount,
          afterMessageCount: event.afterMessageCount,
          beforeEstimatedTokens: event.beforeEstimatedTokens,
          afterEstimatedTokens: event.afterEstimatedTokens,
          droppedGroupCount: event.droppedGroupCount,
          summaryChars: event.summaryChars,
        },
      };
    case 'context_compaction_failed':
      return {
        type: 'context.compaction_failed',
        payload: {
          step: event.step,
          mode: event.mode,
          reason: event.reason,
        },
      };
    case 'memory_recalled':
      return {
        type: 'memory.recalled',
        payload: {
          resourceId: event.resourceId,
          ...(event.threadId !== undefined ? { threadId: event.threadId } : {}),
          queryChars: event.queryChars,
          hitCount: event.hitCount,
          topScore: event.topScore,
        },
      };
    case 'memory_stored':
      return {
        type: 'memory.stored',
        payload: {
          memoryId: event.memoryId,
          resourceId: event.resourceId,
          ...(event.threadId !== undefined ? { threadId: event.threadId } : {}),
          kind: event.kind,
          deduplicated: event.deduplicated,
        },
      };
  }
}
