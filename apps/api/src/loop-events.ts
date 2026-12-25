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
    case 'tool_started':
      return {
        type: 'tool.started',
        payload: {
          step: event.step,
          toolCallId: event.toolCallId,
          toolName: event.toolName,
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
  }
}
