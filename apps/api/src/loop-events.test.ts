import { describe, expect, it } from 'vitest';
import type { LoopProgressEvent } from '@agent-infra/core';
import { mapLoopEvent } from './loop-events.js';

describe('Module 6 API: mapLoopEvent sandbox event mappings', () => {
  it('maps tool_sandbox_started to tool.sandbox_started with exact payload fields', () => {
    const event: LoopProgressEvent = {
      type: 'tool_sandbox_started',
      step: 2,
      toolCallId: 'call_1',
      toolName: 'read_logs',
      backend: 'process',
      timeoutMs: 5000,
      maxMemoryMb: 128,
      maxOutputBytes: 262_144,
      fsMode: 'readonly_workspace',
      allowChildProcess: false,
    };

    expect(mapLoopEvent(event)).toEqual({
      type: 'tool.sandbox_started',
      payload: {
        step: 2,
        toolCallId: 'call_1',
        toolName: 'read_logs',
        backend: 'process',
        timeoutMs: 5000,
        maxMemoryMb: 128,
        maxOutputBytes: 262_144,
        fsMode: 'readonly_workspace',
        allowChildProcess: false,
      },
    });
  });

  it('maps tool_sandbox_killed to tool.sandbox_killed with exact payload fields', () => {
    const event: LoopProgressEvent = {
      type: 'tool_sandbox_killed',
      step: 3,
      toolCallId: 'call_2',
      toolName: 'spin_tool',
      backend: 'process',
      reason: 'timeout',
      durationMs: 502,
      killedProcessTree: true,
      exitCode: null,
      signal: 'SIGKILL',
    };

    expect(mapLoopEvent(event)).toEqual({
      type: 'tool.sandbox_killed',
      payload: {
        step: 3,
        toolCallId: 'call_2',
        toolName: 'spin_tool',
        backend: 'process',
        reason: 'timeout',
        durationMs: 502,
        killedProcessTree: true,
        exitCode: null,
        signal: 'SIGKILL',
      },
    });
  });

  it('maps tool_sandbox_violation to tool.sandbox_violation with exact payload fields', () => {
    const event: LoopProgressEvent = {
      type: 'tool_sandbox_violation',
      step: 4,
      toolCallId: 'call_3',
      toolName: 'fs_probe',
      backend: 'process',
      violation: 'PATH_TRAVERSAL',
      detail: 'Path escapes sandbox workspace',
      durationMs: 38,
    };

    expect(mapLoopEvent(event)).toEqual({
      type: 'tool.sandbox_violation',
      payload: {
        step: 4,
        toolCallId: 'call_3',
        toolName: 'fs_probe',
        backend: 'process',
        violation: 'PATH_TRAVERSAL',
        detail: 'Path escapes sandbox workspace',
        durationMs: 38,
      },
    });
  });

  it('maps tool_sandbox_finished to tool.sandbox_finished both without and with errorCode', () => {
    const okEvent: LoopProgressEvent = {
      type: 'tool_sandbox_finished',
      step: 1,
      toolCallId: 'call_4',
      toolName: 'read_logs',
      backend: 'process',
      status: 'success',
      durationMs: 42,
      outputBytes: 128,
      exitCode: 0,
      signal: null,
      killedProcessTree: false,
    };

    const okMapped = mapLoopEvent(okEvent);
    expect(okMapped).toEqual({
      type: 'tool.sandbox_finished',
      payload: {
        step: 1,
        toolCallId: 'call_4',
        toolName: 'read_logs',
        backend: 'process',
        status: 'success',
        durationMs: 42,
        outputBytes: 128,
        exitCode: 0,
        signal: null,
        killedProcessTree: false,
      },
    });
    expect('errorCode' in okMapped.payload).toBe(false);

    const errEvent: LoopProgressEvent = {
      type: 'tool_sandbox_finished',
      step: 5,
      toolCallId: 'call_5',
      toolName: 'noisy_tool',
      backend: 'process',
      status: 'output_limit',
      durationMs: 91,
      outputBytes: 262_200,
      exitCode: null,
      signal: 'SIGKILL',
      killedProcessTree: true,
      errorCode: 'SANDBOX_OUTPUT_LIMIT',
    };

    expect(mapLoopEvent(errEvent)).toEqual({
      type: 'tool.sandbox_finished',
      payload: {
        step: 5,
        toolCallId: 'call_5',
        toolName: 'noisy_tool',
        backend: 'process',
        status: 'output_limit',
        durationMs: 91,
        outputBytes: 262_200,
        exitCode: null,
        signal: 'SIGKILL',
        killedProcessTree: true,
        errorCode: 'SANDBOX_OUTPUT_LIMIT',
      },
    });
  });
});
