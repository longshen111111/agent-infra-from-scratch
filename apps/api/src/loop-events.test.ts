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

describe('Module 7 API: mapLoopEvent context and memory event mappings', () => {
  it('maps context_assembled with optional threadId omitted when undefined', () => {
    const withoutThread = mapLoopEvent({
      type: 'context_assembled',
      historyTurnCount: 3,
      recalledMemoryCount: 2,
      estimatedTokens: 480,
    });
    expect(withoutThread).toEqual({
      type: 'context.assembled',
      payload: {
        historyTurnCount: 3,
        recalledMemoryCount: 2,
        estimatedTokens: 480,
      },
    });
    expect('threadId' in withoutThread.payload).toBe(false);

    const withThread = mapLoopEvent({
      type: 'context_assembled',
      threadId: 'thr_123',
      historyTurnCount: 4,
      recalledMemoryCount: 1,
      estimatedTokens: 612,
    });
    expect(withThread).toEqual({
      type: 'context.assembled',
      payload: {
        threadId: 'thr_123',
        historyTurnCount: 4,
        recalledMemoryCount: 1,
        estimatedTokens: 612,
      },
    });
  });

  it('maps context_compaction_started, context_compacted, and context_compaction_failed without leaking content', () => {
    const started = mapLoopEvent({
      type: 'context_compaction_started',
      step: 2,
      mode: 'async',
      candidateMessageCount: 10,
      estimatedTokens: 1500,
    });
    expect(started).toEqual({
      type: 'context.compaction_started',
      payload: {
        step: 2,
        mode: 'async',
        candidateMessageCount: 10,
        estimatedTokens: 1500,
      },
    });

    const compacted = mapLoopEvent({
      type: 'context_compacted',
      step: 3,
      mode: 'sync',
      beforeMessageCount: 14,
      afterMessageCount: 6,
      beforeEstimatedTokens: 2100,
      afterEstimatedTokens: 820,
      droppedGroupCount: 3,
      summaryChars: 320,
    });
    expect(compacted).toEqual({
      type: 'context.compacted',
      payload: {
        step: 3,
        mode: 'sync',
        beforeMessageCount: 14,
        afterMessageCount: 6,
        beforeEstimatedTokens: 2100,
        afterEstimatedTokens: 820,
        droppedGroupCount: 3,
        summaryChars: 320,
      },
    });
    expect('summary' in compacted.payload).toBe(false);
    expect('summaryText' in compacted.payload).toBe(false);

    const failed = mapLoopEvent({
      type: 'context_compaction_failed',
      step: 4,
      mode: 'async',
      reason: 'LLM context compactor returned an empty summary',
    });
    expect(failed).toEqual({
      type: 'context.compaction_failed',
      payload: {
        step: 4,
        mode: 'async',
        reason: 'LLM context compactor returned an empty summary',
      },
    });
  });

  it('maps memory_recalled and memory_stored with optional threadId and no raw memory content', () => {
    const recalledNoThread = mapLoopEvent({
      type: 'memory_recalled',
      resourceId: 'res_1',
      queryChars: 24,
      hitCount: 3,
      topScore: 0.87,
    });
    expect(recalledNoThread).toEqual({
      type: 'memory.recalled',
      payload: {
        resourceId: 'res_1',
        queryChars: 24,
        hitCount: 3,
        topScore: 0.87,
      },
    });
    expect('threadId' in recalledNoThread.payload).toBe(false);

    const recalledWithThread = mapLoopEvent({
      type: 'memory_recalled',
      resourceId: 'res_1',
      threadId: 'thr_1',
      queryChars: 42,
      hitCount: 2,
      topScore: 0.91,
    });
    expect(recalledWithThread).toEqual({
      type: 'memory.recalled',
      payload: {
        resourceId: 'res_1',
        threadId: 'thr_1',
        queryChars: 42,
        hitCount: 2,
        topScore: 0.91,
      },
    });

    const storedNoThread = mapLoopEvent({
      type: 'memory_stored',
      memoryId: 'mem_1',
      resourceId: 'res_1',
      kind: 'episodic',
      deduplicated: false,
    });
    expect(storedNoThread).toEqual({
      type: 'memory.stored',
      payload: {
        memoryId: 'mem_1',
        resourceId: 'res_1',
        kind: 'episodic',
        deduplicated: false,
      },
    });
    expect('threadId' in storedNoThread.payload).toBe(false);

    const storedExtra = {
      type: 'memory_stored',
      memoryId: 'mem_2',
      resourceId: 'res_1',
      threadId: 'thr_2',
      kind: 'summary',
      deduplicated: true,
      content: 'SECRET_MEMORY_BODY',
      summary: 'SECRET_SUMMARY_BODY',
    } as LoopProgressEvent;
    const storedMapped = mapLoopEvent(storedExtra);
    expect(storedMapped).toEqual({
      type: 'memory.stored',
      payload: {
        memoryId: 'mem_2',
        resourceId: 'res_1',
        threadId: 'thr_2',
        kind: 'summary',
        deduplicated: true,
      },
    });
    expect('content' in storedMapped.payload).toBe(false);
    expect('summary' in storedMapped.payload).toBe(false);
  });
});

describe('Module 8 API: mapLoopEvent tool_authorization mapping', () => {
  it('maps tool_authorization with and without matchedPolicyId and strips raw args or credentials', () => {
    const defaultDeny = mapLoopEvent({
      type: 'tool_authorization',
      step: 1,
      toolCallId: 'tc_1',
      toolName: 'delete_db',
      tenantId: 'tenant-a',
      subjectId: 'alice',
      decision: 'deny',
      reason: 'No matching allow policy for tool "delete_db" (default deny)',
    });
    expect(defaultDeny).toEqual({
      type: 'tool.authorization',
      payload: {
        step: 1,
        toolCallId: 'tc_1',
        toolName: 'delete_db',
        tenantId: 'tenant-a',
        subjectId: 'alice',
        decision: 'deny',
        reason: 'No matching allow policy for tool "delete_db" (default deny)',
      },
    });
    expect('matchedPolicyId' in defaultDeny.payload).toBe(false);

    const matchedExtra = {
      type: 'tool_authorization',
      step: 2,
      toolCallId: 'tc_2',
      toolName: 'deploy_service',
      tenantId: 'tenant-a',
      subjectId: 'alice',
      decision: 'require_approval',
      matchedPolicyId: 'pol_1',
      reason: 'Approval required by policy "pol_1" (deploy gate) for tool "deploy_service"',
      args: { secretToken: 'RAW_SECRET' },
      credentialId: 'key_raw_123',
      apiKey: 'ak_raw_456',
      token: 'jwt_raw_789',
    } as LoopProgressEvent;

    const mapped = mapLoopEvent(matchedExtra);
    expect(mapped).toEqual({
      type: 'tool.authorization',
      payload: {
        step: 2,
        toolCallId: 'tc_2',
        toolName: 'deploy_service',
        tenantId: 'tenant-a',
        subjectId: 'alice',
        decision: 'require_approval',
        matchedPolicyId: 'pol_1',
        reason: 'Approval required by policy "pol_1" (deploy gate) for tool "deploy_service"',
      },
    });
    expect('args' in mapped.payload).toBe(false);
    expect('credentialId' in mapped.payload).toBe(false);
    expect('apiKey' in mapped.payload).toBe(false);
    expect('token' in mapped.payload).toBe(false);
  });
});
