import { describe, expect, it, vi } from 'vitest';
import {
  CONTEXT_SUMMARY_PREFIX,
  LlmContextCompactor,
  RECALLED_MEMORIES_HEADER,
  THREAD_SUMMARY_HEADER,
  buildSystemPromptWithContext,
  estimateMessageTokens,
  groupMessagesAtomically,
  prepareModelContext,
  truncateToolMessageContent,
  type ContextCompactor,
} from './context-manager.js';
import { ScriptedMockModel } from './mock-model.js';
import type { LanguageModel, Message, TokenUsage } from './types.js';

function makeUsage(total: number): TokenUsage {
  const input = Math.floor(total * 0.7);
  return { inputTokens: input, outputTokens: total - input, totalTokens: total };
}

function assertAtomicToolPairing(messages: readonly Message[]): void {
  const pendingToolCallIds = new Set<string>();
  for (const msg of messages) {
    if (msg.role === 'assistant' && msg.toolCalls && msg.toolCalls.length > 0) {
      expect(pendingToolCallIds.size).toBe(0);
      for (const tc of msg.toolCalls) {
        pendingToolCallIds.add(tc.id);
      }
      continue;
    }
    if (msg.role === 'tool') {
      expect(pendingToolCallIds.has(msg.toolCallId)).toBe(true);
      pendingToolCallIds.delete(msg.toolCallId);
      continue;
    }
    expect(pendingToolCallIds.size).toBe(0);
  }
  expect(pendingToolCallIds.size).toBe(0);
}

describe('groupMessagesAtomically', () => {
  it('keeps assistant(toolCalls) paired with all following tool messages and leaves other roles separate', () => {
    const input: Message[] = [
      { role: 'system', content: 'sys' },
      { role: 'user', content: 'u1' },
      {
        role: 'assistant',
        toolCalls: [
          { id: 'c1', name: 'read_logs', arguments: { path: 'a.log' } },
          { id: 'c2', name: 'read_logs', arguments: { path: 'b.log' } },
        ],
      },
      { role: 'tool', toolCallId: 'c1', toolName: 'read_logs', content: 'line1' },
      { role: 'tool', toolCallId: 'c2', toolName: 'read_logs', content: 'line2' },
      { role: 'assistant', content: 'done' },
      { role: 'user', content: 'u2' },
    ];

    const groups = groupMessagesAtomically(input);
    expect(groups).toHaveLength(5);
    expect(groups[0]).toEqual([input[0]]);
    expect(groups[1]).toEqual([input[1]]);
    expect(groups[2]).toEqual([input[2], input[3], input[4]]);
    expect(groups[3]).toEqual([input[5]]);
    expect(groups[4]).toEqual([input[6]]);

    groups[2]![0] = { role: 'assistant', content: 'mutated' };
    expect(input[2]).toEqual({
      role: 'assistant',
      toolCalls: [
        { id: 'c1', name: 'read_logs', arguments: { path: 'a.log' } },
        { id: 'c2', name: 'read_logs', arguments: { path: 'b.log' } },
      ],
    });
  });
});

describe('truncateToolMessageContent', () => {
  it('rejects non-positive or non-integer maxChars', () => {
    expect(() => truncateToolMessageContent('abc', 0)).toThrow();
    expect(() => truncateToolMessageContent('abc', -5)).toThrow();
    expect(() => truncateToolMessageContent('abc', 1.5)).toThrow();
  });

  it('keeps content intact when within maxChars and truncates head/tail with marker when exceeding', () => {
    expect(truncateToolMessageContent('short', 10)).toEqual({
      content: 'short',
      truncated: false,
    });

    const original = `HEAD_${'x'.repeat(200)}_TAIL`;
    const result = truncateToolMessageContent(original, 80);
    expect(result.truncated).toBe(true);
    expect(result.content.startsWith('HEAD_')).toBe(true);
    expect(result.content.endsWith('_TAIL')).toBe(true);
    expect(result.content).toContain(`\n...[TRUNCATED: original=${original.length} chars]...\n`);
    expect(result.content.length).toBe(80);
  });

  it('handles very small maxChars without crashing', () => {
    const original = 'abcdefghij1234567890';
    const result = truncateToolMessageContent(original, 8);
    expect(result.truncated).toBe(true);
    expect(result.content).toContain(`...[TRUNCATED: original=${original.length} chars]...`);
  });
});

describe('estimateMessageTokens & buildSystemPromptWithContext', () => {
  it('estimates tokens based on utf8 bytes ceil/4 + 4 including tool metadata', () => {
    const msg: Message = { role: 'user', content: '你好' };
    const expectedBytes = Buffer.byteLength('user\n你好', 'utf8');
    expect(estimateMessageTokens(msg)).toBe(Math.ceil(expectedBytes / 4) + 4);

    const toolMsg: Message = {
      role: 'tool',
      toolCallId: 'call_123',
      toolName: 'read_logs',
      content: 'ok',
    };
    const toolBytes = Buffer.byteLength('tool\ncall_123\nread_logs\nok', 'utf8');
    expect(estimateMessageTokens(toolMsg)).toBe(Math.ceil(toolBytes / 4) + 4);
  });

  it('assembles thread summary and recalled memories using exact PRD headers', () => {
    expect(buildSystemPromptWithContext({ baseSystemPrompt: 'BASE' })).toBe('BASE');

    const built = buildSystemPromptWithContext({
      baseSystemPrompt: 'BASE',
      threadSummary: 'Prior summary text',
      recalledMemories: [
        {
          memoryId: 'mem_1',
          resourceId: 'res_1',
          kind: 'episodic',
          content: 'DB pool exhausted on Tuesday',
          score: 0.8764,
          createdAt: '2026-12-26T00:00:00.000Z',
        },
      ],
    });
    expect(built).toContain('BASE');
    expect(built).toContain(`${THREAD_SUMMARY_HEADER}Prior summary text`);
    expect(built).toContain(
      `${RECALLED_MEMORIES_HEADER}1. [episodic] (score=0.876, id=mem_1) DB pool exhausted on Tuesday`,
    );
  });
});

describe('LlmContextCompactor', () => {
  it('retries retryable 429/503 errors via withRetry and returns trimmed summary + usage', async () => {
    const retryEvents: number[] = [];
    const usage = makeUsage(90);
    let calls = 0;
    const model: LanguageModel = {
      async generate() {
        calls += 1;
        if (calls === 1) {
          throw Object.assign(new Error('rate limited'), { statusCode: 429 });
        }
        if (calls === 2) {
          throw Object.assign(new Error('service unavailable'), { statusCode: 503 });
        }
        return { text: '  Compacted summary  ', finishReason: 'stop', usage };
      },
    };

    const compactor = new LlmContextCompactor({
      model,
      retryPolicy: { maxAttempts: 3, baseDelayMs: 1, maxDelayMs: 5, jitterRatio: 0 },
      onRetry: info => {
        retryEvents.push(info.attempt);
      },
    });

    const out = await compactor.compact({
      droppedMessages: [{ role: 'user', content: 'hello' }],
      maxSummaryChars: 400,
    });

    expect(calls).toBe(3);
    expect(retryEvents).toEqual([1, 2]);
    expect(out).toEqual({ summary: 'Compacted summary', usage });
  });

  it('aborts promptly when AbortSignal is triggered', async () => {
    const controller = new AbortController();
    const model: LanguageModel = {
      async generate({ abortSignal }) {
        controller.abort();
        if (abortSignal?.aborted) {
          const err = new Error('aborted');
          err.name = 'AbortError';
          throw err;
        }
        throw Object.assign(new Error('rate limited'), { statusCode: 429 });
      },
    };

    const compactor = new LlmContextCompactor({
      model,
      retryPolicy: { maxAttempts: 3, baseDelayMs: 5000, maxDelayMs: 5000, jitterRatio: 0 },
    });

    await expect(
      compactor.compact({
        droppedMessages: [{ role: 'user', content: 'hello' }],
        maxSummaryChars: 200,
        abortSignal: controller.signal,
      }),
    ).rejects.toMatchObject({ name: 'AbortError' });
  });

  it('fails closed with exact error message when LLM returns empty summary', async () => {
    const model = new ScriptedMockModel([
      { text: '   \n\t  ', finishReason: 'stop', usage: makeUsage(15) },
    ]);
    const compactor = new LlmContextCompactor({ model });

    await expect(
      compactor.compact({
        droppedMessages: [{ role: 'user', content: 'hello' }],
        maxSummaryChars: 200,
      }),
    ).rejects.toThrow('LLM context compactor returned an empty summary');
  });
});

describe('prepareModelContext', () => {
  it('truncates only historical role=tool messages without mutating inputs or non-tool messages', async () => {
    const longTool = `TOOL_HEAD_${'t'.repeat(300)}_TOOL_TAIL`;
    const longUser = `USER_${'u'.repeat(300)}`;
    const longAssistant = `ASST_${'a'.repeat(300)}`;
    const lastTool = `LAST_${'l'.repeat(300)}`;
    const messages: Message[] = [
      { role: 'system', content: 'sys' },
      { role: 'user', content: longUser },
      { role: 'assistant', content: longAssistant },
      { role: 'assistant', toolCalls: [{ id: 'c1', name: 'read_logs', arguments: {} }] },
      { role: 'tool', toolCallId: 'c1', toolName: 'read_logs', content: longTool },
      { role: 'assistant', toolCalls: [{ id: 'c2', name: 'read_logs', arguments: {} }] },
      { role: 'tool', toolCallId: 'c2', toolName: 'read_logs', content: lastTool },
    ];

    const compactSpy = vi.fn<ContextCompactor['compact']>();
    const result = await prepareModelContext({
      messages,
      policy: {
        maxContextTokens: 5000,
        maxToolMessageChars: 120,
        preserveRecentGroups: 2,
      },
      compactor: { compact: compactSpy },
    });

    expect(result.compacted).toBe(false);
    expect(result.truncatedToolMessageCount).toBe(1);
    expect(compactSpy).not.toHaveBeenCalled();

    expect((messages[4] as { content: string }).content).toBe(longTool);
    expect((result.messages[1] as { content: string }).content).toBe(longUser);
    expect((result.messages[2] as { content: string }).content).toBe(longAssistant);
    const projectedOldTool = (result.messages[4] as { content: string }).content;
    expect(projectedOldTool.length).toBe(120);
    expect(projectedOldTool).toContain('...[TRUNCATED: original=');
    expect((result.messages[6] as { content: string }).content).toBe(lastTool);
    assertAtomicToolPairing(result.messages);
  });

  it('compacts oldest atomic groups via LLM, advances watermark, skips redundant calls, and compacts incrementally', async () => {
    const compactCalls: Array<{ existingSummary?: string; droppedCount: number }> = [];
    const model = new ScriptedMockModel([
      { text: 'Summary v1: checked first logs', finishReason: 'stop', usage: makeUsage(40) },
      { text: 'Summary v2: folded middle findings', finishReason: 'stop', usage: makeUsage(55) },
    ]);
    const rawCompactor = new LlmContextCompactor({ model });
    const compactor: ContextCompactor = {
      async compact(input) {
        compactCalls.push({
          existingSummary: input.existingSummary,
          droppedCount: input.droppedMessages.length,
        });
        return rawCompactor.compact(input);
      },
    };

    const messages: Message[] = [
      { role: 'system', content: 'System prompt' },
      { role: 'user', content: `initial question ${'q'.repeat(120)}` },
      {
        role: 'assistant',
        toolCalls: [{ id: 'c1', name: 'read_logs', arguments: { file: 'a.log' } }],
      },
      {
        role: 'tool',
        toolCallId: 'c1',
        toolName: 'read_logs',
        content: `error log payload ${'e'.repeat(180)}`,
      },
      { role: 'assistant', content: `analysis step 1 ${'s'.repeat(120)}` },
      { role: 'user', content: `follow up ${'f'.repeat(80)}` },
    ];

    const first = await prepareModelContext({
      messages,
      policy: { maxContextTokens: 180, preserveRecentGroups: 2, maxSummaryChars: 400 },
      compactor,
    });

    expect(first.compacted).toBe(true);
    expect(first.compactionMode).toBe('sync');
    expect(first.compactionUsage).toEqual(makeUsage(40));
    expect(first.droppedGroupCount).toBeGreaterThanOrEqual(1);
    expect(first.compactionState?.compactedThroughMsgIndex).toBeGreaterThan(1);
    expect(first.messages[0]).toEqual({ role: 'system', content: 'System prompt' });
    expect(first.messages[1]).toEqual({
      role: 'system',
      content: `${CONTEXT_SUMMARY_PREFIX}Summary v1: checked first logs`,
    });
    expect(compactCalls).toHaveLength(1);
    expect(compactCalls[0]?.existingSummary).toBeUndefined();
    assertAtomicToolPairing(first.messages);

    const noOp = await prepareModelContext({
      messages,
      policy: { maxContextTokens: 180, preserveRecentGroups: 2, maxSummaryChars: 400 },
      compactor,
      compactionState: first.compactionState,
    });

    expect(noOp.compacted).toBe(false);
    expect(noOp.compactionState).toEqual(first.compactionState);
    expect(compactCalls).toHaveLength(1);
    assertAtomicToolPairing(noOp.messages);

    const grownMessages: Message[] = [
      ...messages,
      {
        role: 'assistant',
        toolCalls: [{ id: 'c2', name: 'read_logs', arguments: { file: 'b.log' } }],
      },
      {
        role: 'tool',
        toolCallId: 'c2',
        toolName: 'read_logs',
        content: `second error log ${'x'.repeat(240)}`,
      },
      { role: 'assistant', content: `analysis step 2 ${'y'.repeat(120)}` },
      { role: 'user', content: `final question ${'z'.repeat(80)}` },
    ];

    const second = await prepareModelContext({
      messages: grownMessages,
      policy: { maxContextTokens: 180, preserveRecentGroups: 2, maxSummaryChars: 400 },
      compactor,
      compactionState: first.compactionState,
    });

    expect(second.compacted).toBe(true);
    expect(second.compactionUsage).toEqual(makeUsage(55));
    expect(second.compactionState!.compactedThroughMsgIndex).toBeGreaterThan(
      first.compactionState!.compactedThroughMsgIndex,
    );
    expect(compactCalls).toHaveLength(2);
    expect(compactCalls[1]?.existingSummary).toBe('Summary v1: checked first logs');
    expect(second.messages[1]).toEqual({
      role: 'system',
      content: `${CONTEXT_SUMMARY_PREFIX}Summary v2: folded middle findings`,
    });
    assertAtomicToolPairing(second.messages);
  });

  it('does not invoke compactor when active groups do not exceed preserveRecentGroups', async () => {
    const compactSpy = vi.fn<ContextCompactor['compact']>();
    const messages: Message[] = [
      { role: 'system', content: 'sys' },
      { role: 'user', content: 'x'.repeat(500) },
      { role: 'assistant', content: 'y'.repeat(500) },
    ];

    const result = await prepareModelContext({
      messages,
      policy: { maxContextTokens: 50, preserveRecentGroups: 2 },
      compactor: { compact: compactSpy },
    });

    expect(result.compacted).toBe(false);
    expect(compactSpy).not.toHaveBeenCalled();
    expect(result.messages).toHaveLength(3);
  });

  it('validates ContextPolicy constraints eagerly', async () => {
    const compactor: ContextCompactor = {
      async compact() {
        return { summary: 'ok' };
      },
    };
    const messages: Message[] = [{ role: 'user', content: 'hi' }];

    await expect(
      prepareModelContext({
        messages,
        policy: { maxContextTokens: 0 },
        compactor,
      }),
    ).rejects.toThrow();

    await expect(
      prepareModelContext({
        messages,
        policy: { maxContextTokens: 100, asyncTriggerRatio: 1 },
        compactor,
      }),
    ).rejects.toThrow();
  });
});
