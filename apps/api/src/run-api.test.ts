import type { AddressInfo } from 'node:net';
import type { Server } from 'node:http';
import { afterEach, describe, expect, it } from 'vitest';
import { z } from 'zod';
import {
  ScriptedMockModel,
  type LanguageModel,
  type ToolDefinition,
} from '@agent-infra/core';
import {
  InvalidRunTransitionError,
  assertValidTransition,
} from './state-machine.js';
import { InMemoryRunStore, type RunEvent } from './run-store.js';
import { RunManager } from './run-manager.js';
import { createRunServer } from './server.js';

interface ParsedSseFrame {
  id: number;
  event: string;
  data: RunEvent;
}

function createDeferred<T = void>() {
  let resolve!: (value: T | PromiseLike<T>) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

async function startServer(server: Server): Promise<string> {
  await new Promise<void>(resolve => {
    server.listen(0, '127.0.0.1', () => resolve());
  });
  const addr = server.address() as AddressInfo;
  return `http://127.0.0.1:${addr.port}`;
}

async function stopServer(server: Server): Promise<void> {
  await new Promise<void>(resolve => {
    server.close(() => resolve());
  });
}

function parseSseBlock(block: string): ParsedSseFrame | null {
  const lines = block.split('\n').filter(line => line.length > 0 && !line.startsWith(':'));
  if (lines.length === 0) return null;

  let id = 0;
  let event = '';
  let dataRaw = '';
  for (const line of lines) {
    if (line.startsWith('id:')) {
      id = Number.parseInt(line.slice(3).trim(), 10);
    } else if (line.startsWith('event:')) {
      event = line.slice(6).trim();
    } else if (line.startsWith('data:')) {
      dataRaw += line.slice(5).trim();
    }
  }
  if (!dataRaw) return null;
  return { id, event, data: JSON.parse(dataRaw) as RunEvent };
}

async function collectSseEvents(
  url: string,
  options?: {
    headers?: Record<string, string>;
    stopAfterCount?: number;
  },
): Promise<ParsedSseFrame[]> {
  const controller = new AbortController();
  const res = await fetch(url, {
    headers: options?.headers,
    signal: controller.signal,
  });
  expect(res.status).toBe(200);
  expect(res.headers.get('content-type')).toContain('text/event-stream');

  const reader = res.body!.getReader();
  const decoder = new TextDecoder();
  const frames: ParsedSseFrame[] = [];
  let buffer = '';

  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });

      let sepIndex = buffer.indexOf('\n\n');
      while (sepIndex !== -1) {
        const rawBlock = buffer.slice(0, sepIndex);
        buffer = buffer.slice(sepIndex + 2);
        const frame = parseSseBlock(rawBlock);
        if (frame) {
          frames.push(frame);
          if (options?.stopAfterCount && frames.length >= options.stopAfterCount) {
            controller.abort();
            return frames;
          }
        }
        sepIndex = buffer.indexOf('\n\n');
      }
    }
  } catch (err) {
    if (!(err instanceof Error && err.name === 'AbortError')) {
      throw err;
    }
  } finally {
    reader.releaseLock();
  }

  return frames;
}

async function waitForCondition(
  predicate: () => boolean | Promise<boolean>,
  timeoutMs = 3000,
  intervalMs = 15,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise(r => setTimeout(r, intervalMs));
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for condition`);
}

function createReadLogsTool(gate?: Promise<void>): ToolDefinition {
  return {
    name: 'read_logs',
    description: 'Read log lines by keyword',
    inputSchema: z.object({ keyword: z.string().min(1) }),
    execute: async ({ keyword }, ctx) => {
      if (gate) {
        await Promise.race([
          gate,
          new Promise<void>((_, reject) => {
            if (ctx.abortSignal?.aborted) {
              reject(new Error('Aborted'));
              return;
            }
            ctx.abortSignal?.addEventListener('abort', () => reject(new Error('Aborted')), {
              once: true,
            });
          }),
        ]);
      }
      ctx.recordObservedLogLines([42, 43]);
      return {
        keyword,
        lines: [
          { lineNumber: 42, text: 'ERROR db pool exhausted' },
          { lineNumber: 43, text: 'WARN retrying connection' },
        ],
      };
    },
  };
}

function createTwoStepDiagnosticModel(): LanguageModel {
  return new ScriptedMockModel([
    {
      finishReason: 'tool_calls',
      toolCalls: [{ id: 'tc_1', name: 'read_logs', arguments: { keyword: 'ERROR' } }],
      usage: { inputTokens: 120, outputTokens: 30, totalTokens: 150 },
    },
    {
      finishReason: 'stop',
      text: JSON.stringify({
        rootCause: 'Database connection pool exhausted',
        evidence: [{ lineNumber: 42, excerpt: 'ERROR db pool exhausted' }],
      }),
      usage: { inputTokens: 200, outputTokens: 60, totalTokens: 260 },
    },
  ]);
}

describe('Module 2: Async Run API, State Machine & SSE Progress Stream', () => {
  const openServers: Server[] = [];

  afterEach(async () => {
    while (openServers.length > 0) {
      const srv = openServers.pop()!;
      await stopServer(srv);
    }
  });

  it('enforces Run state machine transitions and rejects illegal overwrites', () => {
    expect(() => assertValidTransition('r1', 'queued', 'running')).not.toThrow();
    expect(() => assertValidTransition('r1', 'queued', 'cancelled')).not.toThrow();
    expect(() => assertValidTransition('r1', 'running', 'cancelling')).not.toThrow();
    expect(() => assertValidTransition('r1', 'cancelling', 'cancelled')).not.toThrow();

    expect(() => assertValidTransition('r1', 'completed', 'cancelled')).toThrow(
      InvalidRunTransitionError,
    );
    expect(() => assertValidTransition('r1', 'failed', 'running')).toThrow(
      InvalidRunTransitionError,
    );
    expect(() => assertValidTransition('r1', 'queued', 'completed')).toThrow(
      InvalidRunTransitionError,
    );
  });

  it('returns 202 Accepted immediately without waiting for execution loop completion', async () => {
    const toolGate = createDeferred<void>();
    const store = new InMemoryRunStore();
    const manager = new RunManager({
      store,
      createModel: () => createTwoStepDiagnosticModel(),
      createTools: () => [createReadLogsTool(toolGate.promise)],
    });
    const server = createRunServer({ store, manager, heartbeatMs: 0 });
    openServers.push(server);
    const baseUrl = await startServer(server);

    const submitRes = await fetch(`${baseUrl}/runs`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'Diagnose DB timeout' }),
    });

    expect(submitRes.status).toBe(202);
    const submitted = (await submitRes.json()) as { runId: string; status: string };
    expect(submitted.runId).toMatch(/^run_/);
    expect(submitted.status).toBe('queued');

    // 任务此时应仍在运行中（卡在 toolGate 上），说明 202 没有等待执行完成
    await waitForCondition(async () => (await store.getRun(submitted.runId))?.status === 'running');
    const midRes = await fetch(`${baseUrl}/runs/${submitted.runId}`);
    const midRun = (await midRes.json()) as { status: string };
    expect(midRun.status).toBe('running');

    // 放行工具后正常完成
    toolGate.resolve();
    await waitForCondition(async () => (await store.getRun(submitted.runId))?.status === 'completed');
    expect(manager.getActiveControllerCount()).toBe(0);
  });

  it('streams ordered SSE events with monotonic seq, auto-closes on terminal, and leaks zero listeners', async () => {
    const store = new InMemoryRunStore();
    const manager = new RunManager({
      store,
      createModel: () => createTwoStepDiagnosticModel(),
      createTools: () => [createReadLogsTool()],
    });
    const server = createRunServer({ store, manager, heartbeatMs: 0 });
    openServers.push(server);
    const baseUrl = await startServer(server);

    const submitRes = await fetch(`${baseUrl}/runs`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'Diagnose DB timeout' }),
    });
    const { runId } = (await submitRes.json()) as { runId: string };

    const frames = await collectSseEvents(`${baseUrl}/runs/${runId}/events`);
    const seqs = frames.map(f => f.id);
    const types = frames.map(f => f.event);

    // seq 从 1 开始严格连续递增，无跳号、无重复
    expect(seqs).toEqual(Array.from({ length: frames.length }, (_, idx) => idx + 1));
    expect(types[0]).toBe('run.queued');
    expect(types).toContain('run.started');
    expect(types).toContain('tool.started');
    expect(types).toContain('tool.finished');
    expect(types).toContain('evidence.gate');
    expect(types[types.length - 1]).toBe('run.completed');

    // 终态自动关闭后，EventBus 监听器与 AbortController 均应彻底清零
    expect(store.getListenerCount(runId)).toBe(0);
    expect(manager.getActiveControllerCount()).toBe(0);
  });

  it('resumes SSE from Last-Event-ID after mid-run disconnect with zero missing and zero duplicate events', async () => {
    const toolGate = createDeferred<void>();
    const store = new InMemoryRunStore();
    const manager = new RunManager({
      store,
      createModel: () => createTwoStepDiagnosticModel(),
      createTools: () => [createReadLogsTool(toolGate.promise)],
    });
    const server = createRunServer({ store, manager, heartbeatMs: 0 });
    openServers.push(server);
    const baseUrl = await startServer(server);

    const submitRes = await fetch(`${baseUrl}/runs`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'Diagnose DB timeout' }),
    });
    const { runId } = (await submitRes.json()) as { runId: string };

    // 第 1 段连接：读取前 4 个事件后主动断开模拟断网
    const part1 = await collectSseEvents(`${baseUrl}/runs/${runId}/events`, {
      stopAfterCount: 4,
    });
    expect(part1.map(f => f.id)).toEqual([1, 2, 3, 4]);

    // 断开后服务端应立即清理监听器，防止内存泄漏
    await waitForCondition(() => store.getListenerCount(runId) === 0);

    // 断线期间放行工具，让后台继续产生后续事件直到完成
    toolGate.resolve();
    await waitForCondition(async () => (await store.getRun(runId))?.status === 'completed');

    // 第 2 段连接：携带 Last-Event-ID: 4 续传
    const part2 = await collectSseEvents(`${baseUrl}/runs/${runId}/events`, {
      headers: { 'Last-Event-ID': '4' },
    });

    const combined = [...part1, ...part2];
    const combinedSeqs = combined.map(f => f.id);
    expect(combinedSeqs).toEqual(
      Array.from({ length: combined.length }, (_, idx) => idx + 1),
    );
    expect(combined[combined.length - 1]?.event).toBe('run.completed');
    expect(store.getListenerCount(runId)).toBe(0);
  });

  it('deduplicates events arriving during async EventLog replay via liveBuffer without gaps or duplicates', async () => {
    const replayGate = createDeferred<void>();
    let replayHookTriggered = false;

    const store = new InMemoryRunStore({
      onBeforeListEvents: async () => {
        if (!replayHookTriggered) {
          replayHookTriggered = true;
          await replayGate.promise;
        }
      },
    });

    const runId = 'run_replay_overlap';
    const now = new Date().toISOString();
    await store.createRunWithEvent({
      runId,
      status: 'running',
      userPrompt: 'test overlap',
      createdAt: now,
      updatedAt: now,
    });
    // 断线前客户端已收到 seq 1..2；账本里已有 1..3
    await store.appendEvent(runId, 'run.started');
    await store.appendEvent(runId, 'step.started', { step: 1 });

    const manager = new RunManager({
      store,
      executor: async () => {
        throw new Error('not used');
      },
    });
    const server = createRunServer({ store, manager, heartbeatMs: 0 });
    openServers.push(server);
    const baseUrl = await startServer(server);

    // 客户端携带 afterSeq=2 发起重连；此时服务端已完成 subscribe，正卡在 listEventsAfter 异步读取上
    const ssePromise = collectSseEvents(`${baseUrl}/runs/${runId}/events?afterSeq=2`);
    await waitForCondition(() => store.getListenerCount(runId) === 1);

    // 在账本查询尚未返回前，后台继续写入 seq 4 与 seq 5（它们会同时进入 liveBuffer 和稍后返回的 history）
    await store.appendEvent(runId, 'llm.finished', { step: 1 });
    await store.appendEvent(runId, 'run.completed', { status: 'completed' });

    // 放行账本读取
    replayGate.resolve();

    const frames = await ssePromise;
    // 即使 seq 4、5 同时出现在 history 和 liveBuffer 中，客户端也必须严格收到 [3, 4, 5] 且无重复
    expect(frames.map(f => f.id)).toEqual([3, 4, 5]);
    expect(frames.map(f => f.event)).toEqual(['step.started', 'llm.finished', 'run.completed']);
    expect(store.getListenerCount(runId)).toBe(0);
  });

  it('cancels a queued run directly without ever starting execution', async () => {
    let modelGenerateCalls = 0;
    const model: LanguageModel = {
      generate: async () => {
        modelGenerateCalls += 1;
        return {
          finishReason: 'stop',
          text: '{}',
          usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
        };
      },
    };

    const store = new InMemoryRunStore();
    const manager = new RunManager({
      store,
      createModel: () => model,
      createTools: () => [],
    });

    // 同一 tick 内先 createRun 再立刻 cancelRun（命中 queued -> cancelled 直达路径）
    const created = await manager.createRun({ userPrompt: 'cancel while queued' });
    expect(created.status).toBe('queued');

    const cancelResult = await manager.cancelRun(created.runId);
    expect(cancelResult?.changed).toBe(true);
    expect(cancelResult?.run.status).toBe('cancelled');

    // 等待 setImmediate 回调执行完毕，确认竞态守卫成功阻止了模型调用
    await new Promise(r => setImmediate(r));
    await new Promise(r => setTimeout(r, 20));

    expect(modelGenerateCalls).toBe(0);
    expect((await store.getRun(created.runId))?.status).toBe('cancelled');
    expect(manager.getActiveControllerCount()).toBe(0);

    const events = await store.listEventsAfter(created.runId, 0);
    expect(events.map(e => e.type)).toEqual(['run.queued', 'run.cancelled']);
  });

  it('cancels a running run via AbortSignal and keeps terminal runs immutable', async () => {
    const neverResolveGate = createDeferred<void>();
    const store = new InMemoryRunStore();
    const manager = new RunManager({
      store,
      createModel: () => createTwoStepDiagnosticModel(),
      createTools: () => [createReadLogsTool(neverResolveGate.promise)],
    });
    const server = createRunServer({ store, manager, heartbeatMs: 0 });
    openServers.push(server);
    const baseUrl = await startServer(server);

    const submitRes = await fetch(`${baseUrl}/runs`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'long running task' }),
    });
    const { runId } = (await submitRes.json()) as { runId: string };

    const ssePromise = collectSseEvents(`${baseUrl}/runs/${runId}/events`);

    // 等待任务进入 running 且开始执行慢工具
    await waitForCondition(async () => {
      const evs = await store.listEventsAfter(runId, 0);
      return evs.some(e => e.type === 'tool.started');
    });

    // 发起取消
    const cancelRes = await fetch(`${baseUrl}/runs/${runId}/cancel`, { method: 'POST' });
    expect(cancelRes.status).toBe(200);
    const cancelBody = (await cancelRes.json()) as {
      status: string;
      changed: boolean;
      alreadyTerminal: boolean;
    };
    expect(cancelBody.status).toBe('cancelling');
    expect(cancelBody.changed).toBe(true);
    expect(cancelBody.alreadyTerminal).toBe(false);

    // SSE 应收到 run.cancelling -> run.cancelled 并自动关闭
    const frames = await ssePromise;
    expect(frames.map(f => f.event)).toContain('run.cancelling');
    expect(frames[frames.length - 1]?.event).toBe('run.cancelled');
    expect((await store.getRun(runId))?.status).toBe('cancelled');
    expect(manager.getActiveControllerCount()).toBe(0);
    expect(store.getListenerCount(runId)).toBe(0);

    // 终态幂等保护：已 cancelled 后再次 cancel，绝不覆写终态
    const secondCancelRes = await fetch(`${baseUrl}/runs/${runId}/cancel`, { method: 'POST' });
    const secondCancelBody = (await secondCancelRes.json()) as {
      status: string;
      changed: boolean;
      alreadyTerminal: boolean;
    };
    expect(secondCancelBody.status).toBe('cancelled');
    expect(secondCancelBody.changed).toBe(false);
    expect(secondCancelBody.alreadyTerminal).toBe(true);
  });

  it('deduplicates repeated SSE events on the client consumer side when reconnecting with a stale cursor', async () => {
    const store = new InMemoryRunStore();
    const manager = new RunManager({
      store,
      createModel: () => createTwoStepDiagnosticModel(),
      createTools: () => [createReadLogsTool()],
    });
    const server = createRunServer({ store, manager, heartbeatMs: 0 });
    openServers.push(server);
    const baseUrl = await startServer(server);

    const submitRes = await fetch(`${baseUrl}/runs`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'Client dedup test' }),
    });
    const { runId } = (await submitRes.json()) as { runId: string };
    await waitForCondition(async () => (await store.getRun(runId))?.status === 'completed');

    // 客户端消费者：按 seq <= lastSeenSeq 做幂等去重
    let lastSeenSeq = 0;
    const consumed: RunEvent[] = [];
    let duplicateDropped = 0;
    const consumeFrame = (frame: ParsedSseFrame) => {
      if (frame.data.seq <= lastSeenSeq) {
        duplicateDropped += 1;
        return;
      }
      lastSeenSeq = frame.data.seq;
      consumed.push(frame.data);
    };

    // 第 1 次拉取前 4 条事件（seq 1..4）
    const firstBatch = await collectSseEvents(`${baseUrl}/runs/${runId}/events`, {
      stopAfterCount: 4,
    });
    for (const f of firstBatch) consumeFrame(f);
    expect(consumed.map(e => e.seq)).toEqual([1, 2, 3, 4]);

    // 模拟网络代理/旧书签导致客户端带着过期的 Last-Event-ID: 2 重连（服务端会补发 seq 3..N，其中 3 和 4 重复）
    const overlapBatch = await collectSseEvents(`${baseUrl}/runs/${runId}/events`, {
      headers: { 'Last-Event-ID': '2' },
    });
    expect(overlapBatch[0]?.id).toBe(3);
    for (const f of overlapBatch) consumeFrame(f);

    // 验证客户端精准丢弃了 seq 3、4 两条重复事件，最终消费列表从 1 到 N 严格连续无重无漏
    expect(duplicateDropped).toBe(2);
    expect(consumed.map(e => e.seq)).toEqual(
      Array.from({ length: consumed.length }, (_, idx) => idx + 1),
    );
    expect(consumed[consumed.length - 1]?.type).toBe('run.completed');
  });

  it('transitions to explainable failed terminal state and blocks subsequent cancel overwrites', async () => {
    const store = new InMemoryRunStore();
    const failingModel = new ScriptedMockModel([
      {
        finishReason: 'stop',
        text: JSON.stringify({ rootCause: '无证据瞎猜', evidence: [] }),
        usage: { inputTokens: 50, outputTokens: 20, totalTokens: 70 },
      },
      {
        finishReason: 'stop',
        text: JSON.stringify({ rootCause: '继续无证据瞎猜', evidence: [] }),
        usage: { inputTokens: 50, outputTokens: 20, totalTokens: 70 },
      },
    ]);
    const manager = new RunManager({
      store,
      createModel: () => failingModel,
      createTools: () => [createReadLogsTool()],
      defaultBudget: { maxSteps: 2, maxTotalTokens: 5000, maxRepeatedToolCalls: 2 },
    });
    const server = createRunServer({ store, manager, heartbeatMs: 0 });
    openServers.push(server);
    const baseUrl = await startServer(server);

    const submitRes = await fetch(`${baseUrl}/runs`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'Trigger max_steps failure' }),
    });
    const { runId } = (await submitRes.json()) as { runId: string };

    const frames = await collectSseEvents(`${baseUrl}/runs/${runId}/events`);
    const lastFrame = frames[frames.length - 1]!;
    expect(lastFrame.event).toBe('run.failed');
    expect(lastFrame.data.payload.stopReason).toBe('max_steps');

    const getRes = await fetch(`${baseUrl}/runs/${runId}`);
    const runRecord = (await getRes.json()) as { status: string; stopReason?: string; errorMessage?: string };
    expect(runRecord.status).toBe('failed');
    expect(runRecord.stopReason).toBe('max_steps');
    expect(runRecord.errorMessage).toBeTruthy();

    // 终态 failed 后再取消，必须幂等返回且绝不覆写为 cancelled
    const cancelRes = await fetch(`${baseUrl}/runs/${runId}/cancel`, { method: 'POST' });
    const cancelBody = (await cancelRes.json()) as {
      status: string;
      changed: boolean;
      alreadyTerminal: boolean;
    };
    expect(cancelBody).toEqual({
      runId,
      status: 'failed',
      changed: false,
      alreadyTerminal: true,
    });
    expect(store.getListenerCount(runId)).toBe(0);
    expect(manager.getActiveControllerCount()).toBe(0);
  });

  it('emits SSE heartbeat comments on slow runs and makes repeated cancel during cancelling idempotent', async () => {
    const cancelFinishGate = createDeferred<void>();
    const store = new InMemoryRunStore();
    const manager = new RunManager({
      store,
      executor: async ({ runId, abortSignal }) => {
        // 模拟不立即退出的清理逻辑：等待外部 gate 放行后才返回 aborted
        await new Promise<void>(resolve => {
          abortSignal.addEventListener('abort', () => {
            void cancelFinishGate.promise.then(resolve);
          }, { once: true });
        });
        return {
          status: 'stopped',
          runId,
          stopReason: 'aborted',
          reasonDetail: 'Aborted by user',
          stepCount: 1,
          usage: { inputTokens: 10, outputTokens: 0, totalTokens: 10 },
          observedLogLines: [],
          trace: [],
        };
      },
    });
    const server = createRunServer({ store, manager, heartbeatMs: 25 });
    openServers.push(server);
    const baseUrl = await startServer(server);

    const submitRes = await fetch(`${baseUrl}/runs`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'Slow cancel and heartbeat test' }),
    });
    const { runId } = (await submitRes.json()) as { runId: string };
    await waitForCondition(async () => (await store.getRun(runId))?.status === 'running');

    // 直接读原始文本流，验证服务端确实周期性发送了 `: ping\n\n` 心跳帧
    const rawSseController = new AbortController();
    const sseRes = await fetch(`${baseUrl}/runs/${runId}/events`, {
      signal: rawSseController.signal,
    });
    const reader = sseRes.body!.getReader();
    const decoder = new TextDecoder();
    let rawChunkText = '';
    while (!rawChunkText.includes(': ping\n\n')) {
      const { value, done } = await reader.read();
      if (done) break;
      rawChunkText += decoder.decode(value, { stream: true });
    }
    expect(rawChunkText).toContain(': ping\n\n');
    rawSseController.abort();
    reader.releaseLock();
    await waitForCondition(() => store.getListenerCount(runId) === 0);

    // 第 1 次取消：running -> cancelling (changed: true)
    const cancel1 = await (await fetch(`${baseUrl}/runs/${runId}/cancel`, { method: 'POST' })).json() as {
      status: string;
      changed: boolean;
      alreadyTerminal: boolean;
    };
    expect(cancel1.status).toBe('cancelling');
    expect(cancel1.changed).toBe(true);
    expect(cancel1.alreadyTerminal).toBe(false);

    // 第 2 次重复取消（仍处于 cancelling）：幂等返回 changed: false，且不追加重复 run.cancelling 事件
    const cancel2 = await (await fetch(`${baseUrl}/runs/${runId}/cancel`, { method: 'POST' })).json() as {
      status: string;
      changed: boolean;
      alreadyTerminal: boolean;
    };
    expect(cancel2.status).toBe('cancelling');
    expect(cancel2.changed).toBe(false);
    expect(cancel2.alreadyTerminal).toBe(false);

    // 放行执行器完成收尾：cancelling -> cancelled
    cancelFinishGate.resolve();
    await waitForCondition(async () => (await store.getRun(runId))?.status === 'cancelled');

    const events = await store.listEventsAfter(runId, 0);
    expect(events.filter(e => e.type === 'run.cancelling')).toHaveLength(1);
    expect(events[events.length - 1]?.type).toBe('run.cancelled');
    expect(manager.getActiveControllerCount()).toBe(0);
  });

  it('prefers Last-Event-ID header over afterSeq query param and safely falls back on invalid cursors', async () => {
    const store = new InMemoryRunStore();
    const manager = new RunManager({
      store,
      createModel: () => createTwoStepDiagnosticModel(),
      createTools: () => [createReadLogsTool()],
    });
    const server = createRunServer({ store, manager, heartbeatMs: 0 });
    openServers.push(server);
    const baseUrl = await startServer(server);

    const submitRes = await fetch(`${baseUrl}/runs`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'Cursor precedence test' }),
    });
    const { runId } = (await submitRes.json()) as { runId: string };
    await waitForCondition(async () => (await store.getRun(runId))?.status === 'completed');

    // Last-Event-ID: 4 应优先于 ?afterSeq=1，因此首条事件应为 seq=5
    const headerPriorityFrames = await collectSseEvents(
      `${baseUrl}/runs/${runId}/events?afterSeq=1`,
      { headers: { 'Last-Event-ID': '4' } },
    );
    expect(headerPriorityFrames[0]?.id).toBe(5);

    // 非法游标（负数 / 非数字）安全回退为 0，从 seq=1 完整补发
    const invalidCursorFrames = await collectSseEvents(
      `${baseUrl}/runs/${runId}/events?afterSeq=-99`,
    );
    expect(invalidCursorFrames[0]?.id).toBe(1);

    const nanCursorFrames = await collectSseEvents(
      `${baseUrl}/runs/${runId}/events?afterSeq=not_a_number`,
    );
    expect(nanCursorFrames[0]?.id).toBe(1);
  });

  it('validates HTTP error boundaries (400 malformed JSON/payload and 404 unknown run/route)', async () => {
    const store = new InMemoryRunStore();
    const manager = new RunManager({
      store,
      createModel: () => createTwoStepDiagnosticModel(),
      createTools: () => [createReadLogsTool()],
    });
    const server = createRunServer({ store, manager, heartbeatMs: 0 });
    openServers.push(server);
    const baseUrl = await startServer(server);

    // 400: 非法 JSON
    const badJsonRes = await fetch(`${baseUrl}/runs`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: '{invalid json',
    });
    expect(badJsonRes.status).toBe(400);

    // 400: 缺少必填 userPrompt
    const badBodyRes = await fetch(`${baseUrl}/runs`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ userPrompt: '   ' }),
    });
    expect(badBodyRes.status).toBe(400);

    // 404: 不存在的 runId 与未知路由
    expect((await fetch(`${baseUrl}/runs/run_not_found`)).status).toBe(404);
    expect((await fetch(`${baseUrl}/runs/run_not_found/events`)).status).toBe(404);
    expect((await fetch(`${baseUrl}/runs/run_not_found/cancel`, { method: 'POST' })).status).toBe(404);
    expect((await fetch(`${baseUrl}/unknown-route`)).status).toBe(404);
  });
});
