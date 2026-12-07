import type { IncomingMessage, ServerResponse } from 'node:http';
import type { ClusterEventBus } from './distributed/event-bus.js';
import {
  isTerminalEventType,
  TERMINAL_EVENT_TYPES,
  type RunEvent,
  type RunStore,
} from './run-store.js';
import { isTerminalStatus } from './state-machine.js';

export interface HandleSseStreamOptions {
  req: IncomingMessage;
  res: ServerResponse;
  store: RunStore;
  runId: string;
  afterSeq: number;
  heartbeatMs?: number;
  eventBus?: ClusterEventBus;
  fallbackPollMs?: number;
}

export function parseAfterSeq(req: IncomingMessage, url: URL): number {
  const headerVal = req.headers['last-event-id'];
  const rawHeader = Array.isArray(headerVal) ? headerVal[0] : headerVal;
  const raw = rawHeader ?? url.searchParams.get('afterSeq');

  if (raw === undefined || raw === null || raw.trim() === '') {
    return 0;
  }

  const parsed = Number.parseInt(raw, 10);
  if (!Number.isFinite(parsed) || parsed < 0) {
    return 0;
  }
  return parsed;
}

export function formatSseEvent(event: RunEvent): string {
  return `id: ${event.seq}\nevent: ${event.type}\ndata: ${JSON.stringify(event)}\n\n`;
}

const DEFAULT_HEARTBEAT_MS = 15_000;
const DEFAULT_FALLBACK_POLL_MS = 2_000;

function writeEvent(res: ServerResponse, event: RunEvent): boolean {
  if (res.writableEnded || res.destroyed) {
    return false;
  }
  res.write(formatSseEvent(event));
  return true;
}

/**
 * 模块 4：跨节点分布式 SSE 游标排空泵（Cursor Drain Pump）
 *
 * `LISTEN/NOTIFY` 仅作为"门铃信号"，权威真相源永远是数据库中的 `run_events`。
 * 关键并发不变量：
 *   - 每次 `while (!closed && dirty)` 迭代必须在 `await store.listEventsAfter(...)` 之前清空 `dirty = false`，
 *     确保查询期间到达的新门铃会再次将 `dirty` 置为 `true`，触发下一轮追赶，彻底消灭漏事件窗口；
 *   - `eventBus.subscribe` 与 `eventBus.onReconnect` 必须在首次 `drain()` 之前完成注册；
 *   - 所有定时器均 `.unref()`，并在终态或连接断开时经由幂等 `cleanup()` 彻底释放。
 */
async function handleDistributedSseStream(
  options: HandleSseStreamOptions & { eventBus: ClusterEventBus },
): Promise<void> {
  const {
    req,
    res,
    store,
    runId,
    afterSeq,
    heartbeatMs = DEFAULT_HEARTBEAT_MS,
    eventBus,
    fallbackPollMs = DEFAULT_FALLBACK_POLL_MS,
  } = options;

  res.writeHead(200, {
    'Content-Type': 'text/event-stream; charset=utf-8',
    'Cache-Control': 'no-cache, no-transform',
    Connection: 'keep-alive',
    'X-Accel-Buffering': 'no',
  });
  res.flushHeaders?.();

  if (req.destroyed || res.destroyed || res.writableEnded) {
    return;
  }

  let lastSentSeq = afterSeq;
  let draining = false;
  let dirty = false;
  let closed = false;

  let unsubscribeBus: (() => void) | null = null;
  let unsubscribeReconnect: (() => void) | null = null;
  let fallbackTimer: ReturnType<typeof setInterval> | null = null;
  let heartbeatTimer: ReturnType<typeof setInterval> | null = null;

  const cleanup = () => {
    if (closed) return;
    closed = true;
    req.off('close', cleanup);
    res.off('close', cleanup);

    if (fallbackTimer !== null) {
      clearInterval(fallbackTimer);
      fallbackTimer = null;
    }
    if (heartbeatTimer !== null) {
      clearInterval(heartbeatTimer);
      heartbeatTimer = null;
    }
    if (unsubscribeBus !== null) {
      unsubscribeBus();
      unsubscribeBus = null;
    }
    if (unsubscribeReconnect !== null) {
      unsubscribeReconnect();
      unsubscribeReconnect = null;
    }
  };

  const cleanupAndEnd = () => {
    cleanup();
    if (!res.writableEnded && !res.destroyed) {
      res.end();
    }
  };

  const drain = async (): Promise<void> => {
    if (closed) return;
    if (draining) {
      dirty = true;
      return;
    }
    draining = true;
    try {
      while (!closed && dirty) {
        dirty = false; // MUST clear BEFORE awaiting PG!
        const events = await store.listEventsAfter(runId, lastSentSeq);
        for (const event of events) {
          if (closed) return;
          if (event.seq <= lastSentSeq) continue;
          if (!writeEvent(res, event)) {
            cleanup();
            return;
          }
          lastSentSeq = event.seq;
          if (TERMINAL_EVENT_TYPES.has(event.type)) {
            cleanupAndEnd();
            return;
          }
        }
        // Check if run reached terminal status even if event was already sent earlier
        const run = await store.getRun(runId);
        if (closed) return;
        if (run && isTerminalStatus(run.status)) {
          // One final check for any events up to run.lastSeq before closing
          const tail = await store.listEventsAfter(runId, lastSentSeq);
          for (const event of tail) {
            if (closed) return;
            if (event.seq <= lastSentSeq) continue;
            if (!writeEvent(res, event)) {
              cleanup();
              return;
            }
            lastSentSeq = event.seq;
          }
          cleanupAndEnd();
          return;
        }
      }
    } catch {
      // Transient store error: clear dirty to avoid tight retry spin;
      // fallbackPollMs / onReconnect will drive the next catch-up drain.
      dirty = false;
    } finally {
      draining = false;
      if (!closed && dirty) {
        void drain();
      }
    }
  };

  const triggerDrain = () => {
    if (closed) return;
    dirty = true;
    void drain();
  };

  // 客户端断开（或响应提前关闭）时必须立即释放监听器与定时器，防内存泄漏
  req.on('close', cleanup);
  res.on('close', cleanup);

  // 1 & 2. 先订阅集群事件总线与重连回调，再执行首次游标排空，封死漏通知时间窗
  unsubscribeBus = eventBus.subscribe('run_events', payload => {
    if (payload === runId) {
      triggerDrain();
    }
  });
  unsubscribeReconnect = eventBus.onReconnect(() => {
    triggerDrain();
  });

  // 3. 兜底轮询定时器（unref 防止阻塞进程退出）
  if (fallbackPollMs > 0) {
    fallbackTimer = setInterval(() => {
      triggerDrain();
    }, fallbackPollMs);
    fallbackTimer.unref();
  }

  // 4. SSE 心跳保活定时器（unref 防止阻塞进程退出）
  if (heartbeatMs > 0) {
    heartbeatTimer = setInterval(() => {
      if (closed || res.writableEnded || res.destroyed) {
        cleanup();
        return;
      }
      res.write(': ping\n\n');
    }, heartbeatMs);
    heartbeatTimer.unref();
  }

  // 5. 触发首次游标排空
  dirty = true;
  await drain();
}

/**
 * 模块 2 / 模块 4：SSE 进度流与无间隙断线续传协议
 *
 * - 未传入 `eventBus`（单机模式）：严格保持模块 2/3 的 4 步状态切换（liveBuffer + store.subscribe）；
 * - 传入 `eventBus`（分布式模式）：启用基于 PostgreSQL `run_events` 游标与 `LISTEN/NOTIFY` 门铃的 Cursor Drain Pump。
 */
export async function handleSseStream(options: HandleSseStreamOptions): Promise<void> {
  if (options.eventBus) {
    return handleDistributedSseStream({
      ...options,
      eventBus: options.eventBus,
    });
  }

  const { req, res, store, runId, afterSeq, heartbeatMs = DEFAULT_HEARTBEAT_MS } = options;

  res.writeHead(200, {
    'Content-Type': 'text/event-stream; charset=utf-8',
    'Cache-Control': 'no-cache, no-transform',
    Connection: 'keep-alive',
    'X-Accel-Buffering': 'no',
  });
  res.flushHeaders?.();

  const state: { phase: 'replaying' | 'live' | 'closed' } = { phase: 'replaying' };
  let lastSentSeq = afterSeq;
  const liveBuffer: RunEvent[] = [];
  let heartbeatTimer: ReturnType<typeof setInterval> | null = null;
  let unsubscribe: (() => void) | null = null;

  const cleanup = () => {
    if (state.phase === 'closed') return;
    state.phase = 'closed';
    if (heartbeatTimer !== null) {
      clearInterval(heartbeatTimer);
      heartbeatTimer = null;
    }
    if (unsubscribe !== null) {
      unsubscribe();
      unsubscribe = null;
    }
  };

  const sendEvent = (event: RunEvent): boolean => {
    if (state.phase === 'closed') return false;
    if (event.seq <= lastSentSeq) return true;

    lastSentSeq = event.seq;
    res.write(formatSseEvent(event));

    if (isTerminalEventType(event.type)) {
      cleanup();
      if (!res.writableEnded) {
        res.end();
      }
      return false;
    }
    return true;
  };

  // 客户端断开（或响应提前关闭）时必须立即释放监听器与定时器，防内存泄漏
  req.on('close', cleanup);
  res.on('close', cleanup);

  // 第 1 步：先订阅实时总线，暂存到 liveBuffer，封死“读账本期间漏事件”的时间窗
  unsubscribe = store.subscribe(runId, event => {
    if (state.phase === 'closed') return;
    if (state.phase === 'replaying') {
      liveBuffer.push(event);
      return;
    }
    sendEvent(event);
  });

  // 心跳保活：定期发送 SSE 注释帧，避免反向代理/浏览器超时断链
  if (heartbeatMs > 0) {
    heartbeatTimer = setInterval(() => {
      if (state.phase === 'closed' || res.writableEnded) {
        cleanup();
        return;
      }
      res.write(': ping\n\n');
    }, heartbeatMs);
  }

  // 第 2 步：读取权威账本中的历史事件并补发
  const history = await store.listEventsAfter(runId, afterSeq);
  if (state.phase === 'closed') return;

  for (const event of history) {
    const keepGoing = sendEvent(event);
    if (!keepGoing) return;
  }

  // 第 3 步：排空 liveBuffer，利用 seq <= lastSentSeq 严格去重
  while (liveBuffer.length > 0) {
    const buffered = liveBuffer.shift()!;
    const keepGoing = sendEvent(buffered);
    if (!keepGoing) return;
  }

  // 第 4 步：无缝切入实时直推模式
  if (state.phase === 'replaying') {
    state.phase = 'live';
  }
}
