import type { IncomingMessage, ServerResponse } from 'node:http';
import { isTerminalEventType, type RunEvent, type RunStore } from './run-store.js';

export interface HandleSseStreamOptions {
  req: IncomingMessage;
  res: ServerResponse;
  store: RunStore;
  runId: string;
  afterSeq: number;
  heartbeatMs?: number;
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

/**
 * 模块 2：SSE 进度流与无间隙断线续传协议
 *
 * 严格执行 4 步状态切换：
 *   1. 先订阅 EventBus（phase = 'replaying'），此时到达的实时事件全部暂存至 liveBuffer；
 *   2. 异步查询 EventLog 补发 seq > afterSeq 的历史事件；
 *   3. 循环排空 liveBuffer，按 seq <= lastSentSeq 严格去重；
 *   4. 切换 phase = 'live' 直推实时事件；遇终态事件或客户端断开立即清理订阅与心跳定时器。
 */
export async function handleSseStream(options: HandleSseStreamOptions): Promise<void> {
  const { req, res, store, runId, afterSeq, heartbeatMs = 15_000 } = options;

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
