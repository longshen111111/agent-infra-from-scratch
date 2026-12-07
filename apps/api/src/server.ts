import http, { type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import { z } from 'zod';
import type { RunController } from './distributed/distributed-run-manager.js';
import type { ClusterEventBus } from './distributed/event-bus.js';
import type { RunStore } from './run-store.js';
import { handleSseStream, parseAfterSeq } from './sse.js';

const CreateRunBodySchema = z.object({
  userPrompt: z.string().trim().min(1, 'userPrompt is required'),
  systemPrompt: z.string().optional(),
  budget: z
    .object({
      maxSteps: z.number().int().min(1).optional(),
      maxTotalTokens: z.number().int().min(1).optional(),
      maxRepeatedToolCalls: z.number().int().min(1).optional(),
    })
    .optional(),
  maxAttempts: z.number().int().min(1).optional(),
});

export interface CreateRunServerOptions {
  store: RunStore;
  manager: RunController;
  heartbeatMs?: number;
  eventBus?: ClusterEventBus;
  sseFallbackPollMs?: number;
}

function sendJson(res: ServerResponse, statusCode: number, body: unknown): void {
  const payload = JSON.stringify(body);
  res.writeHead(statusCode, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(payload),
  });
  res.end(payload);
}

async function readJsonBody(req: IncomingMessage): Promise<unknown> {
  const chunks: Buffer[] = [];
  for await (const chunk of req) {
    chunks.push(typeof chunk === 'string' ? Buffer.from(chunk) : chunk);
  }
  const raw = Buffer.concat(chunks).toString('utf8').trim();
  if (!raw) return {};
  return JSON.parse(raw);
}

/**
 * 模块 2：基于原生 node:http 的异步 Run API 服务器
 *
 * 路由表：
 *   POST /runs             -> 202 Accepted + { runId, status: 'queued' }
 *   GET  /runs/:id         -> 200 OK + RunRecord 快照
 *   GET  /runs/:id/events  -> 200 OK (text/event-stream) SSE 进度流与断线续传
 *   POST /runs/:id/cancel  -> 200 OK + 取消结果（遵循状态机与终态幂等保护）
 */
export function createRunServer(options: CreateRunServerOptions): Server {
  const { store, manager, heartbeatMs, eventBus, sseFallbackPollMs } = options;

  return http.createServer(async (req, res) => {
    try {
      const method = req.method ?? 'GET';
      const url = new URL(req.url ?? '/', 'http://127.0.0.1');
      const pathname = url.pathname;

      // 1. POST /runs -> 异步提交 Run，立即返回 202 Accepted
      if (method === 'POST' && pathname === '/runs') {
        let rawBody: unknown;
        try {
          rawBody = await readJsonBody(req);
        } catch {
          sendJson(res, 400, { error: 'Invalid JSON request body' });
          return;
        }

        const parsed = CreateRunBodySchema.safeParse(rawBody);
        if (!parsed.success) {
          sendJson(res, 400, {
            error: 'Invalid request payload',
            issues: parsed.error.issues.map(i => `${i.path.join('.') || 'root'}: ${i.message}`),
          });
          return;
        }

        const run = await manager.createRun(parsed.data);
        sendJson(res, 202, {
          runId: run.runId,
          status: run.status,
          createdAt: run.createdAt,
        });
        return;
      }

      // 2. GET /runs/:id/events -> SSE 实时进度流 + 断线续传
      const eventsMatch = /^\/runs\/([^/]+)\/events$/.exec(pathname);
      if (method === 'GET' && eventsMatch) {
        const runId = decodeURIComponent(eventsMatch[1]!);
        const run = await store.getRun(runId);
        if (!run) {
          sendJson(res, 404, { error: `Run "${runId}" not found` });
          return;
        }
        const afterSeq = parseAfterSeq(req, url);
        await handleSseStream({
          req,
          res,
          store,
          runId,
          afterSeq,
          heartbeatMs,
          eventBus,
          fallbackPollMs: sseFallbackPollMs,
        });
        return;
      }

      // 3. POST /runs/:id/cancel -> 取消任务（queued 直达 cancelled / running 注入 AbortSignal / 终态不覆写）
      const cancelMatch = /^\/runs\/([^/]+)\/cancel$/.exec(pathname);
      if (method === 'POST' && cancelMatch) {
        const runId = decodeURIComponent(cancelMatch[1]!);
        const result = await manager.cancelRun(runId);
        if (!result) {
          sendJson(res, 404, { error: `Run "${runId}" not found` });
          return;
        }
        sendJson(res, 200, {
          runId: result.run.runId,
          status: result.run.status,
          changed: result.changed,
          alreadyTerminal: result.alreadyTerminal,
        });
        return;
      }

      // 4. GET /runs/:id -> 查询 Run 状态快照
      const getRunMatch = /^\/runs\/([^/]+)$/.exec(pathname);
      if (method === 'GET' && getRunMatch) {
        const runId = decodeURIComponent(getRunMatch[1]!);
        const run = await store.getRun(runId);
        if (!run) {
          sendJson(res, 404, { error: `Run "${runId}" not found` });
          return;
        }
        sendJson(res, 200, run);
        return;
      }

      sendJson(res, 404, { error: `Route not found: ${method} ${pathname}` });
    } catch (err) {
      if (!res.headersSent) {
        sendJson(res, 500, {
          error: err instanceof Error ? err.message : String(err),
        });
      } else if (!res.writableEnded) {
        res.end();
      }
    }
  });
}
