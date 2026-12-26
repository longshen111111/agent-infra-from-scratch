import http, { type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import { z } from 'zod';
import {
  AUTH_REQUIRED_MESSAGE,
  INVALID_CREDENTIALS_MESSAGE,
  createDefaultSingleTenantPrincipal,
  type Authenticator,
} from './auth.js';
import type { AuthzAuditStore } from './authz-audit.js';
import type { RunController } from './distributed/distributed-run-manager.js';
import type { ClusterEventBus } from './distributed/event-bus.js';
import type { MemoryStore } from './memory-store.js';
import type { RunStore } from './run-store.js';
import type { SandboxAuditStore } from './sandbox-audit.js';
import { handleSseStream, parseAfterSeq } from './sse.js';
import {
  handleAdmissionError,
  handleTenantAuthRoutes,
  requirePermission,
} from './tenant-auth-routes.js';
import type { TenantStore } from './tenant-store.js';
import { handleThreadAndMemoryRoutes } from './thread-memory-routes.js';
import type { ThreadStore } from './thread-store.js';

export const CreateRunBodySchema = z.object({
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
  approvalTimeoutMs: z.number().int().min(1).optional(),
  priority: z.number().int().min(0).max(100).optional(),
});

const DecideApprovalBodySchema = z.object({
  decision: z.enum(['approved', 'rejected']),
  decidedBy: z.string().trim().min(1).optional(),
  comment: z.string().optional(),
  idempotencyKey: z.string().trim().min(1).optional(),
});

export interface CreateRunServerOptions {
  store: RunStore;
  manager: RunController;
  authenticator?: Authenticator;
  tenantStore?: TenantStore;
  authzAuditStore?: AuthzAuditStore;
  sandboxAuditStore?: SandboxAuditStore;
  threadStore?: ThreadStore;
  memoryStore?: MemoryStore;
  heartbeatMs?: number;
  eventBus?: ClusterEventBus;
  sseFallbackPollMs?: number;
}

export function sendJson(res: ServerResponse, statusCode: number, body: unknown): void {
  const payload = JSON.stringify(body);
  res.writeHead(statusCode, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(payload),
  });
  res.end(payload);
}

export async function readJsonBody(req: IncomingMessage): Promise<unknown> {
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
 *   POST /runs                        -> 202 Accepted + { runId, status: 'queued' }
 *   GET  /runs/:id                    -> 200 OK + RunRecord 快照
 *   GET  /runs/:id/events             -> 200 OK (text/event-stream) SSE 进度流与断线续传
 *   POST /runs/:id/cancel             -> 200 OK + 取消结果（遵循状态机与终态幂等保护）
 *   GET  /runs/:id/approvals          -> 200 OK + { runId, approvals }
 *   GET  /runs/:id/sandbox-executions -> 200 OK + { runId, executions }
 *   GET  /approvals/:approvalId       -> 200 OK + ApprovalRecord 详情
 *   POST /approvals/:approvalId/decision -> 200 OK / 409 Conflict 人工审批决策
 */
export function createRunServer(options: CreateRunServerOptions): Server {
  const {
    store,
    manager,
    authenticator,
    tenantStore,
    authzAuditStore,
    sandboxAuditStore,
    threadStore,
    memoryStore,
    heartbeatMs,
    eventBus,
    sseFallbackPollMs,
  } = options;

  return http.createServer(async (req, res) => {
    try {
      const method = req.method ?? 'GET';
      const url = new URL(req.url ?? '/', 'http://127.0.0.1');
      const pathname = url.pathname;

      let principal = createDefaultSingleTenantPrincipal();
      if (authenticator) {
        const authResult = await authenticator.authenticate(req);
        if (authResult.status === 'missing') {
          sendJson(res, 401, { error: AUTH_REQUIRED_MESSAGE });
          return;
        }
        if (authResult.status === 'invalid') {
          sendJson(res, 401, { error: INVALID_CREDENTIALS_MESSAGE });
          return;
        }
        principal = authResult.principal;
      }

      if (
        await handleTenantAuthRoutes({
          req,
          res,
          method,
          pathname,
          principal,
          store,
          tenantStore,
          authzAuditStore,
          sendJson,
          readJsonBody,
        })
      ) {
        return;
      }

      if (
        await handleThreadAndMemoryRoutes({
          req,
          res,
          method,
          url,
          pathname,
          principal,
          manager,
          threadStore,
          memoryStore,
          sendJson,
          readJsonBody,
          createRunBodySchema: CreateRunBodySchema,
        })
      ) {
        return;
      }

      // 1. POST /runs -> 异步提交 Run，立即返回 202 Accepted
      if (method === 'POST' && pathname === '/runs') {
        if (!requirePermission(principal, 'runs:create', res, sendJson)) return;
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

        const run = await manager.createRun({
          ...parsed.data,
          tenantId: principal.tenantId,
          principal,
        });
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
        if (!requirePermission(principal, 'runs:read', res, sendJson)) return;
        const runId = decodeURIComponent(eventsMatch[1]!);
        const run = await store.getRun(runId, principal.tenantId);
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
        if (!requirePermission(principal, 'runs:cancel', res, sendJson)) return;
        const runId = decodeURIComponent(cancelMatch[1]!);
        const result = await manager.cancelRun(runId, principal.tenantId);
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

      // 3.5 GET /runs/:id/approvals -> 查询 Run 关联的全部审批单
      const runApprovalsMatch = /^\/runs\/([^/]+)\/approvals$/.exec(pathname);
      if (method === 'GET' && runApprovalsMatch) {
        if (!requirePermission(principal, 'approvals:read', res, sendJson)) return;
        const runId = decodeURIComponent(runApprovalsMatch[1]!);
        const run = await store.getRun(runId, principal.tenantId);
        if (!run) {
          sendJson(res, 404, { error: `Run "${runId}" not found` });
          return;
        }
        const approvals = await store.listApprovalsByRun(runId, principal.tenantId);
        sendJson(res, 200, { runId, approvals });
        return;
      }

      // 3.55 GET /runs/:id/sandbox-executions -> 查询 Run 关联的脱敏沙箱执行审计记录
      const sandboxExecutionsMatch = /^\/runs\/([^/]+)\/sandbox-executions$/.exec(pathname);
      if (method === 'GET' && sandboxExecutionsMatch) {
        if (!requirePermission(principal, 'runs:read', res, sendJson)) return;
        const runId = decodeURIComponent(sandboxExecutionsMatch[1]!);
        const run = await store.getRun(runId, principal.tenantId);
        if (!run) {
          sendJson(res, 404, { error: `Run "${runId}" not found` });
          return;
        }
        const executions = sandboxAuditStore
          ? await sandboxAuditStore.listSandboxExecutionsByRun(runId, principal.tenantId)
          : [];
        sendJson(res, 200, { runId, executions });
        return;
      }

      // 3.6 POST /approvals/:approvalId/decision -> 提交审批决策并触发恢复入队
      const decideApprovalMatch = /^\/approvals\/([^/]+)\/decision$/.exec(pathname);
      if (method === 'POST' && decideApprovalMatch) {
        if (!requirePermission(principal, 'approvals:decide', res, sendJson)) return;
        const approvalId = decodeURIComponent(decideApprovalMatch[1]!);
        let rawBody: unknown;
        try {
          rawBody = await readJsonBody(req);
        } catch {
          sendJson(res, 400, { error: 'Invalid JSON request body' });
          return;
        }

        const parsed = DecideApprovalBodySchema.safeParse(rawBody);
        if (!parsed.success) {
          sendJson(res, 400, {
            error: 'Invalid request payload',
            issues: parsed.error.issues.map(i => `${i.path.join('.') || 'root'}: ${i.message}`),
          });
          return;
        }

        if (authenticator && parsed.data.decidedBy !== undefined && parsed.data.decidedBy !== principal.subjectId) {
          sendJson(res, 403, { error: 'decidedBy must match the authenticated subject' });
          return;
        }
        const decidedBy = authenticator ? (parsed.data.decidedBy ?? principal.subjectId) : parsed.data.decidedBy;

        const result = await manager.decideApproval({
          approvalId,
          tenantId: principal.tenantId,
          ...parsed.data,
          ...(decidedBy !== undefined ? { decidedBy } : {}),
        });
        if (result.kind === 'not_found') {
          sendJson(res, 404, { error: `Approval "${approvalId}" not found` });
          return;
        }
        if (result.kind === 'conflict') {
          sendJson(res, 409, {
            error: `Approval "${approvalId}" cannot be decided (approvalStatus=${result.approval.status}, runStatus=${result.run.status})`,
            approvalStatus: result.approval.status,
            runStatus: result.run.status,
          });
          return;
        }
        const isApplied = result.kind === 'applied';
        sendJson(res, 200, {
          approval: result.approval,
          run: { runId: result.run.runId, status: result.run.status },
          changed: isApplied,
          alreadyDecided: !isApplied,
        });
        return;
      }

      // 3.7 GET /approvals/:approvalId -> 查询单条审批单详情
      const getApprovalMatch = /^\/approvals\/([^/]+)$/.exec(pathname);
      if (method === 'GET' && getApprovalMatch) {
        if (!requirePermission(principal, 'approvals:read', res, sendJson)) return;
        const approvalId = decodeURIComponent(getApprovalMatch[1]!);
        const approval = await store.getApproval(approvalId, principal.tenantId);
        if (!approval) {
          sendJson(res, 404, { error: `Approval "${approvalId}" not found` });
          return;
        }
        sendJson(res, 200, approval);
        return;
      }

      // 4. GET /runs/:id -> 查询 Run 状态快照
      const getRunMatch = /^\/runs\/([^/]+)$/.exec(pathname);
      if (method === 'GET' && getRunMatch) {
        if (!requirePermission(principal, 'runs:read', res, sendJson)) return;
        const runId = decodeURIComponent(getRunMatch[1]!);
        const run = await store.getRun(runId, principal.tenantId);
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
        if (handleAdmissionError(err, res, sendJson)) return;
        sendJson(res, 500, {
          error: err instanceof Error ? err.message : String(err),
        });
      } else if (!res.writableEnded) {
        res.end();
      }
    }
  });
}
