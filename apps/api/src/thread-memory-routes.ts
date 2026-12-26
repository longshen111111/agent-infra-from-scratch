import type { IncomingMessage, ServerResponse } from 'node:http';
import { z } from 'zod';
import type { AuthPrincipal } from '@agent-infra/core';
import type { RunController } from './distributed/distributed-run-manager.js';
import { MAX_LIST_LIMIT, type MemoryStore } from './memory-store.js';
import type { CreateRunInput } from './run-manager.js';
import type { RunRecord } from './run-store.js';
import { requirePermission } from './tenant-auth-routes.js';
import type { ThreadStore } from './thread-store.js';

const CreateThreadBodySchema = z.object({
  resourceId: z.string().trim().min(1, 'resourceId is required'),
  title: z.string().optional(),
  metadata: z.record(z.string(), z.unknown()).optional(),
});

const UpsertMemoryBodySchema = z.object({
  resourceId: z.string().trim().min(1, 'resourceId is required'),
  kind: z.enum(['episodic', 'semantic', 'summary']),
  content: z.string().trim().min(1, 'content is required'),
  threadId: z.string().trim().min(1).optional(),
  sourceRunId: z.string().trim().min(1).optional(),
  importance: z.number().min(0).max(1).optional(),
  idempotencyKey: z.string().trim().min(1).optional(),
  expiresAt: z
    .string()
    .refine(value => !Number.isNaN(Date.parse(value)), 'expiresAt must be a valid ISO timestamp')
    .optional(),
});

const SearchMemoriesBodySchema = z.object({
  resourceId: z.string().trim().min(1, 'resourceId is required'),
  query: z.string().trim().min(1, 'query is required'),
  threadId: z.string().trim().min(1).optional(),
  topK: z.number().int().min(1).max(50).optional(),
  minScore: z.number().min(0).max(1).optional(),
  includeExpired: z.boolean().optional(),
});

export interface ThreadAndMemoryRouteContext {
  req: IncomingMessage;
  res: ServerResponse;
  method: string;
  url: URL;
  pathname: string;
  principal: AuthPrincipal;
  manager: RunController;
  threadStore?: ThreadStore;
  memoryStore?: MemoryStore;
  sendJson: (res: ServerResponse, statusCode: number, body: unknown) => void;
  readJsonBody: (req: IncomingMessage) => Promise<unknown>;
  createRunBodySchema: z.ZodType<CreateRunInput & { maxAttempts?: number }>;
}

async function parseValidatedBody<T>(
  req: IncomingMessage,
  res: ServerResponse,
  schema: z.ZodType<T>,
  sendJson: ThreadAndMemoryRouteContext['sendJson'],
  readJsonBody: ThreadAndMemoryRouteContext['readJsonBody'],
): Promise<T | undefined> {
  let rawBody: unknown;
  try {
    rawBody = await readJsonBody(req);
  } catch {
    sendJson(res, 400, { error: 'Invalid JSON request body' });
    return undefined;
  }

  const parsed = schema.safeParse(rawBody);
  if (!parsed.success) {
    sendJson(res, 400, {
      error: 'Invalid request payload',
      issues: parsed.error.issues.map(i => `${i.path.join('.') || 'root'}: ${i.message}`),
    });
    return undefined;
  }
  return parsed.data;
}

export async function handleThreadAndMemoryRoutes(
  ctx: ThreadAndMemoryRouteContext,
): Promise<boolean> {
  const {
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
    createRunBodySchema,
  } = ctx;

  // Thread routes
  if (method === 'POST' && pathname === '/threads') {
    if (!requirePermission(principal, 'threads:create', res, sendJson)) return true;
    if (!threadStore) {
      sendJson(res, 501, { error: 'Thread store is not configured on this server' });
      return true;
    }
    const body = await parseValidatedBody(req, res, CreateThreadBodySchema, sendJson, readJsonBody);
    if (!body) return true;
    const thread = await threadStore.createThread({ ...body, tenantId: principal.tenantId });
    sendJson(res, 201, { thread });
    return true;
  }

  const threadRunsMatch = /^\/threads\/([^/]+)\/runs$/.exec(pathname);
  if (method === 'GET' && threadRunsMatch) {
    if (!requirePermission(principal, 'threads:read', res, sendJson)) return true;
    if (!threadStore) {
      sendJson(res, 501, { error: 'Thread store is not configured on this server' });
      return true;
    }
    const threadId = decodeURIComponent(threadRunsMatch[1]!);
    const thread = await threadStore.getThread(threadId, principal.tenantId);
    if (!thread) {
      sendJson(res, 404, { error: `Thread "${threadId}" not found` });
      return true;
    }
    const turns = await threadStore.listTurns(threadId, principal.tenantId);
    sendJson(res, 200, { threadId, turns });
    return true;
  }

  if (method === 'POST' && threadRunsMatch) {
    if (!requirePermission(principal, 'runs:create', res, sendJson)) return true;
    if (!threadStore) {
      sendJson(res, 501, { error: 'Thread store is not configured on this server' });
      return true;
    }
    const threadId = decodeURIComponent(threadRunsMatch[1]!);
    const body = await parseValidatedBody(req, res, createRunBodySchema, sendJson, readJsonBody);
    if (!body) return true;

    let createdRun: RunRecord | undefined;
    let result: Awaited<ReturnType<ThreadStore['reserveAndCreateRun']>>;
    try {
      result = await threadStore.reserveAndCreateRun({
        threadId,
        tenantId: principal.tenantId,
        userPrompt: body.userPrompt,
        createRun: async () => {
          const run = await manager.createRun(
            { ...body, tenantId: principal.tenantId, principal },
            { deferStart: true },
          );
          createdRun = run;
          return run;
        },
      });
    } catch (err) {
      if (createdRun) {
        try {
          await manager.cancelRun(createdRun.runId, principal.tenantId);
        } catch (cleanupErr) {
          console.error(
            `[thread-memory-routes] failed to cancel orphan run "${createdRun.runId}":`,
            cleanupErr,
          );
        }
      }
      throw err;
    }

    if (result.kind === 'not_found') {
      sendJson(res, 404, { error: `Thread "${threadId}" not found` });
      return true;
    }
    if (result.kind === 'archived') {
      sendJson(res, 409, {
        error: `Thread "${threadId}" is archived and cannot accept new runs`,
      });
      return true;
    }
    if (result.kind === 'conflict_active_run') {
      sendJson(res, 409, {
        error: `Thread "${threadId}" already has an active run "${result.activeRunId}"`,
        activeRunId: result.activeRunId,
      });
      return true;
    }

    const boundRun = result.run!;
    manager.startDeferredRun?.(boundRun.runId);
    sendJson(res, 202, {
      runId: boundRun.runId,
      threadId: result.thread.threadId,
      turnSeq: result.turn.turnSeq,
      status: boundRun.status,
      createdAt: boundRun.createdAt,
    });
    return true;
  }

  const archiveThreadMatch = /^\/threads\/([^/]+)\/archive$/.exec(pathname);
  if (method === 'POST' && archiveThreadMatch) {
    if (!requirePermission(principal, 'threads:archive', res, sendJson)) return true;
    if (!threadStore) {
      sendJson(res, 501, { error: 'Thread store is not configured on this server' });
      return true;
    }
    const threadId = decodeURIComponent(archiveThreadMatch[1]!);
    const result = await threadStore.archiveThread(threadId, principal.tenantId);
    if (result.kind === 'not_found') {
      sendJson(res, 404, { error: `Thread "${threadId}" not found` });
      return true;
    }
    if (result.kind === 'conflict_active_run') {
      sendJson(res, 409, {
        error: `Thread "${threadId}" cannot be archived while run "${result.activeRunId}" is still active`,
        activeRunId: result.activeRunId,
      });
      return true;
    }
    sendJson(res, 200, { thread: result.thread, changed: result.changed });
    return true;
  }

  const getThreadMatch = /^\/threads\/([^/]+)$/.exec(pathname);
  if (method === 'GET' && getThreadMatch) {
    if (!requirePermission(principal, 'threads:read', res, sendJson)) return true;
    if (!threadStore) {
      sendJson(res, 501, { error: 'Thread store is not configured on this server' });
      return true;
    }
    const threadId = decodeURIComponent(getThreadMatch[1]!);
    const thread = await threadStore.getThread(threadId, principal.tenantId);
    if (!thread) {
      sendJson(res, 404, { error: `Thread "${threadId}" not found` });
      return true;
    }
    sendJson(res, 200, { thread });
    return true;
  }

  // Memory routes
  if (method === 'POST' && pathname === '/memories') {
    if (!requirePermission(principal, 'memories:write', res, sendJson)) return true;
    if (!memoryStore) {
      sendJson(res, 501, { error: 'Memory store is not configured on this server' });
      return true;
    }
    const body = await parseValidatedBody(req, res, UpsertMemoryBodySchema, sendJson, readJsonBody);
    if (!body) return true;
    const result = await memoryStore.upsertMemory({ ...body, tenantId: principal.tenantId });
    sendJson(res, 201, { memory: result.record, deduplicated: result.deduplicated });
    return true;
  }

  if (method === 'POST' && pathname === '/memories/search') {
    if (!requirePermission(principal, 'memories:read', res, sendJson)) return true;
    if (!memoryStore) {
      sendJson(res, 501, { error: 'Memory store is not configured on this server' });
      return true;
    }
    const body = await parseValidatedBody(
      req,
      res,
      SearchMemoriesBodySchema,
      sendJson,
      readJsonBody,
    );
    if (!body) return true;
    const hits = await memoryStore.searchMemories({ ...body, tenantId: principal.tenantId });
    sendJson(res, 200, { resourceId: body.resourceId, hits });
    return true;
  }

  if (method === 'GET' && pathname === '/memories') {
    if (!requirePermission(principal, 'memories:read', res, sendJson)) return true;
    if (!memoryStore) {
      sendJson(res, 501, { error: 'Memory store is not configured on this server' });
      return true;
    }
    const resourceId = url.searchParams.get('resourceId')?.trim();
    if (!resourceId) {
      sendJson(res, 400, { error: 'Query parameter "resourceId" is required' });
      return true;
    }
    const threadId = url.searchParams.get('threadId')?.trim() || undefined;
    const includeExpired = url.searchParams.get('includeExpired') === 'true';
    const rawLimit = url.searchParams.get('limit');
    let limit: number | undefined;
    if (rawLimit !== null && rawLimit.trim() !== '') {
      const trimmedLimit = rawLimit.trim();
      const parsedLimit = /^\d+$/.test(trimmedLimit) ? Number(trimmedLimit) : NaN;
      if (!Number.isSafeInteger(parsedLimit) || parsedLimit < 1 || parsedLimit > MAX_LIST_LIMIT) {
        sendJson(res, 400, {
          error: 'Invalid request payload',
          issues: [`limit: must be an integer between 1 and ${MAX_LIST_LIMIT}`],
        });
        return true;
      }
      limit = parsedLimit;
    }

    const memories = await memoryStore.listMemories({
      tenantId: principal.tenantId,
      resourceId,
      ...(threadId !== undefined ? { threadId } : {}),
      includeExpired,
      ...(limit !== undefined ? { limit } : {}),
    });
    sendJson(res, 200, { resourceId, memories });
    return true;
  }

  const deleteMemoryMatch = /^\/memories\/([^/]+)$/.exec(pathname);
  if (method === 'DELETE' && deleteMemoryMatch) {
    if (!requirePermission(principal, 'memories:delete', res, sendJson)) return true;
    if (!memoryStore) {
      sendJson(res, 501, { error: 'Memory store is not configured on this server' });
      return true;
    }
    const memoryId = decodeURIComponent(deleteMemoryMatch[1]!);
    const deleted = await memoryStore.deleteMemory(memoryId, principal.tenantId);
    if (!deleted) {
      sendJson(res, 404, { error: `Memory "${memoryId}" not found` });
      return true;
    }
    sendJson(res, 200, { memoryId, deleted: true });
    return true;
  }

  return false;
}
