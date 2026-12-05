import { z } from 'zod';
import {
  CategorizedError,
  defineTool,
  executeIdempotentExternalWrite,
  type SideEffectStore,
} from '@agent-infra/core';
import type { ActionDraftRecord, PgActionDraftStore } from '../db/pg-side-effects.js';

export interface CreateActionDraftToolOptions {
  draftStore: PgActionDraftStore;
  /** 可选钩子（仅用于崩溃故障注入测试）：在 action_drafts COMMIT 之后、工具返回前触发 */
  onAfterDraftCommitted?: (draft: ActionDraftRecord, deduplicated: boolean) => Promise<void> | void;
}

/**
 * 事务型本地副作用工具：create_action_draft
 *
 * 幂等边界由 PostgreSQL `UNIQUE(idempotency_key)` + `ON CONFLICT DO NOTHING` 保证，
 * 且幂等键仅使用结构化业务身份字段（tenantId / service / actionType / evidenceLineNumbers），
 * 排除 LLM 自由文本 summary，确保崩溃重启后模型措辞微调仍能精确去重并返回原 draftId。
 */
export function createActionDraftTool(options: CreateActionDraftToolOptions) {
  return defineTool({
    name: 'create_action_draft',
    description:
      'Create an idempotent remediation action draft in PostgreSQL for operator approval.',
    inputSchema: z.object({
      tenantId: z.string().min(1),
      service: z.string().min(1),
      actionType: z.string().min(1),
      summary: z.string().min(1),
      evidenceLineNumbers: z.array(z.number().int().min(1)).min(1),
    }),
    execute: async (args, ctx) => {
      const { draft, deduplicated } = await options.draftStore.createDraftIdempotent({
        runId: ctx.runId,
        tenantId: args.tenantId,
        service: args.service,
        actionType: args.actionType,
        summary: args.summary,
        evidenceLineNumbers: args.evidenceLineNumbers,
      });

      if (options.onAfterDraftCommitted) {
        await options.onAfterDraftCommitted(draft, deduplicated);
      }

      return {
        draftId: draft.draftId,
        idempotencyKey: draft.idempotencyKey,
        status: draft.status,
        deduplicated,
      };
    },
  });
}

export interface ExternalTicketResult {
  ticketId: string;
  clientRef: string;
  service: string;
  incidentCode: string;
  title: string;
  status: string;
}

export interface CreateExternalTicketToolOptions {
  sideEffectStore: SideEffectStore;
  /** 外部工单服务基础地址，如 http://127.0.0.1:4010 */
  baseUrl: string;
  /**
   * - true（情况 A）：外部服务支持 HTTP `Idempotency-Key` 头，重入时携带同键安全重放 POST
   * - false（情况 B）：外部服务不支持 `Idempotency-Key`，必须先走 `GET /tickets?clientRef=...` 只读对账
   */
  supportsProviderIdempotencyKey: boolean;
  /** 单次外部写请求超时时间（毫秒），超时按 unknown_outcome 处理 */
  requestTimeoutMs?: number;
}

async function fetchWithTimeout(
  url: string,
  init: RequestInit,
  timeoutMs: number,
  outerSignal?: AbortSignal,
): Promise<Response> {
  const controller = new AbortController();
  let timedOut = false;

  const onOuterAbort = () => controller.abort();
  if (outerSignal) {
    if (outerSignal.aborted) {
      controller.abort();
    } else {
      outerSignal.addEventListener('abort', onOuterAbort, { once: true });
    }
  }

  const timer = setTimeout(() => {
    timedOut = true;
    controller.abort();
  }, timeoutMs);

  try {
    return await fetch(url, {
      ...init,
      signal: controller.signal,
    });
  } catch (err) {
    if (timedOut) {
      throw new CategorizedError(`External HTTP request timed out after ${timeoutMs}ms`, {
        category: 'unknown_outcome',
        code: 'ETIMEDOUT',
        cause: err,
      });
    }
    throw err;
  } finally {
    clearTimeout(timer);
    outerSignal?.removeEventListener('abort', onOuterAbort);
  }
}

/**
 * 非事务型外部副作用工具：create_external_ticket
 *
 * 完整支持：
 * - 情况 A（支持 HTTP Idempotency-Key 头透传）
 * - 情况 B（不支持 Idempotency-Key，依赖本地 side_effects in_progress 占位 + 只读 GET 对账）
 */
export function createExternalTicketTool(options: CreateExternalTicketToolOptions) {
  const timeoutMs = options.requestTimeoutMs ?? 1500;

  return defineTool({
    name: 'create_external_ticket',
    description:
      'Create an incident ticket in an external non-transactional ticket system with idempotency protection.',
    inputSchema: z.object({
      tenantId: z.string().min(1),
      service: z.string().min(1),
      incidentCode: z.string().min(1),
      title: z.string().min(1),
      evidenceLineNumbers: z.array(z.number().int().min(1)).min(1),
    }),
    execute: async (args, ctx) => {
      const normalizedLines = [...new Set(args.evidenceLineNumbers)].sort((a, b) => a - b);

      const reconcile = options.supportsProviderIdempotencyKey
        ? undefined
        : async (idempotencyKey: string): Promise<ExternalTicketResult | null> => {
            const url = `${options.baseUrl}/tickets?clientRef=${encodeURIComponent(idempotencyKey)}`;
            const res = await fetchWithTimeout(
              url,
              { method: 'GET' },
              timeoutMs,
              ctx.abortSignal,
            );
            if (res.status === 404) {
              return null;
            }
            if (!res.ok) {
              throw new CategorizedError(`External reconcile GET failed with status ${res.status}`, {
                category: res.status >= 500 || res.status === 429 ? 'retryable' : 'non_retryable',
                statusCode: res.status,
              });
            }
            const body = (await res.json()) as { ticket: ExternalTicketResult | null };
            return body.ticket ?? null;
          };

      const outcome = await executeIdempotentExternalWrite<ExternalTicketResult>({
        store: options.sideEffectStore,
        runId: ctx.runId,
        toolName: 'create_external_ticket',
        identityArgs: {
          tenantId: args.tenantId,
          service: args.service,
          incidentCode: args.incidentCode,
          evidenceLineNumbers: normalizedLines,
        },
        requestPayload: args,
        supportsProviderIdempotencyKey: options.supportsProviderIdempotencyKey,
        reconcile,
        execute: async idempotencyKey => {
          const headers: Record<string, string> = {
            'content-type': 'application/json',
          };
          if (options.supportsProviderIdempotencyKey) {
            headers['Idempotency-Key'] = idempotencyKey;
          }

          const res = await fetchWithTimeout(
            `${options.baseUrl}/tickets`,
            {
              method: 'POST',
              headers,
              body: JSON.stringify({
                clientRef: idempotencyKey,
                tenantId: args.tenantId,
                service: args.service,
                incidentCode: args.incidentCode,
                title: args.title,
                evidenceLineNumbers: normalizedLines,
              }),
            },
            timeoutMs,
            ctx.abortSignal,
          );

          if (!res.ok) {
            const text = await res.text();
            throw new CategorizedError(
              `External ticket POST failed (${res.status}): ${text}`,
              {
                category:
                  res.status === 500 || res.status === 504 || res.status === 408
                    ? 'unknown_outcome'
                    : res.status === 429 || res.status === 502 || res.status === 503
                      ? 'retryable'
                      : 'non_retryable',
                statusCode: res.status,
              },
            );
          }

          const data = (await res.json()) as { ticket: ExternalTicketResult };
          return data.ticket;
        },
      });

      return {
        ticketId: outcome.result.ticketId,
        idempotencyKey: outcome.idempotencyKey,
        source: outcome.source,
        ticket: outcome.result,
      };
    },
  });
}
