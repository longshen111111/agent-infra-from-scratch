import crypto from 'node:crypto';
import type { Pool } from 'pg';
import {
  buildIdempotencyKey,
  type ClaimSideEffectResult,
  type SideEffectRecord,
  type SideEffectStatus,
  type SideEffectStore,
} from '@agent-infra/core';

export interface ActionDraftRecord {
  draftId: string;
  runId: string;
  idempotencyKey: string;
  tenantId: string;
  service: string;
  actionType: string;
  summary: string;
  payload: Record<string, unknown>;
  status: string;
  createdAt: string;
}

export interface CreateActionDraftInput {
  runId: string;
  tenantId: string;
  service: string;
  actionType: string;
  /** 仅用于展示与审批说明，严禁纳入幂等键哈希，防止 LLM 重跑改写措辞导致去重失效 */
  summary: string;
  /** 结构化证据行号（排序后纳入幂等键身份） */
  evidenceLineNumbers: number[];
  payload?: Record<string, unknown>;
}

interface ActionDraftRow {
  draft_id: string;
  run_id: string;
  idempotency_key: string;
  tenant_id: string;
  service: string;
  action_type: string;
  summary: string;
  payload_json: Record<string, unknown>;
  status: string;
  created_at: Date | string;
}

function toIso(value: Date | string): string {
  return value instanceof Date ? value.toISOString() : new Date(value).toISOString();
}

function rowToActionDraft(row: ActionDraftRow): ActionDraftRecord {
  return {
    draftId: row.draft_id,
    runId: row.run_id,
    idempotencyKey: row.idempotency_key,
    tenantId: row.tenant_id,
    service: row.service,
    actionType: row.action_type,
    summary: row.summary,
    payload: row.payload_json ?? {},
    status: row.status,
    createdAt: toIso(row.created_at),
  };
}

/**
 * 模块 3：事务型本地副作用存储（action_drafts）
 *
 * 去重边界完全由 PostgreSQL 唯一约束 `UNIQUE(idempotency_key)` + `ON CONFLICT DO NOTHING` 兜底：
 * - 即使进程在 `action_drafts` COMMIT 之后、Checkpoint/Run 确认之前被 `SIGKILL` 杀掉，
 *   重启恢复重跑该步骤时，PG 唯一约束直接拦下重复插入，并通过反查返回原始 `draftId`。
 */
export class PgActionDraftStore {
  constructor(private readonly pool: Pool) {}

  async createDraftIdempotent(
    input: CreateActionDraftInput,
  ): Promise<{ draft: ActionDraftRecord; deduplicated: boolean }> {
    const normalizedLines = [...new Set(input.evidenceLineNumbers)].sort((a, b) => a - b);
    const idempotencyKey = buildIdempotencyKey({
      runId: input.runId,
      toolName: 'create_action_draft',
      identityArgs: {
        tenantId: input.tenantId,
        service: input.service,
        actionType: input.actionType,
        evidenceLineNumbers: normalizedLines,
      },
    });

    const draftId = `draft_${crypto.randomUUID().replace(/-/g, '').slice(0, 12)}`;
    const payload = {
      ...(input.payload ?? {}),
      evidenceLineNumbers: normalizedLines,
    };

    const insertRes = await this.pool.query<ActionDraftRow>(
      `
      INSERT INTO action_drafts (
        draft_id, run_id, idempotency_key, tenant_id, service,
        action_type, summary, payload_json, status
      )
      VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'pending_approval')
      ON CONFLICT (idempotency_key) DO NOTHING
      RETURNING *
      `,
      [
        draftId,
        input.runId,
        idempotencyKey,
        input.tenantId,
        input.service,
        input.actionType,
        input.summary,
        JSON.stringify(payload),
      ],
    );

    if (insertRes.rows.length > 0) {
      return {
        draft: rowToActionDraft(insertRes.rows[0]!),
        deduplicated: false,
      };
    }

    // 命中 UNIQUE(idempotency_key) 冲突：反查并返回最初落库的权威记录与原 draftId
    const existingRes = await this.pool.query<ActionDraftRow>(
      `SELECT * FROM action_drafts WHERE idempotency_key = $1`,
      [idempotencyKey],
    );
    if (existingRes.rows.length === 0) {
      throw new Error(`Idempotency conflict on "${idempotencyKey}" but existing draft not found`);
    }
    return {
      draft: rowToActionDraft(existingRes.rows[0]!),
      deduplicated: true,
    };
  }

  async listDraftsByRun(runId: string): Promise<ActionDraftRecord[]> {
    const res = await this.pool.query<ActionDraftRow>(
      `SELECT * FROM action_drafts WHERE run_id = $1 ORDER BY created_at ASC`,
      [runId],
    );
    return res.rows.map(rowToActionDraft);
  }
}

interface SideEffectRow {
  idempotency_key: string;
  run_id: string;
  tool_name: string;
  status: SideEffectStatus;
  request_payload_json: unknown;
  result_json: unknown;
  error_message: string | null;
  created_at: Date | string;
  updated_at: Date | string;
}

function rowToSideEffect<TResult = unknown>(row: SideEffectRow): SideEffectRecord<TResult> {
  const rec: SideEffectRecord<TResult> = {
    idempotencyKey: row.idempotency_key,
    runId: row.run_id,
    toolName: row.tool_name,
    status: row.status,
    requestPayload: row.request_payload_json,
    createdAt: toIso(row.created_at),
    updatedAt: toIso(row.updated_at),
  };
  if (row.result_json !== null && row.result_json !== undefined) {
    rec.result = row.result_json as TResult;
  }
  if (row.error_message !== null) {
    rec.errorMessage = row.error_message;
  }
  return rec;
}

/**
 * 模块 3：非事务外部工具幂等账本（side_effects 表）
 */
export class PgSideEffectStore implements SideEffectStore {
  constructor(private readonly pool: Pool) {}

  async claim<TResult = unknown>(params: {
    idempotencyKey: string;
    runId: string;
    toolName: string;
    requestPayload: unknown;
  }): Promise<ClaimSideEffectResult<TResult>> {
    const inserted = await this.pool.query<SideEffectRow>(
      `
      INSERT INTO side_effects (
        idempotency_key, run_id, tool_name, status, request_payload_json
      )
      VALUES ($1, $2, $3, 'in_progress', $4)
      ON CONFLICT (idempotency_key) DO NOTHING
      RETURNING *
      `,
      [
        params.idempotencyKey,
        params.runId,
        params.toolName,
        JSON.stringify(params.requestPayload ?? {}),
      ],
    );

    if (inserted.rows.length > 0) {
      return {
        claimed: true,
        record: rowToSideEffect<TResult>(inserted.rows[0]!),
      };
    }

    const existing = await this.get<TResult>(params.idempotencyKey);
    if (!existing) {
      throw new Error(`Side effect "${params.idempotencyKey}" conflicted but could not be reloaded`);
    }
    return {
      claimed: false,
      existing,
    };
  }

  async markSucceeded<TResult = unknown>(idempotencyKey: string, result: TResult): Promise<void> {
    await this.pool.query(
      `
      UPDATE side_effects
      SET status        = 'succeeded',
          result_json   = $2,
          error_message = NULL,
          updated_at    = NOW()
      WHERE idempotency_key = $1
      `,
      [idempotencyKey, JSON.stringify(result)],
    );
  }

  async markFailed(idempotencyKey: string, errorMessage: string): Promise<void> {
    await this.pool.query(
      `
      UPDATE side_effects
      SET status        = 'failed',
          error_message = $2,
          updated_at    = NOW()
      WHERE idempotency_key = $1
      `,
      [idempotencyKey, errorMessage],
    );
  }

  async get<TResult = unknown>(idempotencyKey: string): Promise<SideEffectRecord<TResult> | undefined> {
    const res = await this.pool.query<SideEffectRow>(
      `SELECT * FROM side_effects WHERE idempotency_key = $1`,
      [idempotencyKey],
    );
    const row = res.rows[0];
    return row ? rowToSideEffect<TResult>(row) : undefined;
  }
}
