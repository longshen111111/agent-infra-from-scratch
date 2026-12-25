import crypto from 'node:crypto';
import type { Pool, PoolClient } from 'pg';
import {
  buildIdempotencyKey,
  type ClaimSideEffectResult,
  type SideEffectRecord,
  type SideEffectStatus,
  type SideEffectStore,
} from '@agent-infra/core';
import { LeaseLostError, type RunFence } from '../distributed/fencing.js';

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

interface FenceLockRow {
  lease_owner: string | null;
  /** PostgreSQL BIGINT 由 pg 驱动以 string 返回，必须通过 Number(...) 解析 */
  fencing_token: string | number;
  lease_expires_at: Date | string | null;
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
 * 纯子表写入围栏校验辅助：
 * 在写事务内对父表 `runs` 加 `FOR SHARE` 锁（绝不修改父表，因此无锁升级死锁风险），
 * 确保校验围栏令牌与写入子表之间不存在 TOCTOU 窗口；若租约已丢失或父行缺失则立即抛 LeaseLostError。
 */
export async function withFencedChildTransaction<T>(
  pool: Pool,
  fence: RunFence,
  expectedRunId: string | undefined,
  fn: (client: PoolClient) => Promise<T>,
): Promise<T> {
  if (expectedRunId !== undefined && fence.runId !== expectedRunId) {
    throw new LeaseLostError(
      fence,
      `Fence runId "${fence.runId}" does not match target run "${expectedRunId}"`,
    );
  }

  const client = await pool.connect();
  try {
    await client.query('BEGIN');

    const lockRes = await client.query<FenceLockRow>(
      `SELECT lease_owner, fencing_token, lease_expires_at FROM runs WHERE run_id = $1 FOR SHARE`,
      [fence.runId],
    );
    const row = lockRes.rows[0];
    if (!row) {
      throw new LeaseLostError(fence, `Run "${fence.runId}" not found while verifying fence`);
    }

    const currentToken = Number(row.fencing_token);
    if (
      row.lease_owner !== fence.ownerId ||
      currentToken !== fence.fencingToken ||
      row.lease_expires_at === null
    ) {
      throw new LeaseLostError(
        fence,
        `Fence mismatch on child-table write for run "${fence.runId}": expected active lease (${fence.ownerId}, token=${fence.fencingToken}), got (${row.lease_owner ?? 'null'}, token=${currentToken}, leaseExpiresAt=${row.lease_expires_at === null ? 'null' : 'active'})`,
      );
    }

    const result = await fn(client);
    await client.query('COMMIT');
    return result;
  } catch (err) {
    try {
      await client.query('ROLLBACK');
    } catch {
      // 忽略二次回滚错误，保留原始异常
    }
    throw err;
  } finally {
    client.release();
  }
}

/**
 * 模块 3 + 模块 4：事务型本地副作用存储（action_drafts）
 *
 * - 去重边界由 PostgreSQL 唯一约束 `UNIQUE(idempotency_key)` + `ON CONFLICT DO NOTHING` 兜底；
 * - 分布式模式下可通过 `withFence(fence)` 绑定围栏，在写事务内以 `runs FOR SHARE` 拦截僵尸 Worker 写入。
 */
export class PgActionDraftStore {
  constructor(
    private readonly pool: Pool,
    private readonly defaultFence?: RunFence,
  ) {}

  /** 返回绑定了分布式围栏的轻量包装实例，可直接传入现有工具工厂而不破坏接口 */
  withFence(fence: RunFence): PgActionDraftStore {
    return new PgActionDraftStore(this.pool, fence);
  }

  async createDraftIdempotent(
    input: CreateActionDraftInput,
    fence?: RunFence,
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

    const runInsert = async (
      queryable: Pick<Pool, 'query'> | Pick<PoolClient, 'query'>,
    ): Promise<{ draft: ActionDraftRecord; deduplicated: boolean }> => {
      const insertRes = await queryable.query<ActionDraftRow>(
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
      const existingRes = await queryable.query<ActionDraftRow>(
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
    };

    const activeFence = fence ?? this.defaultFence;
    if (activeFence) {
      return withFencedChildTransaction(this.pool, activeFence, input.runId, client =>
        runInsert(client),
      );
    }

    return runInsert(this.pool);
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
 * 模块 3 + 模块 4：非事务外部工具幂等账本（side_effects 表）
 *
 * 分布式模式下通过 `withFence(fence)` 在 `claim` / `markSucceeded` / `markFailed` 写事务内
 * 对父表 `runs` 加 `FOR SHARE` 锁校验围栏令牌，防止失租僵尸 Worker 篡改外部副作用账本。
 */
export class PgSideEffectStore implements SideEffectStore {
  constructor(
    private readonly pool: Pool,
    private readonly defaultFence?: RunFence,
  ) {}

  /** 返回绑定了分布式围栏的轻量包装实例，完全兼容 SideEffectStore 接口 */
  withFence(fence: RunFence): PgSideEffectStore {
    return new PgSideEffectStore(this.pool, fence);
  }

  async claim<TResult = unknown>(
    params: {
      idempotencyKey: string;
      runId: string;
      toolName: string;
      requestPayload: unknown;
    },
    fence?: RunFence,
  ): Promise<ClaimSideEffectResult<TResult>> {
    const runClaim = async (
      queryable: Pick<Pool, 'query'> | Pick<PoolClient, 'query'>,
    ): Promise<ClaimSideEffectResult<TResult>> => {
      const inserted = await queryable.query<SideEffectRow>(
        `
        INSERT INTO side_effects (
          idempotency_key, run_id, tool_name, status, request_payload_json,
          created_at, updated_at
        )
        VALUES ($1, $2, $3, 'in_progress', $4, clock_timestamp(), clock_timestamp())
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

      const existingRes = await queryable.query<SideEffectRow>(
        `SELECT * FROM side_effects WHERE idempotency_key = $1`,
        [params.idempotencyKey],
      );
      const existingRow = existingRes.rows[0];
      if (!existingRow) {
        throw new Error(`Side effect "${params.idempotencyKey}" conflicted but could not be reloaded`);
      }
      return {
        claimed: false,
        existing: rowToSideEffect<TResult>(existingRow),
      };
    };

    const activeFence = fence ?? this.defaultFence;
    if (activeFence) {
      return withFencedChildTransaction(this.pool, activeFence, params.runId, client =>
        runClaim(client),
      );
    }

    return runClaim(this.pool);
  }

  async markSucceeded<TResult = unknown>(
    idempotencyKey: string,
    result: TResult,
    fence?: RunFence,
  ): Promise<void> {
    const activeFence = fence ?? this.defaultFence;
    if (activeFence) {
      await withFencedChildTransaction(this.pool, activeFence, undefined, async client => {
        await client.query(
          `
          UPDATE side_effects
          SET status        = 'succeeded',
              result_json   = $2,
              error_message = NULL,
              updated_at    = clock_timestamp()
          WHERE idempotency_key = $1
            AND run_id = $3
          `,
          [idempotencyKey, JSON.stringify(result), activeFence.runId],
        );
      });
      return;
    }

    await this.pool.query(
      `
      UPDATE side_effects
      SET status        = 'succeeded',
          result_json   = $2,
          error_message = NULL,
          updated_at    = clock_timestamp()
      WHERE idempotency_key = $1
      `,
      [idempotencyKey, JSON.stringify(result)],
    );
  }

  async markFailed(
    idempotencyKey: string,
    errorMessage: string,
    fence?: RunFence,
  ): Promise<void> {
    const activeFence = fence ?? this.defaultFence;
    if (activeFence) {
      await withFencedChildTransaction(this.pool, activeFence, undefined, async client => {
        await client.query(
          `
          UPDATE side_effects
          SET status        = 'failed',
              error_message = $2,
              updated_at    = clock_timestamp()
          WHERE idempotency_key = $1
            AND run_id = $3
          `,
          [idempotencyKey, errorMessage, activeFence.runId],
        );
      });
      return;
    }

    await this.pool.query(
      `
      UPDATE side_effects
      SET status        = 'failed',
          error_message = $2,
          updated_at    = clock_timestamp()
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
