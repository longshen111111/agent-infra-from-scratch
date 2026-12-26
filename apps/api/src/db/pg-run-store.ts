import { EventEmitter } from 'node:events';
import type { Pool, PoolClient } from 'pg';
import {
  DEFAULT_TENANT_ID,
  type AuthPrincipal,
  type BudgetConfig,
  type DiagnosticReport,
  type LoopInitialState,
  type Message,
  type PendingToolApproval,
  type StepCommitData,
  type TokenUsage,
} from '@agent-infra/core';
import { assertValidTransition, isTerminalStatus, type RunStatus } from '../state-machine.js';
import { LeaseLostError, type RunFence } from '../distributed/fencing.js';
import type { FairSchedulingPolicy } from '../fair-scheduling.js';
import type {
  ApprovalRecord,
  DecideApprovalParams,
  DecideApprovalResult,
  ReapExpiredApprovalsResult,
  SuspendRunForApprovalParams,
  SuspendRunForApprovalResult,
} from '../approvals.js';
import {
  cancelPendingApprovalsForRun,
  decideApproval as decideApprovalTx,
  getApproval as getApprovalQuery,
  listApprovalsByRun as listApprovalsByRunQuery,
  loadApprovalResolutionForPending,
  reapExpiredApprovals as reapExpiredApprovalsTx,
  suspendRunForApproval as suspendRunForApprovalTx,
  type PgApprovalStoreContext,
} from './pg-approval-store.js';
import {
  PgScheduler,
  enforcePgTenantQuota,
  notifyTenantQueueIfAvailable,
} from './pg-scheduler.js';
import type {
  ClaimedRun,
  ClaimNextRunParams,
  CreateRunWithEventParams,
  ReapResult,
  RenewLeasesParams,
  RunEvent,
  RunEventListener,
  RunEventType,
  RunRecord,
  RunStopReason,
  RunStore,
  TransitionRunWithEventParams,
  TransitionRunWithEventResult,
} from '../run-store.js';

export interface RunRow {
  run_id: string;
  tenant_id: string;
  priority: number;
  principal_json: AuthPrincipal | null;
  status: RunStatus;
  user_prompt: string;
  system_prompt: string | null;
  budget_json: Partial<BudgetConfig> | null;
  last_seq: number;
  step_count: number;
  usage_json: TokenUsage | null;
  report_json: DiagnosticReport | null;
  stop_reason: RunStopReason | null;
  error_message: string | null;
  created_at: Date | string;
  updated_at: Date | string;
  started_at: Date | string | null;
  finished_at: Date | string | null;
  lease_owner: string | null;
  lease_expires_at: Date | string | null;
  /** PostgreSQL BIGINT 由 pg 驱动以 string 返回，必须通过 Number(...) 解析 */
  fencing_token: string | number;
  attempt_count: number;
  max_attempts: number;
  next_attempt_at: Date | string;
  approval_timeout_ms: number | null;
  pending_approval_id?: string | null;
}

export interface RunEventRow {
  run_id: string;
  seq: number;
  type: RunEventType;
  payload_json: Record<string, unknown>;
  created_at: Date | string;
}

interface CheckpointRow {
  step: number;
  last_msg_seq: number;
  usage_json: TokenUsage;
  observed_log_lines_json: number[];
  call_signature_counts_json: Record<string, number>;
  pending_approval_json: PendingToolApproval | null;
}

interface RunMessageRow {
  msg_seq: number;
  message_json: Message;
}

function toIso(value: Date | string): string {
  return value instanceof Date ? value.toISOString() : new Date(value).toISOString();
}

function rowToRunRecord(row: RunRow): RunRecord {
  const record: RunRecord = {
    runId: row.run_id,
    tenantId: row.tenant_id,
    priority: Number(row.priority),
    status: row.status,
    userPrompt: row.user_prompt,
    createdAt: toIso(row.created_at),
    updatedAt: toIso(row.updated_at),
  };
  if (row.principal_json !== null && row.principal_json !== undefined) record.principal = row.principal_json;
  if (row.system_prompt !== null) record.systemPrompt = row.system_prompt;
  if (row.budget_json !== null) record.budget = row.budget_json;
  if (row.started_at !== null) record.startedAt = toIso(row.started_at);
  if (row.finished_at !== null) record.finishedAt = toIso(row.finished_at);
  if (row.report_json !== null) record.report = row.report_json;
  if (row.stop_reason !== null) record.stopReason = row.stop_reason;
  if (row.error_message !== null) record.errorMessage = row.error_message;
  if (row.step_count > 0 || row.usage_json !== null) record.stepCount = row.step_count;
  if (row.usage_json !== null) record.usage = row.usage_json;
  if (row.lease_owner !== null && row.lease_owner !== undefined) record.leaseOwner = row.lease_owner;
  if (row.lease_expires_at !== null && row.lease_expires_at !== undefined) record.leaseExpiresAt = toIso(row.lease_expires_at);
  if (row.fencing_token !== null && row.fencing_token !== undefined) record.fencingToken = Number(row.fencing_token);
  if (row.attempt_count !== null && row.attempt_count !== undefined) record.attemptCount = Number(row.attempt_count);
  if (row.max_attempts !== null && row.max_attempts !== undefined) record.maxAttempts = Number(row.max_attempts);
  if (row.next_attempt_at !== null && row.next_attempt_at !== undefined) record.nextAttemptAt = toIso(row.next_attempt_at);
  if (row.approval_timeout_ms !== null && row.approval_timeout_ms !== undefined) record.approvalTimeoutMs = Number(row.approval_timeout_ms);
  if (row.status === 'waiting_approval' && row.pending_approval_id) record.pendingApprovalId = row.pending_approval_id;
  return record;
}

function rowToRunEvent(row: RunEventRow): RunEvent {
  return {
    seq: row.seq,
    runId: row.run_id,
    type: row.type,
    timestamp: toIso(row.created_at),
    payload: row.payload_json ?? {},
  };
}

function assertRunFence(
  runId: string,
  row: {
    lease_owner: string | null;
    fencing_token: string | number;
    lease_expires_at: Date | string | null;
  },
  fence: RunFence,
): void {
  const currentToken = Number(row.fencing_token);
  if (
    fence.runId !== runId ||
    row.lease_owner !== fence.ownerId ||
    currentToken !== fence.fencingToken ||
    row.lease_expires_at === null
  ) {
    throw new LeaseLostError(
      fence,
      `Fence mismatch for run "${runId}": expected active lease (${fence.ownerId}, token=${fence.fencingToken}), got (${row.lease_owner ?? 'null'}, token=${currentToken}, leaseExpiresAt=${row.lease_expires_at === null ? 'null' : 'active'})`,
    );
  }
}

export interface PgRunStoreOptions {
  pool: Pool;
  fairSchedulingPolicy?: Partial<FairSchedulingPolicy>;
  enforceTenantQuota?: boolean;
  /** 可选测试钩子：在 COMMIT 前注入故障，验证 Post-Commit Broadcast 绝不泄露未提交事件 */
  onBeforeCommit?: (operation: string, runId: string) => Promise<void> | void;
  /** 可选测试钩子：模拟历史事件查询延迟 */
  onBeforeListEvents?: (runId: string, afterSeq: number) => Promise<void> | void;
}

/**
 * 模块 3 + 模块 4：基于真实 PostgreSQL 的持久化与分布式调度 RunStore
 *
 * 核心工程铁律：
 * 1. 短事务原则：数据库事务只包裹元数据/事件/书签写入，绝不跨 LLM 推理或外部 HTTP 调用；
 * 2. 行锁串行化：所有对 `runs` 的围栏写操作统一使用 `SELECT ... FROM runs WHERE run_id = $1 FOR UPDATE`
 *    （严禁 `FOR SHARE` 升级锁引发死锁），串行化状态迁移、`last_seq` 递增与围栏令牌校验；
 * 3. 统一时钟基准：全部租约到期/抢占/续约/收割计算严格使用 PostgreSQL `clock_timestamp()`；
 * 4. 事务内 `pg_notify` + Post-Commit Broadcast：跨节点门铃通知与本地 EventEmitter 均仅在 COMMIT 后生效。
 */
export class PgRunStore implements RunStore {
  private readonly pool: Pool;
  private readonly bus = new EventEmitter();
  private readonly onBeforeCommit?: (operation: string, runId: string) => Promise<void> | void;
  private readonly onBeforeListEvents?: (runId: string, afterSeq: number) => Promise<void> | void;
  private readonly enforceTenantQuota: boolean;
  private readonly approvalCtx: PgApprovalStoreContext;
  private readonly scheduler: PgScheduler;

  constructor(options: PgRunStoreOptions) {
    this.pool = options.pool;
    this.bus.setMaxListeners(0);
    this.onBeforeCommit = options.onBeforeCommit;
    this.onBeforeListEvents = options.onBeforeListEvents;
    this.enforceTenantQuota = options.enforceTenantQuota ?? false;
    this.approvalCtx = {
      pool: this.pool,
      withTransaction: (op, runId, fn) => this.withTransaction(op, runId, fn),
      emitEvent: (runId, event) => this.bus.emit(this.channel(runId), event),
      rowToRunRecord,
      rowToRunEvent,
      assertRunFence,
    };
    this.scheduler = new PgScheduler({
      pool: this.pool,
      fairSchedulingPolicy: options.fairSchedulingPolicy,
      withTransaction: (op, runId, fn) => this.withTransaction(op, runId, fn),
      emitEvent: (runId, event) => this.bus.emit(this.channel(runId), event),
      rowToRunRecord,
      rowToRunEvent,
    });
  }

  private async withTransaction<T>(
    operation: string,
    runId: string,
    fn: (client: PoolClient) => Promise<T>,
  ): Promise<T> {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const result = await fn(client);
      if (this.onBeforeCommit) {
        await this.onBeforeCommit(operation, runId);
      }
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

  async createRunWithEvent(
    record: RunRecord,
    eventType?: RunEventType,
    eventPayload?: Record<string, unknown>,
  ): Promise<{ run: RunRecord; event: RunEvent }>;
  async createRunWithEvent(
    params: CreateRunWithEventParams,
  ): Promise<{ run: RunRecord; event: RunEvent }>;
  async createRunWithEvent(
    recordOrParams: RunRecord | CreateRunWithEventParams,
    eventTypeArg?: RunEventType,
    eventPayloadArg?: Record<string, unknown>,
  ): Promise<{ run: RunRecord; event: RunEvent }> {
    const isParamsObj = 'record' in recordOrParams;
    const record = isParamsObj ? recordOrParams.record : recordOrParams;
    const eventType = isParamsObj
      ? (recordOrParams.eventType ?? 'run.queued')
      : (eventTypeArg ?? 'run.queued');
    const eventPayload = isParamsObj
      ? (recordOrParams.eventPayload ?? { status: record.status })
      : (eventPayloadArg ?? { status: record.status });
    const maxAttempts = isParamsObj
      ? (recordOrParams.maxAttempts ?? record.maxAttempts ?? 3)
      : (record.maxAttempts ?? 3);
    const enforceQuota =
      (isParamsObj ? recordOrParams.enforceTenantQuota : undefined) ?? this.enforceTenantQuota;
    const tenantId = record.tenantId ?? DEFAULT_TENANT_ID;

    const committed = await this.withTransaction('createRunWithEvent', record.runId, async client => {
      const priority = enforceQuota
        ? await enforcePgTenantQuota(client, tenantId, record.priority)
        : (record.priority ?? 0);

      const insertRun = await client.query<RunRow>(
        `
        INSERT INTO runs (
          run_id, tenant_id, priority, principal_json, status, user_prompt, system_prompt, budget_json,
          last_seq, step_count, created_at, updated_at,
          max_attempts, next_attempt_at, approval_timeout_ms
        )
        VALUES ($1, $2, $3, $4::jsonb, $5, $6, $7, $8, 1, 0, $9, $10, $11, COALESCE($12::timestamptz, clock_timestamp()), $13)
        RETURNING *
        `,
        [
          record.runId,
          tenantId,
          priority,
          record.principal ? JSON.stringify(record.principal) : null,
          record.status,
          record.userPrompt,
          record.systemPrompt ?? null,
          record.budget ? JSON.stringify(record.budget) : null,
          record.createdAt,
          record.updatedAt,
          maxAttempts,
          record.nextAttemptAt ?? null,
          record.approvalTimeoutMs ?? null,
        ],
      );

      const insertEvent = await client.query<RunEventRow>(
        `
        INSERT INTO run_events (run_id, seq, type, payload_json, created_at)
        VALUES ($1, 1, $2, $3, $4)
        RETURNING run_id, seq, type, payload_json, created_at
        `,
        [record.runId, eventType, JSON.stringify(eventPayload), record.createdAt],
      );

      // 事务内 pg_notify：仅在 COMMIT 成功后对 LISTEN 端可见，ROLLBACK 自动丢弃
      await client.query(
        `SELECT pg_notify('run_available', $1), pg_notify('run_events', $2)`,
        [enforceQuota ? tenantId : record.runId, record.runId],
      );

      return {
        run: rowToRunRecord(insertRun.rows[0]!),
        event: rowToRunEvent(insertEvent.rows[0]!),
      };
    });

    // Post-Commit Broadcast：事务已持久提交后才广播给本地在线 SSE 订阅者
    this.bus.emit(this.channel(record.runId), committed.event);
    return committed;
  }

  async getRun(runId: string, tenantId?: string): Promise<RunRecord | undefined> {
    const res = await this.pool.query<RunRow>(
      `
      SELECT r.*,
             CASE WHEN r.status = 'waiting_approval' THEN p.approval_id ELSE NULL END AS pending_approval_id
      FROM runs AS r
      LEFT JOIN LATERAL (
        SELECT approval_id FROM run_approvals
        WHERE run_id = r.run_id AND status = 'pending'
        ORDER BY created_at ASC LIMIT 1
      ) AS p ON r.status = 'waiting_approval'
      WHERE r.run_id = $1 AND ($2::text IS NULL OR r.tenant_id = $2::text)
      `,
      [runId, tenantId ?? null],
    );
    const row = res.rows[0];
    return row ? rowToRunRecord(row) : undefined;
  }

  async listIncompleteRuns(): Promise<RunRecord[]> {
    const res = await this.pool.query<RunRow>(
      `
      SELECT * FROM runs
      WHERE status IN ('queued', 'running', 'cancelling')
      ORDER BY created_at ASC
      `,
    );
    return res.rows.map(rowToRunRecord);
  }

  async transitionRunWithEvent(
    params: TransitionRunWithEventParams,
  ): Promise<TransitionRunWithEventResult | null> {
    const committed = await this.withTransaction(
      'transitionRunWithEvent',
      params.runId,
      async client => {
        // 行级排他锁 FOR UPDATE：串行化并发状态迁移、事件编号与围栏校验
        const locked = await client.query<RunRow>(
          `SELECT * FROM runs WHERE run_id = $1 FOR UPDATE`,
          [params.runId],
        );
        const current = locked.rows[0];
        if (!current) {
          if (params.fence) {
            throw new LeaseLostError(params.fence, `Run "${params.runId}" not found`);
          }
          return null;
        }

        if (params.fence) {
          assertRunFence(params.runId, current, params.fence);
        }

        if (params.expectedStatuses && !params.expectedStatuses.includes(current.status)) {
          return {
            applied: false,
            run: rowToRunRecord(current),
          } satisfies TransitionRunWithEventResult;
        }

        assertValidTransition(params.runId, current.status, params.to);

        const cancelledApprovals =
          current.status === 'waiting_approval' && params.to === 'cancelled'
            ? await cancelPendingApprovalsForRun(
                client,
                this.approvalCtx,
                params.runId,
                current.last_seq + 1,
                typeof params.eventPayload?.reason === 'string' &&
                  params.eventPayload.reason.length > 0
                  ? params.eventPayload.reason
                  : 'run_cancelled',
              )
            : { events: [] as RunEvent[], nextSeq: current.last_seq + 1 };

        const nextSeq = cancelledApprovals.nextSeq;
        const patch = params.patch ?? {};
        const terminal = isTerminalStatus(params.to);

        const updatedRun = await client.query<RunRow>(
          `
          UPDATE runs
          SET status           = $2,
              last_seq         = $3,
              updated_at       = clock_timestamp(),
              started_at       = COALESCE($4::timestamptz, started_at),
              finished_at      = CASE
                                   WHEN $11::boolean THEN COALESCE($5::timestamptz, finished_at, clock_timestamp())
                                   ELSE COALESCE($5::timestamptz, finished_at)
                                 END,
              report_json      = COALESCE($6::jsonb, report_json),
              stop_reason      = COALESCE($7::text, stop_reason),
              error_message    = COALESCE($8::text, error_message),
              step_count       = COALESCE($9::integer, step_count),
              usage_json       = COALESCE($10::jsonb, usage_json),
              lease_expires_at = CASE WHEN $11::boolean THEN NULL ELSE lease_expires_at END
          WHERE run_id = $1
          RETURNING *
          `,
          [
            params.runId,
            params.to,
            nextSeq,
            patch.startedAt ?? null,
            patch.finishedAt ?? null,
            patch.report ? JSON.stringify(patch.report) : null,
            patch.stopReason ?? null,
            patch.errorMessage ?? null,
            patch.stepCount ?? null,
            patch.usage ? JSON.stringify(patch.usage) : null,
            terminal,
          ],
        );

        const insertedEvent = await client.query<RunEventRow>(
          `
          INSERT INTO run_events (run_id, seq, type, payload_json, created_at)
          VALUES ($1, $2, $3, $4, clock_timestamp())
          RETURNING run_id, seq, type, payload_json, created_at
          `,
          [
            params.runId,
            nextSeq,
            params.eventType,
            JSON.stringify(params.eventPayload ?? { status: params.to }),
          ],
        );

        if (params.to === 'cancelling') {
          await client.query(
            `SELECT pg_notify('run_events', $1), pg_notify('run_cancel', $1)`,
            [params.runId],
          );
        } else {
          await client.query(`SELECT pg_notify('run_events', $1)`, [params.runId]);
        }

        if (terminal) {
          await notifyTenantQueueIfAvailable(client, current.tenant_id);
        }

        const runEvent = rowToRunEvent(insertedEvent.rows[0]!);
        return {
          applied: true,
          run: rowToRunRecord(updatedRun.rows[0]!),
          event: runEvent,
          emittedEvents: [...cancelledApprovals.events, runEvent],
        };
      },
    );

    if (committed?.applied) {
      for (const event of committed.emittedEvents) {
        this.bus.emit(this.channel(params.runId), event);
      }
      return { applied: true, run: committed.run, event: committed.event };
    }
    return committed;
  }

  async appendEvent(
    runId: string,
    type: RunEventType,
    payload: Record<string, unknown> = {},
    fence?: RunFence,
  ): Promise<RunEvent> {
    const committedEvent = await this.withTransaction('appendEvent', runId, async client => {
      const locked = await client.query<{
        last_seq: number;
        lease_owner: string | null;
        fencing_token: string | number;
        lease_expires_at: Date | string | null;
      }>(
        `SELECT last_seq, lease_owner, fencing_token, lease_expires_at FROM runs WHERE run_id = $1 FOR UPDATE`,
        [runId],
      );
      if (locked.rows.length === 0) {
        if (fence) {
          throw new LeaseLostError(fence, `Run "${runId}" not found`);
        }
        throw new Error(`Run "${runId}" not found`);
      }

      const row = locked.rows[0]!;
      if (fence) {
        assertRunFence(runId, row, fence);
      }

      const nextSeq = row.last_seq + 1;

      await client.query(
        `UPDATE runs SET last_seq = $2, updated_at = clock_timestamp() WHERE run_id = $1`,
        [runId, nextSeq],
      );

      const inserted = await client.query<RunEventRow>(
        `
        INSERT INTO run_events (run_id, seq, type, payload_json, created_at)
        VALUES ($1, $2, $3, $4, clock_timestamp())
        RETURNING run_id, seq, type, payload_json, created_at
        `,
        [runId, nextSeq, type, JSON.stringify(payload)],
      );

      await client.query(`SELECT pg_notify('run_events', $1)`, [runId]);

      return rowToRunEvent(inserted.rows[0]!);
    });

    // Post-Commit Broadcast：严格在 COMMIT 成功后推送
    this.bus.emit(this.channel(runId), committedEvent);
    return committedEvent;
  }

  async commitStepCheckpoint(data: StepCommitData, fence?: RunFence): Promise<void> {
    await this.withTransaction('commitStepCheckpoint', data.runId, async client => {
      // 若携带围栏，必须先对 runs 加排他行锁 FOR UPDATE 校验围栏，杜绝 FOR SHARE -> FOR UPDATE 死锁
      if (fence) {
        const locked = await client.query<{
          lease_owner: string | null;
          fencing_token: string | number;
          lease_expires_at: Date | string | null;
        }>(
          `SELECT lease_owner, fencing_token, lease_expires_at FROM runs WHERE run_id = $1 FOR UPDATE`,
          [data.runId],
        );
        if (locked.rows.length === 0) {
          throw new LeaseLostError(fence, `Run "${data.runId}" not found`);
        }
        assertRunFence(data.runId, locked.rows[0]!, fence);
      }

      // 1. 仅追加本步增量消息到 run_messages（O(1) 写入，彻底告别 O(N^2) 快照复制）
      for (const item of data.newMessages) {
        await client.query(
          `
          INSERT INTO run_messages (run_id, msg_seq, role, message_json)
          VALUES ($1, $2, $3, $4)
          ON CONFLICT (run_id, msg_seq) DO NOTHING
          `,
          [data.runId, item.msgSeq, item.message.role, JSON.stringify(item.message)],
        );
      }

      // 2. 写入本步轻量级书签 checkpoints（仅记录 last_msg_seq 与控制面状态）
      await client.query(
        `
        INSERT INTO checkpoints (
          run_id, step, last_msg_seq, usage_json,
          observed_log_lines_json, call_signature_counts_json, pending_approval_json
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7)
        ON CONFLICT (run_id, step) DO UPDATE
        SET last_msg_seq               = EXCLUDED.last_msg_seq,
            usage_json                 = EXCLUDED.usage_json,
            observed_log_lines_json    = EXCLUDED.observed_log_lines_json,
            call_signature_counts_json = EXCLUDED.call_signature_counts_json,
            pending_approval_json      = EXCLUDED.pending_approval_json
        `,
        [
          data.runId,
          data.checkpoint.step,
          data.checkpoint.lastMsgSeq,
          JSON.stringify(data.checkpoint.usage),
          JSON.stringify(data.checkpoint.observedLogLines),
          JSON.stringify(data.checkpoint.callSignatureCounts),
          data.checkpoint.pendingApproval ? JSON.stringify(data.checkpoint.pendingApproval) : null,
        ],
      );

      // 3. 同步更新父表 runs 的进度摘要字段
      await client.query(
        `
        UPDATE runs
        SET step_count = $2,
            usage_json = $3,
            updated_at = clock_timestamp()
        WHERE run_id = $1
        `,
        [data.runId, data.checkpoint.step, JSON.stringify(data.checkpoint.usage)],
      );
    });
  }

  claimNextRun(params: ClaimNextRunParams): Promise<ClaimedRun | null> {
    return this.scheduler.claimNextRun(params);
  }

  renewLeases(params: RenewLeasesParams): Promise<string[]> {
    return this.scheduler.renewLeases(params);
  }

  releaseLease(fence: RunFence): Promise<boolean> {
    return this.scheduler.releaseLease(fence);
  }

  reapExpiredRuns(params?: { limit?: number }): Promise<ReapResult> {
    return this.scheduler.reapExpiredRuns(params);
  }

  async loadRecoveryState(runId: string): Promise<LoopInitialState | undefined> {
    const cpRes = await this.pool.query<CheckpointRow>(
      `
      SELECT step, last_msg_seq, usage_json,
             observed_log_lines_json, call_signature_counts_json, pending_approval_json
      FROM checkpoints
      WHERE run_id = $1
      ORDER BY step DESC
      LIMIT 1
      `,
      [runId],
    );
    const latest = cpRes.rows[0];
    if (!latest) {
      return undefined;
    }

    const msgRes = await this.pool.query<RunMessageRow>(
      `
      SELECT msg_seq, message_json
      FROM run_messages
      WHERE run_id = $1 AND msg_seq <= $2
      ORDER BY msg_seq ASC
      `,
      [runId, latest.last_msg_seq],
    );

    const state: LoopInitialState = {
      stepCount: latest.step,
      messages: msgRes.rows.map(r => r.message_json),
      usage: latest.usage_json,
      observedLogLines: latest.observed_log_lines_json,
      callSignatureCounts: latest.call_signature_counts_json,
    };

    if (latest.pending_approval_json) {
      state.pendingApproval = latest.pending_approval_json;
      const resolution = await loadApprovalResolutionForPending(
        this.pool,
        runId,
        latest.pending_approval_json,
      );
      if (resolution) state.approvalResolution = resolution;
    }

    return state;
  }

  suspendRunForApproval(params: SuspendRunForApprovalParams): Promise<SuspendRunForApprovalResult> {
    return suspendRunForApprovalTx(this.approvalCtx, params);
  }

  decideApproval(params: DecideApprovalParams): Promise<DecideApprovalResult> {
    return decideApprovalTx(this.approvalCtx, params);
  }

  getApproval(approvalId: string, tenantId?: string): Promise<ApprovalRecord | undefined> {
    return getApprovalQuery(this.pool, approvalId, tenantId);
  }

  listApprovalsByRun(runId: string, tenantId?: string): Promise<ApprovalRecord[]> {
    return listApprovalsByRunQuery(this.pool, runId, tenantId);
  }

  reapExpiredApprovals(now?: Date): Promise<ReapExpiredApprovalsResult> {
    return reapExpiredApprovalsTx(this.approvalCtx, now);
  }

  async listEventsAfter(runId: string, afterSeq: number): Promise<RunEvent[]> {
    if (this.onBeforeListEvents) {
      await this.onBeforeListEvents(runId, afterSeq);
    }
    const res = await this.pool.query<RunEventRow>(
      `
      SELECT run_id, seq, type, payload_json, created_at
      FROM run_events
      WHERE run_id = $1 AND seq > $2
      ORDER BY seq ASC
      `,
      [runId, afterSeq],
    );
    return res.rows.map(rowToRunEvent);
  }

  subscribe(runId: string, listener: RunEventListener): () => void {
    const ch = this.channel(runId);
    this.bus.on(ch, listener);
    let active = true;
    return () => {
      if (!active) return;
      active = false;
      this.bus.off(ch, listener);
    };
  }

  getListenerCount(runId: string): number {
    return this.bus.listenerCount(this.channel(runId));
  }

  private channel(runId: string): string {
    return `run:${runId}`;
  }
}
