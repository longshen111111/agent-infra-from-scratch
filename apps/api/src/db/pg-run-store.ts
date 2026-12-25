import { EventEmitter } from 'node:events';
import type { Pool, PoolClient } from 'pg';
import type {
  BudgetConfig,
  DiagnosticReport,
  LoopInitialState,
  Message,
  PendingToolApproval,
  StepCommitData,
  TokenUsage,
} from '@agent-infra/core';
import { assertValidTransition, isTerminalStatus, type RunStatus } from '../state-machine.js';
import { LeaseLostError, type RunFence } from '../distributed/fencing.js';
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

interface ClaimedRunRow extends RunRow {
  previous_status: RunStatus;
  previous_started_at: Date | string | null;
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

interface ReapedPoisonRow {
  run_id: string;
  last_seq: number;
  attempt_count: number;
  max_attempts: number;
}

interface ReapedCancellingRow {
  run_id: string;
  last_seq: number;
}

function toIso(value: Date | string): string {
  return value instanceof Date ? value.toISOString() : new Date(value).toISOString();
}

function rowToRunRecord(row: RunRow): RunRecord {
  const record: RunRecord = {
    runId: row.run_id,
    status: row.status,
    userPrompt: row.user_prompt,
    createdAt: toIso(row.created_at),
    updatedAt: toIso(row.updated_at),
  };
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
  private readonly approvalCtx: PgApprovalStoreContext;

  constructor(options: PgRunStoreOptions) {
    this.pool = options.pool;
    this.bus.setMaxListeners(0);
    this.onBeforeCommit = options.onBeforeCommit;
    this.onBeforeListEvents = options.onBeforeListEvents;
    this.approvalCtx = {
      pool: this.pool,
      withTransaction: (op, runId, fn) => this.withTransaction(op, runId, fn),
      emitEvent: (runId, event) => this.bus.emit(this.channel(runId), event),
      rowToRunRecord,
      rowToRunEvent,
      assertRunFence,
    };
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

    const committed = await this.withTransaction('createRunWithEvent', record.runId, async client => {
      const insertRun = await client.query<RunRow>(
        `
        INSERT INTO runs (
          run_id, status, user_prompt, system_prompt, budget_json,
          last_seq, step_count, created_at, updated_at,
          max_attempts, next_attempt_at, approval_timeout_ms
        )
        VALUES ($1, $2, $3, $4, $5, 1, 0, $6, $7, $8, COALESCE($9::timestamptz, clock_timestamp()), $10)
        RETURNING *
        `,
        [
          record.runId,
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
        `SELECT pg_notify('run_available', $1), pg_notify('run_events', $1)`,
        [record.runId],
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

  async getRun(runId: string): Promise<RunRecord | undefined> {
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
      WHERE r.run_id = $1
      `,
      [runId],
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

  /**
   * 模块 4：分布式无锁等待抢占下一个可执行任务（FOR UPDATE SKIP LOCKED + 单调 fencing_token）
   */
  async claimNextRun({ workerId, leaseMs }: ClaimNextRunParams): Promise<ClaimedRun | null> {
    if (!(leaseMs > 0)) {
      throw new Error(`leaseMs must be > 0, got ${leaseMs}`);
    }

    const committed = await this.withTransaction('claimNextRun', workerId, async client => {
      const claimedRes = await client.query<ClaimedRunRow>(
        `
        WITH candidate AS (
          SELECT run_id, status, started_at
          FROM runs
          WHERE (status = 'queued' AND next_attempt_at <= clock_timestamp())
             OR (
               status = 'running'
               AND attempt_count < max_attempts
               AND (
                 (lease_expires_at IS NOT NULL AND lease_expires_at < clock_timestamp())
                 OR (lease_expires_at IS NULL AND lease_owner IS NOT NULL)
               )
             )
          ORDER BY created_at ASC
          FOR UPDATE SKIP LOCKED
          LIMIT 1
        )
        UPDATE runs AS r
        SET status           = 'running',
            lease_owner      = $1,
            lease_expires_at = clock_timestamp() + ($2::double precision * interval '1 millisecond'),
            fencing_token    = r.fencing_token + 1,
            attempt_count    = r.attempt_count + 1,
            started_at       = COALESCE(r.started_at, clock_timestamp()),
            updated_at       = clock_timestamp(),
            last_seq         = r.last_seq + 1
        FROM candidate AS c
        WHERE r.run_id = c.run_id
        RETURNING r.*, c.status AS previous_status, c.started_at AS previous_started_at
        `,
        [workerId, leaseMs],
      );

      const row = claimedRes.rows[0];
      if (!row) {
        return null;
      }

      const isRecovery = row.previous_status === 'running' || row.previous_started_at !== null;
      const fencingToken = Number(row.fencing_token);
      const eventType: RunEventType = isRecovery ? 'run.resumed' : 'run.started';
      const eventPayload: Record<string, unknown> = {
        status: 'running',
        workerId,
        fencingToken,
        attemptCount: Number(row.attempt_count),
        ...(isRecovery ? { recovered: true } : {}),
      };

      const insertedEvent = await client.query<RunEventRow>(
        `
        INSERT INTO run_events (run_id, seq, type, payload_json, created_at)
        VALUES ($1, $2, $3, $4, clock_timestamp())
        RETURNING run_id, seq, type, payload_json, created_at
        `,
        [row.run_id, row.last_seq, eventType, JSON.stringify(eventPayload)],
      );

      await client.query(`SELECT pg_notify('run_events', $1)`, [row.run_id]);

      const run = rowToRunRecord(row);
      return {
        run,
        fence: {
          runId: row.run_id,
          ownerId: workerId,
          fencingToken,
        },
        isRecovery,
        event: rowToRunEvent(insertedEvent.rows[0]!),
      } satisfies ClaimedRun;
    });

    if (committed) {
      this.bus.emit(this.channel(committed.run.runId), committed.event);
    }
    return committed;
  }

  /**
   * 模块 4：单条 SQL 批量心跳续约（unnest + 围栏令牌校验 + lease_expires_at IS NOT NULL）
   */
  async renewLeases({ workerId, leases, leaseMs }: RenewLeasesParams): Promise<string[]> {
    if (leases.length === 0) {
      return [];
    }
    if (!(leaseMs > 0)) {
      throw new Error(`leaseMs must be > 0, got ${leaseMs}`);
    }

    const runIds = leases.map(l => l.runId);
    const tokens = leases.map(l => l.fencingToken);

    const res = await this.pool.query<{ run_id: string }>(
      `
      UPDATE runs
      SET lease_expires_at = clock_timestamp() + ($4::double precision * interval '1 millisecond'),
          updated_at       = clock_timestamp()
      FROM unnest($2::text[], $3::bigint[]) AS v(run_id, fencing_token)
      WHERE runs.run_id = v.run_id
        AND runs.lease_owner = $1
        AND runs.fencing_token = v.fencing_token
        AND runs.status IN ('running', 'cancelling')
        AND runs.lease_expires_at IS NOT NULL
      RETURNING runs.run_id
      `,
      [workerId, runIds, tokens, leaseMs],
    );

    return res.rows.map(r => r.run_id);
  }

  /**
   * 模块 4：优雅停机/退出时主动释放租约（仅清空 lease_expires_at，绝不删行或重置 fencing_token）；
   * 若任务仍处于 running，事务内发送 pg_notify('run_available') 唤醒其他空闲 Worker 立即接管。
   */
  async releaseLease(fence: RunFence): Promise<boolean> {
    return this.withTransaction('releaseLease', fence.runId, async client => {
      const res = await client.query<{ run_id: string; status: RunStatus }>(
        `
        UPDATE runs
        SET lease_expires_at = NULL,
            updated_at       = clock_timestamp()
        WHERE run_id = $1
          AND lease_owner = $2
          AND fencing_token = $3::bigint
          AND lease_expires_at IS NOT NULL
        RETURNING run_id, status
        `,
        [fence.runId, fence.ownerId, fence.fencingToken],
      );
      const row = res.rows[0];
      if (!row) {
        return false;
      }
      if (row.status === 'running') {
        await client.query(`SELECT pg_notify('run_available', $1)`, [row.run_id]);
      }
      return true;
    });
  }

  /**
   * 模块 4：后台收割器（单事务 FOR UPDATE SKIP LOCKED + clock_timestamp()）
   * 1. 毒丸任务（running + 租约过期 + attempt_count >= max_attempts）-> failed + run.failed
   * 2. 孤儿取消任务（cancelling + 租约过期）-> cancelled + run.cancelled
   */
  async reapExpiredRuns(params?: { limit?: number }): Promise<ReapResult> {
    const limit = Math.max(1, Math.floor(params?.limit ?? 50));

    const committed = await this.withTransaction('reapExpiredRuns', 'reaper', async client => {
      const emittedEvents: Array<{ runId: string; event: RunEvent }> = [];
      const failedRunIds: string[] = [];
      const cancelledRunIds: string[] = [];

      // 1. 收割超限毒丸任务
      const poisonRes = await client.query<ReapedPoisonRow>(
        `
        WITH expired_poison AS (
          SELECT run_id
          FROM runs
          WHERE status = 'running'
            AND attempt_count >= max_attempts
            AND (
              (lease_expires_at IS NOT NULL AND lease_expires_at < clock_timestamp())
              OR (lease_expires_at IS NULL AND lease_owner IS NOT NULL)
            )
          ORDER BY lease_expires_at ASC NULLS FIRST
          FOR UPDATE SKIP LOCKED
          LIMIT $1
        )
        UPDATE runs AS r
        SET status           = 'failed',
            stop_reason      = 'error',
            error_message    = 'Exceeded max_attempts after worker lease expiry',
            lease_expires_at = NULL,
            finished_at      = clock_timestamp(),
            updated_at       = clock_timestamp(),
            last_seq         = r.last_seq + 1
        FROM expired_poison AS e
        WHERE r.run_id = e.run_id
        RETURNING r.run_id, r.last_seq, r.attempt_count, r.max_attempts
        `,
        [limit],
      );

      for (const row of poisonRes.rows) {
        const insertedEvent = await client.query<RunEventRow>(
          `
          INSERT INTO run_events (run_id, seq, type, payload_json, created_at)
          VALUES ($1, $2, 'run.failed', $3, clock_timestamp())
          RETURNING run_id, seq, type, payload_json, created_at
          `,
          [
            row.run_id,
            row.last_seq,
            JSON.stringify({
              status: 'failed',
              stopReason: 'error',
              errorMessage: 'Exceeded max_attempts after worker lease expiry',
              attemptCount: Number(row.attempt_count),
              maxAttempts: Number(row.max_attempts),
            }),
          ],
        );
        await client.query(`SELECT pg_notify('run_events', $1)`, [row.run_id]);
        failedRunIds.push(row.run_id);
        emittedEvents.push({
          runId: row.run_id,
          event: rowToRunEvent(insertedEvent.rows[0]!),
        });
      }

      // 2. 收割孤儿取消任务
      const cancellingRes = await client.query<ReapedCancellingRow>(
        `
        WITH expired_cancelling AS (
          SELECT run_id
          FROM runs
          WHERE status = 'cancelling'
            AND (
              (lease_expires_at IS NOT NULL AND lease_expires_at < clock_timestamp())
              OR (lease_expires_at IS NULL AND lease_owner IS NOT NULL)
            )
          ORDER BY lease_expires_at ASC NULLS FIRST
          FOR UPDATE SKIP LOCKED
          LIMIT $1
        )
        UPDATE runs AS r
        SET status           = 'cancelled',
            stop_reason      = 'cancelled',
            lease_expires_at = NULL,
            finished_at      = clock_timestamp(),
            updated_at       = clock_timestamp(),
            last_seq         = r.last_seq + 1
        FROM expired_cancelling AS e
        WHERE r.run_id = e.run_id
        RETURNING r.run_id, r.last_seq
        `,
        [limit],
      );

      for (const row of cancellingRes.rows) {
        const insertedEvent = await client.query<RunEventRow>(
          `
          INSERT INTO run_events (run_id, seq, type, payload_json, created_at)
          VALUES ($1, $2, 'run.cancelled', $3, clock_timestamp())
          RETURNING run_id, seq, type, payload_json, created_at
          `,
          [
            row.run_id,
            row.last_seq,
            JSON.stringify({
              status: 'cancelled',
              stopReason: 'cancelled',
              reason: 'Finalized orphaned cancelling run after worker lease expiry',
            }),
          ],
        );
        await client.query(`SELECT pg_notify('run_events', $1)`, [row.run_id]);
        cancelledRunIds.push(row.run_id);
        emittedEvents.push({
          runId: row.run_id,
          event: rowToRunEvent(insertedEvent.rows[0]!),
        });
      }

      return { failedRunIds, cancelledRunIds, emittedEvents };
    });

    for (const item of committed.emittedEvents) {
      this.bus.emit(this.channel(item.runId), item.event);
    }

    return {
      failedRunIds: committed.failedRunIds,
      cancelledRunIds: committed.cancelledRunIds,
    };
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

  getApproval(approvalId: string): Promise<ApprovalRecord | undefined> {
    return getApprovalQuery(this.pool, approvalId);
  }

  listApprovalsByRun(runId: string): Promise<ApprovalRecord[]> {
    return listApprovalsByRunQuery(this.pool, runId);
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
