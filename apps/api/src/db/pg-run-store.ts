import { EventEmitter } from 'node:events';
import type { Pool, PoolClient } from 'pg';
import type {
  BudgetConfig,
  DiagnosticReport,
  LoopInitialState,
  Message,
  StepCommitData,
  StopReason,
  TokenUsage,
} from '@agent-infra/core';
import { assertValidTransition, type RunStatus } from '../state-machine.js';
import type {
  RunEvent,
  RunEventListener,
  RunEventType,
  RunRecord,
  RunStore,
  TransitionRunWithEventParams,
  TransitionRunWithEventResult,
} from '../run-store.js';

interface RunRow {
  run_id: string;
  status: RunStatus;
  user_prompt: string;
  system_prompt: string | null;
  budget_json: Partial<BudgetConfig> | null;
  last_seq: number;
  step_count: number;
  usage_json: TokenUsage | null;
  report_json: DiagnosticReport | null;
  stop_reason: StopReason | null;
  error_message: string | null;
  created_at: Date | string;
  updated_at: Date | string;
  started_at: Date | string | null;
  finished_at: Date | string | null;
}

interface RunEventRow {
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
  if (row.step_count > 0 || row.usage_json !== null) {
    record.stepCount = row.step_count;
  }
  if (row.usage_json !== null) record.usage = row.usage_json;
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

export interface PgRunStoreOptions {
  pool: Pool;
  /** 可选测试钩子：在 COMMIT 前注入故障，验证 Post-Commit Broadcast 绝不泄露未提交事件 */
  onBeforeCommit?: (operation: string, runId: string) => Promise<void> | void;
  /** 可选测试钩子：模拟历史事件查询延迟 */
  onBeforeListEvents?: (runId: string, afterSeq: number) => Promise<void> | void;
}

/**
 * 模块 3：基于真实 PostgreSQL 的持久化 RunStore
 *
 * 核心工程铁律：
 * 1. 短事务原则：数据库事务只包裹元数据/事件/书签写入，绝不跨 LLM 推理或外部 HTTP 调用；
 * 2. 行锁串行化：通过 `SELECT ... FROM runs WHERE run_id = $1 FOR UPDATE` 串行化状态迁移与 `last_seq` 递增，
 *    彻底杜绝 `MAX(seq)+1` 在并发写入下的 `23505` 唯一约束冲突；
 * 3. Post-Commit Broadcast：EventEmitter 广播严格写在 `await client.query('COMMIT')` 成功之后，
 *    若事务 ROLLBACK 或 COMMIT 失败，在线 SSE 客户端绝不会收到任何幻影事件。
 */
export class PgRunStore implements RunStore {
  private readonly pool: Pool;
  private readonly bus = new EventEmitter();
  private readonly onBeforeCommit?: (operation: string, runId: string) => Promise<void> | void;
  private readonly onBeforeListEvents?: (runId: string, afterSeq: number) => Promise<void> | void;

  constructor(options: PgRunStoreOptions) {
    this.pool = options.pool;
    this.bus.setMaxListeners(0);
    this.onBeforeCommit = options.onBeforeCommit;
    this.onBeforeListEvents = options.onBeforeListEvents;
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
    eventType: RunEventType = 'run.queued',
    eventPayload: Record<string, unknown> = { status: record.status },
  ): Promise<{ run: RunRecord; event: RunEvent }> {
    const committed = await this.withTransaction('createRunWithEvent', record.runId, async client => {
      const insertRun = await client.query<RunRow>(
        `
        INSERT INTO runs (
          run_id, status, user_prompt, system_prompt, budget_json,
          last_seq, step_count, created_at, updated_at
        )
        VALUES ($1, $2, $3, $4, $5, 1, 0, $6, $7)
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

      return {
        run: rowToRunRecord(insertRun.rows[0]!),
        event: rowToRunEvent(insertEvent.rows[0]!),
      };
    });

    // Post-Commit Broadcast：事务已持久提交后才广播给在线 SSE 订阅者
    this.bus.emit(this.channel(record.runId), committed.event);
    return committed;
  }

  async getRun(runId: string): Promise<RunRecord | undefined> {
    const res = await this.pool.query<RunRow>(
      `SELECT * FROM runs WHERE run_id = $1`,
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
        // 行级排他锁：锁住本 Run 父行，串行化所有并发状态迁移与事件编号
        const locked = await client.query<RunRow>(
          `SELECT * FROM runs WHERE run_id = $1 FOR UPDATE`,
          [params.runId],
        );
        const current = locked.rows[0];
        if (!current) {
          return null;
        }

        if (params.expectedStatuses && !params.expectedStatuses.includes(current.status)) {
          return {
            applied: false,
            run: rowToRunRecord(current),
          } satisfies TransitionRunWithEventResult;
        }

        assertValidTransition(params.runId, current.status, params.to);

        const now = new Date().toISOString();
        const nextSeq = current.last_seq + 1;
        const patch = params.patch ?? {};

        const updatedRun = await client.query<RunRow>(
          `
          UPDATE runs
          SET status        = $2,
              last_seq      = $3,
              updated_at    = $4,
              started_at    = COALESCE($5, started_at),
              finished_at   = COALESCE($6, finished_at),
              report_json   = COALESCE($7::jsonb, report_json),
              stop_reason   = COALESCE($8, stop_reason),
              error_message = COALESCE($9, error_message),
              step_count    = COALESCE($10, step_count),
              usage_json    = COALESCE($11::jsonb, usage_json)
          WHERE run_id = $1
          RETURNING *
          `,
          [
            params.runId,
            params.to,
            nextSeq,
            now,
            patch.startedAt ?? null,
            patch.finishedAt ?? null,
            patch.report ? JSON.stringify(patch.report) : null,
            patch.stopReason ?? null,
            patch.errorMessage ?? null,
            patch.stepCount ?? null,
            patch.usage ? JSON.stringify(patch.usage) : null,
          ],
        );

        const insertedEvent = await client.query<RunEventRow>(
          `
          INSERT INTO run_events (run_id, seq, type, payload_json, created_at)
          VALUES ($1, $2, $3, $4, $5)
          RETURNING run_id, seq, type, payload_json, created_at
          `,
          [
            params.runId,
            nextSeq,
            params.eventType,
            JSON.stringify(params.eventPayload ?? { status: params.to }),
            now,
          ],
        );

        return {
          applied: true,
          run: rowToRunRecord(updatedRun.rows[0]!),
          event: rowToRunEvent(insertedEvent.rows[0]!),
        } satisfies TransitionRunWithEventResult;
      },
    );

    // Post-Commit Broadcast：严格在 COMMIT 成功后推送
    if (committed?.applied && committed.event) {
      this.bus.emit(this.channel(params.runId), committed.event);
    }
    return committed;
  }

  async appendEvent(
    runId: string,
    type: RunEventType,
    payload: Record<string, unknown> = {},
  ): Promise<RunEvent> {
    const committedEvent = await this.withTransaction('appendEvent', runId, async client => {
      const locked = await client.query<{ last_seq: number }>(
        `SELECT last_seq FROM runs WHERE run_id = $1 FOR UPDATE`,
        [runId],
      );
      if (locked.rows.length === 0) {
        throw new Error(`Run "${runId}" not found`);
      }

      const nextSeq = locked.rows[0]!.last_seq + 1;
      const now = new Date().toISOString();

      await client.query(
        `UPDATE runs SET last_seq = $2, updated_at = $3 WHERE run_id = $1`,
        [runId, nextSeq, now],
      );

      const inserted = await client.query<RunEventRow>(
        `
        INSERT INTO run_events (run_id, seq, type, payload_json, created_at)
        VALUES ($1, $2, $3, $4, $5)
        RETURNING run_id, seq, type, payload_json, created_at
        `,
        [runId, nextSeq, type, JSON.stringify(payload), now],
      );

      return rowToRunEvent(inserted.rows[0]!);
    });

    // Post-Commit Broadcast：严格在 COMMIT 成功后推送
    this.bus.emit(this.channel(runId), committedEvent);
    return committedEvent;
  }

  async commitStepCheckpoint(data: StepCommitData): Promise<void> {
    await this.withTransaction('commitStepCheckpoint', data.runId, async client => {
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
          observed_log_lines_json, call_signature_counts_json
        )
        VALUES ($1, $2, $3, $4, $5, $6)
        ON CONFLICT (run_id, step) DO UPDATE
        SET last_msg_seq               = EXCLUDED.last_msg_seq,
            usage_json                 = EXCLUDED.usage_json,
            observed_log_lines_json    = EXCLUDED.observed_log_lines_json,
            call_signature_counts_json = EXCLUDED.call_signature_counts_json
        `,
        [
          data.runId,
          data.checkpoint.step,
          data.checkpoint.lastMsgSeq,
          JSON.stringify(data.checkpoint.usage),
          JSON.stringify(data.checkpoint.observedLogLines),
          JSON.stringify(data.checkpoint.callSignatureCounts),
        ],
      );

      // 3. 同步更新父表 runs 的进度摘要字段
      await client.query(
        `
        UPDATE runs
        SET step_count = $2,
            usage_json = $3,
            updated_at = NOW()
        WHERE run_id = $1
        `,
        [data.runId, data.checkpoint.step, JSON.stringify(data.checkpoint.usage)],
      );
    });
  }

  async loadRecoveryState(runId: string): Promise<LoopInitialState | undefined> {
    const cpRes = await this.pool.query<CheckpointRow>(
      `
      SELECT step, last_msg_seq, usage_json,
             observed_log_lines_json, call_signature_counts_json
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

    return {
      stepCount: latest.step,
      messages: msgRes.rows.map(r => r.message_json),
      usage: latest.usage_json,
      observedLogLines: latest.observed_log_lines_json,
      callSignatureCounts: latest.call_signature_counts_json,
    };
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
