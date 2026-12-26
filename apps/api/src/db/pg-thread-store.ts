import crypto from 'node:crypto';
import type { Pool, PoolClient } from 'pg';
import { DEFAULT_TENANT_ID, type CompactionState, type DiagnosticReport } from '@agent-infra/core';
import type { RunFence } from '../distributed/fencing.js';
import type { RunRecord } from '../run-store.js';
import { isTerminalStatus, type RunStatus } from '../state-machine.js';
import {
  assertValidCompactionState,
  type ArchiveThreadResult,
  type BindThreadRunResult,
  type CompleteThreadTurnInput,
  type ThreadRecord,
  type ThreadStatus,
  type ThreadStore,
  type ThreadSummaryStatus,
  type ThreadTurnRecord,
  type ThreadTurnStatus,
} from '../thread-store.js';
import { withFencedChildTransaction } from './pg-side-effects.js';

export interface PgThreadStoreOptions {
  pool: Pool;
  defaultFence?: RunFence;
}

interface ThreadRow {
  thread_id: string;
  tenant_id: string;
  resource_id: string;
  title: string | null;
  status: ThreadStatus;
  active_run_id: string | null;
  summary_text: string | null;
  summary_through_turn_seq: number;
  summary_status: ThreadSummaryStatus;
  summary_error: string | null;
  turn_count: number;
  metadata_json: Record<string, unknown>;
  created_at: Date | string;
  updated_at: Date | string;
}

interface ThreadTurnRow {
  thread_id: string;
  turn_seq: number;
  run_id: string;
  user_prompt: string;
  assistant_summary: string | null;
  report_json: DiagnosticReport | null;
  status: ThreadTurnStatus;
  created_at: Date | string;
  completed_at: Date | string | null;
}

interface ThreadContextRow {
  thread_id: string;
  tenant_id: string;
  resource_id: string;
  title: string | null;
  thread_status: ThreadStatus;
  active_run_id: string | null;
  summary_text: string | null;
  summary_through_turn_seq: number;
  summary_status: ThreadSummaryStatus;
  summary_error: string | null;
  turn_count: number;
  metadata_json: Record<string, unknown>;
  thread_created_at: Date | string;
  thread_updated_at: Date | string;
  turn_seq: number;
  run_id: string;
  user_prompt: string;
  assistant_summary: string | null;
  report_json: DiagnosticReport | null;
  turn_status: ThreadTurnStatus;
  turn_created_at: Date | string;
  turn_completed_at: Date | string | null;
}

interface RunHealthRow {
  status: RunStatus;
  report_json: DiagnosticReport | null;
  finished_at: Date | string | null;
}

interface RunCompactionRow {
  compacted_through_msg_index: number;
  summary_text: string;
}

function toIso(value: Date | string): string {
  return value instanceof Date ? value.toISOString() : new Date(value).toISOString();
}

function rowToThread(row: ThreadRow): ThreadRecord {
  const record: ThreadRecord = {
    threadId: row.thread_id,
    tenantId: row.tenant_id,
    resourceId: row.resource_id,
    status: row.status,
    summaryThroughTurnSeq: row.summary_through_turn_seq,
    summaryStatus: row.summary_status,
    turnCount: row.turn_count,
    metadata: row.metadata_json ?? {},
    createdAt: toIso(row.created_at),
    updatedAt: toIso(row.updated_at),
  };
  if (row.title !== null) {
    record.title = row.title;
  }
  if (row.active_run_id !== null) {
    record.activeRunId = row.active_run_id;
  }
  if (row.summary_text !== null) {
    record.summaryText = row.summary_text;
  }
  if (row.summary_error !== null) {
    record.summaryError = row.summary_error;
  }
  return record;
}

function rowToTurn(row: ThreadTurnRow): ThreadTurnRecord {
  const record: ThreadTurnRecord = {
    threadId: row.thread_id,
    turnSeq: row.turn_seq,
    runId: row.run_id,
    userPrompt: row.user_prompt,
    status: row.status,
    createdAt: toIso(row.created_at),
  };
  if (row.assistant_summary !== null) {
    record.assistantSummary = row.assistant_summary;
  }
  if (row.report_json !== null) {
    record.report = row.report_json;
  }
  if (row.completed_at !== null) {
    record.completedAt = toIso(row.completed_at);
  }
  return record;
}

/**
 * PostgreSQL 多轮会话与压缩锚点存储（threads / thread_turns / run_compactions），
 * 通过 session-level advisory lock 串行化单 Thread 的预留创建与归档临界区。
 */
export class PgThreadStore implements ThreadStore {
  private readonly pool: Pool;
  private readonly defaultFence?: RunFence;

  constructor(options: PgThreadStoreOptions) {
    this.pool = options.pool;
    this.defaultFence = options.defaultFence;
  }

  /** 返回绑定默认分布式围栏的轻量包装实例 */
  withFence(fence: RunFence): PgThreadStore {
    return new PgThreadStore({ pool: this.pool, defaultFence: fence });
  }

  private async withAdvisoryLock<T>(threadId: string, fn: () => Promise<T>): Promise<T> {
    const lockClient = await this.pool.connect();
    let locked = false;
    let released = false;
    let bodyFailed = false;
    try {
      await lockClient.query(`SELECT pg_advisory_lock(hashtext('thread_lock'), hashtext($1))`, [
        threadId,
      ]);
      locked = true;
      return await fn();
    } catch (err) {
      bodyFailed = true;
      throw err;
    } finally {
      if (locked) {
        try {
          await lockClient.query(
            `SELECT pg_advisory_unlock(hashtext('thread_lock'), hashtext($1))`,
            [threadId],
          );
        } catch (unlockErr) {
          released = true;
          lockClient.release(unlockErr instanceof Error ? unlockErr : true);
          if (!bodyFailed) {
            throw unlockErr;
          }
        }
      }
      if (!released) {
        lockClient.release();
      }
    }
  }

  private async withTransaction<T>(fn: (client: PoolClient) => Promise<T>): Promise<T> {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const result = await fn(client);
      await client.query('COMMIT');
      return result;
    } catch (err) {
      try {
        await client.query('ROLLBACK');
      } catch {
        // 保留原始事务异常
      }
      throw err;
    } finally {
      client.release();
    }
  }

  private async healStaleActiveRun(client: PoolClient, threadRow: ThreadRow): Promise<ThreadRow> {
    const activeRunId = threadRow.active_run_id;
    if (activeRunId === null) {
      return threadRow;
    }

    const runRes = await client.query<RunHealthRow>(
      `SELECT status, report_json, finished_at FROM runs WHERE run_id = $1`,
      [activeRunId],
    );
    const runRow = runRes.rows[0];
    if (runRow && !isTerminalStatus(runRow.status)) {
      return threadRow;
    }

    const healedStatus: 'completed' | 'failed' | 'cancelled' =
      runRow && isTerminalStatus(runRow.status) ? runRow.status : 'failed';
    const reportJson = runRow?.report_json ?? null;
    const summaryFallback = runRow?.report_json?.rootCause ?? null;
    const completedAt = runRow?.finished_at ? toIso(runRow.finished_at) : null;

    await client.query(
      `
      UPDATE thread_turns
      SET status = $2::text,
          report_json = COALESCE(report_json, $3::jsonb),
          assistant_summary = COALESCE(assistant_summary, $4::text),
          completed_at = COALESCE(completed_at, COALESCE($5::timestamptz, clock_timestamp()))
      WHERE run_id = $1
        AND status = 'running'
      `,
      [
        activeRunId,
        healedStatus,
        reportJson !== null ? JSON.stringify(reportJson) : null,
        summaryFallback,
        completedAt,
      ],
    );

    const updatedRes = await client.query<ThreadRow>(
      `
      UPDATE threads
      SET active_run_id = NULL,
          updated_at = clock_timestamp()
      WHERE thread_id = $1
        AND active_run_id = $2
      RETURNING *
      `,
      [threadRow.thread_id, activeRunId],
    );

    return updatedRes.rows[0] ?? threadRow;
  }

  async createThread(input: {
    tenantId?: string;
    resourceId: string;
    title?: string;
    metadata?: Record<string, unknown>;
  }): Promise<ThreadRecord> {
    const threadId = `thr_${crypto.randomUUID().replace(/-/g, '').slice(0, 16)}`;
    const tenantId = input.tenantId ?? DEFAULT_TENANT_ID;
    const res = await this.pool.query<ThreadRow>(
      `
      INSERT INTO threads (
        thread_id, tenant_id, resource_id, title, status, summary_through_turn_seq,
        summary_status, turn_count, metadata_json, created_at, updated_at
      )
      VALUES ($1, $2, $3, $4, 'active', 0, 'idle', 0, $5::jsonb, clock_timestamp(), clock_timestamp())
      RETURNING *
      `,
      [threadId, tenantId, input.resourceId, input.title ?? null, JSON.stringify(input.metadata ?? {})],
    );
    return rowToThread(res.rows[0]!);
  }

  async getThread(threadId: string, tenantId?: string): Promise<ThreadRecord | undefined> {
    const res =
      tenantId !== undefined
        ? await this.pool.query<ThreadRow>(
            `SELECT * FROM threads WHERE thread_id = $1 AND tenant_id = $2`,
            [threadId, tenantId],
          )
        : await this.pool.query<ThreadRow>(`SELECT * FROM threads WHERE thread_id = $1`, [
            threadId,
          ]);
    const row = res.rows[0];
    return row ? rowToThread(row) : undefined;
  }

  async getThreadContextByRunId(runId: string): Promise<
    | {
        thread: ThreadRecord;
        turn: ThreadTurnRecord;
      }
    | undefined
  > {
    const res = await this.pool.query<ThreadContextRow>(
      `
      SELECT
        t.thread_id, t.tenant_id, t.resource_id, t.title, t.status AS thread_status,
        t.active_run_id, t.summary_text, t.summary_through_turn_seq,
        t.summary_status, t.summary_error, t.turn_count, t.metadata_json,
        t.created_at AS thread_created_at, t.updated_at AS thread_updated_at,
        tt.turn_seq, tt.run_id, tt.user_prompt, tt.assistant_summary,
        tt.report_json, tt.status AS turn_status,
        tt.created_at AS turn_created_at, tt.completed_at AS turn_completed_at
      FROM thread_turns tt
      INNER JOIN threads t ON t.thread_id = tt.thread_id
      WHERE tt.run_id = $1
      `,
      [runId],
    );
    const row = res.rows[0];
    if (!row) {
      return undefined;
    }

    return {
      thread: rowToThread({
        thread_id: row.thread_id,
        tenant_id: row.tenant_id,
        resource_id: row.resource_id,
        title: row.title,
        status: row.thread_status,
        active_run_id: row.active_run_id,
        summary_text: row.summary_text,
        summary_through_turn_seq: row.summary_through_turn_seq,
        summary_status: row.summary_status,
        summary_error: row.summary_error,
        turn_count: row.turn_count,
        metadata_json: row.metadata_json,
        created_at: row.thread_created_at,
        updated_at: row.thread_updated_at,
      }),
      turn: rowToTurn({
        thread_id: row.thread_id,
        turn_seq: row.turn_seq,
        run_id: row.run_id,
        user_prompt: row.user_prompt,
        assistant_summary: row.assistant_summary,
        report_json: row.report_json,
        status: row.turn_status,
        created_at: row.turn_created_at,
        completed_at: row.turn_completed_at,
      }),
    };
  }

  async listTurns(threadId: string, tenantId?: string): Promise<ThreadTurnRecord[]> {
    const res =
      tenantId !== undefined
        ? await this.pool.query<ThreadTurnRow>(
            `
            SELECT
              tt.thread_id, tt.turn_seq, tt.run_id, tt.user_prompt, tt.assistant_summary,
              tt.report_json, tt.status, tt.created_at, tt.completed_at
            FROM thread_turns tt
            INNER JOIN threads t ON t.thread_id = tt.thread_id
            WHERE tt.thread_id = $1 AND t.tenant_id = $2
            ORDER BY tt.turn_seq ASC
            `,
            [threadId, tenantId],
          )
        : await this.pool.query<ThreadTurnRow>(
            `
            SELECT
              thread_id, turn_seq, run_id, user_prompt, assistant_summary,
              report_json, status, created_at, completed_at
            FROM thread_turns
            WHERE thread_id = $1
            ORDER BY turn_seq ASC
            `,
            [threadId],
          );
    return res.rows.map(rowToTurn);
  }

  async reserveAndCreateRun(params: {
    threadId: string;
    tenantId?: string;
    userPrompt: string;
    createRun: () => Promise<RunRecord>;
  }): Promise<BindThreadRunResult & { run?: RunRecord }> {
    return this.withAdvisoryLock(params.threadId, async () => {
      const checkResult = await this.withTransaction<
        | { kind: 'ok' }
        | { kind: 'not_found' }
        | { kind: 'archived'; thread: ThreadRecord }
        | { kind: 'conflict_active_run'; thread: ThreadRecord; activeRunId: string }
      >(async client => {
        const res = await client.query<ThreadRow>(
          `SELECT * FROM threads WHERE thread_id = $1 FOR UPDATE`,
          [params.threadId],
        );
        const rawThread = res.rows[0];
        if (!rawThread || (params.tenantId !== undefined && rawThread.tenant_id !== params.tenantId)) {
          return { kind: 'not_found' };
        }

        const threadRow = await this.healStaleActiveRun(client, rawThread);
        if (threadRow.active_run_id !== null) {
          return {
            kind: 'conflict_active_run',
            thread: rowToThread(threadRow),
            activeRunId: threadRow.active_run_id,
          };
        }
        if (threadRow.status === 'archived') {
          return {
            kind: 'archived',
            thread: rowToThread(threadRow),
          };
        }
        return { kind: 'ok' };
      });

      if (checkResult.kind !== 'ok') {
        return checkResult;
      }

      const run = await params.createRun();

      return this.withTransaction<BindThreadRunResult & { run?: RunRecord }>(async client => {
        const lockRes = await client.query<ThreadRow>(
          `SELECT * FROM threads WHERE thread_id = $1 FOR UPDATE`,
          [params.threadId],
        );
        const threadRow = lockRes.rows[0];
        if (!threadRow) {
          throw new Error(`Thread "${params.threadId}" vanished while binding run "${run.runId}"`);
        }

        const turnSeq = threadRow.turn_count + 1;
        const turnRes = await client.query<ThreadTurnRow>(
          `
          INSERT INTO thread_turns (
            thread_id, turn_seq, run_id, user_prompt, status, created_at
          )
          VALUES ($1, $2, $3, $4, 'running', clock_timestamp())
          RETURNING
            thread_id, turn_seq, run_id, user_prompt, assistant_summary,
            report_json, status, created_at, completed_at
          `,
          [params.threadId, turnSeq, run.runId, params.userPrompt],
        );

        const updatedThreadRes = await client.query<ThreadRow>(
          `
          UPDATE threads
          SET active_run_id = $2,
              turn_count = $3,
              updated_at = clock_timestamp()
          WHERE thread_id = $1
          RETURNING *
          `,
          [params.threadId, run.runId, turnSeq],
        );

        // 零竞态激活 deferStart 延迟调度的 Run，并仅在命中时发出 run_available 通知
        const activateRes = await client.query<{ run_id: string }>(
          `
          UPDATE runs
          SET next_attempt_at = clock_timestamp()
          WHERE run_id = $1
            AND status = 'queued'
            AND next_attempt_at > clock_timestamp()
          RETURNING run_id
          `,
          [run.runId],
        );
        if (activateRes.rows.length > 0) {
          await client.query(`SELECT pg_notify('run_available', $1)`, [run.runId]);
        }

        return {
          kind: 'bound',
          thread: rowToThread(updatedThreadRes.rows[0]!),
          turn: rowToTurn(turnRes.rows[0]!),
          run,
        };
      });
    });
  }

  async completeTurn(
    input: CompleteThreadTurnInput,
    fence?: RunFence,
  ): Promise<ThreadTurnRecord | undefined> {
    const runComplete = async (client: PoolClient): Promise<ThreadTurnRecord | undefined> => {
      // 严格锁序：外层已持 runs FOR SHARE -> 查 thread_id -> threads FOR UPDATE -> thread_turns UPDATE -> threads UPDATE
      const lookupRes = await client.query<{ thread_id: string }>(
        `SELECT thread_id FROM thread_turns WHERE run_id = $1`,
        [input.runId],
      );
      const threadId = lookupRes.rows[0]?.thread_id;
      if (!threadId) {
        return undefined;
      }

      const threadLockRes = await client.query<ThreadRow>(
        `SELECT * FROM threads WHERE thread_id = $1 FOR UPDATE`,
        [threadId],
      );
      const threadRow = threadLockRes.rows[0];
      if (!threadRow) {
        return undefined;
      }

      const turnRes = await client.query<ThreadTurnRow>(
        `
        SELECT
          thread_id, turn_seq, run_id, user_prompt, assistant_summary,
          report_json, status, created_at, completed_at
        FROM thread_turns
        WHERE run_id = $1
        `,
        [input.runId],
      );
      const currentTurn = turnRes.rows[0];
      if (!currentTurn) {
        return undefined;
      }

      let finalTurnRow = currentTurn;
      const canUpdateTurn =
        currentTurn.status === 'running' ||
        (currentTurn.status === 'completed' && input.status === 'cancelled');

      if (canUpdateTurn) {
        const updatedTurnRes = await client.query<ThreadTurnRow>(
          `
          UPDATE thread_turns
          SET status = $2::text,
              assistant_summary = COALESCE($3::text, assistant_summary),
              report_json = COALESCE($4::jsonb, report_json),
              completed_at = COALESCE(completed_at, clock_timestamp())
          WHERE run_id = $1
          RETURNING
            thread_id, turn_seq, run_id, user_prompt, assistant_summary,
            report_json, status, created_at, completed_at
          `,
          [
            input.runId,
            input.status,
            input.assistantSummary ?? null,
            input.report !== undefined ? JSON.stringify(input.report) : null,
          ],
        );
        finalTurnRow = updatedTurnRes.rows[0] ?? currentTurn;
      }

      const clearActive = threadRow.active_run_id === input.runId;
      const applySummary = Boolean(
        input.rollingSummary &&
          input.rollingSummary.throughTurnSeq > threadRow.summary_through_turn_seq,
      );

      if (clearActive || applySummary) {
        await client.query(
          `
          UPDATE threads
          SET active_run_id = CASE WHEN active_run_id = $2::text THEN NULL ELSE active_run_id END,
              summary_text = CASE WHEN $3::boolean THEN $4::text ELSE summary_text END,
              summary_through_turn_seq = CASE WHEN $3::boolean THEN $5::integer ELSE summary_through_turn_seq END,
              summary_status = CASE WHEN $3::boolean THEN 'idle' ELSE summary_status END,
              summary_error = CASE WHEN $3::boolean THEN NULL ELSE summary_error END,
              updated_at = clock_timestamp()
          WHERE thread_id = $1
          `,
          [
            threadId,
            input.runId,
            applySummary,
            input.rollingSummary?.summaryText ?? null,
            input.rollingSummary?.throughTurnSeq ?? 0,
          ],
        );
      }

      return rowToTurn(finalTurnRow);
    };

    const activeFence = fence ?? this.defaultFence;
    if (activeFence) {
      return withFencedChildTransaction(this.pool, activeFence, input.runId, client =>
        runComplete(client),
      );
    }

    return this.withTransaction(client => runComplete(client));
  }

  async archiveThread(threadId: string, tenantId?: string): Promise<ArchiveThreadResult> {
    return this.withAdvisoryLock(threadId, () =>
      this.withTransaction<ArchiveThreadResult>(async client => {
        const res = await client.query<ThreadRow>(
          `SELECT * FROM threads WHERE thread_id = $1 FOR UPDATE`,
          [threadId],
        );
        const rawThread = res.rows[0];
        if (!rawThread || (tenantId !== undefined && rawThread.tenant_id !== tenantId)) {
          return { kind: 'not_found' };
        }

        const threadRow = await this.healStaleActiveRun(client, rawThread);
        if (threadRow.active_run_id !== null) {
          return {
            kind: 'conflict_active_run',
            thread: rowToThread(threadRow),
            activeRunId: threadRow.active_run_id,
          };
        }

        if (threadRow.status === 'archived') {
          return {
            kind: 'archived',
            thread: rowToThread(threadRow),
            changed: false,
          };
        }

        const updatedRes = await client.query<ThreadRow>(
          `
          UPDATE threads
          SET status = 'archived',
              updated_at = clock_timestamp()
          WHERE thread_id = $1
          RETURNING *
          `,
          [threadId],
        );
        return {
          kind: 'archived',
          thread: rowToThread(updatedRes.rows[0]!),
          changed: true,
        };
      }),
    );
  }

  async saveRunCompaction(
    runId: string,
    state: CompactionState,
    fence?: RunFence,
  ): Promise<void> {
    assertValidCompactionState(state);

    const runUpsert = async (
      queryable: Pick<Pool, 'query'> | Pick<PoolClient, 'query'>,
    ): Promise<void> => {
      await queryable.query(
        `
        INSERT INTO run_compactions (
          run_id, compacted_through_msg_index, summary_text, updated_at
        )
        VALUES ($1, $2, $3, clock_timestamp())
        ON CONFLICT (run_id) DO UPDATE
        SET compacted_through_msg_index = EXCLUDED.compacted_through_msg_index,
            summary_text = EXCLUDED.summary_text,
            updated_at = clock_timestamp()
        `,
        [runId, state.compactedThroughMsgIndex, state.summary],
      );
    };

    const activeFence = fence ?? this.defaultFence;
    if (activeFence) {
      await withFencedChildTransaction(this.pool, activeFence, runId, client => runUpsert(client));
      return;
    }

    await runUpsert(this.pool);
  }

  async getRunCompaction(runId: string): Promise<CompactionState | undefined> {
    const res = await this.pool.query<RunCompactionRow>(
      `
      SELECT compacted_through_msg_index, summary_text
      FROM run_compactions
      WHERE run_id = $1
      `,
      [runId],
    );
    const row = res.rows[0];
    if (!row) {
      return undefined;
    }
    return {
      compactedThroughMsgIndex: row.compacted_through_msg_index,
      summary: row.summary_text,
    };
  }

  async updateRollingSummaryCas(params: {
    threadId: string;
    expectedThroughTurnSeq: number;
    nextThroughTurnSeq: number;
    summaryText: string;
  }): Promise<{ applied: boolean; thread?: ThreadRecord }> {
    if (params.nextThroughTurnSeq <= params.expectedThroughTurnSeq) {
      const existing = await this.getThread(params.threadId);
      return existing ? { applied: false, thread: existing } : { applied: false };
    }

    const updateRes = await this.pool.query<ThreadRow>(
      `
      UPDATE threads
      SET summary_text = $4::text,
          summary_through_turn_seq = $3::integer,
          summary_status = 'idle',
          summary_error = NULL,
          updated_at = clock_timestamp()
      WHERE thread_id = $1
        AND summary_through_turn_seq = $2::integer
        AND $3::integer > $2::integer
      RETURNING *
      `,
      [
        params.threadId,
        params.expectedThroughTurnSeq,
        params.nextThroughTurnSeq,
        params.summaryText,
      ],
    );

    if (updateRes.rows[0]) {
      return { applied: true, thread: rowToThread(updateRes.rows[0]) };
    }

    const existing = await this.getThread(params.threadId);
    return existing ? { applied: false, thread: existing } : { applied: false };
  }

  async setSummaryStatus(params: {
    threadId: string;
    status: ThreadSummaryStatus;
    error?: string;
  }): Promise<void> {
    await this.pool.query(
      `
      UPDATE threads
      SET summary_status = $2::text,
          summary_error = CASE WHEN $2::text = 'failed' THEN $3::text ELSE NULL END,
          updated_at = clock_timestamp()
      WHERE thread_id = $1
      `,
      [params.threadId, params.status, params.status === 'failed' ? (params.error ?? null) : null],
    );
  }
}
