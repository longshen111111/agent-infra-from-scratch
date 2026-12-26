import crypto from 'node:crypto';
import type { Pool, PoolClient } from 'pg';
import type { ApprovalResolution, PendingToolApproval } from '@agent-infra/core';
import { assertValidTransition } from '../state-machine.js';
import { LeaseLostError, type RunFence } from '../distributed/fencing.js';
import type {
  ApprovalRecord,
  ApprovalStatus,
  DecideApprovalParams,
  DecideApprovalResult,
  ReapExpiredApprovalsResult,
  SuspendRunForApprovalParams,
  SuspendRunForApprovalResult,
} from '../approvals.js';
import type { RunEvent, RunRecord } from '../run-store.js';
import type { RunEventRow, RunRow } from './pg-run-store.js';
import { notifyTenantQueueIfAvailable } from './pg-scheduler.js';

interface ApprovalRow {
  approval_id: string;
  tenant_id: string;
  run_id: string;
  step: number;
  tool_call_id: string;
  tool_name: string;
  arguments_json: unknown;
  status: ApprovalStatus;
  decision_idempotency_key: string | null;
  decided_by: string | null;
  decision_comment: string | null;
  expires_at: Date | string | null;
  created_at: Date | string;
  decided_at: Date | string | null;
}

export interface PgApprovalStoreContext {
  pool: Pool;
  withTransaction<T>(
    operation: string,
    runId: string,
    fn: (client: PoolClient) => Promise<T>,
  ): Promise<T>;
  emitEvent(runId: string, event: RunEvent): void;
  rowToRunRecord(row: RunRow): RunRecord;
  rowToRunEvent(row: RunEventRow): RunEvent;
  assertRunFence(
    runId: string,
    row: {
      lease_owner: string | null;
      fencing_token: string | number;
      lease_expires_at: Date | string | null;
    },
    fence: RunFence,
  ): void;
}

function toIso(value: Date | string): string {
  return value instanceof Date ? value.toISOString() : new Date(value).toISOString();
}

function rowToApprovalRecord(row: ApprovalRow): ApprovalRecord {
  const record: ApprovalRecord = {
    approvalId: row.approval_id,
    tenantId: row.tenant_id,
    runId: row.run_id,
    step: Number(row.step),
    toolCallId: row.tool_call_id,
    toolName: row.tool_name,
    arguments: row.arguments_json,
    status: row.status,
    createdAt: toIso(row.created_at),
  };
  if (row.decision_idempotency_key !== null) {
    record.decisionIdempotencyKey = row.decision_idempotency_key;
  }
  if (row.decided_by !== null) record.decidedBy = row.decided_by;
  if (row.decision_comment !== null) record.decisionComment = row.decision_comment;
  if (row.expires_at !== null) record.expiresAt = toIso(row.expires_at);
  if (row.decided_at !== null) record.decidedAt = toIso(row.decided_at);
  return record;
}

export async function loadApprovalResolutionForPending(
  pool: Pool,
  runId: string,
  pending: PendingToolApproval,
): Promise<ApprovalResolution | undefined> {
  const res = pending.approvalId
    ? await pool.query<ApprovalRow>(
        `SELECT * FROM run_approvals WHERE approval_id = $1 AND run_id = $2`,
        [pending.approvalId, runId],
      )
    : await pool.query<ApprovalRow>(
        `SELECT * FROM run_approvals WHERE run_id = $1 AND step = $2 AND tool_call_id = $3`,
        [runId, pending.step, pending.toolCall.id],
      );
  const row = res.rows[0];
  if (!row || (row.status !== 'approved' && row.status !== 'rejected')) {
    return undefined;
  }
  return {
    approvalId: row.approval_id,
    toolCallId: row.tool_call_id,
    decision: row.status,
    ...(row.decided_by !== null ? { decidedBy: row.decided_by } : {}),
    ...(row.decision_comment !== null ? { comment: row.decision_comment } : {}),
  };
}

export async function cancelPendingApprovalsForRun(
  client: PoolClient,
  ctx: PgApprovalStoreContext,
  runId: string,
  startSeq: number,
  reason: string,
): Promise<{ events: RunEvent[]; nextSeq: number }> {
  const pendingRes = await client.query<ApprovalRow>(
    `
    SELECT * FROM run_approvals
    WHERE run_id = $1 AND status = 'pending'
    ORDER BY created_at ASC
    FOR UPDATE
    `,
    [runId],
  );
  const events: RunEvent[] = [];
  let seq = startSeq;
  for (const row of pendingRes.rows) {
    await client.query(
      `
      UPDATE run_approvals
      SET status = 'cancelled', decided_at = clock_timestamp()
      WHERE approval_id = $1
      `,
      [row.approval_id],
    );
    const inserted = await client.query<RunEventRow>(
      `
      INSERT INTO run_events (run_id, seq, type, payload_json, created_at)
      VALUES ($1, $2, 'approval.decided', $3, clock_timestamp())
      RETURNING run_id, seq, type, payload_json, created_at
      `,
      [
        runId,
        seq,
        JSON.stringify({
          approvalId: row.approval_id,
          decision: 'cancelled',
          reason,
        }),
      ],
    );
    events.push(ctx.rowToRunEvent(inserted.rows[0]!));
    seq += 1;
  }
  return { events, nextSeq: seq };
}

export async function suspendRunForApproval(
  ctx: PgApprovalStoreContext,
  params: SuspendRunForApprovalParams,
): Promise<SuspendRunForApprovalResult> {
  const committed = await ctx.withTransaction(
    'suspendRunForApproval',
    params.runId,
    async client => {
      const locked = await client.query<RunRow>(
        `SELECT * FROM runs WHERE run_id = $1 FOR UPDATE`,
        [params.runId],
      );
      const current = locked.rows[0];
      if (!current) {
        if (params.fence) {
          throw new LeaseLostError(params.fence, `Run "${params.runId}" not found`);
        }
        throw new Error(`Run "${params.runId}" not found`);
      }

      if (params.fence) {
        ctx.assertRunFence(params.runId, current, params.fence);
      }

      assertValidTransition(params.runId, current.status, 'waiting_approval');

      const approvalId =
        params.approvalId ?? `apr_${crypto.randomUUID().replace(/-/g, '').slice(0, 12)}`;
      const argsJson = JSON.stringify(params.arguments ?? null);

      const insertedApproval = await client.query<ApprovalRow>(
        `
        INSERT INTO run_approvals (
          approval_id, tenant_id, run_id, step, tool_call_id, tool_name,
          arguments_json, status, expires_at, created_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, 'pending', $8::timestamptz, clock_timestamp())
        RETURNING *
        `,
        [
          approvalId,
          current.tenant_id,
          params.runId,
          params.step,
          params.toolCallId,
          params.toolName,
          argsJson,
          params.expiresAt ?? null,
        ],
      );

      const seq1 = current.last_seq + 1;
      const seq2 = current.last_seq + 2;

      const updatedRun = await client.query<RunRow>(
        `
        UPDATE runs
        SET status           = 'waiting_approval',
            lease_owner      = NULL,
            lease_expires_at = NULL,
            attempt_count    = GREATEST(attempt_count - 1, 0),
            last_seq         = $2,
            updated_at       = clock_timestamp()
        WHERE run_id = $1
        RETURNING *
        `,
        [params.runId, seq2],
      );

      const requestedPayload = {
        approvalId,
        step: params.step,
        toolCallId: params.toolCallId,
        toolName: params.toolName,
        arguments: params.arguments ?? null,
        ...(params.expiresAt !== undefined ? { expiresAt: params.expiresAt } : {}),
      };
      const suspendedPayload = {
        status: 'waiting_approval',
        approvalId,
        reason: 'tool_approval',
      };

      const reqEventRes = await client.query<RunEventRow>(
        `
        INSERT INTO run_events (run_id, seq, type, payload_json, created_at)
        VALUES ($1, $2, 'approval.requested', $3, clock_timestamp())
        RETURNING run_id, seq, type, payload_json, created_at
        `,
        [params.runId, seq1, JSON.stringify(requestedPayload)],
      );
      const suspEventRes = await client.query<RunEventRow>(
        `
        INSERT INTO run_events (run_id, seq, type, payload_json, created_at)
        VALUES ($1, $2, 'run.suspended', $3, clock_timestamp())
        RETURNING run_id, seq, type, payload_json, created_at
        `,
        [params.runId, seq2, JSON.stringify(suspendedPayload)],
      );

      await client.query(`SELECT pg_notify('run_events', $1)`, [params.runId]);
      await notifyTenantQueueIfAvailable(client, current.tenant_id);

      const approval = rowToApprovalRecord(insertedApproval.rows[0]!);
      const run = ctx.rowToRunRecord(updatedRun.rows[0]!);
      run.pendingApprovalId = approval.approvalId;

      return {
        approval,
        run,
        events: [
          ctx.rowToRunEvent(reqEventRes.rows[0]!),
          ctx.rowToRunEvent(suspEventRes.rows[0]!),
        ],
      };
    },
  );

  for (const event of committed.events) {
    ctx.emitEvent(params.runId, event);
  }
  return { approval: committed.approval, run: committed.run };
}

export async function decideApproval(
  ctx: PgApprovalStoreContext,
  params: DecideApprovalParams,
): Promise<DecideApprovalResult> {
  const lookup =
    params.tenantId !== undefined
      ? await ctx.pool.query<{ run_id: string }>(
          `SELECT run_id FROM run_approvals WHERE approval_id = $1 AND tenant_id = $2`,
          [params.approvalId, params.tenantId],
        )
      : await ctx.pool.query<{ run_id: string }>(
          `SELECT run_id FROM run_approvals WHERE approval_id = $1`,
          [params.approvalId],
        );
  const runId = lookup.rows[0]?.run_id;
  if (!runId) {
    return { kind: 'not_found' };
  }

  const committed = await ctx.withTransaction('decideApproval', runId, async client => {
    // 固定锁序：先锁 runs 再锁 run_approvals，杜绝与取消/Reaper 死锁
    const lockedRun = await client.query<RunRow>(
      `SELECT * FROM runs WHERE run_id = $1 FOR UPDATE`,
      [runId],
    );
    const runRow = lockedRun.rows[0];
    if (!runRow || (params.tenantId !== undefined && runRow.tenant_id !== params.tenantId)) {
      return { kind: 'not_found' as const };
    }

    const lockedApproval = await client.query<ApprovalRow>(
      `SELECT * FROM run_approvals WHERE approval_id = $1 FOR UPDATE`,
      [params.approvalId],
    );
    const approvalRow = lockedApproval.rows[0];
    if (!approvalRow || (params.tenantId !== undefined && approvalRow.tenant_id !== params.tenantId)) {
      return { kind: 'not_found' as const };
    }

    if (approvalRow.status !== 'pending') {
      const approval = rowToApprovalRecord(approvalRow);
      const run = ctx.rowToRunRecord(runRow);
      if (
        params.idempotencyKey &&
        params.idempotencyKey.length > 0 &&
        params.idempotencyKey === approval.decisionIdempotencyKey &&
        params.decision === approval.status
      ) {
        return { kind: 'idempotent' as const, approval, run };
      }
      return { kind: 'conflict' as const, approval, run };
    }

    if (runRow.status !== 'waiting_approval') {
      return {
        kind: 'conflict' as const,
        approval: rowToApprovalRecord(approvalRow),
        run: ctx.rowToRunRecord(runRow),
      };
    }

    const updatedApprovalRes = await client.query<ApprovalRow>(
      `
      UPDATE run_approvals
      SET status                   = $2,
          decided_by               = $3,
          decision_comment         = $4,
          decision_idempotency_key = $5,
          decided_at               = clock_timestamp()
      WHERE approval_id = $1
      RETURNING *
      `,
      [
        params.approvalId,
        params.decision,
        params.decidedBy ?? null,
        params.comment ?? null,
        params.idempotencyKey ?? null,
      ],
    );

    const seq1 = runRow.last_seq + 1;
    const seq2 = runRow.last_seq + 2;

    const updatedRunRes = await client.query<RunRow>(
      `
      UPDATE runs
      SET status          = 'queued',
          next_attempt_at = clock_timestamp(),
          updated_at      = clock_timestamp(),
          last_seq        = $2
      WHERE run_id = $1
      RETURNING *
      `,
      [runId, seq2],
    );

    const decidedPayload = {
      approvalId: params.approvalId,
      decision: params.decision,
      ...(params.decidedBy ? { decidedBy: params.decidedBy } : {}),
      ...(params.comment ? { comment: params.comment } : {}),
    };
    const queuedPayload = {
      status: 'queued',
      reason: 'approval_decided',
      approvalId: params.approvalId,
    };

    const decidedEventRes = await client.query<RunEventRow>(
      `
      INSERT INTO run_events (run_id, seq, type, payload_json, created_at)
      VALUES ($1, $2, 'approval.decided', $3, clock_timestamp())
      RETURNING run_id, seq, type, payload_json, created_at
      `,
      [runId, seq1, JSON.stringify(decidedPayload)],
    );
    const queuedEventRes = await client.query<RunEventRow>(
      `
      INSERT INTO run_events (run_id, seq, type, payload_json, created_at)
      VALUES ($1, $2, 'run.queued', $3, clock_timestamp())
      RETURNING run_id, seq, type, payload_json, created_at
      `,
      [runId, seq2, JSON.stringify(queuedPayload)],
    );

    await client.query(
      `SELECT pg_notify('run_available', $1), pg_notify('run_events', $1)`,
      [runId],
    );

    return {
      kind: 'applied' as const,
      approval: rowToApprovalRecord(updatedApprovalRes.rows[0]!),
      run: ctx.rowToRunRecord(updatedRunRes.rows[0]!),
      events: [
        ctx.rowToRunEvent(decidedEventRes.rows[0]!),
        ctx.rowToRunEvent(queuedEventRes.rows[0]!),
      ],
    };
  });

  if (committed.kind === 'applied') {
    for (const event of committed.events) {
      ctx.emitEvent(runId, event);
    }
    return {
      kind: 'applied',
      approval: committed.approval,
      run: committed.run,
    };
  }
  return committed;
}

export async function getApproval(
  pool: Pool,
  approvalId: string,
  tenantId?: string,
): Promise<ApprovalRecord | undefined> {
  const res =
    tenantId !== undefined
      ? await pool.query<ApprovalRow>(
          `SELECT * FROM run_approvals WHERE approval_id = $1 AND tenant_id = $2`,
          [approvalId, tenantId],
        )
      : await pool.query<ApprovalRow>(`SELECT * FROM run_approvals WHERE approval_id = $1`, [
          approvalId,
        ]);
  const row = res.rows[0];
  return row ? rowToApprovalRecord(row) : undefined;
}

export async function listApprovalsByRun(
  pool: Pool,
  runId: string,
  tenantId?: string,
): Promise<ApprovalRecord[]> {
  const res =
    tenantId !== undefined
      ? await pool.query<ApprovalRow>(
          `SELECT * FROM run_approvals WHERE run_id = $1 AND tenant_id = $2 ORDER BY created_at ASC`,
          [runId, tenantId],
        )
      : await pool.query<ApprovalRow>(
          `SELECT * FROM run_approvals WHERE run_id = $1 ORDER BY created_at ASC`,
          [runId],
        );
  return res.rows.map(rowToApprovalRecord);
}

export async function reapExpiredApprovals(
  ctx: PgApprovalStoreContext,
  now?: Date,
): Promise<ReapExpiredApprovalsResult> {
  const nowIso = now ? now.toISOString() : null;
  const candidates = await ctx.pool.query<{ approval_id: string; run_id: string }>(
    `
    SELECT approval_id, run_id
    FROM run_approvals
    WHERE status = 'pending'
      AND expires_at IS NOT NULL
      AND expires_at <= COALESCE($1::timestamptz, clock_timestamp())
    ORDER BY expires_at ASC
    `,
    [nowIso],
  );

  const expiredApprovalIds: string[] = [];
  const failedRunIds: string[] = [];

  for (const candidate of candidates.rows) {
    const committed = await ctx.withTransaction(
      'reapExpiredApprovals',
      candidate.run_id,
      async client => {
        // 固定锁序：先锁 runs 再锁 run_approvals，避免与决定/取消事务死锁
        const lockedRun = await client.query<RunRow>(
          `SELECT * FROM runs WHERE run_id = $1 FOR UPDATE`,
          [candidate.run_id],
        );
        const runRow = lockedRun.rows[0];
        if (!runRow) {
          return null;
        }

        const lockedApproval = await client.query<ApprovalRow & { is_expired: boolean }>(
          `
          SELECT *, (expires_at IS NOT NULL AND expires_at <= COALESCE($2::timestamptz, clock_timestamp())) AS is_expired
          FROM run_approvals
          WHERE approval_id = $1
          FOR UPDATE
          `,
          [candidate.approval_id, nowIso],
        );
        const approvalRow = lockedApproval.rows[0];
        if (!approvalRow || approvalRow.status !== 'pending' || !approvalRow.is_expired) {
          return null;
        }

        await client.query(
          `
          UPDATE run_approvals
          SET status = 'expired', decided_at = clock_timestamp()
          WHERE approval_id = $1
          `,
          [approvalRow.approval_id],
        );

        const shouldFailRun = runRow.status === 'waiting_approval';
        const errorMessage = `Approval "${approvalRow.approval_id}" expired`;
        const events: RunEvent[] = [];
        const seq1 = runRow.last_seq + 1;

        const decidedRes = await client.query<RunEventRow>(
          `
          INSERT INTO run_events (run_id, seq, type, payload_json, created_at)
          VALUES ($1, $2, 'approval.decided', $3, clock_timestamp())
          RETURNING run_id, seq, type, payload_json, created_at
          `,
          [
            candidate.run_id,
            seq1,
            JSON.stringify({
              approvalId: approvalRow.approval_id,
              decision: 'expired',
              reason: 'approval_expired',
            }),
          ],
        );
        events.push(ctx.rowToRunEvent(decidedRes.rows[0]!));

        if (shouldFailRun) {
          const seq2 = runRow.last_seq + 2;
          await client.query(
            `
            UPDATE runs
            SET status           = 'failed',
                stop_reason      = 'approval_expired',
                error_message    = $2,
                lease_expires_at = NULL,
                finished_at      = clock_timestamp(),
                updated_at       = clock_timestamp(),
                last_seq         = $3
            WHERE run_id = $1
            `,
            [candidate.run_id, errorMessage, seq2],
          );
          const failedRes = await client.query<RunEventRow>(
            `
            INSERT INTO run_events (run_id, seq, type, payload_json, created_at)
            VALUES ($1, $2, 'run.failed', $3, clock_timestamp())
            RETURNING run_id, seq, type, payload_json, created_at
            `,
            [
              candidate.run_id,
              seq2,
              JSON.stringify({
                status: 'failed',
                stopReason: 'approval_expired',
                approvalId: approvalRow.approval_id,
                errorMessage,
              }),
            ],
          );
          events.push(ctx.rowToRunEvent(failedRes.rows[0]!));
        } else {
          await client.query(
            `UPDATE runs SET last_seq = $2, updated_at = clock_timestamp() WHERE run_id = $1`,
            [candidate.run_id, seq1],
          );
        }

        await client.query(`SELECT pg_notify('run_events', $1)`, [candidate.run_id]);

        return {
          expiredApprovalId: approvalRow.approval_id,
          failedRunId: shouldFailRun ? candidate.run_id : undefined,
          events,
        };
      },
    );

    if (!committed) {
      continue;
    }
    for (const event of committed.events) {
      ctx.emitEvent(candidate.run_id, event);
    }
    expiredApprovalIds.push(committed.expiredApprovalId);
    if (committed.failedRunId) {
      failedRunIds.push(committed.failedRunId);
    }
  }

  return { expiredApprovalIds, failedRunIds };
}
