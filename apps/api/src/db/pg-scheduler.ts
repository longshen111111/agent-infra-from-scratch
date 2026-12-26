import type { Pool, PoolClient } from 'pg';
import { DEFAULT_TENANT_ID } from '@agent-infra/core';
import type { RunFence } from '../distributed/fencing.js';
import {
  DEFAULT_TENANT_QUOTA,
  PriorityLimitExceededError,
  TenantNotFoundError,
  TenantQuotaExceededError,
  TenantSuspendedError,
  resolveFairSchedulingPolicy,
  type FairSchedulingPolicy,
} from '../fair-scheduling.js';
import type {
  ClaimNextRunParams,
  ClaimedRun,
  ReapResult,
  RenewLeasesParams,
  RunEvent,
  RunEventType,
  RunRecord,
} from '../run-store.js';
import type { RunStatus } from '../state-machine.js';
import type { RunEventRow, RunRow } from './pg-run-store.js';

interface ClaimedRunRow extends RunRow {
  previous_status: RunStatus;
  previous_started_at: Date | string | null;
  claimed_effective_score: string | number;
}

interface TenantQuotaRow {
  status: 'active' | 'suspended';
  max_queued_runs: number;
  max_runs_per_minute: number;
  max_priority: number;
  default_priority: number;
  daily_token_quota: string | number | null;
}

interface TenantClaimStateRow {
  tenant_status: 'active' | 'suspended';
  max_concurrent_runs: number;
  scheduling_weight: number;
  active_in_flight: number;
}

interface ReapedPoisonRow {
  run_id: string;
  tenant_id: string;
  last_seq: number;
  attempt_count: number;
  max_attempts: number;
}

interface ReapedCancellingRow {
  run_id: string;
  tenant_id: string;
  last_seq: number;
}

export interface PgSchedulerContext {
  pool: Pool;
  fairSchedulingPolicy?: Partial<FairSchedulingPolicy>;
  withTransaction<T>(
    operation: string,
    runId: string,
    fn: (client: PoolClient) => Promise<T>,
  ): Promise<T>;
  emitEvent(runId: string, event: RunEvent): void;
  rowToRunRecord(row: RunRow): RunRecord;
  rowToRunEvent(row: RunEventRow): RunEvent;
}

/** 若指定租户仍有排队中的 Run，则在当前事务内发出 run_available 门铃唤醒空闲 Worker。 */
export async function notifyTenantQueueIfAvailable(
  client: PoolClient,
  tenantId: string,
): Promise<void> {
  await client.query(
    `
    SELECT pg_notify('run_available', $1)
    WHERE EXISTS (
      SELECT 1 FROM runs WHERE tenant_id = $1 AND status = 'queued'
    )
    `,
    [tenantId],
  );
}

/** 在 createRunWithEvent 同事务内执行租户级原子准入配额检查，并返回生效优先级。 */
export async function enforcePgTenantQuota(
  client: PoolClient,
  tenantId: string,
  requestedPriority?: number,
): Promise<number> {
  await client.query(`SELECT pg_advisory_xact_lock(hashtext('tenant_quota'), hashtext($1))`, [
    tenantId,
  ]);

  const tenantRes = await client.query<TenantQuotaRow>(
    `
    SELECT status, max_queued_runs, max_runs_per_minute,
           max_priority, default_priority, daily_token_quota
    FROM tenants
    WHERE tenant_id = $1
    `,
    [tenantId],
  );

  const row = tenantRes.rows[0];
  let status: 'active' | 'suspended';
  let maxQueuedRuns: number;
  let maxRunsPerMinute: number;
  let maxPriority: number;
  let defaultPriority: number;
  let dailyTokenQuota: number | undefined;

  if (row) {
    status = row.status;
    maxQueuedRuns = Number(row.max_queued_runs);
    maxRunsPerMinute = Number(row.max_runs_per_minute);
    maxPriority = Number(row.max_priority);
    defaultPriority = Number(row.default_priority);
    dailyTokenQuota = row.daily_token_quota !== null ? Number(row.daily_token_quota) : undefined;
  } else if (tenantId === DEFAULT_TENANT_ID) {
    status = 'active';
    maxQueuedRuns = DEFAULT_TENANT_QUOTA.maxQueuedRuns;
    maxRunsPerMinute = DEFAULT_TENANT_QUOTA.maxRunsPerMinute;
    maxPriority = DEFAULT_TENANT_QUOTA.maxPriority;
    defaultPriority = DEFAULT_TENANT_QUOTA.defaultPriority;
    dailyTokenQuota = DEFAULT_TENANT_QUOTA.dailyTokenQuota;
  } else {
    throw new TenantNotFoundError(tenantId);
  }

  if (status === 'suspended') {
    throw new TenantSuspendedError(tenantId);
  }

  const effectivePriority = requestedPriority ?? defaultPriority;
  if (effectivePriority > maxPriority) {
    throw new PriorityLimitExceededError(tenantId, effectivePriority, maxPriority);
  }

  const countsRes = await client.query<{ queued_count: string; recent_count: string }>(
    `
    SELECT
      COUNT(*) FILTER (WHERE status = 'queued')::text AS queued_count,
      COUNT(*) FILTER (WHERE created_at >= clock_timestamp() - interval '60 seconds')::text AS recent_count
    FROM runs
    WHERE tenant_id = $1
    `,
    [tenantId],
  );
  const queuedCount = Number(countsRes.rows[0]?.queued_count ?? 0);
  if (queuedCount >= maxQueuedRuns) {
    throw new TenantQuotaExceededError('max_queued_runs', tenantId, maxQueuedRuns, queuedCount);
  }

  const recentCount = Number(countsRes.rows[0]?.recent_count ?? 0);
  if (recentCount >= maxRunsPerMinute) {
    throw new TenantQuotaExceededError(
      'max_runs_per_minute',
      tenantId,
      maxRunsPerMinute,
      recentCount,
    );
  }

  if (dailyTokenQuota !== undefined) {
    const tokenRes = await client.query<{ used_tokens: string }>(
      `
      SELECT COALESCE(SUM((usage_json->>'totalTokens')::bigint), 0)::text AS used_tokens
      FROM runs
      WHERE tenant_id = $1
        AND created_at >= date_trunc('day', clock_timestamp() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'
      `,
      [tenantId],
    );
    const usedTokens = Number(tokenRes.rows[0]?.used_tokens ?? 0);
    if (usedTokens >= dailyTokenQuota) {
      throw new TenantQuotaExceededError('daily_token_quota', tenantId, dailyTokenQuota, usedTokens);
    }
  }

  return effectivePriority;
}

/**
 * 模块 8：PostgreSQL 多租户公平调度与租约管理模块（自 PgRunStore 抽离）。
 * 严格遵循单事务租户级互斥锁消除并发超卖 TOCTOU，并按统一老化与加权公平份额公式选单。
 */
export class PgScheduler {
  private readonly ctx: PgSchedulerContext;
  private readonly policy: FairSchedulingPolicy;

  constructor(ctx: PgSchedulerContext) {
    this.ctx = ctx;
    this.policy = resolveFairSchedulingPolicy(ctx.fairSchedulingPolicy);
  }

  /** 按优先级、加权公平份额与等待老化分抢占下一个可调度任务，并保证单租户活跃并发零超卖。 */
  async claimNextRun({ workerId, leaseMs }: ClaimNextRunParams): Promise<ClaimedRun | null> {
    if (!(leaseMs > 0)) {
      throw new Error(`leaseMs must be > 0, got ${leaseMs}`);
    }

    const firstPass = await this.ctx.withTransaction<{
      claimed: ClaimedRun | null;
      firstSkippedTenantId?: string;
    }>('claimNextRun', workerId, async client => {
      const candidatesRes = await client.query<{ tenant_id: string }>(
        `
        WITH active_counts AS (
          SELECT tenant_id, COUNT(*)::integer AS active_in_flight
          FROM runs
          WHERE status IN ('running', 'cancelling')
            AND (
              lease_owner IS NULL
              OR (lease_expires_at IS NOT NULL AND lease_expires_at >= clock_timestamp())
            )
          GROUP BY tenant_id
        ),
        claimable AS (
          SELECT
            r.tenant_id,
            r.run_id,
            r.created_at,
            (
              r.priority
              + LEAST(
                  $2::integer,
                  FLOOR(GREATEST(0, EXTRACT(EPOCH FROM (clock_timestamp() - GREATEST(r.created_at, r.next_attempt_at))) * 1000.0) / $1::double precision)
                )
              - ($3::double precision * (COALESCE(ac.active_in_flight, 0)::double precision / GREATEST(COALESCE(t.scheduling_weight, 1), 1)::double precision))
            ) AS effective_score,
            ROW_NUMBER() OVER (
              PARTITION BY r.tenant_id
              ORDER BY
                (
                  r.priority
                  + LEAST(
                      $2::integer,
                      FLOOR(GREATEST(0, EXTRACT(EPOCH FROM (clock_timestamp() - GREATEST(r.created_at, r.next_attempt_at))) * 1000.0) / $1::double precision)
                    )
                ) DESC,
                r.created_at ASC,
                r.run_id ASC
            ) AS rn
          FROM runs r
          LEFT JOIN tenants t ON t.tenant_id = r.tenant_id
          LEFT JOIN active_counts ac ON ac.tenant_id = r.tenant_id
          WHERE COALESCE(t.status, 'active') <> 'suspended'
            AND COALESCE(ac.active_in_flight, 0) < COALESCE(t.max_concurrent_runs, $4::integer)
            AND (
              (r.status = 'queued' AND r.next_attempt_at <= clock_timestamp())
              OR (
                r.status = 'running'
                AND r.attempt_count < r.max_attempts
                AND (
                  (r.lease_expires_at IS NOT NULL AND r.lease_expires_at < clock_timestamp())
                  OR (r.lease_expires_at IS NULL AND r.lease_owner IS NOT NULL)
                )
              )
            )
        )
        SELECT tenant_id
        FROM claimable
        WHERE rn = 1
        ORDER BY effective_score DESC, created_at ASC, run_id ASC
        `,
        [
          this.policy.agingIntervalMs,
          this.policy.maxAgingBoost,
          this.policy.fairSharePenalty,
          DEFAULT_TENANT_QUOTA.maxConcurrentRuns,
        ],
      );

      if (candidatesRes.rows.length === 0) {
        return { claimed: null };
      }

      let firstSkippedTenantId: string | undefined;
      for (const candidate of candidatesRes.rows) {
        const tenantId = candidate.tenant_id;
        const lockRes = await client.query<{ locked: boolean }>(
          `SELECT pg_try_advisory_xact_lock(hashtext('tenant_claim'), hashtext($1)) AS locked`,
          [tenantId],
        );
        if (!lockRes.rows[0]?.locked) {
          if (firstSkippedTenantId === undefined) {
            firstSkippedTenantId = tenantId;
          }
          continue;
        }
        const claimed = await this.claimRunForTenant(client, tenantId, workerId, leaseMs);
        if (claimed) {
          return { claimed };
        }
      }

      return { claimed: null, firstSkippedTenantId };
    });

    // 退出首轮事务释放所有非阻塞锁后，再开独立短事务对首个被跳过的租户阻塞重试，消除 AB-BA 死锁。
    let committed = firstPass.claimed;
    if (!committed && firstPass.firstSkippedTenantId !== undefined) {
      const retryTenantId = firstPass.firstSkippedTenantId;
      committed = await this.ctx.withTransaction('claimNextRunRetry', workerId, async client => {
        await client.query(`SELECT pg_advisory_xact_lock(hashtext('tenant_claim'), hashtext($1))`, [
          retryTenantId,
        ]);
        return this.claimRunForTenant(client, retryTenantId, workerId, leaseMs);
      });
    }

    if (committed) {
      this.ctx.emitEvent(committed.run.runId, committed.event);
    }
    return committed;
  }

  private async claimRunForTenant(
    client: PoolClient,
    tenantId: string,
    workerId: string,
    leaseMs: number,
  ): Promise<ClaimedRun | null> {
    const stateRes = await client.query<TenantClaimStateRow>(
      `
      SELECT
        COALESCE(t.status, 'active') AS tenant_status,
        COALESCE(t.max_concurrent_runs, $2::integer) AS max_concurrent_runs,
        GREATEST(COALESCE(t.scheduling_weight, 1), 1) AS scheduling_weight,
        (
          SELECT COUNT(*)::integer
          FROM runs r_act
          WHERE r_act.tenant_id = $1
            AND r_act.status IN ('running', 'cancelling')
            AND (
              r_act.lease_owner IS NULL
              OR (r_act.lease_expires_at IS NOT NULL AND r_act.lease_expires_at >= clock_timestamp())
            )
        ) AS active_in_flight
      FROM (SELECT $1::text AS tenant_id) q
      LEFT JOIN tenants t ON t.tenant_id = q.tenant_id
      `,
      [tenantId, DEFAULT_TENANT_QUOTA.maxConcurrentRuns],
    );

    const state = stateRes.rows[0];
    if (
      !state ||
      state.tenant_status === 'suspended' ||
      Number(state.active_in_flight) >= Number(state.max_concurrent_runs)
    ) {
      return null;
    }

    const claimedRes = await client.query<ClaimedRunRow>(
      `
      WITH candidate AS (
        SELECT
          run_id,
          status,
          started_at,
          (
            priority
            + LEAST(
                $4::integer,
                FLOOR(GREATEST(0, EXTRACT(EPOCH FROM (clock_timestamp() - GREATEST(created_at, next_attempt_at))) * 1000.0) / $3::double precision)
              )
            - ($5::double precision * ($6::double precision / $7::double precision))
          ) AS effective_score
        FROM runs
        WHERE tenant_id = $1
          AND (
            (status = 'queued' AND next_attempt_at <= clock_timestamp())
            OR (
              status = 'running'
              AND attempt_count < max_attempts
              AND (
                (lease_expires_at IS NOT NULL AND lease_expires_at < clock_timestamp())
                OR (lease_expires_at IS NULL AND lease_owner IS NOT NULL)
              )
            )
          )
        ORDER BY effective_score DESC, created_at ASC, run_id ASC
        FOR UPDATE SKIP LOCKED
        LIMIT 1
      )
      UPDATE runs AS r
      SET status           = 'running',
          lease_owner      = $2,
          lease_expires_at = clock_timestamp() + ($8::double precision * interval '1 millisecond'),
          fencing_token    = r.fencing_token + 1,
          attempt_count    = r.attempt_count + 1,
          started_at       = COALESCE(r.started_at, clock_timestamp()),
          updated_at       = clock_timestamp(),
          last_seq         = r.last_seq + 1
      FROM candidate AS c
      WHERE r.run_id = c.run_id
      RETURNING r.*,
                c.status AS previous_status,
                c.started_at AS previous_started_at,
                c.effective_score AS claimed_effective_score
      `,
      [
        tenantId,
        workerId,
        this.policy.agingIntervalMs,
        this.policy.maxAgingBoost,
        this.policy.fairSharePenalty,
        Number(state.active_in_flight),
        Number(state.scheduling_weight),
        leaseMs,
      ],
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
      tenantId: row.tenant_id,
      priority: Number(row.priority),
      effectiveScore: Number(row.claimed_effective_score),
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

    return {
      run: this.ctx.rowToRunRecord(row),
      fence: {
        runId: row.run_id,
        ownerId: workerId,
        fencingToken,
      },
      isRecovery,
      event: this.ctx.rowToRunEvent(insertedEvent.rows[0]!),
    };
  }

  /** 单条 SQL 批量心跳续约（unnest + 围栏令牌校验 + lease_expires_at IS NOT NULL）。 */
  async renewLeases({ workerId, leases, leaseMs }: RenewLeasesParams): Promise<string[]> {
    if (leases.length === 0) {
      return [];
    }
    if (!(leaseMs > 0)) {
      throw new Error(`leaseMs must be > 0, got ${leaseMs}`);
    }

    const runIds = leases.map(l => l.runId);
    const tokens = leases.map(l => l.fencingToken);

    const res = await this.ctx.pool.query<{ run_id: string }>(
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

  /** 优雅停机/退出时主动释放租约，并同事务唤醒待接管任务与同租户排队任务。 */
  async releaseLease(fence: RunFence): Promise<boolean> {
    return this.ctx.withTransaction('releaseLease', fence.runId, async client => {
      const res = await client.query<{ run_id: string; status: RunStatus; tenant_id: string }>(
        `
        UPDATE runs
        SET lease_expires_at = NULL,
            updated_at       = clock_timestamp()
        WHERE run_id = $1
          AND lease_owner = $2
          AND fencing_token = $3::bigint
          AND lease_expires_at IS NOT NULL
        RETURNING run_id, status, tenant_id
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
      await notifyTenantQueueIfAvailable(client, row.tenant_id);
      return true;
    });
  }

  /** 后台收割超限毒丸任务与孤儿取消任务，释放槽位后同事务唤醒同租户排队任务。 */
  async reapExpiredRuns(params?: { limit?: number }): Promise<ReapResult> {
    const limit = Math.max(1, Math.floor(params?.limit ?? 50));

    const committed = await this.ctx.withTransaction('reapExpiredRuns', 'reaper', async client => {
      const emittedEvents: Array<{ runId: string; event: RunEvent }> = [];
      const failedRunIds: string[] = [];
      const cancelledRunIds: string[] = [];
      const affectedTenantIds = new Set<string>();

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
        RETURNING r.run_id, r.tenant_id, r.last_seq, r.attempt_count, r.max_attempts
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
        affectedTenantIds.add(row.tenant_id);
        emittedEvents.push({
          runId: row.run_id,
          event: this.ctx.rowToRunEvent(insertedEvent.rows[0]!),
        });
      }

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
        RETURNING r.run_id, r.tenant_id, r.last_seq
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
        affectedTenantIds.add(row.tenant_id);
        emittedEvents.push({
          runId: row.run_id,
          event: this.ctx.rowToRunEvent(insertedEvent.rows[0]!),
        });
      }

      for (const tenantId of affectedTenantIds) {
        await notifyTenantQueueIfAvailable(client, tenantId);
      }

      return { failedRunIds, cancelledRunIds, emittedEvents };
    });

    for (const item of committed.emittedEvents) {
      this.ctx.emitEvent(item.runId, item.event);
    }

    return {
      failedRunIds: committed.failedRunIds,
      cancelledRunIds: committed.cancelledRunIds,
    };
  }
}
