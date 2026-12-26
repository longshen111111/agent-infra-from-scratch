import crypto from 'node:crypto';
import type { Pool, PoolClient } from 'pg';
import {
  DEFAULT_TENANT_ID,
  type ResolvedToolSandboxPolicy,
  type SandboxExecutionAuditInput,
  type SandboxExecutionStatus,
  type ToolErrorCode,
} from '@agent-infra/core';
import type { RunFence } from '../distributed/fencing.js';
import type { SandboxAuditStore, SandboxExecutionRecord } from '../sandbox-audit.js';
import { withFencedChildTransaction } from './pg-side-effects.js';

export interface PgSandboxAuditStoreOptions {
  pool: Pool;
  defaultFence?: RunFence;
}

interface SandboxExecutionRow {
  execution_id: string;
  tenant_id: string;
  run_id: string;
  step: number;
  tool_call_id: string;
  tool_name: string;
  backend: string;
  status: SandboxExecutionStatus;
  duration_ms: number;
  exit_code: number | null;
  signal: string | null;
  killed_process_tree: boolean;
  output_bytes: number;
  policy_json: ResolvedToolSandboxPolicy;
  error_code: ToolErrorCode | null;
  violation_detail: string | null;
  started_at: Date | string;
  finished_at: Date | string;
}

function toIso(value: Date | string): string {
  return value instanceof Date ? value.toISOString() : new Date(value).toISOString();
}

function sanitizePolicy(policy: ResolvedToolSandboxPolicy): ResolvedToolSandboxPolicy {
  return {
    timeoutMs: policy.timeoutMs,
    maxMemoryMb: policy.maxMemoryMb,
    maxOutputBytes: policy.maxOutputBytes,
    envAllowlistCount: policy.envAllowlistCount,
    fsMode: policy.fsMode,
    allowChildProcess: policy.allowChildProcess,
  };
}

function rowToSandboxExecution(row: SandboxExecutionRow): SandboxExecutionRecord {
  const record: SandboxExecutionRecord = {
    executionId: row.execution_id,
    tenantId: row.tenant_id,
    runId: row.run_id,
    step: row.step,
    toolCallId: row.tool_call_id,
    toolName: row.tool_name,
    backend: row.backend,
    status: row.status,
    durationMs: row.duration_ms,
    exitCode: row.exit_code,
    signal: row.signal,
    killedProcessTree: row.killed_process_tree,
    outputBytes: row.output_bytes,
    policy: sanitizePolicy(row.policy_json),
    startedAt: toIso(row.started_at),
    finishedAt: toIso(row.finished_at),
  };
  if (row.error_code !== null) {
    record.errorCode = row.error_code;
  }
  if (row.violation_detail !== null) {
    record.violationDetail = row.violation_detail;
  }
  return record;
}

/**
 * 模块 6：PostgreSQL 沙箱执行审计存储（sandbox_executions 表）
 *
 * 分布式模式下可通过 `withFence(fence)` 或调用参数传入围栏，复用 `withFencedChildTransaction`
 * 在写事务内对父表 `runs` 加 `FOR SHARE` 锁校验活跃租约与围栏令牌，防止失租 Worker 写入脏审计行。
 */
export class PgSandboxAuditStore implements SandboxAuditStore {
  private readonly pool: Pool;
  private readonly defaultFence?: RunFence;

  constructor(options: PgSandboxAuditStoreOptions) {
    this.pool = options.pool;
    this.defaultFence = options.defaultFence;
  }

  /** 返回绑定默认分布式围栏的轻量包装实例 */
  withFence(fence: RunFence): PgSandboxAuditStore {
    return new PgSandboxAuditStore({ pool: this.pool, defaultFence: fence });
  }

  async recordSandboxExecution(
    input: SandboxExecutionAuditInput & { tenantId?: string },
    fence?: RunFence,
  ): Promise<SandboxExecutionRecord> {
    const { telemetry } = input;
    const executionId = `sbx_${crypto.randomUUID().replace(/-/g, '').slice(0, 16)}`;
    const tenantId = input.tenantId ?? DEFAULT_TENANT_ID;
    const policyJson = JSON.stringify(sanitizePolicy(telemetry.policy));
    const startedAt = toIso(telemetry.startedAt);
    const finishedAt = toIso(telemetry.finishedAt);

    const runInsert = async (
      queryable: Pick<Pool, 'query'> | Pick<PoolClient, 'query'>,
    ): Promise<SandboxExecutionRecord> => {
      const res = await queryable.query<SandboxExecutionRow>(
        `
        INSERT INTO sandbox_executions (
          execution_id, tenant_id, run_id, step, tool_call_id, tool_name, backend,
          status, duration_ms, exit_code, signal, killed_process_tree,
          output_bytes, policy_json, error_code, violation_detail,
          started_at, finished_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18)
        RETURNING
          execution_id, tenant_id, run_id, step, tool_call_id, tool_name, backend,
          status, duration_ms, exit_code, signal, killed_process_tree,
          output_bytes, policy_json, error_code, violation_detail,
          started_at, finished_at
        `,
        [
          executionId,
          tenantId,
          input.runId,
          input.step,
          input.toolCallId,
          input.toolName,
          telemetry.backend,
          telemetry.status,
          Math.round(telemetry.durationMs),
          telemetry.exitCode,
          telemetry.signal,
          Boolean(telemetry.killedProcessTree),
          Math.round(telemetry.outputBytes),
          policyJson,
          telemetry.errorCode ?? null,
          telemetry.violationDetail ?? null,
          startedAt,
          finishedAt,
        ],
      );
      return rowToSandboxExecution(res.rows[0]!);
    };

    const activeFence = fence ?? this.defaultFence;
    if (activeFence) {
      return withFencedChildTransaction(this.pool, activeFence, input.runId, client =>
        runInsert(client),
      );
    }

    return runInsert(this.pool);
  }

  async listSandboxExecutionsByRun(
    runId: string,
    tenantId?: string,
  ): Promise<SandboxExecutionRecord[]> {
    const res =
      tenantId !== undefined
        ? await this.pool.query<SandboxExecutionRow>(
            `
            SELECT
              execution_id, tenant_id, run_id, step, tool_call_id, tool_name, backend,
              status, duration_ms, exit_code, signal, killed_process_tree,
              output_bytes, policy_json, error_code, violation_detail,
              started_at, finished_at
            FROM sandbox_executions
            WHERE run_id = $1 AND tenant_id = $2
            ORDER BY started_at ASC, seq_id ASC
            `,
            [runId, tenantId],
          )
        : await this.pool.query<SandboxExecutionRow>(
            `
            SELECT
              execution_id, tenant_id, run_id, step, tool_call_id, tool_name, backend,
              status, duration_ms, exit_code, signal, killed_process_tree,
              output_bytes, policy_json, error_code, violation_detail,
              started_at, finished_at
            FROM sandbox_executions
            WHERE run_id = $1
            ORDER BY started_at ASC, seq_id ASC
            `,
            [runId],
          );
    return res.rows.map(rowToSandboxExecution);
  }
}
