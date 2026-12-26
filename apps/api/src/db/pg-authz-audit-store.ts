import crypto from 'node:crypto';
import type { Pool, PoolClient } from 'pg';
import type { PolicyEffect, RbacRole } from '@agent-infra/core';
import type { AuthzAuditRecord, AuthzAuditStore } from '../authz-audit.js';
import type { RunFence } from '../distributed/fencing.js';
import { withFencedChildTransaction } from './pg-side-effects.js';

export interface PgAuthzAuditStoreOptions {
  pool: Pool;
  defaultFence?: RunFence;
}

interface AuthzAuditRow {
  audit_id: string;
  tenant_id: string;
  run_id: string | null;
  step: number | null;
  tool_call_id: string | null;
  subject_id: string;
  roles_json: RbacRole[];
  action: string;
  resource: string;
  decision: PolicyEffect;
  matched_policy_id: string | null;
  reason: string;
  created_at: Date | string;
}

function toIso(value: Date | string): string {
  return value instanceof Date ? value.toISOString() : new Date(value).toISOString();
}

function rowToAuthzAudit(row: AuthzAuditRow): AuthzAuditRecord {
  const record: AuthzAuditRecord = {
    auditId: row.audit_id,
    tenantId: row.tenant_id,
    subjectId: row.subject_id,
    roles: [...row.roles_json],
    action: row.action,
    resource: row.resource,
    decision: row.decision,
    reason: row.reason,
    createdAt: toIso(row.created_at),
  };
  if (row.run_id !== null) record.runId = row.run_id;
  if (row.step !== null) record.step = row.step;
  if (row.tool_call_id !== null) record.toolCallId = row.tool_call_id;
  if (row.matched_policy_id !== null) record.matchedPolicyId = row.matched_policy_id;
  return record;
}

const AUDIT_COLUMNS = `
  audit_id, tenant_id, run_id, step, tool_call_id, subject_id, roles_json,
  action, resource, decision, matched_policy_id, reason, created_at
`;

/** PostgreSQL 鉴权审计存储；传入围栏时通过 withFencedChildTransaction 阻止失租 Worker 脏写。 */
export class PgAuthzAuditStore implements AuthzAuditStore {
  private readonly pool: Pool;
  private readonly defaultFence?: RunFence;

  constructor(options: PgAuthzAuditStoreOptions) {
    this.pool = options.pool;
    this.defaultFence = options.defaultFence;
  }

  withFence(fence: RunFence): PgAuthzAuditStore {
    return new PgAuthzAuditStore({ pool: this.pool, defaultFence: fence });
  }

  async recordAuthzAudit(
    input: Omit<AuthzAuditRecord, 'auditId' | 'createdAt'>,
    fence?: RunFence,
  ): Promise<AuthzAuditRecord> {
    const auditId = `auz_${crypto.randomBytes(8).toString('hex')}`;
    const runInsert = async (
      queryable: Pick<Pool, 'query'> | Pick<PoolClient, 'query'>,
    ): Promise<AuthzAuditRecord> => {
      const res = await queryable.query<AuthzAuditRow>(
        `
        INSERT INTO authz_audit_logs (
          audit_id, tenant_id, run_id, step, tool_call_id, subject_id, roles_json,
          action, resource, decision, matched_policy_id, reason
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8, $9, $10, $11, $12)
        RETURNING ${AUDIT_COLUMNS}
        `,
        [
          auditId,
          input.tenantId,
          input.runId ?? null,
          input.step ?? null,
          input.toolCallId ?? null,
          input.subjectId,
          JSON.stringify(input.roles),
          input.action,
          input.resource,
          input.decision,
          input.matchedPolicyId ?? null,
          input.reason,
        ],
      );
      return rowToAuthzAudit(res.rows[0]!);
    };

    const activeFence = fence ?? this.defaultFence;
    if (activeFence) {
      return withFencedChildTransaction(
        this.pool,
        activeFence,
        input.runId ?? activeFence.runId,
        client => runInsert(client),
      );
    }

    return runInsert(this.pool);
  }

  async listAuthzAuditsByRun(runId: string, tenantId?: string): Promise<AuthzAuditRecord[]> {
    if (tenantId !== undefined) {
      const res = await this.pool.query<AuthzAuditRow>(
        `
        SELECT ${AUDIT_COLUMNS}
        FROM authz_audit_logs
        WHERE run_id = $1 AND tenant_id = $2
        ORDER BY created_at ASC, seq_id ASC
        `,
        [runId, tenantId],
      );
      return res.rows.map(rowToAuthzAudit);
    }

    const res = await this.pool.query<AuthzAuditRow>(
      `
      SELECT ${AUDIT_COLUMNS}
      FROM authz_audit_logs
      WHERE run_id = $1
      ORDER BY created_at ASC, seq_id ASC
      `,
      [runId],
    );
    return res.rows.map(rowToAuthzAudit);
  }
}
