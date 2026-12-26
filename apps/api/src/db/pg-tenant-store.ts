import type { Pool } from 'pg';
import {
  DEFAULT_TENANT_ID,
  type AuthPrincipal,
  type PolicyArgCondition,
  type PolicyEffect,
  type RbacRole,
  type ToolPolicyRule,
} from '@agent-infra/core';
import {
  DEFAULT_TENANT_QUOTA,
  TenantNotFoundError,
  type TenantQuotaConfig,
} from '../fair-scheduling.js';
import {
  TenantAlreadyExistsError,
  assertNonEmptyString,
  buildDefaultTenantRecord,
  generateApiKeyMaterial,
  hashApiKey,
  normalizeAttributes,
  normalizeOptionalIso,
  resolveTenantQuota,
  timingSafeHexEqual,
  validateApiKeyRoles,
  validateTenantStatus,
  validateToolPolicyInput,
  type ApiKeyRecord,
  type TenantRecord,
  type TenantStatus,
  type TenantStore,
} from '../tenant-store.js';

export interface PgTenantStoreOptions {
  pool: Pool;
}

interface TenantRow {
  tenant_id: string;
  name: string | null;
  status: TenantStatus;
  max_concurrent_runs: number;
  max_queued_runs: number;
  max_runs_per_minute: number;
  max_priority: number;
  default_priority: number;
  scheduling_weight: number;
  daily_token_quota: string | number | null;
  created_at: Date | string;
  updated_at: Date | string;
}

interface ApiKeyRow {
  key_id: string;
  tenant_id: string;
  key_prefix: string;
  key_hash?: string;
  subject_id: string;
  roles_json: RbacRole[];
  attributes_json: Record<string, string | number | boolean> | null;
  status: 'active' | 'revoked';
  expires_at: Date | string | null;
  created_at: Date | string;
  revoked_at: Date | string | null;
}

interface ToolPolicyRow {
  policy_id: string;
  tenant_id: string;
  name: string;
  effect: PolicyEffect;
  priority: number;
  roles_json: RbacRole[] | null;
  subjects_json: string[] | null;
  tool_patterns_json: string[];
  arg_conditions_json: PolicyArgCondition[] | null;
  enabled: boolean;
}

function toIso(value: Date | string): string {
  return value instanceof Date ? value.toISOString() : new Date(value).toISOString();
}

function getPgCode(err: unknown): string | undefined {
  return err && typeof err === 'object' && 'code' in err ? String((err as { code?: unknown }).code) : undefined;
}

function rowToTenant(row: TenantRow): TenantRecord {
  const record: TenantRecord = {
    tenantId: row.tenant_id,
    status: row.status,
    maxConcurrentRuns: row.max_concurrent_runs,
    maxQueuedRuns: row.max_queued_runs,
    maxRunsPerMinute: row.max_runs_per_minute,
    maxPriority: row.max_priority,
    defaultPriority: row.default_priority,
    schedulingWeight: row.scheduling_weight,
    createdAt: toIso(row.created_at),
    updatedAt: toIso(row.updated_at),
  };
  if (row.name !== null) {
    record.name = row.name;
  }
  if (row.daily_token_quota !== null) {
    record.dailyTokenQuota = Number(row.daily_token_quota);
  }
  return record;
}

function rowToApiKey(row: ApiKeyRow): ApiKeyRecord {
  const attrs = normalizeAttributes(row.attributes_json ?? undefined);
  const record: ApiKeyRecord = {
    keyId: row.key_id,
    tenantId: row.tenant_id,
    keyPrefix: row.key_prefix,
    subjectId: row.subject_id,
    roles: [...row.roles_json],
    status: row.status,
    createdAt: toIso(row.created_at),
  };
  if (attrs !== undefined) {
    record.attributes = attrs;
  }
  if (row.expires_at !== null) {
    record.expiresAt = toIso(row.expires_at);
  }
  if (row.revoked_at !== null) {
    record.revokedAt = toIso(row.revoked_at);
  }
  return record;
}

function rowToToolPolicy(row: ToolPolicyRow): ToolPolicyRule {
  const rule: ToolPolicyRule = {
    policyId: row.policy_id,
    tenantId: row.tenant_id,
    name: row.name,
    effect: row.effect,
    priority: row.priority,
    toolPatterns: [...row.tool_patterns_json],
    enabled: row.enabled,
  };
  if (row.roles_json !== null) {
    rule.roles = [...row.roles_json];
  }
  if (row.subjects_json !== null) {
    rule.subjects = [...row.subjects_json];
  }
  if (row.arg_conditions_json !== null) {
    rule.argConditions = structuredClone(row.arg_conditions_json);
  }
  return rule;
}

const TENANT_COLUMNS = `
  tenant_id, name, status, max_concurrent_runs, max_queued_runs, max_runs_per_minute,
  max_priority, default_priority, scheduling_weight, daily_token_quota, created_at, updated_at
`;

const API_KEY_COLUMNS = `
  key_id, tenant_id, key_prefix, subject_id, roles_json, attributes_json,
  status, expires_at, created_at, revoked_at
`;

export class PgTenantStore implements TenantStore {
  private readonly pool: Pool;

  constructor(options: PgTenantStoreOptions) {
    this.pool = options.pool;
  }

  async createTenant(
    input: {
      tenantId: string;
      name?: string;
      status?: TenantStatus;
    } & Partial<TenantQuotaConfig>,
  ): Promise<TenantRecord> {
    const tenantId = assertNonEmptyString('tenantId', input.tenantId);
    const status = validateTenantStatus(input.status ?? 'active');
    const quota = resolveTenantQuota(DEFAULT_TENANT_QUOTA, input);
    const now = new Date().toISOString();

    try {
      const res = await this.pool.query<TenantRow>(
        `
        INSERT INTO tenants (
          tenant_id, name, status, max_concurrent_runs, max_queued_runs, max_runs_per_minute,
          max_priority, default_priority, scheduling_weight, daily_token_quota, created_at, updated_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
        RETURNING ${TENANT_COLUMNS}
        `,
        [
          tenantId,
          input.name ?? null,
          status,
          quota.maxConcurrentRuns,
          quota.maxQueuedRuns,
          quota.maxRunsPerMinute,
          quota.maxPriority,
          quota.defaultPriority,
          quota.schedulingWeight,
          quota.dailyTokenQuota ?? null,
          now,
          now,
        ],
      );
      return rowToTenant(res.rows[0]!);
    } catch (err) {
      if (getPgCode(err) === '23505') {
        throw new TenantAlreadyExistsError(tenantId);
      }
      throw err;
    }
  }

  async getTenant(tenantId: string): Promise<TenantRecord | undefined> {
    const res = await this.pool.query<TenantRow>(
      `SELECT ${TENANT_COLUMNS} FROM tenants WHERE tenant_id = $1`,
      [tenantId],
    );
    const row = res.rows[0];
    return row ? rowToTenant(row) : undefined;
  }

  async getEffectiveTenant(tenantId: string): Promise<TenantRecord | undefined> {
    const existing = await this.getTenant(tenantId);
    if (existing) {
      return existing;
    }
    if (tenantId === DEFAULT_TENANT_ID) {
      return buildDefaultTenantRecord();
    }
    return undefined;
  }

  async updateTenantQuota(
    tenantId: string,
    patch: Partial<TenantQuotaConfig> & { status?: TenantStatus; name?: string },
  ): Promise<TenantRecord | undefined> {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const lockRes = await client.query<TenantRow>(
        `SELECT ${TENANT_COLUMNS} FROM tenants WHERE tenant_id = $1 FOR UPDATE`,
        [tenantId],
      );
      const currentRow = lockRes.rows[0];
      if (!currentRow) {
        await client.query('ROLLBACK');
        return undefined;
      }

      const existing = rowToTenant(currentRow);
      const status =
        patch.status !== undefined ? validateTenantStatus(patch.status) : existing.status;
      const quota = resolveTenantQuota(existing, patch);
      const name = patch.name !== undefined ? patch.name : (existing.name ?? null);
      const now = new Date().toISOString();

      const updatedRes = await client.query<TenantRow>(
        `
        UPDATE tenants
        SET name = $2,
            status = $3,
            max_concurrent_runs = $4,
            max_queued_runs = $5,
            max_runs_per_minute = $6,
            max_priority = $7,
            default_priority = $8,
            scheduling_weight = $9,
            daily_token_quota = $10,
            updated_at = $11
        WHERE tenant_id = $1
        RETURNING ${TENANT_COLUMNS}
        `,
        [
          tenantId,
          name,
          status,
          quota.maxConcurrentRuns,
          quota.maxQueuedRuns,
          quota.maxRunsPerMinute,
          quota.maxPriority,
          quota.defaultPriority,
          quota.schedulingWeight,
          quota.dailyTokenQuota ?? null,
          now,
        ],
      );
      await client.query('COMMIT');
      return rowToTenant(updatedRes.rows[0]!);
    } catch (err) {
      await client.query('ROLLBACK').catch(() => {});
      throw err;
    } finally {
      client.release();
    }
  }

  async createApiKey(input: {
    tenantId: string;
    subjectId: string;
    roles: readonly RbacRole[];
    attributes?: Readonly<Record<string, string | number | boolean>>;
    expiresAt?: string;
  }): Promise<{ apiKey: ApiKeyRecord; rawKey: string }> {
    const tenantId = assertNonEmptyString('tenantId', input.tenantId);
    const subjectId = assertNonEmptyString('subjectId', input.subjectId);
    const roles = validateApiKeyRoles(input.roles);
    const attributes = normalizeAttributes(input.attributes);
    const expiresAt = normalizeOptionalIso('expiresAt', input.expiresAt);
    const { keyId, rawKey, keyPrefix, keyHash } = generateApiKeyMaterial();
    const createdAt = new Date().toISOString();

    try {
      const res = await this.pool.query<ApiKeyRow>(
        `
        INSERT INTO tenant_api_keys (
          key_id, tenant_id, key_prefix, key_hash, subject_id, roles_json,
          attributes_json, status, expires_at, created_at
        )
        VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7::jsonb, 'active', $8, $9)
        RETURNING ${API_KEY_COLUMNS}
        `,
        [
          keyId,
          tenantId,
          keyPrefix,
          keyHash,
          subjectId,
          JSON.stringify(roles),
          JSON.stringify(attributes ?? {}),
          expiresAt ?? null,
          createdAt,
        ],
      );
      return { apiKey: rowToApiKey(res.rows[0]!), rawKey };
    } catch (err) {
      if (getPgCode(err) === '23503') {
        throw new TenantNotFoundError(tenantId);
      }
      throw err;
    }
  }

  async verifyApiKey(rawKey: string, now: Date = new Date()): Promise<AuthPrincipal | undefined> {
    if (typeof rawKey !== 'string' || rawKey.length === 0) {
      return undefined;
    }
    const candidateHash = hashApiKey(rawKey);
    const res = await this.pool.query<ApiKeyRow>(
      `
      SELECT ${API_KEY_COLUMNS}, key_hash
      FROM tenant_api_keys
      WHERE key_hash = $1
      `,
      [candidateHash],
    );
    const row = res.rows[0];
    if (!row || !row.key_hash || !timingSafeHexEqual(row.key_hash, candidateHash)) {
      return undefined;
    }
    if (row.status !== 'active') {
      return undefined;
    }
    if (row.expires_at !== null && new Date(row.expires_at).getTime() <= now.getTime()) {
      return undefined;
    }
    const attrs = normalizeAttributes(row.attributes_json ?? undefined);
    return {
      tenantId: row.tenant_id,
      subjectId: row.subject_id,
      roles: [...row.roles_json],
      ...(attrs !== undefined ? { attributes: attrs } : {}),
      credentialId: row.key_id,
    };
  }

  async listApiKeys(tenantId: string): Promise<ApiKeyRecord[]> {
    const res = await this.pool.query<ApiKeyRow>(
      `
      SELECT ${API_KEY_COLUMNS}
      FROM tenant_api_keys
      WHERE tenant_id = $1
      ORDER BY created_at DESC, key_id DESC
      `,
      [tenantId],
    );
    return res.rows.map(rowToApiKey);
  }

  async revokeApiKey(
    tenantId: string,
    keyId: string,
  ): Promise<{ apiKey: ApiKeyRecord; changed: boolean } | undefined> {
    const now = new Date().toISOString();
    const updatedRes = await this.pool.query<ApiKeyRow>(
      `
      UPDATE tenant_api_keys
      SET status = 'revoked', revoked_at = $3
      WHERE tenant_id = $1 AND key_id = $2 AND status = 'active'
      RETURNING ${API_KEY_COLUMNS}
      `,
      [tenantId, keyId, now],
    );
    if (updatedRes.rows[0]) {
      return { apiKey: rowToApiKey(updatedRes.rows[0]), changed: true };
    }

    const existingRes = await this.pool.query<ApiKeyRow>(
      `
      SELECT ${API_KEY_COLUMNS}
      FROM tenant_api_keys
      WHERE tenant_id = $1 AND key_id = $2
      `,
      [tenantId, keyId],
    );
    const existing = existingRes.rows[0];
    if (!existing) {
      return undefined;
    }
    return { apiKey: rowToApiKey(existing), changed: false };
  }

  async createToolPolicy(
    input: Omit<ToolPolicyRule, 'policyId'> & { policyId?: string },
  ): Promise<ToolPolicyRule> {
    const rule = validateToolPolicyInput(input);
    const now = new Date().toISOString();
    try {
      const res = await this.pool.query<ToolPolicyRow>(
        `
        INSERT INTO tool_policies (
          policy_id, tenant_id, name, effect, priority, roles_json, subjects_json,
          tool_patterns_json, arg_conditions_json, enabled, created_at, updated_at
        )
        VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7::jsonb, $8::jsonb, $9::jsonb, $10, $11, $12)
        RETURNING
          policy_id, tenant_id, name, effect, priority, roles_json, subjects_json,
          tool_patterns_json, arg_conditions_json, enabled
        `,
        [
          rule.policyId,
          rule.tenantId,
          rule.name,
          rule.effect,
          rule.priority,
          rule.roles !== undefined ? JSON.stringify(rule.roles) : null,
          rule.subjects !== undefined ? JSON.stringify(rule.subjects) : null,
          JSON.stringify(rule.toolPatterns),
          rule.argConditions !== undefined ? JSON.stringify(rule.argConditions) : null,
          rule.enabled,
          now,
          now,
        ],
      );
      return rowToToolPolicy(res.rows[0]!);
    } catch (err) {
      if (getPgCode(err) === '23503') {
        throw new TenantNotFoundError(rule.tenantId);
      }
      throw err;
    }
  }

  async listToolPolicies(
    tenantId: string,
    options?: { enabledOnly?: boolean },
  ): Promise<ToolPolicyRule[]> {
    const enabledOnly = options?.enabledOnly ?? false;
    const res = await this.pool.query<ToolPolicyRow>(
      `
      SELECT
        policy_id, tenant_id, name, effect, priority, roles_json, subjects_json,
        tool_patterns_json, arg_conditions_json, enabled
      FROM tool_policies
      WHERE tenant_id = $1
        AND ($2::boolean IS FALSE OR enabled = TRUE)
      ORDER BY priority DESC, policy_id ASC
      `,
      [tenantId, enabledOnly],
    );
    return res.rows.map(rowToToolPolicy);
  }

  async deleteToolPolicy(tenantId: string, policyId: string): Promise<boolean> {
    const res = await this.pool.query(
      `DELETE FROM tool_policies WHERE tenant_id = $1 AND policy_id = $2`,
      [tenantId, policyId],
    );
    return (res.rowCount ?? 0) > 0;
  }
}
