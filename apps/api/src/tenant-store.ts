import crypto from 'node:crypto';
import {
  DEFAULT_TENANT_ID,
  isValidRbacRole,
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
} from './fair-scheduling.js';

export type TenantStatus = 'active' | 'suspended';

export interface TenantRecord extends TenantQuotaConfig {
  tenantId: string;
  name?: string;
  status: TenantStatus;
  createdAt: string;
  updatedAt: string;
}

export interface ApiKeyRecord {
  keyId: string;
  tenantId: string;
  keyPrefix: string;
  subjectId: string;
  roles: readonly RbacRole[];
  attributes?: Readonly<Record<string, string | number | boolean>>;
  status: 'active' | 'revoked';
  expiresAt?: string;
  createdAt: string;
  revokedAt?: string;
}

export interface TenantStore {
  createTenant(
    input: {
      tenantId: string;
      name?: string;
      status?: TenantStatus;
    } & Partial<TenantQuotaConfig>,
  ): Promise<TenantRecord>;
  getTenant(tenantId: string): Promise<TenantRecord | undefined>;
  /** 获取生效配额：tenantId === 'default' 且未落表时返回内置默认激活配置，兼容旧测试；其他未注册租户返回 undefined */
  getEffectiveTenant(tenantId: string): Promise<TenantRecord | undefined>;
  updateTenantQuota(
    tenantId: string,
    patch: Partial<TenantQuotaConfig> & { status?: TenantStatus; name?: string },
  ): Promise<TenantRecord | undefined>;
  createApiKey(input: {
    tenantId: string;
    subjectId: string;
    roles: readonly RbacRole[];
    attributes?: Readonly<Record<string, string | number | boolean>>;
    expiresAt?: string;
  }): Promise<{ apiKey: ApiKeyRecord; rawKey: string }>;
  verifyApiKey(rawKey: string, now?: Date): Promise<AuthPrincipal | undefined>;
  listApiKeys(tenantId: string): Promise<ApiKeyRecord[]>;
  revokeApiKey(
    tenantId: string,
    keyId: string,
  ): Promise<{ apiKey: ApiKeyRecord; changed: boolean } | undefined>;
  createToolPolicy(
    input: Omit<ToolPolicyRule, 'policyId'> & { policyId?: string },
  ): Promise<ToolPolicyRule>;
  listToolPolicies(
    tenantId: string,
    options?: { enabledOnly?: boolean },
  ): Promise<ToolPolicyRule[]>;
  deleteToolPolicy(tenantId: string, policyId: string): Promise<boolean>;
}

export class TenantAlreadyExistsError extends Error {
  readonly tenantId: string;

  constructor(tenantId: string) {
    super(`Tenant "${tenantId}" already exists`);
    this.name = 'TenantAlreadyExistsError';
    this.tenantId = tenantId;
  }
}

const VALID_POLICY_EFFECTS: ReadonlySet<string> = new Set(['allow', 'deny', 'require_approval']);
const DEFAULT_TENANT_EPOCH = '1970-01-01T00:00:00.000Z';

export function hashApiKey(rawKey: string): string {
  return crypto.createHash('sha256').update(rawKey, 'utf8').digest('hex');
}

export function timingSafeHexEqual(aHex: string, bHex: string): boolean {
  const bufA = Buffer.from(aHex, 'hex');
  const bufB = Buffer.from(bHex, 'hex');
  if (bufA.length === 0 || bufA.length !== bufB.length) {
    return false;
  }
  return crypto.timingSafeEqual(bufA, bufB);
}

export function generateApiKeyMaterial(): {
  keyId: string;
  rawKey: string;
  keyPrefix: string;
  keyHash: string;
} {
  const keyId = `ak_${crypto.randomBytes(8).toString('hex')}`;
  const rawKey = `agk_${crypto.randomBytes(24).toString('hex')}`;
  return {
    keyId,
    rawKey,
    keyPrefix: rawKey.slice(0, 12),
    keyHash: hashApiKey(rawKey),
  };
}

export function buildDefaultTenantRecord(): TenantRecord {
  return {
    tenantId: DEFAULT_TENANT_ID,
    status: 'active',
    ...DEFAULT_TENANT_QUOTA,
    createdAt: DEFAULT_TENANT_EPOCH,
    updatedAt: DEFAULT_TENANT_EPOCH,
  };
}

export function assertNonEmptyString(field: string, value: unknown): string {
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new RangeError(`${field} must be a non-empty string`);
  }
  return value;
}

export function validateTenantStatus(status: unknown): TenantStatus {
  if (status !== 'active' && status !== 'suspended') {
    throw new RangeError(`Invalid tenant status: ${String(status)}`);
  }
  return status;
}

function assertIntInRange(field: string, value: number, min: number, max?: number): number {
  if (!Number.isInteger(value) || value < min || (max !== undefined && value > max)) {
    const bound = max !== undefined ? `in [${min}, ${max}]` : `>= ${min}`;
    throw new RangeError(`${field} must be an integer ${bound}, got ${value}`);
  }
  return value;
}

export function resolveTenantQuota(
  base: TenantQuotaConfig,
  patch: Partial<TenantQuotaConfig>,
): TenantQuotaConfig {
  const maxConcurrentRuns = assertIntInRange(
    'maxConcurrentRuns',
    patch.maxConcurrentRuns ?? base.maxConcurrentRuns,
    1,
  );
  const maxQueuedRuns = assertIntInRange(
    'maxQueuedRuns',
    patch.maxQueuedRuns ?? base.maxQueuedRuns,
    1,
  );
  const maxRunsPerMinute = assertIntInRange(
    'maxRunsPerMinute',
    patch.maxRunsPerMinute ?? base.maxRunsPerMinute,
    1,
  );
  const maxPriority = assertIntInRange('maxPriority', patch.maxPriority ?? base.maxPriority, 0, 100);
  const defaultPriority = assertIntInRange(
    'defaultPriority',
    patch.defaultPriority ?? base.defaultPriority,
    0,
    100,
  );
  if (defaultPriority > maxPriority) {
    throw new RangeError(
      `defaultPriority (${defaultPriority}) must be <= maxPriority (${maxPriority})`,
    );
  }
  const schedulingWeight = assertIntInRange(
    'schedulingWeight',
    patch.schedulingWeight ?? base.schedulingWeight,
    1,
    100,
  );
  const dailyTokenQuota =
    patch.dailyTokenQuota !== undefined ? patch.dailyTokenQuota : base.dailyTokenQuota;
  if (dailyTokenQuota !== undefined) {
    if (!Number.isSafeInteger(dailyTokenQuota) || dailyTokenQuota < 1) {
      throw new RangeError(`dailyTokenQuota must be a positive safe integer, got ${dailyTokenQuota}`);
    }
  }

  return {
    maxConcurrentRuns,
    maxQueuedRuns,
    maxRunsPerMinute,
    maxPriority,
    defaultPriority,
    schedulingWeight,
    ...(dailyTokenQuota !== undefined ? { dailyTokenQuota } : {}),
  };
}

export function validateApiKeyRoles(roles: readonly RbacRole[]): RbacRole[] {
  if (!Array.isArray(roles) || roles.length === 0) {
    throw new RangeError('roles must be a non-empty array of valid RBAC roles');
  }
  for (const role of roles) {
    if (!isValidRbacRole(role)) {
      throw new RangeError(`Invalid RBAC role: ${String(role)}`);
    }
  }
  return [...roles];
}

export function normalizeOptionalIso(field: string, value?: string): string | undefined {
  if (value === undefined) {
    return undefined;
  }
  const parsed = Date.parse(value);
  if (Number.isNaN(parsed)) {
    throw new RangeError(`${field} must be a valid ISO timestamp, got ${value}`);
  }
  return new Date(parsed).toISOString();
}

export function normalizeAttributes(
  attributes?: Readonly<Record<string, string | number | boolean>>,
): Record<string, string | number | boolean> | undefined {
  if (!attributes || Object.keys(attributes).length === 0) {
    return undefined;
  }
  return { ...attributes };
}

export function validateToolPolicyInput(
  input: Omit<ToolPolicyRule, 'policyId'> & { policyId?: string },
): ToolPolicyRule {
  const policyId =
    input.policyId !== undefined
      ? assertNonEmptyString('policyId', input.policyId)
      : `pol_${crypto.randomBytes(8).toString('hex')}`;
  const tenantId = assertNonEmptyString('tenantId', input.tenantId);
  const name = assertNonEmptyString('name', input.name);
  if (!VALID_POLICY_EFFECTS.has(input.effect)) {
    throw new RangeError(`Invalid policy effect: ${String(input.effect)}`);
  }
  if (!Number.isInteger(input.priority)) {
    throw new RangeError(`priority must be an integer, got ${input.priority}`);
  }
  if (!Array.isArray(input.toolPatterns) || input.toolPatterns.length === 0) {
    throw new RangeError('toolPatterns must be a non-empty array');
  }
  const toolPatterns = input.toolPatterns.map(p => assertNonEmptyString('toolPattern', p));
  const roles = input.roles !== undefined ? input.roles.map(r => {
    if (!isValidRbacRole(r)) {
      throw new RangeError(`Invalid RBAC role in policy: ${String(r)}`);
    }
    return r;
  }) : undefined;
  const subjects =
    input.subjects !== undefined
      ? input.subjects.map(s => assertNonEmptyString('subject', s))
      : undefined;
  const argConditions =
    input.argConditions !== undefined
      ? input.argConditions.map(cond => structuredClone(cond) as PolicyArgCondition)
      : undefined;

  return {
    policyId,
    tenantId,
    name,
    effect: input.effect as PolicyEffect,
    priority: input.priority,
    ...(roles !== undefined ? { roles } : {}),
    ...(subjects !== undefined ? { subjects } : {}),
    toolPatterns,
    ...(argConditions !== undefined ? { argConditions } : {}),
    enabled: Boolean(input.enabled),
  };
}

export function compareToolPolicies(a: ToolPolicyRule, b: ToolPolicyRule): number {
  if (a.priority !== b.priority) {
    return b.priority - a.priority;
  }
  if (a.policyId < b.policyId) return -1;
  if (a.policyId > b.policyId) return 1;
  return 0;
}

function cloneTenant(record: TenantRecord): TenantRecord {
  return { ...record };
}

function cloneApiKey(record: ApiKeyRecord): ApiKeyRecord {
  return {
    ...record,
    roles: [...record.roles],
    ...(record.attributes !== undefined ? { attributes: { ...record.attributes } } : {}),
  };
}

function clonePolicy(rule: ToolPolicyRule): ToolPolicyRule {
  return {
    ...rule,
    ...(rule.roles !== undefined ? { roles: [...rule.roles] } : {}),
    ...(rule.subjects !== undefined ? { subjects: [...rule.subjects] } : {}),
    toolPatterns: [...rule.toolPatterns],
    ...(rule.argConditions !== undefined
      ? { argConditions: structuredClone(rule.argConditions) }
      : {}),
  };
}

interface StoredApiKey {
  seqId: number;
  createdAtMs: number;
  keyHash: string;
  record: ApiKeyRecord;
}

export class InMemoryTenantStore implements TenantStore {
  private readonly tenants = new Map<string, TenantRecord>();
  private readonly apiKeys = new Map<string, StoredApiKey>();
  private readonly policies = new Map<string, ToolPolicyRule>();
  private nextApiKeySeq = 1;

  async createTenant(
    input: {
      tenantId: string;
      name?: string;
      status?: TenantStatus;
    } & Partial<TenantQuotaConfig>,
  ): Promise<TenantRecord> {
    const tenantId = assertNonEmptyString('tenantId', input.tenantId);
    if (this.tenants.has(tenantId)) {
      throw new TenantAlreadyExistsError(tenantId);
    }
    const status = validateTenantStatus(input.status ?? 'active');
    const quota = resolveTenantQuota(DEFAULT_TENANT_QUOTA, input);
    const now = new Date().toISOString();
    const record: TenantRecord = {
      tenantId,
      ...(input.name !== undefined ? { name: input.name } : {}),
      status,
      ...quota,
      createdAt: now,
      updatedAt: now,
    };
    this.tenants.set(tenantId, record);
    return cloneTenant(record);
  }

  async getTenant(tenantId: string): Promise<TenantRecord | undefined> {
    const record = this.tenants.get(tenantId);
    return record ? cloneTenant(record) : undefined;
  }

  async getEffectiveTenant(tenantId: string): Promise<TenantRecord | undefined> {
    const record = this.tenants.get(tenantId);
    if (record) {
      return cloneTenant(record);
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
    const existing = this.tenants.get(tenantId);
    if (!existing) {
      return undefined;
    }
    const status = patch.status !== undefined ? validateTenantStatus(patch.status) : existing.status;
    const quota = resolveTenantQuota(existing, patch);
    const name = patch.name !== undefined ? patch.name : existing.name;
    const updated: TenantRecord = {
      tenantId: existing.tenantId,
      ...(name !== undefined ? { name } : {}),
      status,
      ...quota,
      createdAt: existing.createdAt,
      updatedAt: new Date().toISOString(),
    };
    this.tenants.set(tenantId, updated);
    return cloneTenant(updated);
  }

  async createApiKey(input: {
    tenantId: string;
    subjectId: string;
    roles: readonly RbacRole[];
    attributes?: Readonly<Record<string, string | number | boolean>>;
    expiresAt?: string;
  }): Promise<{ apiKey: ApiKeyRecord; rawKey: string }> {
    const tenantId = assertNonEmptyString('tenantId', input.tenantId);
    if (!this.tenants.has(tenantId)) {
      throw new TenantNotFoundError(tenantId);
    }
    const subjectId = assertNonEmptyString('subjectId', input.subjectId);
    const roles = validateApiKeyRoles(input.roles);
    const attributes = normalizeAttributes(input.attributes);
    const expiresAt = normalizeOptionalIso('expiresAt', input.expiresAt);
    const { keyId, rawKey, keyPrefix, keyHash } = generateApiKeyMaterial();
    const createdAt = new Date().toISOString();

    const record: ApiKeyRecord = {
      keyId,
      tenantId,
      keyPrefix,
      subjectId,
      roles,
      ...(attributes !== undefined ? { attributes } : {}),
      status: 'active',
      ...(expiresAt !== undefined ? { expiresAt } : {}),
      createdAt,
    };
    this.apiKeys.set(keyId, {
      seqId: this.nextApiKeySeq++,
      createdAtMs: Date.parse(createdAt),
      keyHash,
      record,
    });
    return { apiKey: cloneApiKey(record), rawKey };
  }

  async verifyApiKey(rawKey: string, now: Date = new Date()): Promise<AuthPrincipal | undefined> {
    if (typeof rawKey !== 'string' || rawKey.length === 0) {
      return undefined;
    }
    const candidateHash = hashApiKey(rawKey);
    let matched: StoredApiKey | undefined;
    for (const entry of this.apiKeys.values()) {
      if (timingSafeHexEqual(entry.keyHash, candidateHash)) {
        matched = entry;
      }
    }
    if (!matched || matched.record.status !== 'active') {
      return undefined;
    }
    if (matched.record.expiresAt !== undefined && Date.parse(matched.record.expiresAt) <= now.getTime()) {
      return undefined;
    }
    return {
      tenantId: matched.record.tenantId,
      subjectId: matched.record.subjectId,
      roles: [...matched.record.roles],
      ...(matched.record.attributes !== undefined ? { attributes: { ...matched.record.attributes } } : {}),
      credentialId: matched.record.keyId,
    };
  }

  async listApiKeys(tenantId: string): Promise<ApiKeyRecord[]> {
    const matches: StoredApiKey[] = [];
    for (const entry of this.apiKeys.values()) {
      if (entry.record.tenantId === tenantId) {
        matches.push(entry);
      }
    }
    return matches
      .sort((a, b) => {
        if (b.createdAtMs !== a.createdAtMs) {
          return b.createdAtMs - a.createdAtMs;
        }
        return b.seqId - a.seqId;
      })
      .map(entry => cloneApiKey(entry.record));
  }

  async revokeApiKey(
    tenantId: string,
    keyId: string,
  ): Promise<{ apiKey: ApiKeyRecord; changed: boolean } | undefined> {
    const entry = this.apiKeys.get(keyId);
    if (!entry || entry.record.tenantId !== tenantId) {
      return undefined;
    }
    if (entry.record.status === 'revoked') {
      return { apiKey: cloneApiKey(entry.record), changed: false };
    }
    entry.record = {
      ...entry.record,
      status: 'revoked',
      revokedAt: new Date().toISOString(),
    };
    return { apiKey: cloneApiKey(entry.record), changed: true };
  }

  async createToolPolicy(
    input: Omit<ToolPolicyRule, 'policyId'> & { policyId?: string },
  ): Promise<ToolPolicyRule> {
    const rule = validateToolPolicyInput(input);
    if (!this.tenants.has(rule.tenantId)) {
      throw new TenantNotFoundError(rule.tenantId);
    }
    if (this.policies.has(rule.policyId)) {
      throw new Error(`Tool policy "${rule.policyId}" already exists`);
    }
    this.policies.set(rule.policyId, rule);
    return clonePolicy(rule);
  }

  async listToolPolicies(
    tenantId: string,
    options?: { enabledOnly?: boolean },
  ): Promise<ToolPolicyRule[]> {
    const enabledOnly = options?.enabledOnly ?? false;
    const list: ToolPolicyRule[] = [];
    for (const rule of this.policies.values()) {
      if (rule.tenantId !== tenantId) continue;
      if (enabledOnly && !rule.enabled) continue;
      list.push(rule);
    }
    return list.sort(compareToolPolicies).map(clonePolicy);
  }

  async deleteToolPolicy(tenantId: string, policyId: string): Promise<boolean> {
    const existing = this.policies.get(policyId);
    if (!existing || existing.tenantId !== tenantId) {
      return false;
    }
    return this.policies.delete(policyId);
  }
}
