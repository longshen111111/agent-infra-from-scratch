import type { IncomingMessage, ServerResponse } from 'node:http';
import { z } from 'zod';
import { ALL_RBAC_ROLES, type AuthPrincipal, type RbacRole } from '@agent-infra/core';
import { hasPermission, type Permission } from './auth.js';
import type { AuthzAuditStore } from './authz-audit.js';
import {
  PriorityLimitExceededError,
  TenantNotFoundError,
  TenantQuotaExceededError,
  TenantSuspendedError,
} from './fair-scheduling.js';
import type { RunStore } from './run-store.js';
import { TenantAlreadyExistsError, type TenantStore } from './tenant-store.js';

export type SendJsonFn = (res: ServerResponse, statusCode: number, body: unknown) => void;

const TENANT_STORE_NOT_CONFIGURED_MESSAGE = 'Tenant store is not configured on this server';
const PLATFORM_ADMIN_KEY_FORBIDDEN_MESSAGE =
  'Only platform_admin may issue API keys with the "platform_admin" role';

const RbacRoleSchema = z.enum(ALL_RBAC_ROLES as unknown as [RbacRole, ...RbacRole[]]);

const TenantQuotaPatchFields = {
  name: z.string().optional(),
  status: z.enum(['active', 'suspended']).optional(),
  maxConcurrentRuns: z.number().int().min(1).optional(),
  maxQueuedRuns: z.number().int().min(1).optional(),
  maxRunsPerMinute: z.number().int().min(1).optional(),
  maxPriority: z.number().int().min(0).max(100).optional(),
  defaultPriority: z.number().int().min(0).max(100).optional(),
  schedulingWeight: z.number().int().min(1).max(100).optional(),
  dailyTokenQuota: z.number().int().min(1).optional(),
};

const CreateTenantBodySchema = z.object({
  tenantId: z.string().trim().min(1, 'tenantId is required'),
  ...TenantQuotaPatchFields,
});

const UpdateTenantQuotaBodySchema = z.object(TenantQuotaPatchFields);

const CreateApiKeyBodySchema = z.object({
  subjectId: z.string().trim().min(1, 'subjectId is required'),
  roles: z.array(RbacRoleSchema).min(1, 'roles must be a non-empty array'),
  attributes: z.record(z.string(), z.union([z.string(), z.number().finite(), z.boolean()])).optional(),
  expiresAt: z
    .string()
    .refine(value => !Number.isNaN(Date.parse(value)), 'expiresAt must be a valid ISO timestamp')
    .optional(),
});

const ScalarValueSchema = z.union([z.string(), z.number().finite(), z.boolean()]);

const PolicyArgConditionSchema = z.object({
  path: z.string().trim().min(1),
  op: z.enum([
    'eq',
    'neq',
    'in',
    'not_in',
    'starts_with',
    'lte',
    'gte',
    'eq_principal_tenant',
    'eq_principal_subject',
  ]),
  value: z.union([ScalarValueSchema, z.array(ScalarValueSchema)]).optional(),
});

const CreateToolPolicyBodySchema = z.object({
  policyId: z.string().trim().min(1).optional(),
  name: z.string().trim().min(1, 'name is required'),
  effect: z.enum(['allow', 'deny', 'require_approval']),
  priority: z.number().int(),
  roles: z.array(RbacRoleSchema).optional(),
  subjects: z.array(z.string().trim().min(1)).optional(),
  toolPatterns: z.array(z.string().trim().min(1)).min(1, 'toolPatterns must be non-empty'),
  argConditions: z.array(PolicyArgConditionSchema).optional(),
  enabled: z.boolean().default(true),
});

export interface TenantAuthRouteContext {
  req: IncomingMessage;
  res: ServerResponse;
  method: string;
  pathname: string;
  principal: AuthPrincipal;
  store: RunStore;
  tenantStore?: TenantStore;
  authzAuditStore?: AuthzAuditStore;
  sendJson: SendJsonFn;
  readJsonBody: (req: IncomingMessage) => Promise<unknown>;
}

export function requirePermission(
  principal: AuthPrincipal,
  permission: Permission,
  res: ServerResponse,
  sendJson: SendJsonFn,
): boolean {
  if (!hasPermission(principal, permission)) {
    sendJson(res, 403, { error: `Permission "${permission}" is required for this operation` });
    return false;
  }
  return true;
}

export function requireTenantScope(
  principal: AuthPrincipal,
  tenantId: string,
  res: ServerResponse,
  sendJson: SendJsonFn,
): boolean {
  if (tenantId !== principal.tenantId && !hasPermission(principal, 'tenants:provision')) {
    sendJson(res, 403, { error: `Access denied for tenant "${tenantId}"` });
    return false;
  }
  return true;
}

export function handleAdmissionError(
  err: unknown,
  res: ServerResponse,
  sendJson: SendJsonFn,
): boolean {
  if (err instanceof TenantSuspendedError || err instanceof PriorityLimitExceededError) {
    sendJson(res, 403, { error: err.message });
    return true;
  }
  if (err instanceof TenantQuotaExceededError) {
    sendJson(res, 429, {
      error: err.message,
      quotaType: err.quotaType,
      limit: err.limit,
      current: err.current,
    });
    return true;
  }
  if (err instanceof TenantNotFoundError) {
    sendJson(res, 404, { error: err.message });
    return true;
  }
  if (err instanceof TenantAlreadyExistsError) {
    sendJson(res, 409, { error: err.message });
    return true;
  }
  return false;
}

async function parseJsonWithSchema<T>(
  req: IncomingMessage,
  res: ServerResponse,
  schema: z.ZodType<T>,
  sendJson: SendJsonFn,
  readJsonBody: (req: IncomingMessage) => Promise<unknown>,
): Promise<T | undefined> {
  let rawBody: unknown;
  try {
    rawBody = await readJsonBody(req);
  } catch {
    sendJson(res, 400, { error: 'Invalid JSON request body' });
    return undefined;
  }
  const parsed = schema.safeParse(rawBody);
  if (!parsed.success) {
    sendJson(res, 400, {
      error: 'Invalid request payload',
      issues: parsed.error.issues.map(i => `${i.path.join('.') || 'root'}: ${i.message}`),
    });
    return undefined;
  }
  return parsed.data;
}

export async function handleTenantAuthRoutes(ctx: TenantAuthRouteContext): Promise<boolean> {
  const { req, res, method, pathname, principal, store, tenantStore, authzAuditStore, sendJson, readJsonBody } = ctx;

  // 1. POST /tenants
  if (method === 'POST' && pathname === '/tenants') {
    if (!requirePermission(principal, 'tenants:provision', res, sendJson)) return true;
    if (!tenantStore) {
      sendJson(res, 501, { error: TENANT_STORE_NOT_CONFIGURED_MESSAGE });
      return true;
    }
    const body = await parseJsonWithSchema(req, res, CreateTenantBodySchema, sendJson, readJsonBody);
    if (!body) return true;
    try {
      const tenant = await tenantStore.createTenant(body);
      sendJson(res, 201, { tenant });
    } catch (err) {
      if (handleAdmissionError(err, res, sendJson)) return true;
      if (err instanceof RangeError) {
        sendJson(res, 400, { error: err.message });
        return true;
      }
      throw err;
    }
    return true;
  }

  // 2. PUT /tenants/:tenantId/quota (platform_admin / tenants:provision only)
  const quotaMatch = /^\/tenants\/([^/]+)\/quota$/.exec(pathname);
  if (method === 'PUT' && quotaMatch) {
    const tenantId = decodeURIComponent(quotaMatch[1]!);
    if (!requirePermission(principal, 'tenants:provision', res, sendJson)) return true;
    if (!tenantStore) {
      sendJson(res, 501, { error: TENANT_STORE_NOT_CONFIGURED_MESSAGE });
      return true;
    }
    const body = await parseJsonWithSchema(req, res, UpdateTenantQuotaBodySchema, sendJson, readJsonBody);
    if (!body) return true;
    try {
      const tenant = await tenantStore.updateTenantQuota(tenantId, body);
      if (!tenant) {
        sendJson(res, 404, { error: `Tenant "${tenantId}" not found` });
        return true;
      }
      sendJson(res, 200, { tenant });
    } catch (err) {
      if (err instanceof RangeError) {
        sendJson(res, 400, { error: err.message });
        return true;
      }
      throw err;
    }
    return true;
  }

  // 3. POST /tenants/:tenantId/api-keys/:keyId/revoke
  const revokeKeyMatch = /^\/tenants\/([^/]+)\/api-keys\/([^/]+)\/revoke$/.exec(pathname);
  if (method === 'POST' && revokeKeyMatch) {
    const tenantId = decodeURIComponent(revokeKeyMatch[1]!);
    const keyId = decodeURIComponent(revokeKeyMatch[2]!);
    if (!requirePermission(principal, 'tenants:manage', res, sendJson)) return true;
    if (!requireTenantScope(principal, tenantId, res, sendJson)) return true;
    if (!tenantStore) {
      sendJson(res, 501, { error: TENANT_STORE_NOT_CONFIGURED_MESSAGE });
      return true;
    }
    if (!(await tenantStore.getTenant(tenantId))) {
      sendJson(res, 404, { error: `Tenant "${tenantId}" not found` });
      return true;
    }
    const result = await tenantStore.revokeApiKey(tenantId, keyId);
    if (!result) {
      sendJson(res, 404, { error: `API key "${keyId}" not found` });
      return true;
    }
    sendJson(res, 200, { apiKey: result.apiKey, changed: result.changed });
    return true;
  }

  // 4 & 5. POST / GET /tenants/:tenantId/api-keys
  const apiKeysMatch = /^\/tenants\/([^/]+)\/api-keys$/.exec(pathname);
  if (apiKeysMatch && (method === 'POST' || method === 'GET')) {
    const tenantId = decodeURIComponent(apiKeysMatch[1]!);
    if (!requirePermission(principal, 'tenants:manage', res, sendJson)) return true;
    if (!requireTenantScope(principal, tenantId, res, sendJson)) return true;
    if (!tenantStore) {
      sendJson(res, 501, { error: TENANT_STORE_NOT_CONFIGURED_MESSAGE });
      return true;
    }
    if (method === 'GET') {
      if (!(await tenantStore.getTenant(tenantId))) {
        sendJson(res, 404, { error: `Tenant "${tenantId}" not found` });
        return true;
      }
      const apiKeys = await tenantStore.listApiKeys(tenantId);
      sendJson(res, 200, { tenantId, apiKeys });
      return true;
    }
    const body = await parseJsonWithSchema(req, res, CreateApiKeyBodySchema, sendJson, readJsonBody);
    if (!body) return true;
    if (body.roles.includes('platform_admin') && !hasPermission(principal, 'tenants:provision')) {
      sendJson(res, 403, { error: PLATFORM_ADMIN_KEY_FORBIDDEN_MESSAGE });
      return true;
    }
    try {
      const created = await tenantStore.createApiKey({ tenantId, ...body });
      sendJson(res, 201, { apiKey: created.apiKey, rawKey: created.rawKey });
    } catch (err) {
      if (handleAdmissionError(err, res, sendJson)) return true;
      if (err instanceof RangeError) {
        sendJson(res, 400, { error: err.message });
        return true;
      }
      throw err;
    }
    return true;
  }

  // 6. DELETE /tenants/:tenantId/policies/:policyId
  const deletePolicyMatch = /^\/tenants\/([^/]+)\/policies\/([^/]+)$/.exec(pathname);
  if (method === 'DELETE' && deletePolicyMatch) {
    const tenantId = decodeURIComponent(deletePolicyMatch[1]!);
    const policyId = decodeURIComponent(deletePolicyMatch[2]!);
    if (!requirePermission(principal, 'tenants:manage', res, sendJson)) return true;
    if (!requireTenantScope(principal, tenantId, res, sendJson)) return true;
    if (!tenantStore) {
      sendJson(res, 501, { error: TENANT_STORE_NOT_CONFIGURED_MESSAGE });
      return true;
    }
    if (!(await tenantStore.getTenant(tenantId))) {
      sendJson(res, 404, { error: `Tenant "${tenantId}" not found` });
      return true;
    }
    const deleted = await tenantStore.deleteToolPolicy(tenantId, policyId);
    if (!deleted) {
      sendJson(res, 404, { error: `Tool policy "${policyId}" not found` });
      return true;
    }
    sendJson(res, 200, { policyId, deleted: true });
    return true;
  }

  // 7 & 8. POST / GET /tenants/:tenantId/policies
  const policiesMatch = /^\/tenants\/([^/]+)\/policies$/.exec(pathname);
  if (policiesMatch && (method === 'POST' || method === 'GET')) {
    const tenantId = decodeURIComponent(policiesMatch[1]!);
    if (!requirePermission(principal, 'tenants:manage', res, sendJson)) return true;
    if (!requireTenantScope(principal, tenantId, res, sendJson)) return true;
    if (!tenantStore) {
      sendJson(res, 501, { error: TENANT_STORE_NOT_CONFIGURED_MESSAGE });
      return true;
    }
    if (method === 'GET') {
      if (!(await tenantStore.getTenant(tenantId))) {
        sendJson(res, 404, { error: `Tenant "${tenantId}" not found` });
        return true;
      }
      const policies = await tenantStore.listToolPolicies(tenantId);
      sendJson(res, 200, { tenantId, policies });
      return true;
    }
    const body = await parseJsonWithSchema(req, res, CreateToolPolicyBodySchema, sendJson, readJsonBody);
    if (!body) return true;
    try {
      const policy = await tenantStore.createToolPolicy({
        tenantId,
        ...body,
        enabled: body.enabled ?? true,
      });
      sendJson(res, 201, { policy });
    } catch (err) {
      if (handleAdmissionError(err, res, sendJson)) return true;
      if (err instanceof RangeError) {
        sendJson(res, 400, { error: err.message });
        return true;
      }
      throw err;
    }
    return true;
  }

  // 9. GET /tenants/:tenantId
  const getTenantMatch = /^\/tenants\/([^/]+)$/.exec(pathname);
  if (method === 'GET' && getTenantMatch) {
    const tenantId = decodeURIComponent(getTenantMatch[1]!);
    if (!requirePermission(principal, 'tenants:manage', res, sendJson)) return true;
    if (!requireTenantScope(principal, tenantId, res, sendJson)) return true;
    if (!tenantStore) {
      sendJson(res, 501, { error: TENANT_STORE_NOT_CONFIGURED_MESSAGE });
      return true;
    }
    const tenant = await tenantStore.getTenant(tenantId);
    if (!tenant) {
      sendJson(res, 404, { error: `Tenant "${tenantId}" not found` });
      return true;
    }
    sendJson(res, 200, { tenant });
    return true;
  }

  // 10. GET /runs/:id/authz-audits
  const authzAuditsMatch = /^\/runs\/([^/]+)\/authz-audits$/.exec(pathname);
  if (method === 'GET' && authzAuditsMatch) {
    if (!requirePermission(principal, 'runs:read', res, sendJson)) return true;
    const runId = decodeURIComponent(authzAuditsMatch[1]!);
    const run = await store.getRun(runId, principal.tenantId);
    if (!run) {
      sendJson(res, 404, { error: `Run "${runId}" not found` });
      return true;
    }
    const audits = authzAuditStore
      ? await authzAuditStore.listAuthzAuditsByRun(runId, principal.tenantId)
      : [];
    sendJson(res, 200, { runId, audits });
    return true;
  }

  return false;
}
