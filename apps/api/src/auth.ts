import crypto from 'node:crypto';
import type { IncomingMessage } from 'node:http';
import {
  DEFAULT_TENANT_ID,
  isValidRbacRole,
  type AuthPrincipal,
  type RbacRole,
} from '@agent-infra/core';
import type { TenantStore } from './tenant-store.js';

export { hashApiKey } from './tenant-store.js';

export const AUTH_REQUIRED_MESSAGE =
  'Authentication required: provide Authorization or X-API-Key header';
export const INVALID_CREDENTIALS_MESSAGE = 'Invalid, expired, or revoked credentials';

export type AuthMode = 'disabled' | 'required';

export type Permission =
  | 'runs:create'
  | 'runs:read'
  | 'runs:cancel'
  | 'approvals:read'
  | 'approvals:decide'
  | 'threads:create'
  | 'threads:read'
  | 'threads:archive'
  | 'memories:read'
  | 'memories:write'
  | 'memories:delete'
  | 'tenants:manage'
  | 'tenants:provision';

const VIEWER_PERMISSIONS: readonly Permission[] = [
  'runs:read',
  'approvals:read',
  'threads:read',
  'memories:read',
];

const APPROVER_PERMISSIONS: readonly Permission[] = [...VIEWER_PERMISSIONS, 'approvals:decide'];

const OPERATOR_PERMISSIONS: readonly Permission[] = [
  ...VIEWER_PERMISSIONS,
  'runs:create',
  'runs:cancel',
  'threads:create',
  'threads:archive',
  'memories:write',
  'memories:delete',
];

const TENANT_ADMIN_PERMISSIONS: readonly Permission[] = [
  ...OPERATOR_PERMISSIONS,
  'approvals:decide',
  'tenants:manage',
];

const PLATFORM_ADMIN_PERMISSIONS: readonly Permission[] = [
  ...TENANT_ADMIN_PERMISSIONS,
  'tenants:provision',
];

export const ROLE_PERMISSIONS: Readonly<Record<RbacRole, ReadonlySet<Permission>>> = Object.freeze({
  viewer: new Set<Permission>(VIEWER_PERMISSIONS),
  approver: new Set<Permission>(APPROVER_PERMISSIONS),
  operator: new Set<Permission>(OPERATOR_PERMISSIONS),
  tenant_admin: new Set<Permission>(TENANT_ADMIN_PERMISSIONS),
  platform_admin: new Set<Permission>(PLATFORM_ADMIN_PERMISSIONS),
});

export function hasPermission(principal: AuthPrincipal, permission: Permission): boolean {
  return principal.roles.some(role => ROLE_PERMISSIONS[role]?.has(permission) ?? false);
}

export function createDefaultSingleTenantPrincipal(): AuthPrincipal {
  return {
    tenantId: DEFAULT_TENANT_ID,
    subjectId: 'system',
    roles: ['platform_admin'],
  };
}

export type ExtractedCredential =
  | { kind: 'api_key'; rawKey: string }
  | { kind: 'bearer'; token: string };

export type ExtractCredentialResult =
  | { status: 'found'; credential: ExtractedCredential }
  | { status: 'missing' }
  | { status: 'invalid' };

/** 从 HTTP Header 提取凭证（严禁从 URL query 参数读取）。 */
export function extractAuthCredential(req: IncomingMessage): ExtractCredentialResult {
  const authHeader = req.headers['authorization'];
  const apiKeyHeader = req.headers['x-api-key'];

  if (authHeader === undefined && apiKeyHeader === undefined) {
    return { status: 'missing' };
  }
  if (authHeader !== undefined && apiKeyHeader !== undefined) {
    return { status: 'invalid' };
  }

  if (apiKeyHeader !== undefined) {
    if (typeof apiKeyHeader !== 'string') {
      return { status: 'invalid' };
    }
    const trimmed = apiKeyHeader.trim();
    if (trimmed.length === 0 || /\s/.test(trimmed)) {
      return { status: 'invalid' };
    }
    return { status: 'found', credential: { kind: 'api_key', rawKey: trimmed } };
  }

  if (typeof authHeader !== 'string') {
    return { status: 'invalid' };
  }
  const match = /^(\S+)\s+(\S+)$/.exec(authHeader.trim());
  if (!match) {
    return { status: 'invalid' };
  }
  const scheme = match[1]!.toLowerCase();
  const value = match[2]!;
  if (scheme === 'bearer') {
    return { status: 'found', credential: { kind: 'bearer', token: value } };
  }
  if (scheme === 'apikey') {
    return { status: 'found', credential: { kind: 'api_key', rawKey: value } };
  }
  return { status: 'invalid' };
}

export interface Hs256TokenPayload {
  tenantId: string;
  sub: string;
  roles: readonly RbacRole[];
  attributes?: Readonly<Record<string, string | number | boolean>>;
  jti?: string;
  iat?: number;
  nbf?: number;
  exp?: number;
}

export interface SignHs256TokenOptions {
  ttlSeconds?: number;
  now?: Date;
}

const BASE64URL_PATTERN = /^[A-Za-z0-9_-]+$/;
const FORBIDDEN_ATTR_KEYS: ReadonlySet<string> = new Set([
  '__proto__',
  'constructor',
  'prototype',
]);

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function decodeBase64UrlStrict(segment: string): Buffer | undefined {
  if (segment.length === 0 || !BASE64URL_PATTERN.test(segment)) {
    return undefined;
  }
  const buf = Buffer.from(segment, 'base64url');
  if (buf.toString('base64url') !== segment) {
    return undefined;
  }
  return buf;
}

function parseJsonObjectSegment(segment: string): Record<string, unknown> | undefined {
  const buf = decodeBase64UrlStrict(segment);
  if (!buf) {
    return undefined;
  }
  try {
    const parsed: unknown = JSON.parse(buf.toString('utf8'));
    return isPlainObject(parsed) ? parsed : undefined;
  } catch {
    return undefined;
  }
}

function parseAttributes(
  raw: unknown,
): { ok: true; value?: Record<string, string | number | boolean> } | { ok: false } {
  if (raw === undefined) {
    return { ok: true };
  }
  if (!isPlainObject(raw)) {
    return { ok: false };
  }
  const result: Record<string, string | number | boolean> = {};
  for (const key of Object.keys(raw)) {
    if (FORBIDDEN_ATTR_KEYS.has(key)) {
      return { ok: false };
    }
    const val = raw[key];
    if (typeof val === 'string' || typeof val === 'boolean') {
      result[key] = val;
    } else if (typeof val === 'number' && Number.isFinite(val)) {
      result[key] = val;
    } else {
      return { ok: false };
    }
  }
  return Object.keys(result).length > 0 ? { ok: true, value: result } : { ok: true };
}

function computeHmacSha256(signingInput: string, secret: string): Buffer {
  return crypto.createHmac('sha256', secret).update(signingInput, 'utf8').digest();
}

export function signHs256Token(
  payload: Hs256TokenPayload,
  secret: string,
  options?: SignHs256TokenOptions,
): string {
  if (typeof secret !== 'string' || secret.length === 0) {
    throw new RangeError('JWT secret must be a non-empty string');
  }
  if (typeof payload.tenantId !== 'string' || payload.tenantId.trim().length === 0) {
    throw new RangeError('JWT tenantId must be a non-empty string');
  }
  if (typeof payload.sub !== 'string' || payload.sub.trim().length === 0) {
    throw new RangeError('JWT sub must be a non-empty string');
  }
  if (!Array.isArray(payload.roles) || payload.roles.length === 0 || !payload.roles.every(isValidRbacRole)) {
    throw new RangeError('JWT roles must be a non-empty array of valid RBAC roles');
  }
  const attrs = parseAttributes(payload.attributes);
  if (!attrs.ok) {
    throw new RangeError('JWT attributes must contain only string, finite number, or boolean values');
  }

  const nowSec = Math.floor((options?.now ?? new Date()).getTime() / 1000);
  const ttlSeconds = options?.ttlSeconds ?? 3600;
  const iat = payload.iat ?? nowSec;
  const exp = payload.exp ?? nowSec + ttlSeconds;
  if (!Number.isFinite(iat) || !Number.isFinite(exp)) {
    throw new RangeError('JWT iat and exp must be finite numbers');
  }
  if (payload.nbf !== undefined && !Number.isFinite(payload.nbf)) {
    throw new RangeError('JWT nbf must be a finite number');
  }
  if (payload.jti !== undefined && (typeof payload.jti !== 'string' || payload.jti.trim().length === 0)) {
    throw new RangeError('JWT jti must be a non-empty string');
  }

  const headerSegment = Buffer.from(JSON.stringify({ alg: 'HS256', typ: 'JWT' }), 'utf8').toString('base64url');
  const claims: Record<string, unknown> = {
    tenantId: payload.tenantId,
    sub: payload.sub,
    roles: [...payload.roles],
    iat,
    exp,
  };
  if (attrs.value !== undefined) {
    claims.attributes = attrs.value;
  }
  if (payload.jti !== undefined) {
    claims.jti = payload.jti;
  }
  if (payload.nbf !== undefined) {
    claims.nbf = payload.nbf;
  }

  const payloadSegment = Buffer.from(JSON.stringify(claims), 'utf8').toString('base64url');
  const signingInput = `${headerSegment}.${payloadSegment}`;
  const signatureSegment = computeHmacSha256(signingInput, secret).toString('base64url');
  return `${signingInput}.${signatureSegment}`;
}

export function verifyHs256Token(
  token: string,
  secret: string,
  now: Date = new Date(),
): AuthPrincipal | undefined {
  if (typeof token !== 'string' || token.length === 0) {
    return undefined;
  }
  if (typeof secret !== 'string' || secret.length === 0) {
    return undefined;
  }

  const parts = token.split('.');
  if (parts.length !== 3) {
    return undefined;
  }
  const [headerSeg, payloadSeg, signatureSeg] = parts as [string, string, string];

  const providedSig = decodeBase64UrlStrict(signatureSeg);
  if (!providedSig) {
    return undefined;
  }
  const expectedSig = computeHmacSha256(`${headerSeg}.${payloadSeg}`, secret);
  if (providedSig.length !== expectedSig.length || !crypto.timingSafeEqual(providedSig, expectedSig)) {
    return undefined;
  }

  const header = parseJsonObjectSegment(headerSeg);
  if (!header || header.alg !== 'HS256') {
    return undefined;
  }

  const payload = parseJsonObjectSegment(payloadSeg);
  if (!payload) {
    return undefined;
  }

  const nowSec = now.getTime() / 1000;
  if (typeof payload.exp !== 'number' || !Number.isFinite(payload.exp) || nowSec >= payload.exp) {
    return undefined;
  }
  if (payload.nbf !== undefined) {
    if (typeof payload.nbf !== 'number' || !Number.isFinite(payload.nbf) || nowSec < payload.nbf) {
      return undefined;
    }
  }

  if (typeof payload.tenantId !== 'string' || payload.tenantId.trim().length === 0) {
    return undefined;
  }
  if (typeof payload.sub !== 'string' || payload.sub.trim().length === 0) {
    return undefined;
  }
  if (!Array.isArray(payload.roles) || payload.roles.length === 0 || !payload.roles.every(isValidRbacRole)) {
    return undefined;
  }

  const attrs = parseAttributes(payload.attributes);
  if (!attrs.ok) {
    return undefined;
  }

  let credentialId: string | undefined;
  if (payload.jti !== undefined) {
    if (typeof payload.jti !== 'string' || payload.jti.trim().length === 0) {
      return undefined;
    }
    credentialId = payload.jti;
  }

  return {
    tenantId: payload.tenantId,
    subjectId: payload.sub,
    roles: [...payload.roles],
    ...(attrs.value !== undefined ? { attributes: attrs.value } : {}),
    ...(credentialId !== undefined ? { credentialId } : {}),
  };
}

export type AuthenticationResult =
  | { status: 'authenticated'; principal: AuthPrincipal }
  | { status: 'missing' }
  | { status: 'invalid' };

export interface Authenticator {
  authenticate(req: IncomingMessage, now?: Date): Promise<AuthenticationResult>;
}

export interface CompositeAuthenticatorOptions {
  tenantStore?: Pick<TenantStore, 'verifyApiKey'>;
  jwtSecret?: string;
}

export class CompositeAuthenticator implements Authenticator {
  private readonly tenantStore?: Pick<TenantStore, 'verifyApiKey'>;
  private readonly jwtSecret?: string;

  constructor(options: CompositeAuthenticatorOptions) {
    this.tenantStore = options.tenantStore;
    this.jwtSecret = options.jwtSecret;
  }

  async authenticate(req: IncomingMessage, now: Date = new Date()): Promise<AuthenticationResult> {
    const extracted = extractAuthCredential(req);
    if (extracted.status !== 'found') {
      return extracted;
    }

    if (extracted.credential.kind === 'api_key') {
      if (!this.tenantStore) {
        return { status: 'invalid' };
      }
      const principal = await this.tenantStore.verifyApiKey(extracted.credential.rawKey, now);
      return principal ? { status: 'authenticated', principal } : { status: 'invalid' };
    }

    if (!this.jwtSecret) {
      return { status: 'invalid' };
    }
    const principal = verifyHs256Token(extracted.credential.token, this.jwtSecret, now);
    return principal ? { status: 'authenticated', principal } : { status: 'invalid' };
  }
}
