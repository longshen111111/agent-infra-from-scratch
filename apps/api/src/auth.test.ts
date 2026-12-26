import crypto from 'node:crypto';
import type { IncomingMessage } from 'node:http';
import { describe, expect, it } from 'vitest';
import { ALL_RBAC_ROLES, DEFAULT_TENANT_ID, type RbacRole } from '@agent-infra/core';
import {
  AUTH_REQUIRED_MESSAGE,
  CompositeAuthenticator,
  INVALID_CREDENTIALS_MESSAGE,
  ROLE_PERMISSIONS,
  createDefaultSingleTenantPrincipal,
  extractAuthCredential,
  hasPermission,
  hashApiKey,
  signHs256Token,
  verifyHs256Token,
  type Permission,
} from './auth.js';
import { InMemoryTenantStore, hashApiKey as storeHashApiKey } from './tenant-store.js';

const TEST_SECRET = 'test-hs256-secret-key-at-least-32-chars';

function fakeReq(headers: IncomingMessage['headers'], url = '/runs'): IncomingMessage {
  return { headers, url } as IncomingMessage;
}

function forgeRawJwt(header: Record<string, unknown>, payload: Record<string, unknown>, secret?: string): string {
  const h = Buffer.from(JSON.stringify(header), 'utf8').toString('base64url');
  const p = Buffer.from(JSON.stringify(payload), 'utf8').toString('base64url');
  const input = `${h}.${p}`;
  const sig = secret
    ? crypto.createHmac('sha256', secret).update(input, 'utf8').digest('base64url')
    : '';
  return `${input}.${sig}`;
}

const ALL_PERMISSIONS: readonly Permission[] = [
  'runs:create',
  'runs:read',
  'runs:cancel',
  'approvals:read',
  'approvals:decide',
  'threads:create',
  'threads:read',
  'threads:archive',
  'memories:read',
  'memories:write',
  'memories:delete',
  'tenants:manage',
  'tenants:provision',
];

describe('Module 8 AC-1: RBAC matrix and constants', () => {
  it('exposes exact 401 message constants and re-exports hashApiKey from tenant-store', () => {
    expect(AUTH_REQUIRED_MESSAGE).toBe(
      'Authentication required: provide Authorization or X-API-Key header',
    );
    expect(INVALID_CREDENTIALS_MESSAGE).toBe('Invalid, expired, or revoked credentials');
    expect(hashApiKey).toBe(storeHashApiKey);
    expect(createDefaultSingleTenantPrincipal()).toEqual({
      tenantId: DEFAULT_TENANT_ID,
      subjectId: 'system',
      roles: ['platform_admin'],
    });
  });

  it('enforces the exact 5-role x 13-permission RBAC matrix', () => {
    const expected: Record<RbacRole, readonly Permission[]> = {
      viewer: ['runs:read', 'approvals:read', 'threads:read', 'memories:read'],
      approver: ['runs:read', 'approvals:read', 'threads:read', 'memories:read', 'approvals:decide'],
      operator: [
        'runs:read',
        'approvals:read',
        'threads:read',
        'memories:read',
        'runs:create',
        'runs:cancel',
        'threads:create',
        'threads:archive',
        'memories:write',
        'memories:delete',
      ],
      tenant_admin: [
        'runs:read',
        'approvals:read',
        'threads:read',
        'memories:read',
        'runs:create',
        'runs:cancel',
        'threads:create',
        'threads:archive',
        'memories:write',
        'memories:delete',
        'approvals:decide',
        'tenants:manage',
      ],
      platform_admin: ALL_PERMISSIONS,
    };

    for (const role of ALL_RBAC_ROLES) {
      const allowedSet = new Set(expected[role]);
      expect(ROLE_PERMISSIONS[role].size).toBe(allowedSet.size);
      for (const perm of ALL_PERMISSIONS) {
        expect(ROLE_PERMISSIONS[role].has(perm)).toBe(allowedSet.has(perm));
        expect(
          hasPermission({ tenantId: 't1', subjectId: 'u1', roles: [role] }, perm),
        ).toBe(allowedSet.has(perm));
      }
    }

    // Union of multiple roles grants combined permissions
    expect(
      hasPermission({ tenantId: 't1', subjectId: 'u1', roles: ['viewer', 'approver'] }, 'approvals:decide'),
    ).toBe(true);
    expect(
      hasPermission({ tenantId: 't1', subjectId: 'u1', roles: ['viewer', 'approver'] }, 'runs:create'),
    ).toBe(false);
  });
});

describe('Module 8 AC-1: extractAuthCredential', () => {
  it('supports X-API-Key, Authorization ApiKey, and Authorization Bearer headers', () => {
    expect(extractAuthCredential(fakeReq({ 'x-api-key': 'agk_abc123' }))).toEqual({
      status: 'found',
      credential: { kind: 'api_key', rawKey: 'agk_abc123' },
    });
    expect(extractAuthCredential(fakeReq({ authorization: 'ApiKey agk_xyz' }))).toEqual({
      status: 'found',
      credential: { kind: 'api_key', rawKey: 'agk_xyz' },
    });
    expect(extractAuthCredential(fakeReq({ authorization: 'apikey agk_lower' }))).toEqual({
      status: 'found',
      credential: { kind: 'api_key', rawKey: 'agk_lower' },
    });
    expect(extractAuthCredential(fakeReq({ authorization: 'Bearer tok.seg.sig' }))).toEqual({
      status: 'found',
      credential: { kind: 'bearer', token: 'tok.seg.sig' },
    });
  });

  it('ignores URL query credentials and distinguishes missing vs invalid headers', () => {
    expect(extractAuthCredential(fakeReq({}, '/runs?apiKey=agk_secret&token=jwt_secret'))).toEqual({
      status: 'missing',
    });
    expect(extractAuthCredential(fakeReq({}, '/runs?access_token=jwt_secret'))).toEqual({
      status: 'missing',
    });
    expect(extractAuthCredential(fakeReq({ 'x-api-key': '   ' }))).toEqual({ status: 'invalid' });
    expect(extractAuthCredential(fakeReq({ 'x-api-key': 'has space' }))).toEqual({ status: 'invalid' });
    expect(extractAuthCredential(fakeReq({ authorization: 'Basic dXNlcjpwYXNz' }))).toEqual({
      status: 'invalid',
    });
    expect(extractAuthCredential(fakeReq({ authorization: 'Bearer' }))).toEqual({ status: 'invalid' });
    expect(extractAuthCredential(fakeReq({ authorization: 'Bearer a b' }))).toEqual({
      status: 'invalid',
    });
    expect(
      extractAuthCredential(fakeReq({ authorization: 'Bearer tok', 'x-api-key': 'agk_1' })),
    ).toEqual({ status: 'invalid' });
  });
});

describe('Module 8 AC-1: HS256 JWT sign and verify', () => {
  it('signs and verifies valid HS256 token with attributes, jti, and nbf', () => {
    const now = new Date('2026-12-26T00:00:00.000Z');
    const nowSec = Math.floor(now.getTime() / 1000);
    const token = signHs256Token(
      {
        tenantId: 'tenant-a',
        sub: 'alice',
        roles: ['operator', 'approver'],
        attributes: { team: 'sre', tier: 1, oncall: true },
        jti: 'jti_001',
        nbf: nowSec,
      },
      TEST_SECRET,
      { now, ttlSeconds: 600 },
    );

    expect(verifyHs256Token(token, TEST_SECRET, now)).toEqual({
      tenantId: 'tenant-a',
      subjectId: 'alice',
      roles: ['operator', 'approver'],
      attributes: { team: 'sre', tier: 1, oncall: true },
      credentialId: 'jti_001',
    });

    // Reject before nbf
    expect(verifyHs256Token(token, TEST_SECRET, new Date((nowSec - 1) * 1000))).toBeUndefined();
    // Reject at exact exp boundary
    expect(verifyHs256Token(token, TEST_SECRET, new Date((nowSec + 600) * 1000))).toBeUndefined();
    // Reject wrong secret
    expect(verifyHs256Token(token, 'wrong-secret-key', now)).toBeUndefined();
  });

  it('rejects alg: none, non-HS256 algorithms, missing claims, invalid roles, and malformed segments', () => {
    const now = new Date('2026-12-26T00:00:00.000Z');
    const exp = Math.floor(now.getTime() / 1000) + 600;
    const baseClaims = { tenantId: 'tenant-a', sub: 'alice', roles: ['operator'], exp };

    expect(verifyHs256Token(forgeRawJwt({ alg: 'none', typ: 'JWT' }, baseClaims), TEST_SECRET, now)).toBeUndefined();
    expect(
      verifyHs256Token(forgeRawJwt({ alg: 'none', typ: 'JWT' }, baseClaims, TEST_SECRET), TEST_SECRET, now),
    ).toBeUndefined();
    expect(
      verifyHs256Token(forgeRawJwt({ alg: 'HS384', typ: 'JWT' }, baseClaims, TEST_SECRET), TEST_SECRET, now),
    ).toBeUndefined();
    expect(
      verifyHs256Token(forgeRawJwt({ alg: 'HS256' }, { ...baseClaims, tenantId: '' }, TEST_SECRET), TEST_SECRET, now),
    ).toBeUndefined();
    expect(
      verifyHs256Token(forgeRawJwt({ alg: 'HS256' }, { sub: 'alice', roles: ['operator'], exp }, TEST_SECRET), TEST_SECRET, now),
    ).toBeUndefined();
    expect(
      verifyHs256Token(forgeRawJwt({ alg: 'HS256' }, { tenantId: 't1', roles: ['operator'], exp }, TEST_SECRET), TEST_SECRET, now),
    ).toBeUndefined();
    expect(
      verifyHs256Token(forgeRawJwt({ alg: 'HS256' }, { tenantId: 't1', sub: 'u1', roles: [], exp }, TEST_SECRET), TEST_SECRET, now),
    ).toBeUndefined();
    expect(
      verifyHs256Token(forgeRawJwt({ alg: 'HS256' }, { tenantId: 't1', sub: 'u1', roles: ['root'], exp }, TEST_SECRET), TEST_SECRET, now),
    ).toBeUndefined();
    expect(
      verifyHs256Token(forgeRawJwt({ alg: 'HS256' }, { tenantId: 't1', sub: 'u1', roles: ['viewer'] }, TEST_SECRET), TEST_SECRET, now),
    ).toBeUndefined();
    expect(
      verifyHs256Token(forgeRawJwt({ alg: 'HS256' }, { ...baseClaims, attributes: { bad: ['arr'] } }, TEST_SECRET), TEST_SECRET, now),
    ).toBeUndefined();

    // Malformed structures
    expect(verifyHs256Token('', TEST_SECRET, now)).toBeUndefined();
    expect(verifyHs256Token('only.two', TEST_SECRET, now)).toBeUndefined();
    expect(verifyHs256Token('a.b.c.d', TEST_SECRET, now)).toBeUndefined();
    expect(verifyHs256Token('a.b.!!!', TEST_SECRET, now)).toBeUndefined();
    expect(verifyHs256Token('a.b.c=', TEST_SECRET, now)).toBeUndefined();
  });
});

describe('Module 8 AC-1: CompositeAuthenticator', () => {
  it('authenticates API keys (revocation-aware) and HS256 JWTs, distinguishing missing vs invalid', async () => {
    const tenantStore = new InMemoryTenantStore();
    await tenantStore.createTenant({ tenantId: 'tenant-a' });
    const { apiKey, rawKey } = await tenantStore.createApiKey({
      tenantId: 'tenant-a',
      subjectId: 'svc-bot',
      roles: ['operator'],
    });
    const authenticator = new CompositeAuthenticator({ tenantStore, jwtSecret: TEST_SECRET });

    expect(await authenticator.authenticate(fakeReq({}))).toEqual({ status: 'missing' });
    expect(await authenticator.authenticate(fakeReq({}, '/runs?apiKey=' + rawKey))).toEqual({
      status: 'missing',
    });
    expect(await authenticator.authenticate(fakeReq({ authorization: 'Basic abc' }))).toEqual({
      status: 'invalid',
    });

    const keyAuth = await authenticator.authenticate(fakeReq({ 'x-api-key': rawKey }));
    expect(keyAuth).toEqual({
      status: 'authenticated',
      principal: {
        tenantId: 'tenant-a',
        subjectId: 'svc-bot',
        roles: ['operator'],
        credentialId: apiKey.keyId,
      },
    });

    const authHeaderKey = await authenticator.authenticate(
      fakeReq({ authorization: `ApiKey ${rawKey}` }),
    );
    expect(authHeaderKey.status).toBe('authenticated');

    await tenantStore.revokeApiKey('tenant-a', apiKey.keyId);
    expect(await authenticator.authenticate(fakeReq({ 'x-api-key': rawKey }))).toEqual({
      status: 'invalid',
    });

    const now = new Date('2026-12-26T00:00:00.000Z');
    const jwt = signHs256Token(
      { tenantId: 'tenant-a', sub: 'alice', roles: ['tenant_admin'], jti: 'jti_jwt' },
      TEST_SECRET,
      { now, ttlSeconds: 300 },
    );
    expect(
      await authenticator.authenticate(fakeReq({ authorization: `Bearer ${jwt}` }), now),
    ).toEqual({
      status: 'authenticated',
      principal: {
        tenantId: 'tenant-a',
        subjectId: 'alice',
        roles: ['tenant_admin'],
        credentialId: 'jti_jwt',
      },
    });

    const apiKeyOnly = new CompositeAuthenticator({ tenantStore });
    expect(
      await apiKeyOnly.authenticate(fakeReq({ authorization: `Bearer ${jwt}` }), now),
    ).toEqual({ status: 'invalid' });
  });
});
