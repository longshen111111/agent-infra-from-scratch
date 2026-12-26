import { Pool } from 'pg';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import type { AuthzAuditRecord } from './authz-audit.js';
import { ensureSchema, truncateAllTables } from './db/schema.js';
import {
  signHs256Token,
  startRuntime,
  validateRuntimeModeConfig,
  type RunRecord,
  type StartedRuntime,
} from './index.js';

const DATABASE_URL =
  process.env.TEST_DATABASE_URL ??
  process.env.DATABASE_URL ??
  'postgresql://agent_infra:agent_infra_dev@127.0.0.1:5432/agent_infra';

const JWT_SECRET = 't9-test-jwt-secret-key-at-least-32-chars';

function expectedTenantAuthRoutes(address: string): string[] {
  return [
    `  POST ${address}/tenants`,
    `  GET  ${address}/tenants/:tenantId`,
    `  PUT  ${address}/tenants/:tenantId/quota`,
    `  POST ${address}/tenants/:tenantId/api-keys`,
    `  GET  ${address}/tenants/:tenantId/api-keys`,
    `  POST ${address}/tenants/:tenantId/api-keys/:keyId/revoke`,
    `  POST ${address}/tenants/:tenantId/policies`,
    `  GET  ${address}/tenants/:tenantId/policies`,
    `  DELETE ${address}/tenants/:tenantId/policies/:policyId`,
    `  GET  ${address}/runs/:id/authz-audits`,
  ];
}

function makePlatformAdminJwt(secret = JWT_SECRET): string {
  return signHs256Token(
    {
      tenantId: 'default',
      sub: 'platform-ops',
      roles: ['platform_admin'],
    },
    secret,
  );
}

async function waitForRunTerminal(
  address: string,
  runId: string,
  headers: Record<string, string>,
  timeoutMs = 10_000,
): Promise<RunRecord> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const res = await fetch(`${address}/runs/${runId}`, { headers });
    expect(res.status).toBe(200);
    const body = (await res.json()) as { run?: RunRecord } & RunRecord;
    const run = body.run ?? body;
    if (run.status === 'completed' || run.status === 'failed' || run.status === 'cancelled') {
      return run;
    }
    await new Promise(resolve => setTimeout(resolve, 25));
  }
  throw new Error(`Timed out waiting for run ${runId} to reach terminal state`);
}

async function setupTenantKeyAndAllowPolicy(
  address: string,
  tenantId: string,
  adminToken: string,
): Promise<string> {
  const adminHeaders = {
    'Content-Type': 'application/json',
    Authorization: `Bearer ${adminToken}`,
  };

  const tenantRes = await fetch(`${address}/tenants`, {
    method: 'POST',
    headers: adminHeaders,
    body: JSON.stringify({ tenantId, name: `Tenant ${tenantId}` }),
  });
  expect(tenantRes.status).toBe(201);

  const keyRes = await fetch(`${address}/tenants/${tenantId}/api-keys`, {
    method: 'POST',
    headers: adminHeaders,
    body: JSON.stringify({ subjectId: `op-${tenantId}`, roles: ['operator'] }),
  });
  expect(keyRes.status).toBe(201);
  const { rawKey } = (await keyRes.json()) as { rawKey: string };

  const policyRes = await fetch(`${address}/tenants/${tenantId}/policies`, {
    method: 'POST',
    headers: adminHeaders,
    body: JSON.stringify({
      policyId: `pol_allow_${tenantId}`,
      name: 'Allow read_logs',
      effect: 'allow',
      priority: 10,
      roles: ['operator'],
      toolPatterns: ['read_logs'],
      enabled: true,
    }),
  });
  expect(policyRes.status).toBe(201);

  return rawKey;
}

describe('T9: Multi-tenant AuthN/FGA/Fair-Scheduling Runtime Integration (AC-6)', () => {
  let pool: Pool;
  const activeRuntimes: StartedRuntime[] = [];

  beforeAll(async () => {
    pool = new Pool({ connectionString: DATABASE_URL });
    await ensureSchema(pool);
  });

  beforeEach(async () => {
    await truncateAllTables(pool);
  });

  afterEach(async () => {
    while (activeRuntimes.length > 0) {
      await activeRuntimes.pop()!.close();
    }
    vi.restoreAllMocks();
  });

  afterAll(async () => {
    await pool.end();
  });

  describe('validateRuntimeModeConfig', () => {
    it('defaults to single mode with authMode=disabled', () => {
      const cfg = validateRuntimeModeConfig({});
      expect(cfg.mode).toBe('single');
      expect(cfg.authMode).toBe('disabled');
      expect(cfg.authJwtSecret).toBeUndefined();
      expect(cfg.fairSchedulingPolicy).toBeUndefined();
      expect(cfg.singleMaxConcurrency).toBeUndefined();
    });

    it('rejects invalid AUTH_MODE with exact message', () => {
      expect(() => validateRuntimeModeConfig({ MODE: 'single', AUTH_MODE: 'bogus' })).toThrow(
        'Invalid AUTH_MODE="bogus". Expected one of: disabled, required',
      );
    });

    it('rejects missing or short AUTH_JWT_SECRET when AUTH_MODE=required in single or api mode', () => {
      const expected = 'AUTH_MODE=required requires AUTH_JWT_SECRET with at least 16 characters';

      for (const mode of ['single', 'api'] as const) {
        const base = mode === 'api' ? { MODE: mode, DATABASE_URL } : { MODE: mode };
        expect(() => validateRuntimeModeConfig({ ...base, AUTH_MODE: 'required' })).toThrow(
          expected,
        );
        expect(() =>
          validateRuntimeModeConfig({ ...base, AUTH_MODE: 'required', AUTH_JWT_SECRET: 'short' }),
        ).toThrow(expected);
        expect(() =>
          validateRuntimeModeConfig({
            ...base,
            AUTH_MODE: 'required',
            AUTH_JWT_SECRET: '   123456789012345   ',
          }),
        ).toThrow(expected);
      }
    });

    it('allows AUTH_MODE=required in worker mode without AUTH_JWT_SECRET', () => {
      const cfg = validateRuntimeModeConfig({
        MODE: 'worker',
        DATABASE_URL,
        AUTH_MODE: 'required',
      });
      expect(cfg.mode).toBe('worker');
      expect(cfg.authMode).toBe('required');
      expect(cfg.authJwtSecret).toBeUndefined();
    });

    it('parses valid fair scheduling and single concurrency env vars and ignores invalid values', () => {
      const cfg = validateRuntimeModeConfig({
        MODE: 'single',
        AUTH_MODE: 'required',
        AUTH_JWT_SECRET: JWT_SECRET,
        FAIR_SCHEDULING_AGING_INTERVAL_MS: '500',
        FAIR_SCHEDULING_MAX_AGING_BOOST: '25',
        FAIR_SCHEDULING_PENALTY: '12',
        SINGLE_MAX_CONCURRENCY: '3',
      });
      expect(cfg.authMode).toBe('required');
      expect(cfg.authJwtSecret).toBe(JWT_SECRET);
      expect(cfg.fairSchedulingPolicy).toEqual({
        agingIntervalMs: 500,
        maxAgingBoost: 25,
        fairSharePenalty: 12,
      });
      expect(cfg.singleMaxConcurrency).toBe(3);

      const invalid = validateRuntimeModeConfig({
        MODE: 'single',
        FAIR_SCHEDULING_AGING_INTERVAL_MS: '0',
        FAIR_SCHEDULING_MAX_AGING_BOOST: '0',
        FAIR_SCHEDULING_PENALTY: '10abc',
        SINGLE_MAX_CONCURRENCY: 'invalid',
      });
      expect(invalid.fairSchedulingPolicy).toBeUndefined();
      expect(invalid.singleMaxConcurrency).toBeUndefined();

      const negativeBoost = validateRuntimeModeConfig({
        MODE: 'single',
        FAIR_SCHEDULING_MAX_AGING_BOOST: '-1',
      });
      expect(negativeBoost.fairSchedulingPolicy).toBeUndefined();
    });
  });

  it('MODE=single (InMemory, AUTH_MODE=disabled) logs all 10 routes and keeps unauthenticated flow intact', async () => {
    const logSpy = vi.spyOn(console, 'log').mockImplementation(() => {});
    const runtime = await startRuntime({
      MODE: 'single',
      AUTH_MODE: 'disabled',
      PORT: '0',
      HOST: '127.0.0.1',
      DATABASE_URL: '',
      DEMO_STEP_DELAY_MS: '5',
      FAIR_SCHEDULING_MAX_AGING_BOOST: '0',
    });
    activeRuntimes.push(runtime);

    const loggedLines = logSpy.mock.calls.map(args => args.join(' '));
    for (const line of expectedTenantAuthRoutes(runtime.address!)) {
      expect(loggedLines).toContain(line);
    }

    const createRes = await fetch(`${runtime.address}/runs`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'Unauthenticated single disabled mode check' }),
    });
    expect(createRes.status).toBe(202);
    const { runId } = (await createRes.json()) as { runId: string };
    const completed = await waitForRunTerminal(runtime.address!, runId, {});
    expect(completed.status).toBe('completed');

    const suspendRes = await fetch(`${runtime.address}/tenants`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ tenantId: 'default', status: 'suspended' }),
    });
    expect(suspendRes.status).toBe(201);

    const blockedRes = await fetch(`${runtime.address}/runs`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'Should be rejected when default tenant is suspended' }),
    });
    expect(blockedRes.status).toBe(403);
  });

  it('MODE=single (InMemory, AUTH_MODE=required) enforces AuthN, FGA allow/deny, and authz audit query', async () => {
    const logSpy = vi.spyOn(console, 'log').mockImplementation(() => {});
    const runtime = await startRuntime({
      MODE: 'single',
      AUTH_MODE: 'required',
      AUTH_JWT_SECRET: JWT_SECRET,
      PORT: '0',
      HOST: '127.0.0.1',
      DATABASE_URL: '',
      DEMO_STEP_DELAY_MS: '5',
      SINGLE_MAX_CONCURRENCY: '2',
      FAIR_SCHEDULING_AGING_INTERVAL_MS: '100',
    });
    activeRuntimes.push(runtime);

    const loggedLines = logSpy.mock.calls.map(args => args.join(' '));
    for (const line of expectedTenantAuthRoutes(runtime.address!)) {
      expect(loggedLines).toContain(line);
    }

    const unauthRes = await fetch(`${runtime.address}/runs`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'Should fail 401' }),
    });
    expect(unauthRes.status).toBe(401);

    const adminToken = makePlatformAdminJwt();
    const tenantId = 'tenant-mem';
    const rawKey = await setupTenantKeyAndAllowPolicy(runtime.address!, tenantId, adminToken);
    const opHeaders = {
      'Content-Type': 'application/json',
      'X-API-Key': rawKey,
    };

    const run1Res = await fetch(`${runtime.address}/runs`, {
      method: 'POST',
      headers: opHeaders,
      body: JSON.stringify({ userPrompt: 'Allowed FGA run in memory' }),
    });
    expect(run1Res.status).toBe(202);
    const { runId: run1Id } = (await run1Res.json()) as { runId: string };
    const run1 = await waitForRunTerminal(runtime.address!, run1Id, opHeaders);
    expect(run1.status).toBe('completed');

    const audit1Res = await fetch(`${runtime.address}/runs/${run1Id}/authz-audits`, {
      headers: opHeaders,
    });
    expect(audit1Res.status).toBe(200);
    const audit1Body = (await audit1Res.json()) as { runId: string; audits: AuthzAuditRecord[] };
    expect(audit1Body.audits).toHaveLength(1);
    expect(audit1Body.audits[0]).toMatchObject({
      tenantId,
      decision: 'allow',
      resource: 'read_logs',
      matchedPolicyId: `pol_allow_${tenantId}`,
    });

    const denyPolicyRes = await fetch(`${runtime.address}/tenants/${tenantId}/policies`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${adminToken}`,
      },
      body: JSON.stringify({
        policyId: `pol_deny_${tenantId}`,
        name: 'Deny read_logs',
        effect: 'deny',
        priority: 1,
        roles: ['operator'],
        toolPatterns: ['read_logs'],
        enabled: true,
      }),
    });
    expect(denyPolicyRes.status).toBe(201);

    const run2Res = await fetch(`${runtime.address}/runs`, {
      method: 'POST',
      headers: opHeaders,
      body: JSON.stringify({ userPrompt: 'Denied FGA run in memory' }),
    });
    expect(run2Res.status).toBe(202);
    const { runId: run2Id } = (await run2Res.json()) as { runId: string };
    const run2 = await waitForRunTerminal(runtime.address!, run2Id, opHeaders);
    expect(run2.status).toBe('failed');
    expect(run2.stopReason).toBe('authorization_denied');

    const audit2Res = await fetch(`${runtime.address}/runs/${run2Id}/authz-audits`, {
      headers: opHeaders,
    });
    expect(audit2Res.status).toBe(200);
    const audit2Body = (await audit2Res.json()) as { audits: AuthzAuditRecord[] };
    expect(audit2Body.audits).toHaveLength(1);
    expect(audit2Body.audits[0]).toMatchObject({
      tenantId,
      decision: 'deny',
      resource: 'read_logs',
      matchedPolicyId: `pol_deny_${tenantId}`,
    });
  });

  it('MODE=single (PostgreSQL 16, AUTH_MODE=required) logs 16-table durable mode and enforces FGA allow/deny', async () => {
    const logSpy = vi.spyOn(console, 'log').mockImplementation(() => {});
    const runtime = await startRuntime({
      MODE: 'single',
      AUTH_MODE: 'required',
      AUTH_JWT_SECRET: JWT_SECRET,
      PORT: '0',
      HOST: '127.0.0.1',
      DATABASE_URL,
      DEMO_STEP_DELAY_MS: '5',
      SINGLE_MAX_CONCURRENCY: '2',
    });
    activeRuntimes.push(runtime);

    const loggedLines = logSpy.mock.calls.map(args => args.join(' '));
    expect(loggedLines).toContain('[agent-infra-api] mode=single, storage=PostgreSQL (16-table durable mode)');
    expect(loggedLines.some(line => line.includes('(6-table durable mode)'))).toBe(false);
    for (const line of expectedTenantAuthRoutes(runtime.address!)) {
      expect(loggedLines).toContain(line);
    }

    const unauthRes = await fetch(`${runtime.address}/runs`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'Missing credentials' }),
    });
    expect(unauthRes.status).toBe(401);

    const adminToken = makePlatformAdminJwt();
    const tenantId = 'tenant-pg';
    const rawKey = await setupTenantKeyAndAllowPolicy(runtime.address!, tenantId, adminToken);
    const opHeaders = { 'Content-Type': 'application/json', 'X-API-Key': rawKey };

    const run1Res = await fetch(`${runtime.address}/runs`, {
      method: 'POST',
      headers: opHeaders,
      body: JSON.stringify({ userPrompt: 'Allowed FGA run in PG single mode' }),
    });
    expect(run1Res.status).toBe(202);
    const { runId: run1Id } = (await run1Res.json()) as { runId: string };
    const run1 = await waitForRunTerminal(runtime.address!, run1Id, opHeaders);
    expect(run1.status).toBe('completed');

    const audit1Res = await fetch(`${runtime.address}/runs/${run1Id}/authz-audits`, {
      headers: opHeaders,
    });
    expect(audit1Res.status).toBe(200);
    const audit1Body = (await audit1Res.json()) as { audits: AuthzAuditRecord[] };
    expect(audit1Body.audits).toHaveLength(1);
    expect(audit1Body.audits[0]).toMatchObject({
      tenantId,
      decision: 'allow',
      matchedPolicyId: `pol_allow_${tenantId}`,
    });

    const denyRes = await fetch(`${runtime.address}/tenants/${tenantId}/policies`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${adminToken}`,
      },
      body: JSON.stringify({
        policyId: `pol_deny_${tenantId}`,
        name: 'Deny read_logs',
        effect: 'deny',
        priority: 1,
        roles: ['operator'],
        toolPatterns: ['read_logs'],
        enabled: true,
      }),
    });
    expect(denyRes.status).toBe(201);

    const run2Res = await fetch(`${runtime.address}/runs`, {
      method: 'POST',
      headers: opHeaders,
      body: JSON.stringify({ userPrompt: 'Denied FGA run in PG single mode' }),
    });
    expect(run2Res.status).toBe(202);
    const { runId: run2Id } = (await run2Res.json()) as { runId: string };
    const run2 = await waitForRunTerminal(runtime.address!, run2Id, opHeaders);
    expect(run2.status).toBe('failed');
    expect(run2.stopReason).toBe('authorization_denied');

    const dbAudits = await pool.query<{ decision: string; tenant_id: string }>(
      `SELECT decision, tenant_id FROM authz_audit_logs WHERE run_id = $1`,
      [run2Id],
    );
    expect(dbAudits.rows).toEqual([{ decision: 'deny', tenant_id: tenantId }]);
  });

  it('MODE=api + MODE=worker (AUTH_MODE=required, real PG 16) runs end-to-end with FGA allow/deny and persisted authz audits', async () => {
    const logSpy = vi.spyOn(console, 'log').mockImplementation(() => {});
    const api = await startRuntime({
      MODE: 'api',
      AUTH_MODE: 'required',
      AUTH_JWT_SECRET: JWT_SECRET,
      PORT: '0',
      HOST: '127.0.0.1',
      DATABASE_URL,
      SSE_FALLBACK_POLL_MS: '100',
    });
    activeRuntimes.push(api);

    const worker = await startRuntime({
      MODE: 'worker',
      AUTH_MODE: 'required',
      DATABASE_URL,
      DEMO_STEP_DELAY_MS: '5',
      WORKER_ID: 'worker-t9-e2e',
      WORKER_MAX_CONCURRENCY: '2',
      WORKER_LEASE_MS: '10000',
      WORKER_REAPER_INTERVAL_MS: '0',
      FAIR_SCHEDULING_AGING_INTERVAL_MS: '500',
      FAIR_SCHEDULING_MAX_AGING_BOOST: '20',
      FAIR_SCHEDULING_PENALTY: '5',
    });
    activeRuntimes.push(worker);

    const loggedLines = logSpy.mock.calls.map(args => args.join(' '));
    for (const line of expectedTenantAuthRoutes(api.address!)) {
      expect(loggedLines).toContain(line);
    }

    const unauthRes = await fetch(`${api.address}/runs`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'Unauth distributed request' }),
    });
    expect(unauthRes.status).toBe(401);

    const adminToken = makePlatformAdminJwt();
    const tenantId = 'tenant-dist';
    const rawKey = await setupTenantKeyAndAllowPolicy(api.address!, tenantId, adminToken);
    const opHeaders = { 'Content-Type': 'application/json', 'X-API-Key': rawKey };

    const run1Res = await fetch(`${api.address}/runs`, {
      method: 'POST',
      headers: opHeaders,
      body: JSON.stringify({ userPrompt: 'Distributed allowed run' }),
    });
    expect(run1Res.status).toBe(202);
    const { runId: run1Id } = (await run1Res.json()) as { runId: string };
    const run1 = await waitForRunTerminal(api.address!, run1Id, opHeaders);
    expect(run1.status).toBe('completed');

    const audit1Res = await fetch(`${api.address}/runs/${run1Id}/authz-audits`, {
      headers: opHeaders,
    });
    expect(audit1Res.status).toBe(200);
    const audit1Body = (await audit1Res.json()) as { audits: AuthzAuditRecord[] };
    expect(audit1Body.audits).toHaveLength(1);
    expect(audit1Body.audits[0]).toMatchObject({
      tenantId,
      decision: 'allow',
      resource: 'read_logs',
      matchedPolicyId: `pol_allow_${tenantId}`,
    });

    const denyRes = await fetch(`${api.address}/tenants/${tenantId}/policies`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${adminToken}`,
      },
      body: JSON.stringify({
        policyId: `pol_deny_${tenantId}`,
        name: 'Deny read_logs in worker',
        effect: 'deny',
        priority: 1,
        roles: ['operator'],
        toolPatterns: ['read_logs'],
        enabled: true,
      }),
    });
    expect(denyRes.status).toBe(201);

    const run2Res = await fetch(`${api.address}/runs`, {
      method: 'POST',
      headers: opHeaders,
      body: JSON.stringify({ userPrompt: 'Distributed denied run' }),
    });
    expect(run2Res.status).toBe(202);
    const { runId: run2Id } = (await run2Res.json()) as { runId: string };
    const run2 = await waitForRunTerminal(api.address!, run2Id, opHeaders);
    expect(run2.status).toBe('failed');
    expect(run2.stopReason).toBe('authorization_denied');

    const dbAudits = await pool.query<{ decision: string; tenant_id: string; resource: string }>(
      `SELECT decision, tenant_id, resource FROM authz_audit_logs WHERE run_id = $1`,
      [run2Id],
    );
    expect(dbAudits.rows).toEqual([
      { decision: 'deny', tenant_id: tenantId, resource: 'read_logs' },
    ]);
  });

  it('MODE=api (AUTH_MODE=disabled) rejects POST /runs with 403 when default tenant is suspended and leaves zero queued runs', async () => {
    const api = await startRuntime({
      MODE: 'api',
      AUTH_MODE: 'disabled',
      PORT: '0',
      HOST: '127.0.0.1',
      DATABASE_URL,
      SSE_FALLBACK_POLL_MS: '100',
    });
    activeRuntimes.push(api);

    const suspendRes = await fetch(`${api.address}/tenants`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ tenantId: 'default', status: 'suspended' }),
    });
    expect(suspendRes.status).toBe(201);

    const blockedRes = await fetch(`${api.address}/runs`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'Should be rejected when default tenant is suspended' }),
    });
    expect(blockedRes.status).toBe(403);
    const body = (await blockedRes.json()) as { error: string };
    expect(body.error).toBe('Tenant "default" is suspended and cannot accept new runs');

    const queuedRes = await pool.query<{ count: string }>(
      `SELECT COUNT(*)::text AS count FROM runs WHERE status = 'queued'`,
    );
    expect(Number(queuedRes.rows[0]!.count)).toBe(0);
  });
});
