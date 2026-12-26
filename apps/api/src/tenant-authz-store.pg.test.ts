import { Pool } from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { DEFAULT_TENANT_ID } from '@agent-infra/core';
import { InMemoryAuthzAuditStore, type AuthzAuditStore } from './authz-audit.js';
import { PgAuthzAuditStore } from './db/pg-authz-audit-store.js';
import { PgRunStore } from './db/pg-run-store.js';
import { PgTenantStore } from './db/pg-tenant-store.js';
import { ensureSchema, truncateAllTables } from './db/schema.js';
import { LeaseLostError } from './distributed/fencing.js';
import { DEFAULT_TENANT_QUOTA, TenantNotFoundError } from './fair-scheduling.js';
import {
  InMemoryTenantStore,
  TenantAlreadyExistsError,
  hashApiKey,
  type TenantStore,
} from './tenant-store.js';

const DATABASE_URL =
  process.env.TEST_DATABASE_URL ??
  process.env.DATABASE_URL ??
  'postgresql://agent_infra:agent_infra_dev@127.0.0.1:5432/agent_infra';

function registerTenantStoreContractTests(
  label: string,
  setupStore: () => Promise<TenantStore>,
) {
  describe(`TenantStore contract (${label})`, () => {
    let store: TenantStore;

    beforeEach(async () => {
      store = await setupStore();
    });

    it('creates, reads, updates tenants, enforces duplicate error, and falls back only for default tenant', async () => {
      expect(await store.getTenant(DEFAULT_TENANT_ID)).toBeUndefined();
      const effectiveDefault = await store.getEffectiveTenant(DEFAULT_TENANT_ID);
      expect(effectiveDefault).toMatchObject({
        tenantId: DEFAULT_TENANT_ID,
        status: 'active',
        ...DEFAULT_TENANT_QUOTA,
      });
      expect(await store.getEffectiveTenant('unregistered')).toBeUndefined();
      expect(await store.updateTenantQuota('unregistered', { maxConcurrentRuns: 8 })).toBeUndefined();

      const created = await store.createTenant({
        tenantId: 'tenant-a',
        name: 'Tenant A',
        maxConcurrentRuns: 3,
        dailyTokenQuota: 50_000,
      });
      expect(created).toMatchObject({
        tenantId: 'tenant-a',
        name: 'Tenant A',
        status: 'active',
        maxConcurrentRuns: 3,
        maxQueuedRuns: DEFAULT_TENANT_QUOTA.maxQueuedRuns,
        maxRunsPerMinute: DEFAULT_TENANT_QUOTA.maxRunsPerMinute,
        maxPriority: DEFAULT_TENANT_QUOTA.maxPriority,
        defaultPriority: DEFAULT_TENANT_QUOTA.defaultPriority,
        schedulingWeight: DEFAULT_TENANT_QUOTA.schedulingWeight,
        dailyTokenQuota: 50_000,
      });

      await expect(store.createTenant({ tenantId: 'tenant-a' })).rejects.toThrowError(
        TenantAlreadyExistsError,
      );
      await expect(store.createTenant({ tenantId: 'tenant-a' })).rejects.toThrow(
        'Tenant "tenant-a" already exists',
      );

      const updated = await store.updateTenantQuota('tenant-a', {
        status: 'suspended',
        maxPriority: 20,
        defaultPriority: 5,
        schedulingWeight: 3,
        dailyTokenQuota: 100_000,
      });
      expect(updated).toMatchObject({
        tenantId: 'tenant-a',
        name: 'Tenant A',
        status: 'suspended',
        maxConcurrentRuns: 3,
        maxPriority: 20,
        defaultPriority: 5,
        schedulingWeight: 3,
        dailyTokenQuota: 100_000,
      });

      await expect(
        store.updateTenantQuota('tenant-a', { defaultPriority: 25 }),
      ).rejects.toThrow(/defaultPriority.*<=.*maxPriority/);

      // Persisted default tenant overrides built-in fallback
      await store.createTenant({ tenantId: DEFAULT_TENANT_ID, maxConcurrentRuns: 9 });
      expect((await store.getEffectiveTenant(DEFAULT_TENANT_ID))?.maxConcurrentRuns).toBe(9);
    });

    it('creates, lists, verifies (including suspended tenant), expires, and idempotently revokes API keys', async () => {
      await expect(
        store.createApiKey({
          tenantId: 'missing-tenant',
          subjectId: 'alice',
          roles: ['operator'],
        }),
      ).rejects.toThrowError(TenantNotFoundError);
      await expect(
        store.createApiKey({
          tenantId: 'missing-tenant',
          subjectId: 'alice',
          roles: ['operator'],
        }),
      ).rejects.toThrow('Tenant "missing-tenant" not found');

      await store.createTenant({ tenantId: 'tenant-k', status: 'suspended' });
      const { apiKey: key1, rawKey: raw1 } = await store.createApiKey({
        tenantId: 'tenant-k',
        subjectId: 'alice',
        roles: ['operator'],
        attributes: { team: 'infra', level: 2, oncall: true },
        expiresAt: '2030-01-01T00:00:00.000Z',
      });
      const { apiKey: key2, rawKey: raw2 } = await store.createApiKey({
        tenantId: 'tenant-k',
        subjectId: 'bob',
        roles: ['viewer'],
      });

      expect(raw1.startsWith('agk_')).toBe(true);
      expect(key1.keyPrefix).toBe(raw1.slice(0, 12));
      expect('keyHash' in key1).toBe(false);
      expect('rawKey' in key1).toBe(false);

      // Suspended tenant key must still authenticate (so route returns 403, not 401)
      const verified = await store.verifyApiKey(raw1, new Date('2026-12-26T00:00:00.000Z'));
      expect(verified).toEqual({
        tenantId: 'tenant-k',
        subjectId: 'alice',
        roles: ['operator'],
        attributes: { team: 'infra', level: 2, oncall: true },
        credentialId: key1.keyId,
      });

      // Wrong key / empty key / expired key return undefined
      expect(await store.verifyApiKey('agk_wrong')).toBeUndefined();
      expect(await store.verifyApiKey('')).toBeUndefined();
      expect(await store.verifyApiKey(raw1, new Date('2030-01-01T00:00:00.000Z'))).toBeUndefined();

      const listed = await store.listApiKeys('tenant-k');
      expect(listed).toHaveLength(2);
      for (const item of listed) {
        expect('keyHash' in item).toBe(false);
        expect('rawKey' in item).toBe(false);
      }
      expect(listed.map(k => k.keyId)).toContain(key1.keyId);
      expect(listed.map(k => k.keyId)).toContain(key2.keyId);

      // Cross-tenant revoke denied (undefined)
      expect(await store.revokeApiKey('other-tenant', key1.keyId)).toBeUndefined();
      expect(await store.revokeApiKey('tenant-k', 'nonexistent')).toBeUndefined();

      const revoked1 = await store.revokeApiKey('tenant-k', key1.keyId);
      expect(revoked1?.changed).toBe(true);
      expect(revoked1?.apiKey.status).toBe('revoked');
      expect(revoked1?.apiKey.revokedAt).toBeDefined();
      expect(await store.verifyApiKey(raw1, new Date('2026-12-26T00:00:00.000Z'))).toBeUndefined();

      const revokedAgain = await store.revokeApiKey('tenant-k', key1.keyId);
      expect(revokedAgain?.changed).toBe(false);
      expect(revokedAgain?.apiKey.status).toBe('revoked');

      // Other key remains valid
      expect(await store.verifyApiKey(raw2)).toMatchObject({
        tenantId: 'tenant-k',
        subjectId: 'bob',
        credentialId: key2.keyId,
      });
    });

    it('manages FGA tool policies with tenant isolation, ordering (priority DESC, policyId ASC), and enabledOnly filter', async () => {
      await expect(
        store.createToolPolicy({
          tenantId: 'ghost',
          name: 'p',
          effect: 'allow',
          priority: 1,
          toolPatterns: ['*'],
          enabled: true,
        }),
      ).rejects.toThrowError(TenantNotFoundError);

      await store.createTenant({ tenantId: 't1' });
      await store.createTenant({ tenantId: 't2' });

      await store.createToolPolicy({
        policyId: 'pol_b',
        tenantId: 't1',
        name: 'low priority b',
        effect: 'allow',
        priority: 10,
        toolPatterns: ['read_*'],
        enabled: true,
      });
      await store.createToolPolicy({
        policyId: 'pol_a',
        tenantId: 't1',
        name: 'same priority a',
        effect: 'deny',
        priority: 10,
        roles: ['viewer'],
        subjects: ['eve'],
        toolPatterns: ['write_*'],
        argConditions: [{ path: 'tenantId', op: 'eq_principal_tenant' }],
        enabled: true,
      });
      await store.createToolPolicy({
        policyId: 'pol_disabled',
        tenantId: 't1',
        name: 'disabled high',
        effect: 'require_approval',
        priority: 50,
        toolPatterns: ['deploy_*'],
        enabled: false,
      });
      await store.createToolPolicy({
        policyId: 'pol_t2',
        tenantId: 't2',
        name: 'tenant 2 rule',
        effect: 'allow',
        priority: 100,
        toolPatterns: ['*'],
        enabled: true,
      });

      const allT1 = await store.listToolPolicies('t1');
      expect(allT1.map(p => p.policyId)).toEqual(['pol_disabled', 'pol_a', 'pol_b']);
      expect(allT1[1]).toMatchObject({
        roles: ['viewer'],
        subjects: ['eve'],
        argConditions: [{ path: 'tenantId', op: 'eq_principal_tenant' }],
      });
      expect(allT1[2]?.roles).toBeUndefined();

      const enabledT1 = await store.listToolPolicies('t1', { enabledOnly: true });
      expect(enabledT1.map(p => p.policyId)).toEqual(['pol_a', 'pol_b']);

      // Cross-tenant delete fails
      expect(await store.deleteToolPolicy('t2', 'pol_a')).toBe(false);
      expect(await store.deleteToolPolicy('t1', 'pol_a')).toBe(true);
      expect(await store.deleteToolPolicy('t1', 'pol_a')).toBe(false);
      expect((await store.listToolPolicies('t1')).map(p => p.policyId)).toEqual([
        'pol_disabled',
        'pol_b',
      ]);
    });
  });
}

describe('Module 8 AC-2: Governance stores (InMemory & PostgreSQL 16)', () => {
  let pool: Pool;
  let pgRunStore: PgRunStore;
  let pgTenantStore: PgTenantStore;
  let pgAuditStore: PgAuthzAuditStore;

  beforeAll(async () => {
    pool = new Pool({ connectionString: DATABASE_URL });
    await ensureSchema(pool);
    pgRunStore = new PgRunStore({ pool });
    pgTenantStore = new PgTenantStore({ pool });
    pgAuditStore = new PgAuthzAuditStore({ pool });
  });

  beforeEach(async () => {
    await truncateAllTables(pool);
  });

  afterAll(async () => {
    await pool.end();
  });

  registerTenantStoreContractTests('InMemoryTenantStore', async () => new InMemoryTenantStore());
  registerTenantStoreContractTests('PgTenantStore', async () => pgTenantStore);

  it('stores only SHA-256 key_hash in PG tenant_api_keys and never stores rawKey plaintext', async () => {
    await pgTenantStore.createTenant({ tenantId: 'tenant-hash' });
    const { apiKey, rawKey } = await pgTenantStore.createApiKey({
      tenantId: 'tenant-hash',
      subjectId: 'sec-user',
      roles: ['tenant_admin'],
    });

    const dbRes = await pool.query<{ key_id: string; key_prefix: string; key_hash: string }>(
      `SELECT key_id, key_prefix, key_hash FROM tenant_api_keys WHERE key_id = $1`,
      [apiKey.keyId],
    );
    expect(dbRes.rows).toHaveLength(1);
    const row = dbRes.rows[0]!;
    expect(row.key_hash).toBe(hashApiKey(rawKey));
    expect(row.key_hash).not.toBe(rawKey);
    expect(row.key_prefix).not.toBe(rawKey);
    expect(JSON.stringify(row)).not.toContain(rawKey);
  });

  it('records and lists authz audits with tenant filtering and ordering (InMemory & PG)', async () => {
    const stores: Array<{ name: string; store: AuthzAuditStore }> = [
      { name: 'InMemoryAuthzAuditStore', store: new InMemoryAuthzAuditStore() },
      { name: 'PgAuthzAuditStore', store: pgAuditStore },
    ];

    const now = new Date().toISOString();
    await pgRunStore.createRunWithEvent({
      record: {
        runId: 'run_auz_1',
        status: 'queued',
        userPrompt: 'audit test',
        createdAt: now,
        updatedAt: now,
      },
    });

    for (const { store } of stores) {
      await store.recordAuthzAudit({
        tenantId: 'tenant-a',
        runId: 'run_auz_1',
        step: 1,
        toolCallId: 'tc_1',
        subjectId: 'alice',
        roles: ['operator'],
        action: 'tool.invoke',
        resource: 'read_logs',
        decision: 'allow',
        matchedPolicyId: 'pol_1',
        reason: 'Allowed by pol_1',
      });
      await store.recordAuthzAudit({
        tenantId: 'tenant-b',
        runId: 'run_auz_1',
        step: 1,
        toolCallId: 'tc_other_tenant',
        subjectId: 'mallory',
        roles: ['viewer'],
        action: 'tool.invoke',
        resource: 'delete_db',
        decision: 'deny',
        reason: 'No matching allow policy for tool "delete_db" (default deny)',
      });
      const last = await store.recordAuthzAudit({
        tenantId: 'tenant-a',
        runId: 'run_auz_1',
        step: 2,
        toolCallId: 'tc_2',
        subjectId: 'alice',
        roles: ['operator'],
        action: 'tool.invoke',
        resource: 'deploy_service',
        decision: 'require_approval',
        matchedPolicyId: 'pol_2',
        reason: 'Approval required',
      });

      expect(last.auditId.startsWith('auz_')).toBe(true);
      const tenantAList = await store.listAuthzAuditsByRun('run_auz_1', 'tenant-a');
      expect(tenantAList.map(a => a.toolCallId)).toEqual(['tc_1', 'tc_2']);
      expect(tenantAList[0]?.matchedPolicyId).toBe('pol_1');

      const tenantBList = await store.listAuthzAuditsByRun('run_auz_1', 'tenant-b');
      expect(tenantBList.map(a => a.toolCallId)).toEqual(['tc_other_tenant']);
      expect(tenantBList[0]?.matchedPolicyId).toBeUndefined();

      const allList = await store.listAuthzAuditsByRun('run_auz_1');
      expect(allList.map(a => a.toolCallId)).toEqual(['tc_1', 'tc_other_tenant', 'tc_2']);
    }
  });

  it('enforces fencing in PgAuthzAuditStore.recordAuthzAudit and rejects stale/lost leases with zero dirty writes', async () => {
    const now = new Date().toISOString();
    await pgRunStore.createRunWithEvent({
      record: {
        runId: 'run_auz_fence',
        status: 'queued',
        userPrompt: 'fenced audit',
        createdAt: now,
        updatedAt: now,
      },
    });
    const claimed = await pgRunStore.claimNextRun({ workerId: 'worker-1', leaseMs: 10_000 });
    expect(claimed).not.toBeNull();
    const activeFence = claimed!.fence;

    await pgAuditStore.recordAuthzAudit(
      {
        tenantId: 'default',
        runId: 'run_auz_fence',
        step: 1,
        toolCallId: 'tc_ok_arg',
        subjectId: 'sys',
        roles: ['operator'],
        action: 'tool.invoke',
        resource: 'read_logs',
        decision: 'allow',
        reason: 'ok',
      },
      activeFence,
    );

    const fencedStore = pgAuditStore.withFence(activeFence);
    await fencedStore.recordAuthzAudit({
      tenantId: 'default',
      runId: 'run_auz_fence',
      step: 2,
      toolCallId: 'tc_ok_bound',
      subjectId: 'sys',
      roles: ['operator'],
      action: 'tool.invoke',
      resource: 'read_logs',
      decision: 'allow',
      reason: 'ok',
    });

    // Stale token rejected
    await expect(
      pgAuditStore.recordAuthzAudit(
        {
          tenantId: 'default',
          runId: 'run_auz_fence',
          step: 3,
          toolCallId: 'tc_stale',
          subjectId: 'sys',
          roles: ['operator'],
          action: 'tool.invoke',
          resource: 'write_db',
          decision: 'deny',
          reason: 'stale',
        },
        { ...activeFence, fencingToken: activeFence.fencingToken - 1 },
      ),
    ).rejects.toBeInstanceOf(LeaseLostError);

    // Wrong owner rejected
    await expect(
      pgAuditStore.withFence({ ...activeFence, ownerId: 'worker-2' }).recordAuthzAudit({
        tenantId: 'default',
        runId: 'run_auz_fence',
        step: 3,
        toolCallId: 'tc_wrong_owner',
        subjectId: 'sys',
        roles: ['operator'],
        action: 'tool.invoke',
        resource: 'write_db',
        decision: 'deny',
        reason: 'wrong owner',
      }),
    ).rejects.toBeInstanceOf(LeaseLostError);

    // Mismatched runId rejected
    await pgRunStore.createRunWithEvent({
      record: {
        runId: 'run_auz_other',
        status: 'queued',
        userPrompt: 'other',
        createdAt: now,
        updatedAt: now,
      },
    });
    await expect(
      fencedStore.recordAuthzAudit({
        tenantId: 'default',
        runId: 'run_auz_other',
        step: 1,
        toolCallId: 'tc_wrong_run',
        subjectId: 'sys',
        roles: ['operator'],
        action: 'tool.invoke',
        resource: 'read_logs',
        decision: 'allow',
        reason: 'wrong run',
      }),
    ).rejects.toBeInstanceOf(LeaseLostError);

    // Null lease_expires_at rejected
    await pool.query(`UPDATE runs SET lease_expires_at = NULL WHERE run_id = $1`, ['run_auz_fence']);
    await expect(
      fencedStore.recordAuthzAudit({
        tenantId: 'default',
        runId: 'run_auz_fence',
        step: 4,
        toolCallId: 'tc_null_lease',
        subjectId: 'sys',
        roles: ['operator'],
        action: 'tool.invoke',
        resource: 'read_logs',
        decision: 'allow',
        reason: 'lost lease',
      }),
    ).rejects.toBeInstanceOf(LeaseLostError);

    const saved = await pgAuditStore.listAuthzAuditsByRun('run_auz_fence');
    expect(saved.map(a => a.toolCallId)).toEqual(['tc_ok_arg', 'tc_ok_bound']);
    expect(await pgAuditStore.listAuthzAuditsByRun('run_auz_other')).toEqual([]);
  });
});
