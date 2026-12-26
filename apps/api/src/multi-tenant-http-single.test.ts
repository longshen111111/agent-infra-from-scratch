import crypto from 'node:crypto';
import type { Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { z } from 'zod';
import {
  DefaultToolPolicyEngine,
  ScriptedMockModel,
  defineTool,
  type ToolPolicyRule,
} from '@agent-infra/core';
import {
  AUTH_REQUIRED_MESSAGE,
  CompositeAuthenticator,
  INVALID_CREDENTIALS_MESSAGE,
  signHs256Token,
} from './auth.js';
import { InMemoryAuthzAuditStore } from './authz-audit.js';
import { InMemoryMemoryStore } from './memory-store.js';
import { RunManager } from './run-manager.js';
import { InMemoryRunStore } from './run-store.js';
import { InMemorySandboxAuditStore } from './sandbox-audit.js';
import { createRunServer } from './server.js';
import { InMemoryTenantStore } from './tenant-store.js';
import { InMemoryThreadStore } from './thread-store.js';

const JWT_SECRET = 'multi-tenant-http-test-secret-32chars!';

async function startServer(server: Server): Promise<string> {
  await new Promise<void>(resolve => {
    server.listen(0, '127.0.0.1', () => resolve());
  });
  const addr = server.address() as AddressInfo;
  return `http://127.0.0.1:${addr.port}`;
}

async function stopServer(server: Server): Promise<void> {
  await new Promise<void>(resolve => {
    server.close(() => resolve());
  });
}

function forgeNoneJwt(tenantId: string, sub: string): string {
  const h = Buffer.from(JSON.stringify({ alg: 'none', typ: 'JWT' })).toString('base64url');
  const p = Buffer.from(
    JSON.stringify({
      tenantId,
      sub,
      roles: ['platform_admin'],
      exp: Math.floor(Date.now() / 1000) + 600,
    }),
  ).toString('base64url');
  return `${h}.${p}.`;
}

function parseSseEvents(raw: string): Array<{ event: string; data: Record<string, unknown> }> {
  const events: Array<{ event: string; data: Record<string, unknown> }> = [];
  for (const block of raw.split('\n\n')) {
    const lines = block.trim().split('\n');
    let eventName = '';
    let dataRaw = '';
    for (const line of lines) {
      if (line.startsWith('event:')) eventName = line.slice(6).trim();
      if (line.startsWith('data:')) dataRaw = line.slice(5).trim();
    }
    if (eventName && dataRaw) {
      events.push({ event: eventName, data: JSON.parse(dataRaw) as Record<string, unknown> });
    }
  }
  return events;
}

describe('Module 8 AC-4: Multi-tenant AuthN/RBAC, HTTP/SSE isolation, 10 governance routes, FGA, and admission control', () => {
  const activeServers: Server[] = [];
  const activeManagers: RunManager[] = [];

  afterEach(async () => {
    while (activeServers.length > 0) {
      await stopServer(activeServers.pop()!);
    }
    while (activeManagers.length > 0) {
      await activeManagers.pop()!.close();
    }
  });

  async function setupStack(options?: {
    toolsFactory?: () => ReturnType<typeof defineTool>[];
    modelFactory?: (input: { userPrompt: string }, ctx?: { runId: string; resumed: boolean }) => ScriptedMockModel;
    policiesProvider?: (tenantId: string) => Promise<ToolPolicyRule[]>;
  }) {
    const tenantStore = new InMemoryTenantStore();
    const authzAuditStore = new InMemoryAuthzAuditStore();
    const sandboxAuditStore = new InMemorySandboxAuditStore();
    const store = new InMemoryRunStore({ tenantStore });
    const threadStore = new InMemoryThreadStore({ runStore: store });
    const memoryStore = new InMemoryMemoryStore();
    const authenticator = new CompositeAuthenticator({ tenantStore, jwtSecret: JWT_SECRET });
    const toolPolicyEngine = new DefaultToolPolicyEngine(
      options?.policiesProvider ?? (async tenantId => tenantStore.listToolPolicies(tenantId, { enabledOnly: true })),
    );

    const manager = new RunManager({
      store,
      tenantStore,
      authzAuditStore,
      sandboxAuditStore,
      threadStore,
      memoryStore,
      toolPolicyEngine,
      createTools: options?.toolsFactory ?? (() => []),
      createModel:
        options?.modelFactory ??
        (() =>
          new ScriptedMockModel([
            {
              finishReason: 'stop',
              text: JSON.stringify({
                rootCause: 'ok',
                evidence: [],
                missingEvidenceReason: 'test',
              }),
              usage: { inputTokens: 5, outputTokens: 5, totalTokens: 10 },
            },
          ])),
    });
    activeManagers.push(manager);

    const server = createRunServer({
      store,
      manager,
      authenticator,
      tenantStore,
      authzAuditStore,
      sandboxAuditStore,
      threadStore,
      memoryStore,
      heartbeatMs: 10_000,
    });
    activeServers.push(server);
    const baseUrl = await startServer(server);

    const platformToken = signHs256Token(
      { tenantId: 'default', sub: 'root-admin', roles: ['platform_admin'] },
      JWT_SECRET,
    );

    return {
      baseUrl,
      platformToken,
      tenantStore,
      authzAuditStore,
      sandboxAuditStore,
      store,
      threadStore,
      memoryStore,
      manager,
    };
  }

  function bearer(token: string) {
    return { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' };
  }

  it('enforces 401 on missing credentials, query credentials, invalid/expired/alg:none JWT, and revoked API key', async () => {
    const { baseUrl, platformToken } = await setupStack();

    // Missing header
    const missingRes = await fetch(`${baseUrl}/runs`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'hi' }),
    });
    expect(missingRes.status).toBe(401);
    expect(await missingRes.json()).toEqual({ error: AUTH_REQUIRED_MESSAGE });

    // Query credentials ignored -> 401 missing
    const queryRes = await fetch(`${baseUrl}/runs?token=${platformToken}&apiKey=agk_fake`);
    expect(queryRes.status).toBe(401);
    expect(await queryRes.json()).toEqual({ error: AUTH_REQUIRED_MESSAGE });

    // Wrong signature JWT
    const badSig = signHs256Token(
      { tenantId: 'default', sub: 'u', roles: ['viewer'] },
      'wrong-secret-0123456789',
    );
    const badSigRes = await fetch(`${baseUrl}/runs/run_x`, { headers: bearer(badSig) });
    expect(badSigRes.status).toBe(401);
    expect(await badSigRes.json()).toEqual({ error: INVALID_CREDENTIALS_MESSAGE });

    // alg: none JWT
    const noneRes = await fetch(`${baseUrl}/runs/run_x`, {
      headers: bearer(forgeNoneJwt('default', 'attacker')),
    });
    expect(noneRes.status).toBe(401);
    expect(await noneRes.json()).toEqual({ error: INVALID_CREDENTIALS_MESSAGE });

    // Expired JWT
    const expired = signHs256Token(
      { tenantId: 'default', sub: 'u', roles: ['viewer'] },
      JWT_SECRET,
      { now: new Date(Date.now() - 120_000), ttlSeconds: 60 },
    );
    const expiredRes = await fetch(`${baseUrl}/runs/run_x`, { headers: bearer(expired) });
    expect(expiredRes.status).toBe(401);
    expect(await expiredRes.json()).toEqual({ error: INVALID_CREDENTIALS_MESSAGE });

    // Revoked API key immediately returns 401
    await fetch(`${baseUrl}/tenants`, {
      method: 'POST',
      headers: bearer(platformToken),
      body: JSON.stringify({ tenantId: 't-rev' }),
    });
    const keyRes = await fetch(`${baseUrl}/tenants/t-rev/api-keys`, {
      method: 'POST',
      headers: bearer(platformToken),
      body: JSON.stringify({ subjectId: 'bot', roles: ['viewer'] }),
    });
    expect(keyRes.status).toBe(201);
    const { apiKey, rawKey } = (await keyRes.json()) as {
      apiKey: { keyId: string };
      rawKey: string;
    };

    const okRes = await fetch(`${baseUrl}/runs/run_none`, { headers: { 'X-API-Key': rawKey } });
    expect(okRes.status).toBe(404);

    const revokeRes = await fetch(`${baseUrl}/tenants/t-rev/api-keys/${apiKey.keyId}/revoke`, {
      method: 'POST',
      headers: bearer(platformToken),
    });
    expect(revokeRes.status).toBe(200);
    expect((await revokeRes.json()).changed).toBe(true);

    const afterRevoke = await fetch(`${baseUrl}/runs/run_none`, { headers: { 'X-API-Key': rawKey } });
    expect(afterRevoke.status).toBe(401);
    expect(await afterRevoke.json()).toEqual({ error: INVALID_CREDENTIALS_MESSAGE });
  });

  it('enforces RBAC 403, anti-escalation, anti-spoofing decidedBy, and 501 when tenantStore omitted', async () => {
    const { baseUrl, platformToken } = await setupStack();
    await fetch(`${baseUrl}/tenants`, {
      method: 'POST',
      headers: bearer(platformToken),
      body: JSON.stringify({ tenantId: 't-a' }),
    });
    await fetch(`${baseUrl}/tenants`, {
      method: 'POST',
      headers: bearer(platformToken),
      body: JSON.stringify({ tenantId: 't-b' }),
    });

    const viewerToken = signHs256Token(
      { tenantId: 't-a', sub: 'v1', roles: ['viewer'] },
      JWT_SECRET,
    );
    const operatorToken = signHs256Token(
      { tenantId: 't-a', sub: 'o1', roles: ['operator'] },
      JWT_SECRET,
    );
    const approverToken = signHs256Token(
      { tenantId: 't-a', sub: 'a1', roles: ['approver'] },
      JWT_SECRET,
    );
    const tenantAdminToken = signHs256Token(
      { tenantId: 't-a', sub: 'ta1', roles: ['tenant_admin'] },
      JWT_SECRET,
    );

    // viewer blocked from write endpoints
    for (const [method, path, body] of [
      ['POST', '/runs', { userPrompt: 'hi' }],
      ['POST', '/runs/run_1/cancel', {}],
      ['POST', '/threads', { resourceId: 'r1' }],
      ['POST', '/memories', { resourceId: 'r1', kind: 'semantic', content: 'x' }],
      ['DELETE', '/memories/mem_1', undefined],
    ] as const) {
      const res = await fetch(`${baseUrl}${path}`, {
        method,
        headers: bearer(viewerToken),
        ...(body !== undefined ? { body: JSON.stringify(body) } : {}),
      });
      expect(res.status).toBe(403);
    }

    // operator blocked from approval decision
    const opDecide = await fetch(`${baseUrl}/approvals/apr_1/decision`, {
      method: 'POST',
      headers: bearer(operatorToken),
      body: JSON.stringify({ decision: 'approved' }),
    });
    expect(opDecide.status).toBe(403);
    expect(await opDecide.json()).toEqual({
      error: 'Permission "approvals:decide" is required for this operation',
    });

    // approver spoofing decidedBy
    const spoofRes = await fetch(`${baseUrl}/approvals/apr_1/decision`, {
      method: 'POST',
      headers: bearer(approverToken),
      body: JSON.stringify({ decision: 'approved', decidedBy: 'someone-else' }),
    });
    expect(spoofRes.status).toBe(403);
    expect(await spoofRes.json()).toEqual({
      error: 'decidedBy must match the authenticated subject',
    });

    // tenant_admin cross-tenant management routes -> 403
    for (const [method, path, body] of [
      ['GET', '/tenants/t-b', undefined],
      ['POST', '/tenants/t-b/api-keys', { subjectId: 'x', roles: ['viewer'] }],
      ['POST', '/tenants/t-b/policies', { name: 'p', effect: 'allow', priority: 1, toolPatterns: ['*'] }],
    ] as const) {
      const res = await fetch(`${baseUrl}${path}`, {
        method,
        headers: bearer(tenantAdminToken),
        ...(body !== undefined ? { body: JSON.stringify(body) } : {}),
      });
      expect(res.status).toBe(403);
      expect(await res.json()).toEqual({ error: 'Access denied for tenant "t-b"' });
    }

    // tenant_admin cannot call PUT /quota
    const quotaRes = await fetch(`${baseUrl}/tenants/t-a/quota`, {
      method: 'PUT',
      headers: bearer(tenantAdminToken),
      body: JSON.stringify({ maxConcurrentRuns: 99 }),
    });
    expect(quotaRes.status).toBe(403);
    expect(await quotaRes.json()).toEqual({
      error: 'Permission "tenants:provision" is required for this operation',
    });

    // tenant_admin cannot issue platform_admin API key
    const escalateRes = await fetch(`${baseUrl}/tenants/t-a/api-keys`, {
      method: 'POST',
      headers: bearer(tenantAdminToken),
      body: JSON.stringify({ subjectId: 'evil', roles: ['platform_admin'] }),
    });
    expect(escalateRes.status).toBe(403);
    expect(await escalateRes.json()).toEqual({
      error: 'Only platform_admin may issue API keys with the "platform_admin" role',
    });

    // 501 when tenantStore is not configured
    const bareStore = new InMemoryRunStore();
    const bareManager = new RunManager({
      store: bareStore,
      executor: async ({ runId }) => ({
        status: 'completed',
        runId,
        stopReason: 'model_finished',
        report: { rootCause: 'ok', evidence: [], missingEvidenceReason: 'ok' },
        stepCount: 1,
        usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
        observedLogLines: [],
        trace: [],
      }),
    });
    activeManagers.push(bareManager);
    const bareServer = createRunServer({ store: bareStore, manager: bareManager });
    activeServers.push(bareServer);
    const bareUrl = await startServer(bareServer);
    const notConfiguredRes = await fetch(`${bareUrl}/tenants`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ tenantId: 't-x' }),
    });
    expect(notConfiguredRes.status).toBe(501);
    expect(await notConfiguredRes.json()).toEqual({
      error: 'Tenant store is not configured on this server',
    });
  });

  it('isolates all 12 resource endpoints (404 cross-tenant) and memories by tenantId under the same resourceId', async () => {
    const gatedTool = defineTool({
      name: 'sensitive_op',
      description: 'gated',
      inputSchema: z.object({}),
      execute: () => ({ ok: true }),
    });

    const { baseUrl, platformToken, manager } = await setupStack({
      toolsFactory: () => [gatedTool],
      modelFactory: () =>
        new ScriptedMockModel([
          {
            finishReason: 'tool_calls',
            toolCalls: [{ id: 'tc_gate', name: 'sensitive_op', arguments: {} }],
            usage: { inputTokens: 5, outputTokens: 5, totalTokens: 10 },
          },
        ]),
    });

    await fetch(`${baseUrl}/tenants`, {
      method: 'POST',
      headers: bearer(platformToken),
      body: JSON.stringify({ tenantId: 'tenant-a' }),
    });
    await fetch(`${baseUrl}/tenants`, {
      method: 'POST',
      headers: bearer(platformToken),
      body: JSON.stringify({ tenantId: 'tenant-b' }),
    });

    const tokenA = signHs256Token(
      { tenantId: 'tenant-a', sub: 'alice', roles: ['tenant_admin'] },
      JWT_SECRET,
    );
    const tokenB = signHs256Token(
      { tenantId: 'tenant-b', sub: 'bob', roles: ['tenant_admin'] },
      JWT_SECRET,
    );

    // Policy requiring approval for tenant-a
    const polRes = await fetch(`${baseUrl}/tenants/tenant-a/policies`, {
      method: 'POST',
      headers: bearer(tokenA),
      body: JSON.stringify({
        name: 'gate sensitive_op',
        effect: 'require_approval',
        priority: 10,
        toolPatterns: ['sensitive_op'],
      }),
    });
    expect(polRes.status).toBe(201);

    // Create thread + run (suspends on approval), memory on tenant-a
    const threadRes = await fetch(`${baseUrl}/threads`, {
      method: 'POST',
      headers: bearer(tokenA),
      body: JSON.stringify({ resourceId: 'shared-res', title: 'A thread' }),
    });
    expect(threadRes.status).toBe(201);
    const { thread } = (await threadRes.json()) as { thread: { threadId: string } };

    const runRes = await fetch(`${baseUrl}/threads/${thread.threadId}/runs`, {
      method: 'POST',
      headers: bearer(tokenA),
      body: JSON.stringify({ userPrompt: 'run sensitive' }),
    });
    expect(runRes.status).toBe(202);
    const { runId } = (await runRes.json()) as { runId: string };
    await new Promise(resolve => setImmediate(resolve));
    await manager.waitForRun(runId);

    const approvalsRes = await fetch(`${baseUrl}/runs/${runId}/approvals`, {
      headers: bearer(tokenA),
    });
    expect(approvalsRes.status).toBe(200);
    const { approvals } = (await approvalsRes.json()) as { approvals: Array<{ approvalId: string }> };
    const approvalId = approvals[0]!.approvalId;

    const memARes = await fetch(`${baseUrl}/memories`, {
      method: 'POST',
      headers: bearer(tokenA),
      body: JSON.stringify({
        resourceId: 'shared-res',
        kind: 'semantic',
        content: 'TENANT_A_PRIVATE_MEMORY',
      }),
    });
    expect(memARes.status).toBe(201);
    const { memory: memA } = (await memARes.json()) as { memory: { memoryId: string } };

    const memBRes = await fetch(`${baseUrl}/memories`, {
      method: 'POST',
      headers: bearer(tokenB),
      body: JSON.stringify({
        resourceId: 'shared-res',
        kind: 'semantic',
        content: 'TENANT_B_PRIVATE_MEMORY',
      }),
    });
    expect(memBRes.status).toBe(201);

    // Tenant B must get 404 across ALL 12 Tenant A resource endpoints
    const crossTenantProbes: Array<[string, string, unknown?]> = [
      ['GET', `/runs/${runId}`],
      ['GET', `/runs/${runId}/events`],
      ['POST', `/runs/${runId}/cancel`, {}],
      ['GET', `/runs/${runId}/approvals`],
      ['GET', `/runs/${runId}/sandbox-executions`],
      ['GET', `/runs/${runId}/authz-audits`],
      ['GET', `/approvals/${approvalId}`],
      ['POST', `/approvals/${approvalId}/decision`, { decision: 'approved' }],
      ['GET', `/threads/${thread.threadId}`],
      ['POST', `/threads/${thread.threadId}/runs`, { userPrompt: 'hijack' }],
      ['POST', `/threads/${thread.threadId}/archive`, {}],
      ['DELETE', `/memories/${memA.memoryId}`],
    ];
    for (const [method, path, body] of crossTenantProbes) {
      const res = await fetch(`${baseUrl}${path}`, {
        method,
        headers: bearer(tokenB),
        ...(body !== undefined ? { body: JSON.stringify(body) } : {}),
      });
      expect(res.status, `${method} ${path} should return 404 for tenant-b`).toBe(404);
    }

    // Memory list & search under shared resourceId return only caller's tenant entries
    const listB = await fetch(`${baseUrl}/memories?resourceId=shared-res`, {
      headers: bearer(tokenB),
    });
    const listBBody = (await listB.json()) as { memories: Array<{ content: string }> };
    expect(listBBody.memories.map(m => m.content)).toEqual(['TENANT_B_PRIVATE_MEMORY']);

    const searchB = await fetch(`${baseUrl}/memories/search`, {
      method: 'POST',
      headers: bearer(tokenB),
      body: JSON.stringify({ resourceId: 'shared-res', query: 'PRIVATE_MEMORY' }),
    });
    const searchBBody = (await searchB.json()) as { hits: Array<{ record: { content: string } }> };
    expect(searchBBody.hits.map(h => h.record.content)).toEqual(['TENANT_B_PRIVATE_MEMORY']);

    // Approval decision by Tenant A binds decidedBy automatically to authenticated subject
    const approveRes = await fetch(`${baseUrl}/approvals/${approvalId}/decision`, {
      method: 'POST',
      headers: bearer(tokenA),
      body: JSON.stringify({ decision: 'approved' }),
    });
    expect(approveRes.status).toBe(200);
    expect((await approveRes.json()).approval.decidedBy).toBe('alice');
    await manager.waitForRun(runId);

    // Governance CRUD 404/409 exact messages
    const dupTenant = await fetch(`${baseUrl}/tenants`, {
      method: 'POST',
      headers: bearer(platformToken),
      body: JSON.stringify({ tenantId: 'tenant-a' }),
    });
    expect(dupTenant.status).toBe(409);
    expect(await dupTenant.json()).toEqual({ error: 'Tenant "tenant-a" already exists' });

    const missingPol = await fetch(`${baseUrl}/tenants/tenant-a/policies/pol_ghost`, {
      method: 'DELETE',
      headers: bearer(tokenA),
    });
    expect(missingPol.status).toBe(404);
    expect(await missingPol.json()).toEqual({ error: 'Tool policy "pol_ghost" not found' });

    const missingKey = await fetch(`${baseUrl}/tenants/tenant-a/api-keys/ak_ghost/revoke`, {
      method: 'POST',
      headers: bearer(tokenA),
    });
    expect(missingKey.status).toBe(404);
    expect(await missingKey.json()).toEqual({ error: 'API key "ak_ghost" not found' });
  });

  it('streams redacted tool.authorization SSE events and exposes full audit logs under dynamic FGA policies', async () => {
    const writeSpy = vi.fn(() => ({ ok: true }));
    const { baseUrl, platformToken, manager } = await setupStack({
      toolsFactory: () => [
        defineTool({
          name: 'tenant_write',
          description: 'tenant-scoped write',
          inputSchema: z.object({ tenantId: z.string(), secret: z.string() }),
          execute: writeSpy,
        }),
      ],
      modelFactory: input =>
        new ScriptedMockModel([
          {
            finishReason: 'tool_calls',
            toolCalls: [
              {
                id: `tc_${crypto.randomBytes(4).toString('hex')}`,
                name: 'tenant_write',
                arguments: {
                  tenantId: input.userPrompt === 'spoof-tenant' ? 'tenant-b' : 'tenant-a',
                  secret: 'ULTRA_SECRET_PAYLOAD',
                },
              },
            ],
            usage: { inputTokens: 5, outputTokens: 5, totalTokens: 10 },
          },
          {
            finishReason: 'stop',
            text: JSON.stringify({
              rootCause: 'done',
              evidence: [],
              missingEvidenceReason: 'ok',
            }),
            usage: { inputTokens: 5, outputTokens: 5, totalTokens: 10 },
          },
        ]),
    });

    await fetch(`${baseUrl}/tenants`, {
      method: 'POST',
      headers: bearer(platformToken),
      body: JSON.stringify({ tenantId: 'tenant-a' }),
    });
    const tokenA = signHs256Token(
      { tenantId: 'tenant-a', sub: 'alice', roles: ['tenant_admin'] },
      JWT_SECRET,
    );

    const polRes = await fetch(`${baseUrl}/tenants/tenant-a/policies`, {
      method: 'POST',
      headers: bearer(tokenA),
      body: JSON.stringify({
        name: 'allow own tenant write',
        effect: 'allow',
        priority: 10,
        toolPatterns: ['tenant_write'],
        argConditions: [{ path: 'tenantId', op: 'eq_principal_tenant' }],
      }),
    });
    expect(polRes.status).toBe(201);

    // Allowed own-tenant call
    const okRunRes = await fetch(`${baseUrl}/runs`, {
      method: 'POST',
      headers: bearer(tokenA),
      body: JSON.stringify({ userPrompt: 'own-tenant' }),
    });
    const { runId: okRunId } = (await okRunRes.json()) as { runId: string };
    const okSseRaw = await (
      await fetch(`${baseUrl}/runs/${okRunId}/events`, { headers: bearer(tokenA) })
    ).text();
    await manager.waitForRun(okRunId);
    const okAuthzEvents = parseSseEvents(okSseRaw).filter(e => e.event === 'tool.authorization');
    expect(okAuthzEvents).toHaveLength(1);
    expect((okAuthzEvents[0]!.data.payload as { decision: string }).decision).toBe('allow');
    expect(okSseRaw).not.toContain('ULTRA_SECRET_PAYLOAD');
    expect(writeSpy).toHaveBeenCalledTimes(1);

    // Forged cross-tenant argument blocked by eq_principal_tenant default-deny
    const denyRunRes = await fetch(`${baseUrl}/runs`, {
      method: 'POST',
      headers: bearer(tokenA),
      body: JSON.stringify({ userPrompt: 'spoof-tenant' }),
    });
    const { runId: denyRunId } = (await denyRunRes.json()) as { runId: string };
    const denySseRaw = await (
      await fetch(`${baseUrl}/runs/${denyRunId}/events`, { headers: bearer(tokenA) })
    ).text();
    await manager.waitForRun(denyRunId);
    const denyAuthzEvents = parseSseEvents(denySseRaw).filter(e => e.event === 'tool.authorization');
    expect(denyAuthzEvents).toHaveLength(1);
    expect((denyAuthzEvents[0]!.data.payload as { decision: string }).decision).toBe('deny');
    expect(denySseRaw).not.toContain('ULTRA_SECRET_PAYLOAD');
    expect(writeSpy).toHaveBeenCalledTimes(1);

    const auditsRes = await fetch(`${baseUrl}/runs/${denyRunId}/authz-audits`, {
      headers: bearer(tokenA),
    });
    expect(auditsRes.status).toBe(200);
    const auditsBody = (await auditsRes.json()) as {
      runId: string;
      audits: Array<{ decision: string; resource: string; reason: string }>;
    };
    expect(auditsBody.audits).toHaveLength(1);
    expect(auditsBody.audits[0]).toMatchObject({
      decision: 'deny',
      resource: 'tenant_write',
      reason: 'No matching allow policy for tool "tenant_write" (default deny)',
    });
    expect(JSON.stringify(auditsBody)).not.toContain('ULTRA_SECRET_PAYLOAD');
  });

  it('maps admission errors (403 suspended/priority, 429 queue/rate) on POST /runs and POST /threads/:id/runs without polluting threads', async () => {
    let releaseHold!: () => void;
    const holdPromise = new Promise<void>(resolve => {
      releaseHold = resolve;
    });
    let markStarted!: () => void;
    const startedPromise = new Promise<void>(resolve => {
      markStarted = resolve;
    });

    const { baseUrl, platformToken, threadStore, manager } = await setupStack({
      modelFactory: input => {
        if (input.userPrompt === 'hold-running') {
          return {
            generate: async () => {
              markStarted();
              await holdPromise;
              return {
                finishReason: 'stop' as const,
                text: JSON.stringify({
                  rootCause: 'ok',
                  evidence: [],
                  missingEvidenceReason: 'test',
                }),
                usage: { inputTokens: 5, outputTokens: 5, totalTokens: 10 },
              };
            },
          } as unknown as ScriptedMockModel;
        }
        return new ScriptedMockModel([
          {
            finishReason: 'stop',
            text: JSON.stringify({
              rootCause: 'ok',
              evidence: [],
              missingEvidenceReason: 'test',
            }),
            usage: { inputTokens: 5, outputTokens: 5, totalTokens: 10 },
          },
        ]);
      },
    });

    await fetch(`${baseUrl}/tenants`, {
      method: 'POST',
      headers: bearer(platformToken),
      body: JSON.stringify({ tenantId: 't-susp', status: 'suspended' }),
    });
    await fetch(`${baseUrl}/tenants`, {
      method: 'POST',
      headers: bearer(platformToken),
      body: JSON.stringify({
        tenantId: 't-lim',
        maxConcurrentRuns: 1,
        maxQueuedRuns: 1,
        maxRunsPerMinute: 10,
        maxPriority: 5,
      }),
    });

    const suspToken = signHs256Token(
      { tenantId: 't-susp', sub: 'u', roles: ['operator'] },
      JWT_SECRET,
    );
    const limToken = signHs256Token(
      { tenantId: 't-lim', sub: 'u', roles: ['operator'] },
      JWT_SECRET,
    );

    const suspThread = await threadStore.createThread({ tenantId: 't-susp', resourceId: 'res-s' });
    const limThread = await threadStore.createThread({ tenantId: 't-lim', resourceId: 'res-l' });

    // Suspended 403 on both /runs and /threads/:id/runs
    const suspRunRes = await fetch(`${baseUrl}/runs`, {
      method: 'POST',
      headers: bearer(suspToken),
      body: JSON.stringify({ userPrompt: 'blocked' }),
    });
    expect(suspRunRes.status).toBe(403);
    expect(await suspRunRes.json()).toEqual({
      error: 'Tenant "t-susp" is suspended and cannot accept new runs',
    });

    const suspThreadRunRes = await fetch(`${baseUrl}/threads/${suspThread.threadId}/runs`, {
      method: 'POST',
      headers: bearer(suspToken),
      body: JSON.stringify({ userPrompt: 'blocked thread run' }),
    });
    expect(suspThreadRunRes.status).toBe(403);
    expect((await threadStore.getThread(suspThread.threadId, 't-susp'))?.activeRunId).toBeUndefined();
    expect(await threadStore.listTurns(suspThread.threadId, 't-susp')).toHaveLength(0);

    // Priority exceeded 403 without polluting thread
    const prioRes = await fetch(`${baseUrl}/threads/${limThread.threadId}/runs`, {
      method: 'POST',
      headers: bearer(limToken),
      body: JSON.stringify({ userPrompt: 'too high', priority: 9 }),
    });
    expect(prioRes.status).toBe(403);
    expect(await prioRes.json()).toEqual({
      error: 'Requested priority 9 exceeds tenant "t-lim" maxPriority (5)',
    });
    expect((await threadStore.getThread(limThread.threadId, 't-lim'))?.activeRunId).toBeUndefined();
    expect(await threadStore.listTurns(limThread.threadId, 't-lim')).toHaveLength(0);

    // Queue limit 429 on /runs: r1 holds running slot, r2 fills queue (1/1), r3 rejected 429
    const r1Res = await fetch(`${baseUrl}/runs`, {
      method: 'POST',
      headers: bearer(limToken),
      body: JSON.stringify({ userPrompt: 'hold-running' }),
    });
    expect(r1Res.status).toBe(202);
    const { runId: r1Id } = (await r1Res.json()) as { runId: string };
    await startedPromise;

    const r2Res = await fetch(`${baseUrl}/runs`, {
      method: 'POST',
      headers: bearer(limToken),
      body: JSON.stringify({ userPrompt: 'fills-queue' }),
    });
    expect(r2Res.status).toBe(202);
    const { runId: r2Id } = (await r2Res.json()) as { runId: string };

    const overQueue = await fetch(`${baseUrl}/runs`, {
      method: 'POST',
      headers: bearer(limToken),
      body: JSON.stringify({ userPrompt: 'over-queue' }),
    });
    expect(overQueue.status).toBe(429);
    expect(await overQueue.json()).toEqual({
      error: 'Tenant "t-lim" exceeded max_queued_runs quota (1/1)',
      quotaType: 'max_queued_runs',
      limit: 1,
      current: 1,
    });

    // Rate limit 429 on /threads/:id/runs without polluting thread
    await fetch(`${baseUrl}/tenants/t-lim/quota`, {
      method: 'PUT',
      headers: bearer(platformToken),
      body: JSON.stringify({ maxQueuedRuns: 10, maxRunsPerMinute: 2 }),
    });
    const overRate = await fetch(`${baseUrl}/threads/${limThread.threadId}/runs`, {
      method: 'POST',
      headers: bearer(limToken),
      body: JSON.stringify({ userPrompt: 'rate limited' }),
    });
    expect(overRate.status).toBe(429);
    expect(await overRate.json()).toEqual({
      error: 'Tenant "t-lim" exceeded max_runs_per_minute quota (2/2)',
      quotaType: 'max_runs_per_minute',
      limit: 2,
      current: 2,
    });
    expect((await threadStore.getThread(limThread.threadId, 't-lim'))?.activeRunId).toBeUndefined();
    expect(await threadStore.listTurns(limThread.threadId, 't-lim')).toHaveLength(0);

    releaseHold();
    await manager.waitForRun(r1Id);
    await manager.waitForRun(r2Id);
  });
});
