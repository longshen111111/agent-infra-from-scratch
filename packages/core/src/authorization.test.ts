import { describe, expect, it, vi } from 'vitest';
import { z } from 'zod';
import {
  ALL_RBAC_ROLES,
  DEFAULT_TENANT_ID,
  DefaultToolPolicyEngine,
  defineTool,
  evaluateArgCondition,
  isValidRbacRole,
  matchToolPattern,
  runAgentLoop,
  ScriptedMockModel,
  type AuthPrincipal,
  type LoopInitialState,
  type LoopProgressEvent,
  type Message,
  type StepCommitData,
  type TokenUsage,
  type ToolAuthorizationAuditInput,
  type ToolPolicyRule,
  type ToolSandboxBackend,
} from './index.js';

function usage(total: number): TokenUsage {
  const input = Math.floor(total * 0.7);
  return { inputTokens: input, outputTokens: total - input, totalTokens: total };
}

const tenantAPrincipal: AuthPrincipal = {
  tenantId: 'tenant-a',
  subjectId: 'alice',
  roles: ['operator'],
  credentialId: 'key_a_redacted',
};

function makeRule(overrides: Partial<ToolPolicyRule> & Pick<ToolPolicyRule, 'policyId'>): ToolPolicyRule {
  return {
    tenantId: 'tenant-a',
    name: `rule-${overrides.policyId}`,
    effect: 'allow',
    priority: 10,
    toolPatterns: ['*'],
    enabled: true,
    ...overrides,
  };
}

class InMemoryCheckpointRecorder {
  readonly messages: Message[] = [];
  readonly commits: StepCommitData[] = [];

  record = async (data: StepCommitData): Promise<void> => {
    this.commits.push(structuredClone(data));
    for (const entry of data.newMessages) {
      this.messages.push(structuredClone(entry.message));
    }
  };

  toInitialState(): LoopInitialState {
    const latest = this.commits.at(-1)!;
    return {
      stepCount: latest.checkpoint.step,
      messages: structuredClone(this.messages.slice(0, latest.checkpoint.lastMsgSeq)),
      usage: { ...latest.checkpoint.usage },
      observedLogLines: [...latest.checkpoint.observedLogLines],
      callSignatureCounts: { ...latest.checkpoint.callSignatureCounts },
      ...(latest.checkpoint.pendingApproval
        ? { pendingApproval: structuredClone(latest.checkpoint.pendingApproval) }
        : {}),
    };
  }
}

describe('Module 8 AC-1: Core authorization helpers', () => {
  it('exposes DEFAULT_TENANT_ID, ALL_RBAC_ROLES, and validates roles strictly', () => {
    expect(DEFAULT_TENANT_ID).toBe('default');
    expect(ALL_RBAC_ROLES).toEqual([
      'platform_admin',
      'tenant_admin',
      'operator',
      'approver',
      'viewer',
    ]);
    for (const role of ALL_RBAC_ROLES) {
      expect(isValidRbacRole(role)).toBe(true);
    }
    expect(isValidRbacRole('superadmin')).toBe(false);
    expect(isValidRbacRole('')).toBe(false);
    expect(isValidRbacRole(null)).toBe(false);
    expect(isValidRbacRole(42)).toBe(false);
  });

  it('matches exact tool names, prefix wildcards, and global wildcard', () => {
    expect(matchToolPattern('*', 'anything')).toBe(true);
    expect(matchToolPattern('ticket_*', 'ticket_create')).toBe(true);
    expect(matchToolPattern('ticket_*', 'ticket_')).toBe(true);
    expect(matchToolPattern('ticket_*', 'log_read')).toBe(false);
    expect(matchToolPattern('read_logs', 'read_logs')).toBe(true);
    expect(matchToolPattern('read_logs', 'read_logs_extra')).toBe(false);
    expect(matchToolPattern('', 'read_logs')).toBe(false);
    expect(matchToolPattern('read_logs', '')).toBe(false);
  });

  it('evaluates all argument condition operators and blocks prototype chain paths', () => {
    const args = {
      service: 'billing-api',
      amount: 100,
      target: { env: 'prod' },
      tenantId: 'tenant-a',
      actor: 'alice',
      flag: true,
    };

    expect(evaluateArgCondition(args, { path: 'target.env', op: 'eq', value: 'prod' }, tenantAPrincipal)).toBe(true);
    expect(evaluateArgCondition(args, { path: 'target.env', op: 'eq', value: 'dev' }, tenantAPrincipal)).toBe(false);
    expect(evaluateArgCondition(args, { path: 'target.env', op: 'neq', value: 'dev' }, tenantAPrincipal)).toBe(true);
    expect(evaluateArgCondition(args, { path: 'target.env', op: 'neq', value: 'prod' }, tenantAPrincipal)).toBe(false);
    expect(evaluateArgCondition(args, { path: 'target.env', op: 'in', value: ['staging', 'prod'] }, tenantAPrincipal)).toBe(true);
    expect(evaluateArgCondition(args, { path: 'target.env', op: 'in', value: ['dev', 'qa'] }, tenantAPrincipal)).toBe(false);
    expect(evaluateArgCondition(args, { path: 'target.env', op: 'not_in', value: ['dev', 'qa'] }, tenantAPrincipal)).toBe(true);
    expect(evaluateArgCondition(args, { path: 'target.env', op: 'not_in', value: ['prod'] }, tenantAPrincipal)).toBe(false);
    expect(evaluateArgCondition(args, { path: 'service', op: 'starts_with', value: 'billing-' }, tenantAPrincipal)).toBe(true);
    expect(evaluateArgCondition(args, { path: 'service', op: 'starts_with', value: 'auth-' }, tenantAPrincipal)).toBe(false);
    expect(evaluateArgCondition(args, { path: 'amount', op: 'lte', value: 100 }, tenantAPrincipal)).toBe(true);
    expect(evaluateArgCondition(args, { path: 'amount', op: 'lte', value: 99 }, tenantAPrincipal)).toBe(false);
    expect(evaluateArgCondition(args, { path: 'amount', op: 'gte', value: 100 }, tenantAPrincipal)).toBe(true);
    expect(evaluateArgCondition(args, { path: 'amount', op: 'gte', value: 101 }, tenantAPrincipal)).toBe(false);
    expect(evaluateArgCondition({ amount: Number.NaN }, { path: 'amount', op: 'lte', value: 100 }, tenantAPrincipal)).toBe(false);
    expect(evaluateArgCondition(args, { path: 'tenantId', op: 'eq_principal_tenant' }, tenantAPrincipal)).toBe(true);
    expect(evaluateArgCondition({ tenantId: 'tenant-b' }, { path: 'tenantId', op: 'eq_principal_tenant' }, tenantAPrincipal)).toBe(false);
    expect(evaluateArgCondition(args, { path: 'actor', op: 'eq_principal_subject' }, tenantAPrincipal)).toBe(true);
    expect(evaluateArgCondition({ actor: 'mallory' }, { path: 'actor', op: 'eq_principal_subject' }, tenantAPrincipal)).toBe(false);

    // Non-own and prototype-chain paths must always return false
    expect(evaluateArgCondition(args, { path: '__proto__.polluted', op: 'eq', value: true }, tenantAPrincipal)).toBe(false);
    expect(evaluateArgCondition(args, { path: 'constructor.name', op: 'eq', value: 'Object' }, tenantAPrincipal)).toBe(false);
    expect(evaluateArgCondition(args, { path: 'target.prototype', op: 'neq', value: 'x' }, tenantAPrincipal)).toBe(false);
    expect(evaluateArgCondition(args, { path: 'toString', op: 'neq', value: 'x' }, tenantAPrincipal)).toBe(false);
    expect(evaluateArgCondition(args, { path: 'missing.field', op: 'neq', value: 'prod' }, tenantAPrincipal)).toBe(false);
    expect(evaluateArgCondition(args, { path: '', op: 'eq', value: 'x' }, tenantAPrincipal)).toBe(false);
    expect(evaluateArgCondition(null, { path: 'tenantId', op: 'eq_principal_tenant' }, tenantAPrincipal)).toBe(false);
    const nullProtoArgs = Object.assign(Object.create(null) as Record<string, unknown>, { tenantId: 'tenant-a' });
    expect(evaluateArgCondition(nullProtoArgs, { path: 'tenantId', op: 'eq_principal_tenant' }, tenantAPrincipal)).toBe(true);
    expect(evaluateArgCondition(args, { path: 'flag', op: 'eq', value: true }, tenantAPrincipal)).toBe(true);
  });
});

describe('Module 8 AC-1: DefaultToolPolicyEngine', () => {
  it('enforces default-deny with exact reason string when no rule matches', async () => {
    const engine = new DefaultToolPolicyEngine([]);
    const res = await engine.authorizeToolCall({
      runId: 'r1',
      step: 1,
      toolCallId: 'tc1',
      toolName: 'delete_db',
      args: { secret: 'TOP_SECRET_VALUE' },
      principal: tenantAPrincipal,
    });
    expect(res).toEqual({
      decision: 'deny',
      reason: 'No matching allow policy for tool "delete_db" (default deny)',
    });
    expect(res.reason).not.toContain('TOP_SECRET_VALUE');
  });

  it('ignores disabled rules and rules belonging to another tenant', async () => {
    const engine = new DefaultToolPolicyEngine([
      makeRule({ policyId: 'other-tenant', tenantId: 'tenant-b', effect: 'allow', priority: 100 }),
      makeRule({ policyId: 'disabled-allow', tenantId: 'tenant-a', effect: 'allow', priority: 100, enabled: false }),
    ]);
    const res = await engine.authorizeToolCall({
      runId: 'r1',
      step: 1,
      toolCallId: 'tc1',
      toolName: 'read_logs',
      args: {},
      principal: tenantAPrincipal,
    });
    expect(res.decision).toBe('deny');
    expect(res.matchedPolicyId).toBeUndefined();
    expect(res.reason).toBe('No matching allow policy for tool "read_logs" (default deny)');
  });

  it('enforces explicit-deny-overrides and require_approval precedence with priority DESC, policyId ASC tie-breaking', async () => {
    const engine = new DefaultToolPolicyEngine([
      makeRule({ policyId: 'allow-high', effect: 'allow', priority: 999, toolPatterns: ['ticket_*'] }),
      makeRule({ policyId: 'approval-mid', effect: 'require_approval', priority: 50, toolPatterns: ['ticket_*'] }),
      makeRule({ policyId: 'deny-z', effect: 'deny', priority: 1, toolPatterns: ['ticket_delete'] }),
      makeRule({ policyId: 'deny-a', effect: 'deny', priority: 1, toolPatterns: ['ticket_delete'] }),
    ]);

    const denied = await engine.authorizeToolCall({
      runId: 'r1',
      step: 1,
      toolCallId: 'tc1',
      toolName: 'ticket_delete',
      args: { token: 'SENSITIVE_TOKEN_123' },
      principal: tenantAPrincipal,
    });
    expect(denied.decision).toBe('deny');
    expect(denied.matchedPolicyId).toBe('deny-a');
    expect(denied.reason).not.toContain('SENSITIVE_TOKEN_123');

    const approval = await engine.authorizeToolCall({
      runId: 'r1',
      step: 1,
      toolCallId: 'tc2',
      toolName: 'ticket_create',
      args: {},
      principal: tenantAPrincipal,
    });
    expect(approval.decision).toBe('require_approval');
    expect(approval.matchedPolicyId).toBe('approval-mid');
  });

  it('applies AND semantics across roles, subjects, toolPatterns, and argConditions', async () => {
    const engine = new DefaultToolPolicyEngine([
      makeRule({
        policyId: 'allow-scoped',
        effect: 'allow',
        roles: ['operator'],
        subjects: ['alice'],
        toolPatterns: ['write_*'],
        argConditions: [
          { path: 'tenantId', op: 'eq_principal_tenant' },
          { path: 'env', op: 'in', value: ['dev', 'staging'] },
        ],
      }),
    ]);

    const ok = await engine.authorizeToolCall({
      runId: 'r1',
      step: 1,
      toolCallId: 'tc1',
      toolName: 'write_config',
      args: { tenantId: 'tenant-a', env: 'staging' },
      principal: tenantAPrincipal,
    });
    expect(ok.decision).toBe('allow');
    expect(ok.matchedPolicyId).toBe('allow-scoped');

    const forgedTenant = await engine.authorizeToolCall({
      runId: 'r1',
      step: 1,
      toolCallId: 'tc2',
      toolName: 'write_config',
      args: { tenantId: 'tenant-b', env: 'staging' },
      principal: tenantAPrincipal,
    });
    expect(forgedTenant.decision).toBe('deny');

    const wrongSubject = await engine.authorizeToolCall({
      runId: 'r1',
      step: 1,
      toolCallId: 'tc3',
      toolName: 'write_config',
      args: { tenantId: 'tenant-a', env: 'staging' },
      principal: { ...tenantAPrincipal, subjectId: 'bob' },
    });
    expect(wrongSubject.decision).toBe('deny');
  });

  it('propagates policy loader errors instead of failing open', async () => {
    const engine = new DefaultToolPolicyEngine(async () => {
      throw new Error('policy db unreachable');
    });
    await expect(
      engine.authorizeToolCall({
        runId: 'r1',
        step: 1,
        toolCallId: 'tc1',
        toolName: 'read_logs',
        args: {},
        principal: tenantAPrincipal,
      }),
    ).rejects.toThrow('policy db unreachable');
  });
});

describe('Module 8 AC-1: runAgentLoop FGA gate integration', () => {
  it('fails fast with exact message when toolPolicyEngine is provided without principal', async () => {
    await expect(
      runAgentLoop({
        model: new ScriptedMockModel([]),
        tools: [],
        userPrompt: 'hello',
        budget: { maxSteps: 2, maxTotalTokens: 500, maxRepeatedToolCalls: 2 },
        toolPolicyEngine: new DefaultToolPolicyEngine([]),
      }),
    ).rejects.toThrow('runAgentLoop requires "principal" when "toolPolicyEngine" is provided');
  });

  it('hard-stops with authorization_denied on FGA deny (0 approvals, 0 sandbox, 0 executions, no model feedback)', async () => {
    const approvalPredicate = vi.fn(() => true);
    const executeSpy = vi.fn(() => ({ ok: true }));
    const sandboxExecuteSpy = vi.fn();
    const sandboxBackend: ToolSandboxBackend = {
      name: 'mock-sandbox',
      execute: sandboxExecuteSpy,
    };

    const dangerTool = defineTool({
      name: 'danger_exec',
      description: 'dangerous tool',
      inputSchema: z.object({ tenantId: z.string(), secret: z.string() }),
      requiresApproval: approvalPredicate,
      sandbox: {
        policy: { timeoutMs: 1000 },
        entrypoint: { kind: 'script', code: 'export default () => ({});' },
      },
      execute: executeSpy,
    });

    const events: LoopProgressEvent[] = [];
    const audits: ToolAuthorizationAuditInput[] = [];
    const model = new ScriptedMockModel([
      {
        finishReason: 'tool_calls',
        toolCalls: [
          {
            id: 'c_deny',
            name: 'danger_exec',
            arguments: { tenantId: 'tenant-b', secret: 'SUPER_SECRET' },
          },
        ],
        usage: usage(100),
      },
    ]);

    const outcome = await runAgentLoop({
      runId: 'run_fga_deny',
      model,
      tools: [dangerTool],
      userPrompt: 'run danger',
      budget: { maxSteps: 4, maxTotalTokens: 2000, maxRepeatedToolCalls: 2 },
      principal: tenantAPrincipal,
      toolPolicyEngine: new DefaultToolPolicyEngine([
        makeRule({
          policyId: 'allow-own-tenant',
          effect: 'allow',
          toolPatterns: ['danger_exec'],
          argConditions: [{ path: 'tenantId', op: 'eq_principal_tenant' }],
        }),
      ]),
      sandboxBackend,
      onEvent: e => {
        events.push(e);
      },
      onAuthzAudit: a => {
        audits.push(a);
      },
    });

    expect(outcome.status).toBe('stopped');
    if (outcome.status === 'stopped') {
      expect(outcome.stopReason).toBe('authorization_denied');
      expect(outcome.reasonDetail).toBe('No matching allow policy for tool "danger_exec" (default deny)');
    }
    expect(approvalPredicate).not.toHaveBeenCalled();
    expect(sandboxExecuteSpy).not.toHaveBeenCalled();
    expect(executeSpy).not.toHaveBeenCalled();
    expect(model.recordedCalls).toHaveLength(1);
    expect(events).toEqual([
      { type: 'step_started', step: 1 },
      {
        type: 'llm_finished',
        step: 1,
        finishReason: 'tool_calls',
        toolCallCount: 1,
        totalTokens: 100,
      },
      {
        type: 'tool_authorization',
        step: 1,
        toolCallId: 'c_deny',
        toolName: 'danger_exec',
        tenantId: 'tenant-a',
        subjectId: 'alice',
        decision: 'deny',
        reason: 'No matching allow policy for tool "danger_exec" (default deny)',
      },
    ]);
    expect(audits).toEqual([
      {
        runId: 'run_fga_deny',
        tenantId: 'tenant-a',
        step: 1,
        toolCallId: 'c_deny',
        toolName: 'danger_exec',
        subjectId: 'alice',
        roles: ['operator'],
        decision: 'deny',
        reason: 'No matching allow policy for tool "danger_exec" (default deny)',
      },
    ]);
    expect(JSON.stringify(events)).not.toContain('SUPER_SECRET');
    expect(JSON.stringify(audits)).not.toContain('SUPER_SECRET');
  });

  it('suspends on FGA require_approval, re-checks FGA on approved resume, and hard-stops if newly denied', async () => {
    const executeSpy = vi.fn(() => ({ applied: true }));
    const sandboxExecuteSpy = vi.fn();
    const sandboxBackend: ToolSandboxBackend = {
      name: 'mock-sandbox',
      execute: sandboxExecuteSpy,
    };
    const gatedTool = defineTool({
      name: 'deploy_service',
      description: 'deploy',
      inputSchema: z.object({ service: z.string() }),
      sandbox: {
        policy: { timeoutMs: 1000 },
        entrypoint: { kind: 'script', code: 'export default () => ({});' },
      },
      execute: executeSpy,
    });

    let currentRules: ToolPolicyRule[] = [
      makeRule({
        policyId: 'pol-approve',
        effect: 'require_approval',
        toolPatterns: ['deploy_service'],
      }),
    ];
    const engine = new DefaultToolPolicyEngine(async () => currentRules);
    const recorder = new InMemoryCheckpointRecorder();
    const audits: ToolAuthorizationAuditInput[] = [];

    const firstOutcome = await runAgentLoop({
      runId: 'run_fga_recheck',
      model: new ScriptedMockModel([
        {
          finishReason: 'tool_calls',
          toolCalls: [{ id: 'c_dep', name: 'deploy_service', arguments: { service: 'api' } }],
          usage: usage(100),
        },
      ]),
      tools: [gatedTool],
      userPrompt: 'deploy api',
      budget: { maxSteps: 4, maxTotalTokens: 2000, maxRepeatedToolCalls: 2 },
      principal: tenantAPrincipal,
      toolPolicyEngine: engine,
      sandboxBackend,
      onCheckpoint: recorder.record,
      onAuthzAudit: a => {
        audits.push(a);
      },
    });

    expect(firstOutcome.status).toBe('suspended');
    expect(sandboxExecuteSpy).not.toHaveBeenCalled();
    expect(executeSpy).not.toHaveBeenCalled();
    expect(audits).toHaveLength(1);
    expect(audits[0]?.decision).toBe('require_approval');

    currentRules = [
      ...currentRules,
      makeRule({
        policyId: 'pol-emergency-deny',
        effect: 'deny',
        toolPatterns: ['deploy_service'],
      }),
    ];

    const resumedDenied = await runAgentLoop({
      runId: 'run_fga_recheck',
      model: new ScriptedMockModel([]),
      tools: [gatedTool],
      userPrompt: 'deploy api',
      budget: { maxSteps: 4, maxTotalTokens: 2000, maxRepeatedToolCalls: 2 },
      principal: tenantAPrincipal,
      toolPolicyEngine: engine,
      sandboxBackend,
      initialState: {
        ...recorder.toInitialState(),
        approvalResolution: {
          approvalId: 'apr_1',
          toolCallId: 'c_dep',
          decision: 'approved',
          decidedBy: 'approver-1',
        },
      },
      onCheckpoint: recorder.record,
      onAuthzAudit: a => {
        audits.push(a);
      },
    });

    expect(resumedDenied.status).toBe('stopped');
    if (resumedDenied.status === 'stopped') {
      expect(resumedDenied.stopReason).toBe('authorization_denied');
      expect(resumedDenied.reasonDetail).toContain('pol-emergency-deny');
    }
    expect(sandboxExecuteSpy).not.toHaveBeenCalled();
    expect(executeSpy).not.toHaveBeenCalled();
    expect(audits).toHaveLength(2);
    expect(audits[1]?.decision).toBe('deny');
    expect(audits[1]?.matchedPolicyId).toBe('pol-emergency-deny');
  });

  it('proceeds on approved resume when FGA still returns require_approval and injects principal into ToolExecutionContext', async () => {
    let seenPrincipal: AuthPrincipal | undefined;
    const gatedTool = defineTool({
      name: 'approve_me',
      description: 'requires FGA approval',
      inputSchema: z.object({ action: z.string() }),
      execute: (_args, ctx) => {
        seenPrincipal = ctx.principal;
        return { ok: true };
      },
    });

    const engine = new DefaultToolPolicyEngine([
      makeRule({
        policyId: 'pol-req',
        effect: 'require_approval',
        toolPatterns: ['approve_me'],
      }),
    ]);
    const recorder = new InMemoryCheckpointRecorder();

    const first = await runAgentLoop({
      runId: 'run_fga_resume_ok',
      model: new ScriptedMockModel([
        {
          finishReason: 'tool_calls',
          toolCalls: [{ id: 'c_app', name: 'approve_me', arguments: { action: 'go' } }],
          usage: usage(80),
        },
      ]),
      tools: [gatedTool],
      userPrompt: 'go',
      budget: { maxSteps: 4, maxTotalTokens: 2000, maxRepeatedToolCalls: 2 },
      principal: tenantAPrincipal,
      toolPolicyEngine: engine,
      onCheckpoint: recorder.record,
    });
    expect(first.status).toBe('suspended');

    const second = await runAgentLoop({
      runId: 'run_fga_resume_ok',
      model: new ScriptedMockModel([
        {
          finishReason: 'stop',
          text: JSON.stringify({
            rootCause: 'approved and executed',
            evidence: [],
            missingEvidenceReason: 'no log lines',
          }),
          usage: usage(60),
        },
      ]),
      tools: [gatedTool],
      userPrompt: 'go',
      budget: { maxSteps: 4, maxTotalTokens: 2000, maxRepeatedToolCalls: 2 },
      principal: tenantAPrincipal,
      toolPolicyEngine: engine,
      initialState: {
        ...recorder.toInitialState(),
        approvalResolution: {
          approvalId: 'apr_ok',
          toolCallId: 'c_app',
          decision: 'approved',
        },
      },
      onCheckpoint: recorder.record,
    });

    expect(second.status).toBe('completed');
    expect(seenPrincipal).toEqual(tenantAPrincipal);
  });

  it('keeps invalid args validation ahead of FGA gate', async () => {
    const engineSpy = vi.fn(async () => ({ decision: 'deny' as const, reason: 'denied' }));
    const tool = defineTool({
      name: 'typed_tool',
      description: 'typed',
      inputSchema: z.object({ count: z.number().int().min(1) }),
      execute: () => ({ ok: true }),
    });

    const outcome = await runAgentLoop({
      model: new ScriptedMockModel([
        {
          finishReason: 'tool_calls',
          toolCalls: [{ id: 'c_bad', name: 'typed_tool', arguments: { count: -1 } }],
          usage: usage(50),
        },
        {
          finishReason: 'stop',
          text: JSON.stringify({
            rootCause: 'bad args',
            evidence: [],
            missingEvidenceReason: 'invalid args',
          }),
          usage: usage(50),
        },
      ]),
      tools: [tool],
      userPrompt: 'run',
      budget: { maxSteps: 4, maxTotalTokens: 2000, maxRepeatedToolCalls: 2 },
      principal: tenantAPrincipal,
      toolPolicyEngine: { authorizeToolCall: engineSpy },
    });

    expect(outcome.status).toBe('completed');
    expect(engineSpy).not.toHaveBeenCalled();
  });
});
