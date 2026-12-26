export const DEFAULT_TENANT_ID = 'default';

export type RbacRole =
  | 'platform_admin'
  | 'tenant_admin'
  | 'operator'
  | 'approver'
  | 'viewer';

export const ALL_RBAC_ROLES: readonly RbacRole[] = [
  'platform_admin',
  'tenant_admin',
  'operator',
  'approver',
  'viewer',
];

const RBAC_ROLE_SET: ReadonlySet<string> = new Set(ALL_RBAC_ROLES);
const FORBIDDEN_PATH_SEGMENTS: ReadonlySet<string> = new Set([
  '__proto__',
  'constructor',
  'prototype',
]);

export interface AuthPrincipal {
  tenantId: string;
  subjectId: string;
  roles: readonly RbacRole[];
  attributes?: Readonly<Record<string, string | number | boolean>>;
  /** 脱敏凭证标识（如 keyId 或 JWT jti），绝不包含明文密钥或签名串 */
  credentialId?: string;
}

export type PolicyEffect = 'allow' | 'deny' | 'require_approval';

export type ArgConditionOp =
  | 'eq'
  | 'neq'
  | 'in'
  | 'not_in'
  | 'starts_with'
  | 'lte'
  | 'gte'
  | 'eq_principal_tenant'
  | 'eq_principal_subject';

export interface PolicyArgCondition {
  /** 点分路径访问校验后参数（如 "service"、"target.env"、"tenantId"）；禁止 __proto__/constructor/prototype */
  path: string;
  op: ArgConditionOp;
  value?: string | number | boolean | readonly (string | number | boolean)[];
}

export interface ToolPolicyRule {
  policyId: string;
  tenantId: string;
  name: string;
  effect: PolicyEffect;
  priority: number;
  roles?: readonly RbacRole[];
  subjects?: readonly string[];
  /** 精确名（"read_logs"）、前缀通配（"ticket_*"）或全局通配（"*"） */
  toolPatterns: readonly string[];
  /** AND 语义：所有条件必须全部成立 */
  argConditions?: readonly PolicyArgCondition[];
  enabled: boolean;
}

export interface ToolAuthorizationRequest {
  runId: string;
  step: number;
  toolCallId: string;
  toolName: string;
  args: unknown;
  principal: AuthPrincipal;
}

export interface ToolAuthorizationResult {
  decision: PolicyEffect;
  matchedPolicyId?: string;
  /** 脱敏决策说明（严禁包含原始敏感参数值） */
  reason: string;
}

export interface ToolAuthorizationAuditInput {
  runId: string;
  tenantId: string;
  step: number;
  toolCallId: string;
  toolName: string;
  subjectId: string;
  roles: readonly RbacRole[];
  decision: PolicyEffect;
  matchedPolicyId?: string;
  reason: string;
}

export interface ToolPolicyEngine {
  authorizeToolCall(req: ToolAuthorizationRequest): Promise<ToolAuthorizationResult>;
}

export function isValidRbacRole(value: unknown): value is RbacRole {
  return typeof value === 'string' && RBAC_ROLE_SET.has(value);
}

export function matchToolPattern(pattern: string, toolName: string): boolean {
  if (pattern === '*') {
    return true;
  }
  if (pattern.length === 0 || toolName.length === 0) {
    return false;
  }
  if (pattern.endsWith('*')) {
    return toolName.startsWith(pattern.slice(0, -1));
  }
  return pattern === toolName;
}

function isScalar(value: unknown): value is string | number | boolean {
  return typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean';
}

function readSafeOwnPath(
  root: unknown,
  rawPath: string,
): { found: true; value: unknown } | { found: false } {
  if (rawPath.length === 0) {
    return { found: false };
  }
  const segments = rawPath.split('.');
  let current: unknown = root;
  for (const segment of segments) {
    if (segment.length === 0 || FORBIDDEN_PATH_SEGMENTS.has(segment)) {
      return { found: false };
    }
    if (current === null || typeof current !== 'object') {
      return { found: false };
    }
    if (!Object.prototype.hasOwnProperty.call(current, segment)) {
      return { found: false };
    }
    current = (current as Record<string, unknown>)[segment];
  }
  return { found: true, value: current };
}

export function evaluateArgCondition(
  args: unknown,
  condition: PolicyArgCondition,
  principal: AuthPrincipal,
): boolean {
  const extracted = readSafeOwnPath(args, condition.path);
  if (!extracted.found) {
    return false;
  }
  const val = extracted.value;

  switch (condition.op) {
    case 'eq':
      return condition.value !== undefined && !Array.isArray(condition.value) && val === condition.value;
    case 'neq':
      return (
        condition.value !== undefined &&
        !Array.isArray(condition.value) &&
        isScalar(val) &&
        val !== condition.value
      );
    case 'in':
      return Array.isArray(condition.value) && isScalar(val) && condition.value.includes(val);
    case 'not_in':
      return Array.isArray(condition.value) && isScalar(val) && !condition.value.includes(val);
    case 'starts_with':
      return typeof val === 'string' && typeof condition.value === 'string' && val.startsWith(condition.value);
    case 'lte':
      return (
        typeof val === 'number' &&
        Number.isFinite(val) &&
        typeof condition.value === 'number' &&
        Number.isFinite(condition.value) &&
        val <= condition.value
      );
    case 'gte':
      return (
        typeof val === 'number' &&
        Number.isFinite(val) &&
        typeof condition.value === 'number' &&
        Number.isFinite(condition.value) &&
        val >= condition.value
      );
    case 'eq_principal_tenant':
      return typeof val === 'string' && val === principal.tenantId;
    case 'eq_principal_subject':
      return typeof val === 'string' && val === principal.subjectId;
    default:
      return false;
  }
}

function compareRules(a: ToolPolicyRule, b: ToolPolicyRule): number {
  if (a.priority !== b.priority) {
    return b.priority - a.priority;
  }
  if (a.policyId < b.policyId) return -1;
  if (a.policyId > b.policyId) return 1;
  return 0;
}

function matchesRule(rule: ToolPolicyRule, req: ToolAuthorizationRequest): boolean {
  if (!rule.enabled || rule.tenantId !== req.principal.tenantId) {
    return false;
  }
  if (rule.roles && rule.roles.length > 0) {
    const hasRole = rule.roles.some(role => req.principal.roles.includes(role));
    if (!hasRole) return false;
  }
  if (rule.subjects && rule.subjects.length > 0) {
    if (!rule.subjects.includes(req.principal.subjectId)) return false;
  }
  if (!rule.toolPatterns.some(pattern => matchToolPattern(pattern, req.toolName))) {
    return false;
  }
  if (rule.argConditions && rule.argConditions.length > 0) {
    if (!rule.argConditions.every(cond => evaluateArgCondition(req.args, cond, req.principal))) {
      return false;
    }
  }
  return true;
}

export class DefaultToolPolicyEngine implements ToolPolicyEngine {
  private readonly loadPolicies: (tenantId: string) => Promise<readonly ToolPolicyRule[]>;

  constructor(
    policiesOrLoader:
      | readonly ToolPolicyRule[]
      | ((tenantId: string) => Promise<readonly ToolPolicyRule[]>),
  ) {
    if (typeof policiesOrLoader === 'function') {
      this.loadPolicies = policiesOrLoader;
    } else {
      const snapshot = [...policiesOrLoader];
      this.loadPolicies = async () => snapshot;
    }
  }

  async authorizeToolCall(req: ToolAuthorizationRequest): Promise<ToolAuthorizationResult> {
    const rules = await this.loadPolicies(req.principal.tenantId);
    const denies: ToolPolicyRule[] = [];
    const approvals: ToolPolicyRule[] = [];
    const allows: ToolPolicyRule[] = [];

    for (const rule of rules) {
      if (!matchesRule(rule, req)) continue;
      if (rule.effect === 'deny') {
        denies.push(rule);
      } else if (rule.effect === 'require_approval') {
        approvals.push(rule);
      } else if (rule.effect === 'allow') {
        allows.push(rule);
      }
    }

    if (denies.length > 0) {
      const winner = denies.sort(compareRules)[0]!;
      return {
        decision: 'deny',
        matchedPolicyId: winner.policyId,
        reason: `Denied by policy "${winner.policyId}" (${winner.name}) for tool "${req.toolName}"`,
      };
    }
    if (approvals.length > 0) {
      const winner = approvals.sort(compareRules)[0]!;
      return {
        decision: 'require_approval',
        matchedPolicyId: winner.policyId,
        reason: `Approval required by policy "${winner.policyId}" (${winner.name}) for tool "${req.toolName}"`,
      };
    }
    if (allows.length > 0) {
      const winner = allows.sort(compareRules)[0]!;
      return {
        decision: 'allow',
        matchedPolicyId: winner.policyId,
        reason: `Allowed by policy "${winner.policyId}" (${winner.name}) for tool "${req.toolName}"`,
      };
    }
    return {
      decision: 'deny',
      reason: `No matching allow policy for tool "${req.toolName}" (default deny)`,
    };
  }
}

export async function runToolAuthorizationGate(params: {
  engine: ToolPolicyEngine;
  principal: AuthPrincipal;
  runId: string;
  step: number;
  toolCallId: string;
  toolName: string;
  args: unknown;
  emitEvent?: (event: {
    type: 'tool_authorization';
    step: number;
    toolCallId: string;
    toolName: string;
    tenantId: string;
    subjectId: string;
    decision: PolicyEffect;
    matchedPolicyId?: string;
    reason: string;
  }) => Promise<void> | void;
  onAuthzAudit?: (audit: ToolAuthorizationAuditInput) => Promise<void> | void;
}): Promise<ToolAuthorizationResult> {
  const result = await params.engine.authorizeToolCall({
    runId: params.runId,
    step: params.step,
    toolCallId: params.toolCallId,
    toolName: params.toolName,
    args: params.args,
    principal: params.principal,
  });

  const matchedField =
    result.matchedPolicyId !== undefined ? { matchedPolicyId: result.matchedPolicyId } : {};

  await params.emitEvent?.({
    type: 'tool_authorization',
    step: params.step,
    toolCallId: params.toolCallId,
    toolName: params.toolName,
    tenantId: params.principal.tenantId,
    subjectId: params.principal.subjectId,
    decision: result.decision,
    ...matchedField,
    reason: result.reason,
  });

  await params.onAuthzAudit?.({
    runId: params.runId,
    tenantId: params.principal.tenantId,
    step: params.step,
    toolCallId: params.toolCallId,
    toolName: params.toolName,
    subjectId: params.principal.subjectId,
    roles: [...params.principal.roles],
    decision: result.decision,
    ...matchedField,
    reason: result.reason,
  });

  return result;
}
