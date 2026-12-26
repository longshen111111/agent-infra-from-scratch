# PRD：模块 8 — 多租户隔离、鉴权/RBAC（FGA）与公平调度（Multi-Tenant Isolation, AuthN/RBAC/FGA & Fair Scheduling）

## 1. 背景与目标

当前 `agent-infra-from-scratch` 已完成模块 1–7（受控执行循环、异步 HTTP/SSE API、PostgreSQL 16 持久执行与副作用幂等、分布式多 Worker 调度与 Fencing 防脑裂、Human-in-the-Loop 人工审批挂起与恢复、跨平台 OS 子进程树工具沙箱、多轮会话 Thread / 同步与异步双轨 LLM 上下文压缩 / 长期记忆混合检索），基线提交为 `cdc528c`（79 个源码文件均 `<= 1000` 行，33 个测试文件全量通过，`node scripts/verify.mjs` 退出码 `0`）。

但截至模块 7，系统仍运行在“单租户、免鉴权、先来先服务（FIFO）”假设下，进入多团队 / 多客户共享集群部署时存在四类生产级风险：
1. **缺少强认证与 `tenant_id` 级联隔离**：任何调用方均可直接访问任意 `runId`、`approvalId`、`threadId`、`memoryId` 与 SSE 进度流；模块 7 引入的 `resourceId` 仅是逻辑分组键，不同租户若共用相同 `resourceId` 会发生记忆串库、幂等键冲突与跨租户 IDOR 越权；
2. **缺少统一 RBAC 与声明式细粒度工具策略（FGA / ABAC）**：模块 1 虽预留了 `FGADeniedError` 与 `stopReason: 'authorization_denied'`，但尚无声明式策略模型与租户级策略存储；无法按角色/主体/工具名/校验后参数条件（如强制参数 `tenantId === principal.tenantId` 防 Prompt Injection 跨租户写入）动态判定 `allow` / `deny` / `require_approval`，也缺乏审批恢复时的二次策略重检与脱敏鉴权审计；
3. **缺少多租户配额准入与吵闹邻居隔离**：单一租户爆发提交即可打满全部 Worker 并发槽位或压垮队列，导致其他租户任务长期无法被调度，且缺乏优先级上限保护与日 Token 预算治理；
4. **FIFO 调度存在优先级倒置与饿死隐患**：现有 `claimNextRun` 仅按 `ORDER BY created_at ASC` 抢单，既不支持租户内优先级调度，也缺乏按租户并发配额约束、加权公平份额（Weighted Fair Share）及等待时间老化防饿死（Aging）机制。

**本阶段目标**：在不破坏模块 1–7 既有架构、向后兼容全部 33 个既有测试文件与 `scripts/smoke-run.mjs` 的前提下，将 `@agent-infra/core` 与 `@agent-infra/api`（单机与分布式三模式）演进为**具备强租户隔离、零外网依赖双凭证认证、RBAC + 声明式 FGA 工具策略引擎、多租户配额与可证明防饿死公平调度**的多租户生产级 Agent Runtime：
- **认证（AuthN）、RBAC 与 `tenant_id` 全链路级联隔离**：引入显式 `AUTH_MODE=disabled | required`（默认 `disabled` 注入 `default` 租户上下文以保持旧调用方零回归；`required` 下严格 Fail-Closed 且缺密钥 Fail-Fast）；支持离线零依赖的 **API Key（库内仅存 SHA-256 哈希 + `timingSafeEqual` + 实时吊销）** 与 **HS256 Bearer Token（原生 `node:crypto` HMAC-SHA256，严禁 `alg: none`）**；5 级 RBAC 角色矩阵（`platform_admin` / `tenant_admin` / `operator` / `approver` / `viewer`）；全表补齐 `tenant_id` 强隔离，跨租户资源 ID 访问统一返回 `404`（防存在性枚举 IDOR），跨租户显式管理/提权操作返回 `403`；
- **声明式细粒度工具策略引擎（FGA / ABAC，`@agent-infra/core`）**：实现 `DefaultToolPolicyEngine`（默认拒绝 Default-Deny、显式拒绝优先 Explicit-Deny-Overrides、`require_approval` 与模块 5 HITL 无缝融合、支持参数路径条件含 `eq_principal_tenant` / `eq_principal_subject` 防原型链污染与 Prompt Injection）；`runAgentLoop` 在参数校验之后、审批与沙箱之前统一接入 FGA Gate，且 **HITL 批准恢复时强制重检 FGA 策略**；新增脱敏事件 `tool.authorization` 与受 `withFencedChildTransaction` 围栏保护的 `authz_audit_logs` 审计表；
- **多租户入口准入控制 + 集群级并发硬配额 + 防饿死公平调度**：
  - 入口准入在单事务租户锁内原子校验租户状态（`suspended` 拒单 `403`）、优先级上限（超 `maxPriority` 拒单 `403`）、排队深度（`maxQueuedRuns` -> `429`）、分钟级提交速率（`maxRunsPerMinute` -> `429`）与可选日 Token 预算（`dailyTokenQuota` -> `429`），跨多无状态 API 节点并发提交零超卖；
  - 执行调度将 `PgRunStore` 中已达 995 行的调度/租约/收割职责拆出至独立模块 `apps/api/src/db/pg-scheduler.ts`（同时为单机 `RunManager` 提供同等公平调度器），通过按租户事务级互斥锁保证 `activeInFlight < tenant.maxConcurrentRuns` 零并发超卖，并按统一公式 `effectiveScore = priority + agingBoost - fairSharePenalty * (activeInFlight / schedulingWeight)` 调度，兼顾优先级、加权公平份额与等待老化防饿死；终态/挂起/回收/释放租约时同事务 `pg_notify('run_available')` 秒级唤醒补位；
- **全链路兼容与三平台门禁**：PostgreSQL 幂等升级至 16 表 Schema，单机与分布式三模式全贯通，所有手写源码文件严格 `<= 1000` 行，三平台 `node scripts/verify.mjs` 退出码均为 `0`。

### 核心可度量目标值
- **100% 认证与跨租户零越权**：`AUTH_MODE=required` 下，缺凭证/错签名/`alg: none`/过期/已吊销凭证返回 `401` 率为 **100%**；缺少路由权限、普通 `tenant_admin` 越权修改他租户配置或试图签发 `platform_admin` 凭证返回 `403` 率为 **100%**；Tenant B 持合法高权凭证访问 Tenant A 的 `run` / `events` (SSE) / `cancel` / `approval` / `sandbox-executions` / `authz-audits` / `thread` / `memory` 全部返回 `404` 且 **0 字节**跨租户数据泄露；同 `resourceId` 在不同租户下记忆召回与 `(tenant_id, resource_id, idempotency_key)` 幂等去重 **0 串库**。
- **FGA 工具鉴权 100% Fail-Closed 与防绕过**：无匹配策略时 Default-Deny 拦截率 **100%**；同命中 `allow` 与 `deny` 时 Explicit-Deny 拦截率 **100%**；`eq_principal_tenant` 100% 拦截参数伪造他租户 `tenantId`；被 `deny` 拦截的工具审批单创建次数 **0**、沙箱启动次数 **0**、工具执行次数 **0**，且 Run 以 `stopReason='authorization_denied'` 硬中断（不回喂模型）；HITL 挂起期间被新增 `deny` 策略的工具在批准恢复后执行次数严格为 **0**；失租僵尸 Worker 写入 `authz_audit_logs` 100% 被 `withFencedChildTransaction` 拦截抛出 `LeaseLostError`（**0 脏写**）。
- **准入配额零穿透与执行并发零超卖**：多并发提交（含跨双无状态 API 节点）面对 `maxQueuedRuns` / `maxRunsPerMinute` / `dailyTokenQuota` 严格按配额放行 `202`、超额全部 `429`（**0 穿透、0 孤儿 Run**）；多 Worker 并发抢单下，任意时刻任意租户的活跃在途数严格 `<= maxConcurrentRuns`（**0 超卖**），且崩溃 `SIGKILL` 租约过期后不自锁，可被其他 Worker 正常接管。
- **公平份额与老化防饿死可证明**：噪声租户 A（`maxConcurrentRuns=1`）持续提交高优任务时，租户 B 任务仍立即抢到其余 Worker 槽位（**0 阻塞**）；低优任务（`priority=0`）在持续涌入高优任务（`priority=10`）场景下，等待达到阈值后老化分超越高优任务并被调度完成（**0 饿死**）；不同权重租户（如 `weight=2` vs `weight=1`）在共享空闲槽位下优先向加权负载率更低的一方倾斜。
- **零回归与三平台门禁**：模块 1–7 既有 33 个测试文件全量零回归，模块 8 验收测试（AC-1 ~ AC-6）全量通过，全部手写源码文件严格 `<= 1000` 行（重构拆分 `pg-run-store.ts` 至远低于 1000 行），Linux / macOS / Windows 三平台 `node scripts/verify.mjs` 退出码均为 `0`。

---

## 2. 范围界定

### 2.1 本期包含（In Scope）
1. **核心授权与 FGA 工具策略引擎（`@agent-infra/core`）**：
   - `packages/core/src/authorization.ts`：`DEFAULT_TENANT_ID`、`RbacRole`、`AuthPrincipal`、`PolicyEffect`、`ArgConditionOp`、`PolicyArgCondition`、`ToolPolicyRule`、`ToolAuthorizationRequest`、`ToolAuthorizationResult`、`ToolAuthorizationAuditInput`、`ToolPolicyEngine`、`DefaultToolPolicyEngine`（含路径安全提取与规则求值器）；
   - `packages/core/src/types.ts`、`packages/core/src/loop.ts`、`packages/core/src/index.ts`：`ToolExecutionContext` 扩展可选 `principal`；`LoopProgressEvent` 新增 `tool_authorization`；`RunAgentLoopParams` 接入 `principal`、`toolPolicyEngine`、`onAuthzAudit`，在参数校验后、审批与沙箱前（含 HITL 恢复重检）执行 FGA Gate。
2. **认证（AuthN）、RBAC 权限矩阵与公平调度评分器（`@agent-infra/api`）**：
   - `apps/api/src/auth.ts`：`AuthMode`、`Permission`、`ROLE_PERMISSIONS`、`hasPermission`、`Authenticator`、`signHs256Token` / `verifyHs256Token`、`hashApiKey`、`CompositeAuthenticator`、`extractAuthCredential`、默认单租户回退主体构建；
   - `apps/api/src/fair-scheduling.ts`：`TenantQuotaConfig`、`DEFAULT_TENANT_QUOTA`、`FairSchedulingPolicy`、`DEFAULT_FAIR_SCHEDULING_POLICY`、`computeEffectiveScheduleScore`、`TenantQuotaExceededError`、`TenantSuspendedError`、`PriorityLimitExceededError`；
   - `apps/api/src/loop-events.ts`、`apps/api/src/run-store.ts`：映射 `tool_authorization` -> `'tool.authorization'`；`RunRecord` 新增 `tenantId`、`priority`、`principal`；`RunStore` 查询与状态操作支持可选 `{ tenantId }` 隔离校验与入队准入配额。
3. **PostgreSQL 16 表 Schema、`pg-run-store.ts` 调度拆分与多租户持久层（`@agent-infra/api`）**：
   - `apps/api/src/db/schema.ts`：既有 5 表幂等增量加列与索引升级（`runs`、`threads`、`memory_items`、`run_approvals`、`sandbox_executions`），新增 4 张治理表（`tenants`、`tenant_api_keys`、`tool_policies`、`authz_audit_logs`）并更新 `truncateAllTables`；
   - `apps/api/src/db/pg-scheduler.ts`：从 `apps/api/src/db/pg-run-store.ts` 抽离 `claimNextRun`（升级为并发配额 + 优先级 + 权重 + 老化公平调度）、`renewLeases`、`releaseLease`、`reapExpiredRuns`，确保 `pg-run-store.ts` 显著瘦身至 `<= 750` 行；
   - `apps/api/src/tenant-store.ts` & `apps/api/src/db/pg-tenant-store.ts`：`TenantStore` 契约、`InMemoryTenantStore`、`PgTenantStore`（租户 CRUD/配额、API Key 哈希签发与实时吊销、FGA 工具策略 CRUD、单事务准入配额检查）；
   - `apps/api/src/authz-audit.ts` & `apps/api/src/db/pg-authz-audit-store.ts`：`AuthzAuditStore` 契约、`InMemoryAuthzAuditStore`、`PgAuthzAuditStore`（复用 `withFencedChildTransaction` 防僵尸 Worker 脏写）；
   - `apps/api/src/thread-store.ts` / `apps/api/src/db/pg-thread-store.ts`、`apps/api/src/memory-store.ts` / `apps/api/src/db/pg-memory-store.ts`、`apps/api/src/db/pg-approval-store.ts`、`apps/api/src/sandbox-audit.ts` / `apps/api/src/db/pg-sandbox-audit-store.ts`、`apps/api/src/context-assembly.ts`：全链路补齐 `tenantId` 隔离参数与默认 `'default'` 兼容。
4. **单机公平队列、分布式 Worker FGA 执行、HTTP 路由与 `main.ts` 三模式贯通**：
   - `apps/api/src/tenant-auth-routes.ts`、`apps/api/src/server.ts`、`apps/api/src/thread-memory-routes.ts`：统一认证/RBAC 守卫、跨租户隔离校验、新增 10 条租户/API Key/策略/鉴权审计路由、错误码 401/403/404/429 严格映射；
   - `apps/api/src/run-manager.ts`、`apps/api/src/distributed/distributed-run-manager.ts`、`apps/api/src/distributed/worker-executor.ts`、`apps/api/src/distributed/worker-runtime.ts`、`apps/api/src/main.ts`、`apps/api/src/index.ts`：单机与分布式全量贯通认证主体落盘、FGA 工具策略拦截、受围栏审计落盘、准入限流与公平调度（同时修复 `main.ts` 历史登记日志为 `16-table durable mode`）。
5. **全量单测与真实 PostgreSQL 16 多节点验收测试（AC-1 ~ AC-6）**。

### 2.2 本期不包含（Out of Scope）与演进边界说明
- **不依赖外部 IdP / OAuth2 / OIDC / KMS / Redis**：认证内置离线零依赖的 API Key（SHA-256）与 HS256 Bearer Token，配额与公平调度完全基于标准 PostgreSQL 16（与内存对等实现）保障三平台离线 CI 100% 真跑；未来接入 OIDC/JWKS 或 Redis 分布式令牌桶时，可直接实现 `Authenticator` 或扩展配额检查接口，上层执行引擎与路由零改动。
- **不启用 PostgreSQL Row-Level Security（RLS）替代应用层条件**：为保持 `InMemory*Store` 与 `Pg*Store` 行为 100% 对称、且避免连接池会话级 `SET LOCAL` 状态泄漏风险，本期通过显式参数化 `WHERE tenant_id = $tenantId` + 强外键与单测/跨租户渗透测试强制隔离；生产需要数据库级纵深防御时可在既有 `tenant_id` 列之上无缝叠加 PG RLS。
- **不含计费账单系统、前端管理控制台与 OpenTelemetry/Prometheus 指标导出**：可观测性指标与分布式链路追踪留待模块 9。
- **单文件行数治理约束**：将 `apps/api/src/db/pg-run-store.ts` 中的调度与租约方法抽离至 `apps/api/src/db/pg-scheduler.ts`；所有新增与修改后的源码文件必须严格 `<= 1000` 行。

---

## 3. 核心设计规格

### 3.1 `@agent-infra/core` 精确契约定义（`packages/core/src/authorization.ts`）

```ts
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

export class DefaultToolPolicyEngine implements ToolPolicyEngine {
  constructor(
    policiesOrLoader:
      | readonly ToolPolicyRule[]
      | ((tenantId: string) => Promise<readonly ToolPolicyRule[]>),
  );
  authorizeToolCall(req: ToolAuthorizationRequest): Promise<ToolAuthorizationResult>;
}

export function matchToolPattern(pattern: string, toolName: string): boolean;
export function evaluateArgCondition(
  args: unknown,
  condition: PolicyArgCondition,
  principal: AuthPrincipal,
): boolean;
export function isValidRbacRole(value: unknown): value is RbacRole;
```

- **核心循环类型与事件扩展**（`packages/core/src/types.ts`、`apps/api/src/run-store.ts`、`apps/api/src/loop-events.ts`）：
  - `ToolExecutionContext` 新增可选 `principal?: AuthPrincipal`；
  - `LoopProgressEvent` 新增：
    ```ts
    | {
        type: 'tool_authorization';
        step: number;
        toolCallId: string;
        toolName: string;
        tenantId: string;
        subjectId: string;
        decision: PolicyEffect;
        matchedPolicyId?: string;
        reason: string;
      }
    ```
  - `RunEventType` 新增 `'tool.authorization'`，`mapLoopEvent` 穷尽映射该事件（脱敏字段，严禁写入原始工具参数或凭证）。

### 3.2 FGA 策略求值规范与 `runAgentLoop` 集成

1. **策略求值铁律（`DefaultToolPolicyEngine`）**：
   - 仅评估 `rule.enabled === true && rule.tenantId === req.principal.tenantId` 的规则；
   - 匹配条件全部满足（AND）：`roles`（若非空则与主体角色有交集）、`subjects`（若非空则含 `principal.subjectId`）、`toolPatterns`（至少匹配一条）、`argConditions`（全部条件为 `true`）；
   - `evaluateArgCondition` 按 `.` 拆段提取参数值时，遇到 `__proto__`、`constructor`、`prototype` 或非自有属性（`!Object.prototype.hasOwnProperty.call(cur, seg)`）立即返回 `false`；
   - **裁决优先级（不可逆安全顺序）**：
     1. 命中任意 `effect === 'deny'` -> 按 `priority DESC, policyId ASC` 取首条返回 `{ decision: 'deny', matchedPolicyId, reason }`（**显式拒绝优先，不可被任何高优先级 `allow` 覆盖**）；
     2. 无 `deny` 且命中 `effect === 'require_approval'` -> 按 `priority DESC, policyId ASC` 取首条返回 `{ decision: 'require_approval', matchedPolicyId, reason }`；
     3. 无 `deny`/`require_approval` 且命中 `effect === 'allow'` -> 按 `priority DESC, policyId ASC` 取首条返回 `{ decision: 'allow', matchedPolicyId, reason }`；
     4. 无任何命中 -> 返回 `{ decision: 'deny', reason: 'No matching allow policy for tool "${toolName}" (default deny)' }`（**Default-Deny / Fail-Closed**）；
   - 策略加载器异常直接向上抛出（绝不静默放行）。

2. **`RunAgentLoopParams` 扩展与执行管线顺序**（`packages/core/src/loop.ts`）：
   - 新增可选字段：
     - `principal?: AuthPrincipal`
     - `toolPolicyEngine?: ToolPolicyEngine`
     - `onAuthzAudit?: (audit: ToolAuthorizationAuditInput) => Promise<void> | void`
   - **Fail-Fast 前置校验**：若传入 `toolPolicyEngine` 但未传入 `principal`，在循环开始前立即抛错（原文见 §3.5）；
   - **单次工具调用的不可绕过执行顺序**：
     1. 重复调用签名熔断检查（`maxRepeatedToolCalls`）；
     2. 若为 HITL `resolution?.decision === 'rejected'` -> 走既有拒绝回喂 `APPROVAL_REJECTED`（不执行工具）；
     3. `validateToolArguments`（存在性 + Nullish 归一化 + Zod 校验；非法参数直接回喂 `INVALID_ARGUMENTS`）；
     4. **FGA 工具策略闸门（若配置 `toolPolicyEngine`）**：
        - 调用 `toolPolicyEngine.authorizeToolCall({ runId, step, toolCallId, toolName, args: validation.data, principal })`；
        - 发射 `tool_authorization` 事件并调用 `onAuthzAudit`；
        - 若 `decision === 'deny'`：立即硬中断返回 `buildStoppedOutcome(state, 'authorization_denied', fgaResult.reason)`——**绝不创建审批单、绝不启动沙箱、绝不执行工具、绝不回喂拒绝原因给不可信模型**；
        - **HITL 恢复二次校验不变量**：当从 `resolution.decision === 'approved'` 恢复执行时，**必须再次执行本步骤**；若此时策略已变更为 `deny`，立即以 `authorization_denied` 硬中断（工具与沙箱执行次数为 `0`）；若策略返回 `require_approval` 且当前已有匹配该 `toolCallId` 的 `approved` 决议，则视为审批已满足继续执行；
     5. **HITL 审批闸门**：当 `!resolution` 时，计算 `effectiveRequiresApproval = (fgaResult?.decision === 'require_approval') || toolRequiresApproval`；若为 `true` 则挂起返回 `suspended`；
     6. **沙箱执行或进程内执行**：将 `principal` 注入 `ToolExecutionContext`；工具内部抛出的 `FGADeniedError` 继续沿用既有硬中断 `authorization_denied` 语义。

### 3.3 PostgreSQL 16 表 Schema、租户隔离存储与公平调度规范

1. **PostgreSQL 既有表幂等增量改造 + 新增 4 张治理表 DDL**（`apps/api/src/db/schema.ts`，同步更新 `truncateAllTables`）：
   ```sql
   -- 1. 既有业务表幂等增量补齐 tenant_id / priority / principal_json
   ALTER TABLE runs ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default';
   ALTER TABLE runs ADD COLUMN IF NOT EXISTS priority INTEGER NOT NULL DEFAULT 0;
   ALTER TABLE runs ADD COLUMN IF NOT EXISTS principal_json JSONB;

   CREATE INDEX IF NOT EXISTS idx_runs_tenant_status_created
     ON runs (tenant_id, status, created_at DESC);
   CREATE INDEX IF NOT EXISTS idx_runs_tenant_created
     ON runs (tenant_id, created_at DESC);
   CREATE INDEX IF NOT EXISTS idx_runs_claimable_fair
     ON runs (tenant_id, priority DESC, next_attempt_at ASC, created_at ASC)
     WHERE status = 'queued';

   ALTER TABLE run_approvals ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default';
   CREATE INDEX IF NOT EXISTS idx_run_approvals_tenant_run
     ON run_approvals (tenant_id, run_id, created_at ASC);

   ALTER TABLE sandbox_executions ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default';
   CREATE INDEX IF NOT EXISTS idx_sandbox_executions_tenant_run
     ON sandbox_executions (tenant_id, run_id, started_at ASC, seq_id ASC);

   ALTER TABLE threads ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default';
   CREATE INDEX IF NOT EXISTS idx_threads_tenant_resource_updated
     ON threads (tenant_id, resource_id, updated_at DESC);

   ALTER TABLE memory_items ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default';
   DROP INDEX IF EXISTS uq_memory_items_resource_idempotency;
   CREATE UNIQUE INDEX IF NOT EXISTS uq_memory_items_tenant_resource_idempotency
     ON memory_items (tenant_id, resource_id, idempotency_key)
     WHERE idempotency_key IS NOT NULL;
   CREATE INDEX IF NOT EXISTS idx_memory_items_tenant_resource_created
     ON memory_items (tenant_id, resource_id, created_at DESC, seq_id DESC);

   -- 2. 新增 4 张多租户与治理控制表（共 16 表）
   CREATE TABLE IF NOT EXISTS tenants (
     tenant_id           TEXT PRIMARY KEY,
     name                TEXT,
     status              TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'suspended')),
     max_concurrent_runs INTEGER NOT NULL DEFAULT 4 CHECK (max_concurrent_runs >= 1),
     max_queued_runs     INTEGER NOT NULL DEFAULT 100 CHECK (max_queued_runs >= 1),
     max_runs_per_minute INTEGER NOT NULL DEFAULT 60 CHECK (max_runs_per_minute >= 1),
     max_priority        INTEGER NOT NULL DEFAULT 10 CHECK (max_priority >= 0 AND max_priority <= 100),
     default_priority    INTEGER NOT NULL DEFAULT 0 CHECK (default_priority >= 0 AND default_priority <= 100),
     scheduling_weight   INTEGER NOT NULL DEFAULT 1 CHECK (scheduling_weight >= 1 AND scheduling_weight <= 100),
     daily_token_quota   BIGINT CHECK (daily_token_quota IS NULL OR daily_token_quota >= 1),
     created_at          TIMESTAMPTZ NOT NULL,
     updated_at          TIMESTAMPTZ NOT NULL
   );

   CREATE TABLE IF NOT EXISTS tenant_api_keys (
     key_id          TEXT PRIMARY KEY,
     tenant_id       TEXT NOT NULL REFERENCES tenants(tenant_id) ON DELETE CASCADE,
     key_prefix      TEXT NOT NULL,
     key_hash        TEXT NOT NULL UNIQUE,
     subject_id      TEXT NOT NULL,
     roles_json      JSONB NOT NULL,
     attributes_json JSONB NOT NULL DEFAULT '{}'::jsonb,
     status          TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'revoked')),
     expires_at      TIMESTAMPTZ,
     created_at      TIMESTAMPTZ NOT NULL,
     revoked_at      TIMESTAMPTZ
   );

   CREATE INDEX IF NOT EXISTS idx_tenant_api_keys_tenant_created
     ON tenant_api_keys (tenant_id, created_at DESC);

   CREATE TABLE IF NOT EXISTS tool_policies (
     policy_id           TEXT PRIMARY KEY,
     tenant_id           TEXT NOT NULL REFERENCES tenants(tenant_id) ON DELETE CASCADE,
     name                TEXT NOT NULL,
     effect              TEXT NOT NULL CHECK (effect IN ('allow', 'deny', 'require_approval')),
     priority            INTEGER NOT NULL DEFAULT 0,
     roles_json          JSONB,
     subjects_json       JSONB,
     tool_patterns_json  JSONB NOT NULL,
     arg_conditions_json JSONB,
     enabled             BOOLEAN NOT NULL DEFAULT TRUE,
     created_at          TIMESTAMPTZ NOT NULL,
     updated_at          TIMESTAMPTZ NOT NULL
   );

   CREATE INDEX IF NOT EXISTS idx_tool_policies_tenant_enabled
     ON tool_policies (tenant_id, enabled, priority DESC, policy_id ASC);

   CREATE TABLE IF NOT EXISTS authz_audit_logs (
     seq_id            BIGSERIAL NOT NULL,
     audit_id          TEXT PRIMARY KEY,
     tenant_id         TEXT NOT NULL,
     run_id            TEXT REFERENCES runs(run_id) ON DELETE CASCADE,
     step              INTEGER,
     tool_call_id      TEXT,
     subject_id        TEXT NOT NULL,
     roles_json        JSONB NOT NULL,
     action            TEXT NOT NULL,
     resource          TEXT NOT NULL,
     decision          TEXT NOT NULL CHECK (decision IN ('allow', 'deny', 'require_approval')),
     matched_policy_id TEXT,
     reason            TEXT NOT NULL,
     created_at        TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
   );

   CREATE INDEX IF NOT EXISTS idx_authz_audit_logs_run_order
     ON authz_audit_logs (tenant_id, run_id, created_at ASC, seq_id ASC);
   ```

2. **`TenantStore` 与 `AuthzAuditStore` 契约**（`apps/api/src/tenant-store.ts`、`apps/api/src/authz-audit.ts`）：
   ```ts
   export type TenantStatus = 'active' | 'suspended';

   export interface TenantQuotaConfig {
     maxConcurrentRuns: number;  // >= 1，默认 4
     maxQueuedRuns: number;      // >= 1，默认 100
     maxRunsPerMinute: number;   // >= 1，默认 60
     maxPriority: number;        // 0..100，默认 10
     defaultPriority: number;    // 0..100，默认 0
     schedulingWeight: number;   // 1..100，默认 1
     dailyTokenQuota?: number;   // >= 1 或 undefined（不限）
   }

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
     createTenant(input: {
       tenantId: string;
       name?: string;
       status?: TenantStatus;
     } & Partial<TenantQuotaConfig>): Promise<TenantRecord>;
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
     revokeApiKey(tenantId: string, keyId: string): Promise<{ apiKey: ApiKeyRecord; changed: boolean } | undefined>;
     createToolPolicy(input: Omit<ToolPolicyRule, 'policyId'> & { policyId?: string }): Promise<ToolPolicyRule>;
     listToolPolicies(tenantId: string, options?: { enabledOnly?: boolean }): Promise<ToolPolicyRule[]>;
     deleteToolPolicy(tenantId: string, policyId: string): Promise<boolean>;
   }

   export interface AuthzAuditRecord {
     auditId: string;
     tenantId: string;
     runId?: string;
     step?: number;
     toolCallId?: string;
     subjectId: string;
     roles: readonly RbacRole[];
     action: string;
     resource: string;
     decision: PolicyEffect;
     matchedPolicyId?: string;
     reason: string;
     createdAt: string;
   }

   export interface AuthzAuditStore {
     recordAuthzAudit(
       input: Omit<AuthzAuditRecord, 'auditId' | 'createdAt'>,
       fence?: RunFence,
     ): Promise<AuthzAuditRecord>;
     listAuthzAuditsByRun(runId: string, tenantId?: string): Promise<AuthzAuditRecord[]>;
   }
   ```
   - `PgAuthzAuditStore.recordAuthzAudit` 当提供 `fence` 时，必须在 `withFencedChildTransaction(pool, fence, input.runId, ...)` 中写入，拦截旧 `fencing_token` 抛出 `LeaseLostError`。

3. **入口准入控制与公平调度算法规范**（`apps/api/src/fair-scheduling.ts` & `apps/api/src/db/pg-scheduler.ts`）：
   - **入口准入（原子单事务防穿透）**：
     - 当 `RunStore.createRunWithEvent` 传入 `enforceTenantQuota: true`（或配置了 `tenantStore`）时，在写入 `runs` 的**同一短事务**内获取事务级租户锁 `pg_advisory_xact_lock(hashtext('tenant_quota'), hashtext($tenantId))`（内存版使用 per-tenant async mutex）：
       1. 查询租户配置（`'default'` 缺行时使用 `DEFAULT_TENANT_QUOTA`；非 `'default'` 缺行则抛 `TenantNotFoundError`）；
       2. 若 `tenant.status === 'suspended'` -> 抛 `TenantSuspendedError`（HTTP `403`）；
       3. 解析 `effectivePriority = input.priority ?? tenant.defaultPriority`；若 `effectivePriority > tenant.maxPriority` -> 抛 `PriorityLimitExceededError`（HTTP `403`）；
       4. 统计 `queuedCount = COUNT(*) WHERE tenant_id = $1 AND status = 'queued'`；若 `>= tenant.maxQueuedRuns` -> 抛 `TenantQuotaExceededError('max_queued_runs', limit, current)`（HTTP `429`）；
       5. 统计 `recentCount = COUNT(*) WHERE tenant_id = $1 AND created_at >= clock_timestamp() - interval '60 seconds'`；若 `>= tenant.maxRunsPerMinute` -> 抛 `TenantQuotaExceededError('max_runs_per_minute', limit, current)`（HTTP `429`）；
       6. 若 `tenant.dailyTokenQuota` 已配置：统计当日 `SUM((usage_json->>'totalTokens')::bigint)`；若 `>= tenant.dailyTokenQuota` -> 抛 `TenantQuotaExceededError('daily_token_quota', limit, current)`（HTTP `429`）；
       7. 全部通过后在同一事务内 `INSERT INTO runs` + `INSERT INTO run_events('run.queued')` + `pg_notify('run_available')`。
   - **公平调度评分与防饿死公式（单机内存调度器与 PG `pg-scheduler.ts` 严格同源）**：
     ```ts
     export interface FairSchedulingPolicy {
       /** 等待每满多少毫秒增加 1 点老化优先级（正整数，默认 30_000） */
       agingIntervalMs: number;
       /** 最大老化加分上限（正整数，默认 100） */
       maxAgingBoost: number;
       /** 单位加权负载（activeInFlight / schedulingWeight）对应的公平扣分（非负数，默认 10） */
       fairSharePenalty: number;
     }
     ```
     - **租户有效活跃并发数（`activeInFlight`）定义**：
       `status IN ('running', 'cancelling') AND (lease_owner IS NULL OR (lease_expires_at IS NOT NULL AND lease_expires_at >= clock_timestamp()))`
       （确保：正常在跑的单机与分布式任务计入活跃并发；遭 `SIGKILL` 租约过期或 `releaseLease` 待接管的任务不自锁配额；`waiting_approval` 挂起任务释放并发配额）。
     - **有效调度分**：
       - `waitMs = Math.max(0, nowMs - Math.max(createdAtMs, nextAttemptAtMs))`
       - `agingBoost = Math.min(maxAgingBoost, Math.floor(waitMs / agingIntervalMs))`
       - `effectiveScore = priority + agingBoost - fairSharePenalty * (activeInFlight / schedulingWeight)`
       - 排序键：`effectiveScore DESC, createdAt ASC, runId ASC`。
     - **PG 分布式并发抢单无超卖实现（`apps/api/src/db/pg-scheduler.ts`）**：
       1. 在 `claimNextRun` 单事务中，先查询候选租户列表（排除 `tenants.status = 'suspended'` 且过滤当前 `activeInFlight < maxConcurrentRuns`，按各租户内最高候选任务 `effectiveScore DESC, created_at ASC` 排序）；
       2. 按序对候选租户尝试 `pg_try_advisory_xact_lock(hashtext('tenant_claim'), hashtext(tenantId))`（若该租户正被另一 Worker 抢单则直接跳过看下一租户，实现跨租户无阻塞并发；若所有候选租户均被暂锁则对首选租户执行一次阻塞 `pg_advisory_xact_lock` 重试）；
       3. 持锁后再次核对 `activeInFlight < maxConcurrentRuns`（彻底消除并发超卖 TOCTOU 窗口），用 `FOR UPDATE SKIP LOCKED LIMIT 1` 抢占该租户内有效分最高的任务，更新 `status = 'running'`、`lease_owner`、`lease_expires_at`、`fencing_token = fencing_token + 1` 并写入 `run.started` / `run.resumed` 事件（payload 含 `tenantId`、`priority`、`effectiveScore`）；
       4. **槽位释放秒级唤醒**：在 `transitionRunWithEvent` 迁入终态、`suspendRunForApproval` 挂起、`reapExpiredRuns` 收割与 `releaseLease` 释放租约时，若同租户仍有 `status = 'queued'` 的待执行 Run，在**同一事务内**发送 `pg_notify('run_available', tenant_id)`，立刻唤醒空闲 Worker 补位。
     - **单机 `RunManager` 公平调度队列**：
       - `RunManagerOptions` 新增可选 `maxConcurrency?: number`、`tenantStore?: TenantStore`、`fairSchedulingPolicy?: Partial<FairSchedulingPolicy>`、`toolPolicyEngine?: ToolPolicyEngine`、`authzAuditStore?: AuthzAuditStore`；
       - 未配置 `maxConcurrency` 且未配置 `tenantStore` 时，完全保持模块 1–7 原有 `setImmediate` 立即派发行为（零回归）；
       - 配置 `maxConcurrency` 或 `tenantStore` 时，使用内置公平调度循环按 `effectiveScore` + 单租户 `maxConcurrentRuns` + 全局 `maxConcurrency` 挑选下一个 `queued` Run 启动，每次 Run 终态/挂起/取消释放槽位后立即触发下一轮派发。

### 3.4 AuthN / RBAC 矩阵、HTTP API 路由与 `main.ts` 三模式贯通

1. **RBAC 权限枚举与角色矩阵**（`apps/api/src/auth.ts`）：
   - `Permission`：
     - `runs:create`、`runs:read`、`runs:cancel`
     - `approvals:read`、`approvals:decide`
     - `threads:create`、`threads:read`、`threads:archive`
     - `memories:read`、`memories:write`、`memories:delete`
     - `tenants:manage`、`tenants:provision`
   - 角色权限映射：
     - `viewer`：`runs:read`, `approvals:read`, `threads:read`, `memories:read`
     - `approver`：`viewer` + `approvals:decide`
     - `operator`：`viewer` + `runs:create`, `runs:cancel`, `threads:create`, `threads:archive`, `memories:write`, `memories:delete`
     - `tenant_admin`：`operator` + `approvals:decide` + `tenants:manage`
     - `platform_admin`：`tenant_admin` + `tenants:provision`

2. **凭证提取与离线双方式校验**：
   - 支持 `X-API-Key: <rawKey>`、`Authorization: ApiKey <rawKey>`、`Authorization: Bearer <hs256Jwt>`（**严禁从 URL query 参数读取明文凭证**）；
   - HS256 JWT 必须严格校验：3 段 Base64URL 结构、Header JSON 中 `alg === 'HS256'`、HMAC-SHA256 签名通过 `crypto.timingSafeEqual` 验证、`exp`（数字秒时间戳）未过期（若含 `nbf` 须已生效）、Payload 包含非空字符串 `tenantId` 与 `sub` 及非空合法 `roles: RbacRole[]`；
   - `AUTH_MODE=required` 下，未提供凭证或校验失败一律返回 `401 Unauthorized`；`AUTH_MODE=disabled`（未配置 `authenticator`）默认构造 `{ tenantId: 'default', subjectId: 'system', roles: ['platform_admin'] }` 兼容既有行为。

3. **跨租户与防提权边界**：
   - 所有既有按 ID 访问的路由（`/runs/:id*`、`/approvals/:id*`、`/threads/:id*`、`/memories/:id`）以及列表/搜索路由（`/memories`、`/memories/search`）强制使用 `principal.tenantId` 过滤；属于其他租户的资源 ID 统一返回 `404 Not Found`；
   - `POST /approvals/:approvalId/decision` 在启用认证时，若 `body.decidedBy` 已提供且不等于 `principal.subjectId`，返回 `403 Forbidden`；未提供则自动绑定 `decidedBy = principal.subjectId`；
   - `PUT /tenants/:tenantId/quota` 仅允许 `tenants:provision`（防普通 `tenant_admin` 擅自调高配额或解锁 `suspended`）；
   - `POST /tenants/:tenantId/api-keys` 中，非 `tenants:provision` 调用方若在 `roles` 内包含 `platform_admin`，返回 `403 Forbidden`（防提权）；
   - `GET/POST/DELETE /tenants/:tenantId/...` 路由当 `tenantId !== principal.tenantId` 且调用方无 `tenants:provision` 时，返回 `403 Forbidden`。

4. **新增 HTTP API 路由清单**（`apps/api/src/tenant-auth-routes.ts` 挂载至 `apps/api/src/server.ts`）：
   - `CreateRunServerOptions` 新增可选 `authenticator?: Authenticator`、`tenantStore?: TenantStore`、`authzAuditStore?: AuthzAuditStore`。
   - 新增 10 条路由（未配置 `tenantStore` 时租户/策略/密钥路由返回 `501` 原文错误，见 §3.5）：
     1. `POST /tenants` -> `201 Created` `{ tenant }` / `400` / `401` / `403` / `409`
     2. `GET /tenants/:tenantId` -> `200 OK` `{ tenant }` / `401` / `403` / `404`
     3. `PUT /tenants/:tenantId/quota` -> `200 OK` `{ tenant }` / `400` / `401` / `403` / `404`
     4. `POST /tenants/:tenantId/api-keys` -> `201 Created` `{ apiKey, rawKey }` / `400` / `401` / `403` / `404`
     5. `GET /tenants/:tenantId/api-keys` -> `200 OK` `{ tenantId, apiKeys }` / `401` / `403` / `404`
     6. `POST /tenants/:tenantId/api-keys/:keyId/revoke` -> `200 OK` `{ apiKey, changed }` / `401` / `403` / `404`
     7. `POST /tenants/:tenantId/policies` -> `201 Created` `{ policy }` / `400` / `401` / `403` / `404`
     8. `GET /tenants/:tenantId/policies` -> `200 OK` `{ tenantId, policies }` / `401` / `403` / `404`
     9. `DELETE /tenants/:tenantId/policies/:policyId` -> `200 OK` `{ policyId, deleted: true }` / `401` / `403` / `404`
     10. `GET /runs/:id/authz-audits` -> `200 OK` `{ runId, audits }` / `401` / `403` / `404`
   - 既有 `CreateRunBodySchema` 新增可选 `priority: z.number().int().min(0).max(100).optional()`；`POST /runs` 与 `POST /threads/:threadId/runs` 在触发配额/停用/优先级超限时分别映射 `429` / `403`。

5. **`main.ts` 三模式贯通与环境变量校验**：
   - `validateRuntimeModeConfig(env)` 扩展解析并校验：
     - `AUTH_MODE`：仅允许 `'disabled'`（默认）或 `'required'`，非法值立即 Fail-Fast 抛错；
     - 当 `AUTH_MODE=required` 且 `MODE` 为 `single` 或 `api` 时，`AUTH_JWT_SECRET` 必须配置且去除首尾空白后长度 `>= 16`，否则立即 Fail-Fast 抛错（严禁内置默认密钥）；
     - 可选解析 `FAIR_SCHEDULING_AGING_INTERVAL_MS`、`FAIR_SCHEDULING_MAX_AGING_BOOST`、`FAIR_SCHEDULING_PENALTY` 与 `SINGLE_MAX_CONCURRENCY`。
   - `MODE=single`：按是否提供 `DATABASE_URL` 装配 `InMemoryTenantStore`/`PgTenantStore` 与 `InMemoryAuthzAuditStore`/`PgAuthzAuditStore`；`AUTH_MODE=required` 时装配 `CompositeAuthenticator` 与动态 `DefaultToolPolicyEngine`；同步将 PG 模式启动日志更正为 `16-table durable mode`；
   - `MODE=api`：装配 `PgTenantStore` + `PgAuthzAuditStore` +（当 `AUTH_MODE=required` 时）`CompositeAuthenticator`，接入 `DistributedRunManager` 与 `createRunServer`；
   - `MODE=worker`：装配 `PgTenantStore` + `PgAuthzAuditStore` + `PgRunStore`（内置 `PgScheduler` 公平调度）+（当 `AUTH_MODE=required` 时）动态 `DefaultToolPolicyEngine`，接入 `WorkerRuntime`。

### 3.5 用户可见文案原文清单（严格遵守 AGENTS 规则 7）

开发者在实现中涉及以下用户可见错误、日志或启动输出文案时，必须严格使用下列原文模板：
1. 未认证或凭证无效（`401`）：
   - 缺失凭证：`Authentication required: provide Authorization or X-API-Key header`
   - 凭证无效、过期或已吊销：`Invalid, expired, or revoked credentials`
2. 角色权限不足（`403`）：
   ``Permission "${permission}" is required for this operation``
3. 跨租户管理操作拒绝（`403`）：
   ``Access denied for tenant "${tenantId}"``
4. 禁止非平台管理员签发 `platform_admin` 凭证（`403`）：
   `Only platform_admin may issue API keys with the "platform_admin" role`
5. 审批人身份不匹配防伪造（`403`）：
   `decidedBy must match the authenticated subject`
6. 租户已停用（`403`）：
   ``Tenant "${tenantId}" is suspended and cannot accept new runs``
7. 请求优先级超出租户上限（`403`）：
   ``Requested priority ${priority} exceeds tenant "${tenantId}" maxPriority (${maxPriority})``
8. 租户配额超限（`429`）：
   - 排队深度超限：``Tenant "${tenantId}" exceeded max_queued_runs quota (${current}/${limit})``
   - 提交速率超限：``Tenant "${tenantId}" exceeded max_runs_per_minute quota (${current}/${limit})``
   - 日 Token 配额超限：``Tenant "${tenantId}" exceeded daily_token_quota (${current}/${limit})``
9. 租户 / 凭证 / 策略不存在或重复（`404` / `409`）：
   - 租户已存在（`409`）：``Tenant "${tenantId}" already exists``
   - 租户不存在（`404`）：``Tenant "${tenantId}" not found``
   - API Key 不存在（`404`）：``API key "${keyId}" not found``
   - 工具策略不存在（`404`）：``Tool policy "${policyId}" not found``
10. 未配置 `TenantStore`（`501`）：
    `Tenant store is not configured on this server`
11. FGA 策略引擎与循环配置错误原文：
    - `runAgentLoop` 传了 `toolPolicyEngine` 但缺 `principal`：
      `runAgentLoop requires "principal" when "toolPolicyEngine" is provided`
    - Default-Deny 原因：
      ``No matching allow policy for tool "${toolName}" (default deny)``
12. `main.ts` 配置校验错误与启动路由新增行：
    - 非法 `AUTH_MODE`：``Invalid AUTH_MODE="${rawAuthMode}". Expected one of: disabled, required``
    - `AUTH_MODE=required` 缺或过短 `AUTH_JWT_SECRET`：
      `AUTH_MODE=required requires AUTH_JWT_SECRET with at least 16 characters`
    - 启动路由清单新增行（`single` 与 `api` 模式）：
      ```text
        POST http://${host}:${actualPort}/tenants
        GET  http://${host}:${actualPort}/tenants/:tenantId
        PUT  http://${host}:${actualPort}/tenants/:tenantId/quota
        POST http://${host}:${actualPort}/tenants/:tenantId/api-keys
        GET  http://${host}:${actualPort}/tenants/:tenantId/api-keys
        POST http://${host}:${actualPort}/tenants/:tenantId/api-keys/:keyId/revoke
        POST http://${host}:${actualPort}/tenants/:tenantId/policies
        GET  http://${host}:${actualPort}/tenants/:tenantId/policies
        DELETE http://${host}:${actualPort}/tenants/:tenantId/policies/:policyId
        GET  http://${host}:${actualPort}/runs/:id/authz-audits
      ```

---

## 4. 验收标准（AC-1 ~ AC-6）

- **AC-1（核心 FGA 策略引擎、AuthN/RBAC 与 `runAgentLoop` 工具鉴权集成）**：
  - `DefaultToolPolicyEngine` 验证：租户规则隔离（不匹配他租户规则）、Default-Deny、Explicit-Deny-Overrides（同命中 `allow` 与 `deny` 时强制 `deny`）、`require_approval` 匹配、工具通配符（`*` / `ticket_*` / 精确匹配）、参数条件全操作符（含 `eq_principal_tenant` 拦阻伪造他租户 `tenantId` 及原型链路径 `__proto__` 防护）；
  - `runAgentLoop` 验证：缺 `principal` 时 Fail-Fast 抛错；FGA `deny` 立即以 `stopReason='authorization_denied'` 硬中断且发射 `tool.authorization` 与 `onAuthzAudit`（不创建审批单、不启动沙箱、不执行工具、不回喂模型）；FGA `require_approval` 触发模块 5 HITL 挂起；**HITL 批准恢复时重检 FGA 策略**——若挂起期间新增了 `deny` 策略，批准恢复后硬中断 `authorization_denied` 且工具与沙箱执行次数严格为 `0`；
  - `auth.ts` 验证：HS256 JWT 签发与校验（拒绝错误签名、`alg: none`、过期、缺失必填声明、非法角色）、API Key SHA-256 校验与吊销失效、5 角色 RBAC 权限矩阵全覆盖。

- **AC-2（PostgreSQL 16 表 Schema、`pg-scheduler.ts` 拆分、租户隔离存储与围栏审计）**：
  - `ensureSchema` 幂等升级 16 表并兼容已有数据迁移，`truncateAllTables` 完整清空全部 16 表；`apps/api/src/db/pg-run-store.ts` 与 `apps/api/src/db/pg-scheduler.ts` 行数均严格 `<= 1000`；
  - `InMemoryTenantStore` 与 `PgTenantStore` 双实现验证：租户 CRUD、API Key 库内仅存哈希（无明文）与吊销生效、策略 CRUD、同 `resourceId` 跨租户的 `ThreadStore` 与 `MemoryStore`（含 `(tenant_id, resource_id, idempotency_key)` 幂等去重与混合召回）100% 物理逻辑隔离；
  - `PgAuthzAuditStore.recordAuthzAudit` 验证：旧 `fencing_token` 或已失租围栏 100% 被 `withFencedChildTransaction` 拦截抛出 `LeaseLostError` 且零脏写。

- **AC-3（多租户入口准入控制与公平/防饿死调度算法验收）**：
  - 入口准入验证（单机内存 + 真实 PG 16）：`suspended` 租户返回 `403`、超 `maxPriority` 返回 `403`；并发提交突破 `maxQueuedRuns`、`maxRunsPerMinute` 与 `dailyTokenQuota` 时，精确放行配额上限数量（`202`）、其余全部 `429`（0 穿透、0 孤儿 Run、0 污染 Thread）；
  - 公平调度核心不变量验证（单机 `RunManager` + 真实 PG 16 `PgScheduler`）：
    1. 同租户高优优先：`priority=10` 严格先于 `priority=1` 执行；
    2. 租户并发硬上限：多 Worker 并发抢单下，任意租户活跃并发严格 `<= maxConcurrentRuns`（0 超卖），且噪声租户满额时其余槽位立即服务其他租户；
    3. 加权公平份额：同优先级下当前 `activeInFlight / schedulingWeight` 更低的租户优先获得槽位；
    4. 等待老化防饿死：配短 `agingIntervalMs` 下，持续涌入 `priority=10` 任务时，等待超阈值的 `priority=0` 旧任务老化分超越高优并被成功调度执行（0 饿死）。

- **AC-4（单机 HTTP/SSE 多租户隔离、RBAC、FGA 与公平调度端到端验收）**：
  - `AUTH_MODE=required` 单机 HTTP 服务完整验证：无凭证 `401`、吊销 API Key 后立刻 `401`、`viewer` 调写接口 `403`、`operator` 调审批决策 `403`、`approver` 冒名 `decidedBy` `403`、`tenant_admin` 越权访问他租户配额/策略或签发 `platform_admin` 密钥 `403`；
  - Tenant B 持 `tenant_admin` 凭证访问 Tenant A 的 `GET /runs/:id`、`GET /runs/:id/events` (SSE)、`POST /runs/:id/cancel`、`GET /runs/:id/approvals`、`GET /runs/:id/sandbox-executions`、`GET /runs/:id/authz-audits`、`GET /approvals/:id`、`POST /approvals/:id/decision`、`GET /threads/:id`、`POST /threads/:id/runs`、`POST /threads/:id/archive`、`DELETE /memories/:id` 全部返回 `404`；同 `resourceId` 下 `/memories/search` 与 `GET /memories` 仅返回本租户条目；
  - 单机模式下运行租户动态配置 FGA 工具策略（`allow` / `deny` / `require_approval` + `eq_principal_tenant`），验证 SSE 收到脱敏 `tool.authorization` 事件且 `GET /runs/:id/authz-audits` 可查完整审计记录。

- **AC-5（分布式 PG 16 多节点多租户隔离、公平调度、故障转移与围栏验收）**：
  - 真实 PostgreSQL 16 + 双无状态 API（`API-1` / `API-2`）+ 多独立 Worker（`Worker-1` / `Worker-2`）：
    1. `API-1` 注册双租户、签发凭证与配置策略，`API-2` 立即生效（API Key 吊销、配额变更、FGA 策略热更新跨节点零延迟一致）；
    2. 跨 `API-1` / `API-2` 并发洪峰提交命中 `maxQueuedRuns` / `maxRunsPerMinute` 严格零穿透；跨节点 SSE 隔离验证（Tenant B 连 `API-2` 订阅 Tenant A 的 Run 返回 `404`）；
    3. 分布式噪声邻居 + 公平调度 + 防饿死实测：Tenant A（`maxConcurrentRuns=1`）满队列压测期间，Tenant B 任务在另一 Worker 槽位零阻塞完成；任务终态释放槽位通过 `pg_notify('run_available')` 秒级唤醒排队任务；
    4. 真实 `SIGKILL` 故障转移：持单槽位配额（`maxConcurrentRuns=1`）的 `Worker-1` 遭 `SIGKILL` 后，租约过期时该崩溃任务**不自锁租户并发配额**，被 `Worker-2` 正常接管并沿用原 `runs.principal_json` 执行 FGA 策略完成任务；失租僵尸 `Worker-1` 无法向 `authz_audit_logs` 写入旧围栏脏行。

- **AC-6（`main.ts` 三模式贯通与跨平台全量门禁）**：
  - `validateRuntimeModeConfig` 覆盖非法 `AUTH_MODE` 与 `AUTH_MODE=required` 缺失/过短 `AUTH_JWT_SECRET` 的 Fail-Fast 校验；
  - `startRuntime` 在 `single`（内存 & PG 16，含 `AUTH_MODE=disabled` 与 `required`）、`api`、`worker` 三模式下完整装配并干净停机，启动日志输出 §3.5 新增 10 行路由及 `16-table durable mode`；
  - 模块 1–7 既有 33 个测试文件零回归，模块 8 验收测试全量通过，全部手写源码文件严格 `<= 1000` 行，三平台 `node scripts/verify.mjs`（含 `smoke-run.mjs`）退出码均为 `0`。
