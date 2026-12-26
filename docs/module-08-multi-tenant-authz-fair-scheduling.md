# 模块 8：多租户隔离、鉴权/RBAC（FGA）与公平调度 — 学习笔记与架构设计

## 0. 核心源码、PRD 与任务索引

| 层次 | 文件 | 职责说明 |
| :--- | :--- | :--- |
| 交互式架构图（HTML） | [module-08-principles.html](./module-08-principles.html) | 纯矢量 SVG 交互式 8 步架构图（离线 AuthN/RBAC、原子准入配额、FGA/ABAC 与 `PgScheduler` 防死锁公平调度，支持 `← / →` 步进） |
| 需求与交付账本 | [PRD.md](../PRD.md) · [TASKS.md](../TASKS.md) | 模块 8 完整接口契约、安全红线、文案原文与 T1–T10 验收记录 |
| 核心 FGA 策略引擎 | [packages/core/src/authorization.ts](../packages/core/src/authorization.ts) · [packages/core/src/loop.ts](../packages/core/src/loop.ts) | `AuthPrincipal`、`DefaultToolPolicyEngine`、ABAC 条件求值、原型链污染防护与循环闸门 |
| 离线 AuthN 与 RBAC | [apps/api/src/auth.ts](../apps/api/src/auth.ts) · [apps/api/src/tenant-auth-routes.ts](../apps/api/src/tenant-auth-routes.ts) | 双凭证认证（API Key SHA-256 + 原生 HS256 JWT）、5 角色 13 权限矩阵与 10 条治理路由 |
| 租户与审计存储 | [apps/api/src/tenant-store.ts](../apps/api/src/tenant-store.ts) · [apps/api/src/db/pg-tenant-store.ts](../apps/api/src/db/pg-tenant-store.ts) · [apps/api/src/authz-audit.ts](../apps/api/src/authz-audit.ts) · [apps/api/src/db/pg-authz-audit-store.ts](../apps/api/src/db/pg-authz-audit-store.ts) | `tenants` / `tenant_api_keys` / `tool_policies` / `authz_audit_logs` 内存与 PG 双实现 |
| 公平调度与原子配额 | [apps/api/src/fair-scheduling.ts](../apps/api/src/fair-scheduling.ts) · [apps/api/src/db/pg-scheduler.ts](../apps/api/src/db/pg-scheduler.ts) · [apps/api/src/db/pg-run-store.ts](../apps/api/src/db/pg-run-store.ts) | 从 `pg-run-store.ts` 抽离独立 `PgScheduler`，实现单事务租户锁准入配额与防饿死加权公平调度 |

---

## 1. 模块目标与零外部依赖边界

模块 1–7 建成了完整的单租户分布式 Agent Runtime。当系统面向多业务线或多客户开放时，缺乏隔离与治理会立即暴露四类生产风险：跨租户越权读写/记忆串库、恶意或高危工具参数伪造、无限制洪峰打爆共享池、以及“噪声邻居”与高优洪流饿死普通租户。

模块 8 在**零外部依赖（不引入外部 IdP / KMS / Redis / 第三方网络服务）**且**100% 向下兼容单租户 `AUTH_MODE=disabled` 基线**的前提下，补齐四根支柱：
1. **全链路 `tenant_id` 隔离**：16 表 Schema 幂等升级，跨租户访问 12 类资源接口统一返回 `404`（零存在性探测泄露）。
2. **离线双凭证 AuthN + 5 角色 RBAC**：原生 `node:crypto` 实现 SHA-256 API Key 与 HS256 JWT，严禁从 URL query 读取凭证。
3. **声明式 FGA/ABAC 工具策略与围栏审计**：Default-Deny + Explicit-Deny-Overrides + `require_approval`，覆盖 HITL 批准恢复二次重检与失租防脏写。
4. **原子准入配额 + 防饿死加权公平调度**：入口单事务租户锁 0 穿透、执行层并发硬上限 0 超卖、等待老化防饿死与槽位释放秒级唤醒。

---

## 2. 数据库 Schema 升级（12 表 → 16 表幂等迁移）

[schema.ts](../apps/api/src/db/schema.ts) 对既有表执行幂等 `ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default'`，确保旧 12 表存量数据平滑升级：

| 类别 | 涉及表 | 关键变更与索引 |
| :--- | :--- | :--- |
| 既有表隔离升级（5 表） | `runs`、`run_approvals`、`sandbox_executions`、`threads`、`memory_items` | 新增 `tenant_id`（`runs` 另增 `priority`、`principal_json`）；`memory_items` 将幂等唯一索引升级为 `uq_memory_items_tenant_resource_idempotency (tenant_id, resource_id, idempotency_key)`；`runs` 新增公平调度部分索引 `idx_runs_claimable_fair` |
| 新增治理表（4 表） | `tenants` | 租户状态（`active`/`suspended`）与 7 项配额/权重字段 |
| | `tenant_api_keys` | 仅存 `key_prefix` 与 `UNIQUE key_hash`（SHA-256），支持 `status = 'revoked'` 跨节点即时吊销与 `expires_at` |
| | `tool_policies` | 租户级 FGA 规则，索引 `(tenant_id, enabled, priority DESC, policy_id ASC)` |
| | `authz_audit_logs` | 脱敏鉴权与工具策略裁决审计账本，按 `(tenant_id, run_id, created_at ASC, seq_id ASC)` 查询 |

---

## 3. 认证、RBAC 矩阵与声明式 FGA 工具策略

### 3.1 离线双凭证 AuthN 与 5 角色 RBAC
- **凭证提取（[auth.ts](../apps/api/src/auth.ts)）**：仅接受 `X-API-Key: <rawKey>`、`Authorization: ApiKey <rawKey>` 或 `Authorization: Bearer <jwt>`；同时传双头或格式非法直接判 `invalid`（`401`）；**严禁读取 URL query 中的凭证**；验签与哈希比对全部使用 `crypto.timingSafeEqual`。
- **HS256 JWT 严格校验**：拒绝 `alg: none`、非 `HS256`、非法 Base64URL、错签名、过期（`exp`）、未生效（`nbf`）、缺失 `tenantId`/`sub`/`roles`、非法角色以及 `attributes` 中的 `__proto__`/`constructor`/`prototype`。
- **5 角色 13 权限矩阵（`ROLE_PERMISSIONS`）**：

| 角色 | 授予权限集合 | 关键防越权约束 |
| :--- | :--- | :--- |
| `viewer` | `runs:read`, `approvals:read`, `threads:read`, `memories:read` | 纯只读，所有资源限定本租户 |
| `approver` | `viewer` + `approvals:decide` | 审批提交强制校验防冒名 `decidedBy` |
| `operator` | `viewer` + `runs:create`, `runs:cancel`, `threads:create`, `threads:archive`, `memories:write`, `memories:delete` | 可运行与管理本租户任务、会话和记忆 |
| `tenant_admin` | `operator` + `approvals:decide`, `tenants:manage` | 仅可管理本租户 API Key 与 FGA 策略，**禁止**跨租户访问、**禁止**签发含 `platform_admin` 角色的密钥 |
| `platform_admin` | `tenant_admin` + `tenants:provision` | 唯一可注册新租户（`POST /tenants`）与调整配额/启停（`PUT /tenants/:tenantId/quota`）的角色 |

### 3.2 声明式 FGA/ABAC 工具策略引擎与循环闸门顺序
[authorization.ts](../packages/core/src/authorization.ts) 的 `DefaultToolPolicyEngine` 按以下铁律裁决每次工具调用：
1. **严格租户隔离**：仅加载并匹配 `rule.enabled && rule.tenantId === req.principal.tenantId` 的策略。
2. **三态优先级（Fail-Closed）**：`Explicit-Deny-Overrides`（命中任意 `deny` 立即拒绝） > `require_approval`（触发 HITL 审批） > `allow` > **Default-Deny**（无任何匹配规则时一律拒绝）。
3. **ABAC 参数条件（AND 语义 + 防原型污染）**：支持 `eq`、`neq`、`in`、`not_in`、`starts_with`、`lte`、`gte`、`eq_principal_tenant`、`eq_principal_subject` 9 种操作符；通过 `readSafeOwnPath`（`Object.prototype.hasOwnProperty` + 禁用 `__proto__`/`constructor`/`prototype`）读取校验后参数，彻底拦截跨租户/跨主体参数伪造。
4. **工具执行 4 道闸门严格顺序（[loop.ts](../packages/core/src/loop.ts)）**：

```mermaid
flowchart LR
    Call["LLM Tool Call"] --> Zod["1. 参数 Zod 校验\n(失败则回喂模型自修)"]
    Zod --> FGA["2. FGA 策略闸门\n+ onAuthzAudit (带 fence)\n+ tool.authorization SSE"]
    FGA -->|deny| HardStop["立即硬中断 Run\nstopReason = authorization_denied\n(0 审批 / 0 沙箱 / 0 工具 / 不回喂模型)"]
    FGA -->|require_approval| HITL["3. HITL 挂起\nwaiting_approval"]
    FGA -->|allow| CheckToolHITL{"工具自身\nrequiresApproval?"}
    CheckToolHITL -->|是| HITL
    CheckToolHITL -->|否| Exec["4. 沙箱 / 进程内执行"]
    HITL -->|人工批准恢复| FGA2["二次 FGA 策略重检\n(防止挂起期新增 deny 绕过)"]
    FGA2 -->|deny| HardStop
    FGA2 -->|allow / require_approval| Exec
```

- **失租防脏写**：分布式 Worker 通过 `PgAuthzAuditStore.withFence(fence)` 复用 `withFencedChildTransaction` 落库 `authz_audit_logs`；一旦遇到 `LeaseLostError`，立即触发 `triggerLeaseLost`，确保僵尸 Worker 零脏写。

---

## 4. 原子准入配额与防饿死加权公平调度

### 4.1 入口单事务租户锁（零并发穿透）
在 `createRunWithEvent` 同事务内调用 `enforcePgTenantQuota`（[pg-scheduler.ts](../apps/api/src/db/pg-scheduler.ts)）：
- 首先获取事务级咨询锁 `pg_advisory_xact_lock(hashtext('tenant_quota'), hashtext($tenantId))` 串行化同一租户跨多无状态 API 节点的并发提交；
- 依次核验：`status === 'suspended'`（`403`）→ `effectivePriority > maxPriority`（`403`）→ `queuedCount >= maxQueuedRuns`（`429`）→ 最近 60 秒提交数 `>= maxRunsPerMinute`（`429`）→ 当日 UTC 累计 Token `>= dailyTokenQuota`（`429`）；
- 全部通过才在同一事务内插入 `runs`，任何拒单均整事务回滚，保证 **0 穿透、0 孤儿 Run、0 污染 Thread**。

### 4.2 统一有效调度分公式（单机 & 分布式一致）
[fair-scheduling.ts](../apps/api/src/fair-scheduling.ts) 与 `PgScheduler` 使用完全一致的评分公式：

$$\text{effectiveScore} = \text{priority} + \min\left(\text{maxAgingBoost},\ \left\lfloor \frac{\text{waitMs}}{\text{agingIntervalMs}} \right\rfloor\right) - \text{fairSharePenalty} \times \frac{\text{activeInFlight}}{\text{schedulingWeight}}$$

其中 `waitMs = max(0, nowMs - max(createdAtMs, nextAttemptAtMs))`：
- **优先级与防饿死老化**：低优任务等待超过阈值后，老化加分持续累加直至超越持续涌入的高优任务，杜绝无限期饿死。
- **加权公平份额**：同优下 `activeInFlight / schedulingWeight` 越小的租户扣分越少、优先获得槽位，防止大租户独占集群。
- **单租户并发硬上限与防自锁**：`activeInFlight` 仅统计 `status IN ('running', 'cancelling')` 且**租约未过期**（`lease_owner IS NULL OR lease_expires_at >= clock_timestamp()`）的任务，确保 Worker 遭 `SIGKILL` 后一旦租约过期不自锁租户并发配额。

### 4.3 `PgScheduler` 两阶段锁设计与 AB-BA 死锁规避
多 Worker 并发抢单时，为了同时保证「单租户 `activeInFlight <= maxConcurrentRuns` 零超卖」与「噪声租户满载不阻塞其他租户」，`PgScheduler.claimNextRun`（自 `pg-run-store.ts` 抽离，使 `pg-run-store.ts` 瘦身至 745 行）采用两阶段事务策略：
1. **首轮事务**：按 `effectiveScore DESC, created_at ASC, run_id ASC` 排出每个可调度租户的首选候选，依次尝试非阻塞 `pg_try_advisory_xact_lock(hashtext('tenant_claim'), hashtext($tenantId))`；被他 Worker 占锁的租户直接跳过（记录首个 `firstSkippedTenantId`）去抢下一个租户，抢到立即提交返回。
2. **独立短事务阻塞重试（消除 `40P01` 死锁）**：若首轮所有候选租户均未抢到且存在 `firstSkippedTenantId`，**必须先退出首轮事务释放所有已持有的事务级咨询锁**，再开启独立短事务对 `firstSkippedTenantId` 执行一次阻塞 `pg_advisory_xact_lock` 重试——彻底消除两 Worker 互持租户 A/B 锁再互相等待导致的 PostgreSQL `40P01 deadlock detected`。
3. **槽位释放秒级唤醒**：在 Run 迁入终态、审批挂起、Reaper 回收或优雅停机释放租约的同一事务内调用 `notifyTenantQueueIfAvailable`，当该租户仍有 `queued` 任务时立即发出 `pg_notify('run_available')`，避免等待轮询退避。

---

## 5. 10 条新增治理路由与启动模式校验

| 分类 | 路由 / 配置 | 说明 |
| :--- | :--- | :--- |
| 租户与配额（3 条） | `POST /tenants`、`GET /tenants/:tenantId`、`PUT /tenants/:tenantId/quota` | 租户注册、查询与配额/权重/启停跨节点热更新 |
| API Key 生命周期（3 条） | `POST /tenants/:tenantId/api-keys`、`GET /tenants/:tenantId/api-keys`、`POST /tenants/:tenantId/api-keys/:keyId/revoke` | 明文仅签发时返回一次，吊销跨节点零延迟生效 |
| FGA 工具策略与审计（4 条） | `POST /tenants/:tenantId/policies`、`GET /tenants/:tenantId/policies`、`DELETE /tenants/:tenantId/policies/:policyId`、`GET /runs/:id/authz-audits` | 租户级动态策略管理与脱敏裁决审计查询 |
| 启动 Fail-Fast（[main.ts](../apps/api/src/main.ts)） | `AUTH_MODE=disabled\|required`、`AUTH_JWT_SECRET`、`FAIR_SCHEDULING_*`、`SINGLE_MAX_CONCURRENCY` | `AUTH_MODE=required` 下 `single`/`api` 缺或短于 16 字符的 `AUTH_JWT_SECRET` 立即 Fail-Fast；`MODE=api` 与 `MODE=single` 统一接入 `tenantStore` |

---

## 6. 验收证据与测试覆盖

| 测试文件 | 覆盖重点 |
| :--- | :--- |
| [packages/core/src/authorization.test.ts](../packages/core/src/authorization.test.ts) | Default-Deny、Explicit-Deny-Overrides、`require_approval`、通配符、9 种 ABAC 操作符、原型链污染拦截与 HITL 恢复重检 |
| [apps/api/src/auth.test.ts](../apps/api/src/auth.test.ts) · [fair-scheduling.test.ts](../apps/api/src/fair-scheduling.test.ts) | 离线 API Key/HS256 JWT（含 `alg: none`/过期/非法角色）、5 角色 RBAC 矩阵、老化加分与公平份额评分 |
| [apps/api/src/schema-migration.pg.test.ts](../apps/api/src/schema-migration.pg.test.ts) · [tenant-authz-store.pg.test.ts](../apps/api/src/tenant-authz-store.pg.test.ts) · [tenant-isolation-stores.pg.test.ts](../apps/api/src/tenant-isolation-stores.pg.test.ts) | 旧 12 表存量数据升级 16 表、`TenantStore`/`AuthzAuditStore` 围栏写与 Thread/Memory/SandboxAudit 物理逻辑隔离 |
| [apps/api/src/fair-scheduling.pg.test.ts](../apps/api/src/fair-scheduling.pg.test.ts) · [fair-scheduling-single.test.ts](../apps/api/src/fair-scheduling-single.test.ts) · [worker-authz-fencing.pg.test.ts](../apps/api/src/worker-authz-fencing.pg.test.ts) | PG 原子准入配额、多 Worker 并发抢单零超卖、`40P01` AB-BA 死锁并发回归、单机公平队列与分布式 Worker FGA/围栏审计 |
| [apps/api/src/multi-tenant-http-single.test.ts](../apps/api/src/multi-tenant-http-single.test.ts) · [multi-tenant-distributed.pg.test.ts](../apps/api/src/multi-tenant-distributed.pg.test.ts) · [multi-tenant-main.test.ts](../apps/api/src/multi-tenant-main.test.ts) | 12 类跨租户 404 隔离、双无状态 API 并发洪峰零穿透与配额/密钥/策略热更新、噪声邻居隔离 + 老化防饿死、真实 `SIGKILL` 并发不自锁与三模式装配 |
