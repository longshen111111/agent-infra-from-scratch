# TASKS — 模块 8：多租户隔离、鉴权/RBAC（FGA）与公平调度

## 目标
先将仓库根目录已存在的模块 8 `PRD.md` 提交并推送到 `origin/main`（已完成，基线提交 `60eecdf`），然后严格按根目录 `PRD.md`（模块 8）在 `@agent-infra/core` 与 `@agent-infra/api`（单机与分布式三模式）中实现多租户 `tenant_id` 全链路级联隔离、离线双凭证 AuthN（API Key SHA-256 + HS256 JWT）、5 角色 RBAC、声明式细粒度工具策略引擎（FGA / ABAC + HITL 恢复重检 + 受围栏审计）、多租户入口准入配额以及防饿死加权公平调度（含 `pg-run-store.ts` 调度拆分），并保持模块 1–7 全部基线零回归且三平台 `verify` 全绿。

### 基线与可度量目标值
- **基线（`cdc528c` / `60eecdf`）**：本地主分支 `node scripts/verify.mjs` 退出码 `0`（79 个源码文件均 `<= 1000` 行、`tsc --noEmit` 0 错误、33 个测试文件 **226 / 226 通过**、smoke run 通过）。（注：基线 CI run `51843801259` 中 `ubuntu-latest` 与 `windows-latest` 均成功，`macos-latest` 因 GitHub runner 未分配排队取消，代码零故障。）
- **目标值**：
  1. **100% 认证与跨租户零越权**：`AUTH_MODE=required` 下，缺凭证/错签名/`alg: none`/过期/已吊销凭证返回 `401` 率为 100%；缺少路由权限、`tenant_admin` 越权访问他租户管理路由或试图签发 `platform_admin` 密钥、审批人冒名 `decidedBy` 返回 `403` 率为 100%；Tenant B 持合法高权凭证访问 Tenant A 的 `run` / `events` (SSE) / `cancel` / `approval` / `sandbox-executions` / `authz-audits` / `thread` / `memory` 全部返回 `404` 且 0 字节泄露；同 `resourceId` 跨租户记忆召回与 `(tenant_id, resource_id, idempotency_key)` 幂等去重 0 串库。
  2. **FGA 工具鉴权 100% Fail-Closed 与防绕过**：无匹配策略时 Default-Deny 拦截率 100%；同命中 `allow` 与 `deny` 时 Explicit-Deny 拦截率 100%；`eq_principal_tenant` / `eq_principal_subject` 100% 拦截参数伪造且防原型链污染；被 `deny` 拦截的工具审批单创建次数 0、沙箱启动次数 0、工具执行次数 0，Run 以 `stopReason='authorization_denied'` 硬中断（不回喂模型）；HITL 挂起期间新增 `deny` 策略在批准恢复后工具执行次数严格为 0；失租僵尸 Worker 写入 `authz_audit_logs` 100% 被 `withFencedChildTransaction` 拦截抛出 `LeaseLostError`（0 脏写）。
  3. **准入配额零穿透与执行并发零超卖**：多并发提交（含跨双无状态 API 节点）面对 `suspended`（`403`）、超 `maxPriority`（`403`）与 `maxQueuedRuns` / `maxRunsPerMinute` / `dailyTokenQuota`（`429`）严格按配额放行 `202`、超额全部拒单（0 穿透、0 孤儿 Run、0 污染 Thread）；多 Worker 并发抢单下任意租户活跃并发严格 `<= maxConcurrentRuns`（0 超卖），崩溃 `SIGKILL` 租约过期后不自锁租户并发配额。
  4. **公平份额与老化防饿死可证明**：噪声租户 A（`maxConcurrentRuns=1`）满载期间租户 B 立即获得空闲槽位（0 阻塞）；持续涌入高优任务（`priority=10`）时等待超阈值的低优任务（`priority=0`）凭借老化加分超越高优并完成（0 饿死）；同优下 `activeInFlight / schedulingWeight` 更低的租户优先获得槽位；槽位释放时同事务 `pg_notify('run_available')` 秒级唤醒补位。
  5. **零回归与三平台门禁**：模块 1–7 既有 33 个测试文件（226 / 226）零回归，模块 8 验收测试（AC-1 ~ AC-6）全量通过，全部手写源码文件严格 `<= 1000` 行（`apps/api/src/db/pg-run-store.ts` 拆分调度模块后 `<= 750` 行），Linux / macOS / Windows 三平台 `node scripts/verify.mjs` 退出码均为 `0`。

### 需人工提供的外部项
- 无（本地 PostgreSQL 16 服务已就绪，离线双凭证认证与公平调度零外网/IdP/Redis 依赖）。

### 规则与决策记录
- **PRD 提交与推送**：已将仓库根目录模块 8 `PRD.md` 提交并推送到 `origin/main`（`60eecdf`）。
- **历史任务归档**：原模块 7 `TASKS.md` 已改名为 `TASKS-module-07.md`。
- **计划审查修订（吸收 `reviewer` 报告 `nrnp7zr03w3thg6nsc2eu3g6` 全部 4 项阻断与 3 项待修）**：
  1. 将 `apps/api/src/run-store.ts`（仅增 `RunEventType` `'tool.authorization'`）、`apps/api/src/loop-events.ts` 与 `apps/api/src/loop-events.test.ts` 移入 T1，消除 `loop-events.ts` 穷尽 `switch` 在 T1 的 `TS2366` 编译报错；
  2. T2 在升级 16 表 Schema 并替换 `uq_memory_items_tenant_resource_idempotency` 时，同步对 `apps/api/src/db/pg-memory-store.ts` 做最小兼容更新（`ON CONFLICT (tenant_id, resource_id, idempotency_key)` 与回查 `tenant_id = 'default'`），并同步更新既有精确契约测试 `apps/api/src/thread-store.pg.test.ts`（12 表 -> 16 表完整列表）与 `apps/api/src/sandbox-audit.pg.test.ts`（19 列 -> 含 `tenant_id` 的 20 列完整列表，不削弱断言）；
  3. T2 新增真实 PostgreSQL 16 迁移测试 `apps/api/src/schema-migration.pg.test.ts`，覆盖旧 12 表存量数据经 `ensureSchema` 幂等升级至 16 表（默认 `tenant_id='default'`）及 `truncateAllTables` 清空全部 16 表；
  4. 修正 T4 测试文件路径为 `apps/api/src/db/pg-approval-store.test.ts`，并为所有多文件 PostgreSQL `npx vitest run` 验证命令补充 `--no-file-parallelism`；
  5. 将原 T3a 拆分为 **T3a**（`TenantStore` + 受围栏 `AuthzAuditStore` 双实现，导出共享 `hashApiKey`）与 **T3c**（`auth.ts` 离线双凭证 AuthN + 5 角色 RBAC 矩阵，复用 `hashApiKey`），确保每条任务粒度聚焦可一次审完。
- **单文件 1000 行治理边界**：
  - `packages/core/src/loop.ts`（现 891 行）：将 FGA 判定与审计辅助逻辑收敛在 `packages/core/src/authorization.ts`，确保 `loop.ts` 严格 `<= 1000` 行；
  - `apps/api/src/db/pg-run-store.ts`（现 995 行）：在 T4 将 `claimNextRun`、`renewLeases`、`releaseLease`、`reapExpiredRuns` 抽离至 `apps/api/src/db/pg-scheduler.ts`，确保 `pg-run-store.ts <= 750` 行且 `pg-scheduler.ts <= 1000` 行；
  - `apps/api/src/run-manager.ts`（现 895 行）与 `apps/api/src/run-store.ts`（现 799 行）：将公平调度选单辅助逻辑与配额错误/校验辅助放在 `apps/api/src/fair-scheduling.ts`，确保所有源码文件严格 `<= 1000` 行。
- **配置核查**：`AGENTS.md` 无冲突；`CLAUDE.md`（`@AGENTS.md`）、`.worktreeinclude`（`.env`）、`.gitattributes`（`* text=auto eol=lf`）均已提交在主分支。
- **用户可见文案**：`PRD.md` §3.5 已给出全部 12 类用户可见错误、事件/默认原因与启动日志原文模板，全部任务严格按原文下发，无需额外撰写。

---

## 任务清单

- [x] **T1** 实现 `@agent-infra/core` 声明式 FGA 策略引擎、`runAgentLoop` 工具鉴权闸门与 `tool.authorization` 事件映射（AC-1 核心部分）（`dev-1`，`7b15bfa`）
  - 依赖：无
  - 预计改动文件：`packages/core/src/authorization.ts`, `packages/core/src/types.ts`, `packages/core/src/loop.ts`, `packages/core/src/index.ts`, `packages/core/src/authorization.test.ts`, `apps/api/src/run-store.ts`, `apps/api/src/loop-events.ts`, `apps/api/src/loop-events.test.ts`
  - 完成标准：`npx vitest run packages/core/src/authorization.test.ts packages/core/src/loop.test.ts packages/core/src/approval.test.ts apps/api/src/loop-events.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；严格按 `PRD.md` §3.1/§3.2/§3.5 实现 `DEFAULT_TENANT_ID`、`RbacRole`、`ALL_RBAC_ROLES`、`AuthPrincipal`、`ToolPolicyRule`、`DefaultToolPolicyEngine`（租户隔离、Default-Deny 原文、Explicit-Deny-Overrides、`require_approval`、通配符、`eq_principal_tenant`/`eq_principal_subject` 及 `__proto__`/`constructor`/`prototype` 防护）、`ToolExecutionContext.principal`、`LoopProgressEvent` 新增 `tool_authorization` 并在 `run-store.ts`/`loop-events.ts` 完成 `'tool.authorization'` 脱敏穷尽映射，以及在 `runAgentLoop` 中实现缺 `principal` Fail-Fast 原文抛错、参数校验后/审批与沙箱前的 FGA Gate（`deny` 立即以 `authorization_denied` 硬中断且 0 审批/0 沙箱/0 工具执行/不回喂模型，`require_approval` 触发 HITL 挂起）及 HITL 批准恢复二次 FGA 重检；`packages/core/src/loop.ts` 行数 `<= 1000`。

- [x] **T2** 实现 PostgreSQL 16 表多租户 Schema 升级、真实 PG 迁移验证与公平调度评分/配额错误核心模块（AC-2 Schema + AC-3 算法部分）（`dev-2`，`8858676`）
  - 依赖：无（与 T1 并行，零文件重叠）
  - 预计改动文件：`apps/api/src/db/schema.ts`, `apps/api/src/db/pg-memory-store.ts`（最小 `ON CONFLICT` 索引兼容）, `apps/api/src/fair-scheduling.ts`, `apps/api/src/fair-scheduling.test.ts`, `apps/api/src/schema-migration.pg.test.ts`, `apps/api/src/thread-store.pg.test.ts`, `apps/api/src/sandbox-audit.pg.test.ts`
  - 完成标准：`npx vitest run --no-file-parallelism apps/api/src/fair-scheduling.test.ts apps/api/src/schema-migration.pg.test.ts apps/api/src/thread-store.pg.test.ts apps/api/src/sandbox-audit.pg.test.ts apps/api/src/memory-store.pg.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；严格按 `PRD.md` §3.3/§3.5 完成 `schema.ts` 5 张既有表幂等增量加列与索引升级（`runs`/`run_approvals`/`sandbox_executions`/`threads`/`memory_items`，替换 `uq_memory_items_tenant_resource_idempotency` 并最小兼容 `pg-memory-store.ts` 的 `ON CONFLICT`）、新增 4 张治理表（`tenants`/`tenant_api_keys`/`tool_policies`/`authz_audit_logs`）并更新 `truncateAllTables`（共 16 表）；`schema-migration.pg.test.ts` 在真实 PG 16 验证旧 12 表含存量数据经 `ensureSchema` 幂等升级（旧行默认 `tenant_id='default'`）及 `truncateAllTables` 清空全部 16 表；同步更新 `thread-store.pg.test.ts`（16 表完整断言）与 `sandbox-audit.pg.test.ts`（20 列含 `tenant_id` 完整断言，不削弱校验）；实现 `TenantQuotaConfig`、`DEFAULT_TENANT_QUOTA`、`FairSchedulingPolicy`、`DEFAULT_FAIR_SCHEDULING_POLICY`、`computeEffectiveScheduleScore`、单机公平候选排序辅助及 4 类准入错误（严格使用 §3.5 原文）。

- [x] **T3a** 实现 `TenantStore` 双实现与受围栏保护的 `AuthzAuditStore` 双实现（AC-2 治理存储）（`dev-1`，`d0d0397`）
  - 依赖：T1, T2
  - 预计改动文件：`apps/api/src/tenant-store.ts`, `apps/api/src/db/pg-tenant-store.ts`, `apps/api/src/authz-audit.ts`, `apps/api/src/db/pg-authz-audit-store.ts`, `apps/api/src/tenant-authz-store.pg.test.ts`
  - 完成标准：`npx vitest run apps/api/src/tenant-authz-store.pg.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；在内存与真实 PG 16 双实现上验证 `hashApiKey`（SHA-256 哈希落库，库内无明文、`timingSafeEqual` 比对）、租户 CRUD 与配额更新（重名按 §3.5 原文冲突抛错、`getEffectiveTenant('default')` 内置激活默认回退）、API Key 签发/查询/校验（仅校验 key `status === 'active'` 与未过期以便停用租户在提交 Run 时准确返回 403）/实时吊销、FGA 工具策略 CRUD（按 `priority DESC, policyId ASC` 有序查询），以及 `PgAuthzAuditStore.recordAuthzAudit` 在旧 `fencing_token` / 失租下被 `withFencedChildTransaction` 拦截抛出 `LeaseLostError` 且零脏写。

- [x] **T3b** 补齐既有子存储（Thread / Memory / SandboxAudit）与 `context-assembly` 的 `tenant_id` 全链路隔离（AC-2 隔离部分）（`dev-2`，`e0c578c`）
  - 依赖：T1, T2（与 T3a 并行，零文件重叠）
  - 预计改动文件：`apps/api/src/thread-store.ts`, `apps/api/src/db/pg-thread-store.ts`, `apps/api/src/memory-store.ts`, `apps/api/src/db/pg-memory-store.ts`, `apps/api/src/sandbox-audit.ts`, `apps/api/src/db/pg-sandbox-audit-store.ts`, `apps/api/src/context-assembly.ts`, `apps/api/src/tenant-isolation-stores.pg.test.ts`
  - 完成标准：`npx vitest run --no-file-parallelism apps/api/src/tenant-isolation-stores.pg.test.ts apps/api/src/thread-store.pg.test.ts apps/api/src/memory-store.pg.test.ts apps/api/src/sandbox-audit.pg.test.ts apps/api/src/context-assembly.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；在内存与真实 PG 16 双实现上验证 `ThreadStore`、`MemoryStore`、`SandboxAuditStore` 与 `context-assembly` 默认 `'default'` 租户向后兼容，传入不同 `tenantId` 时跨租户按 ID 读写/归档/删除返回 `undefined`/`not_found`/`false`，同 `resourceId` 跨租户的记忆检索、`listMemories` 与 `(tenant_id, resource_id, idempotency_key)` 幂等去重 100% 物理逻辑隔离。

- [x] **T3c** 实现离线双凭证 AuthN（API Key + HS256 JWT）与 5 角色 RBAC 权限矩阵（AC-1 AuthN/RBAC 部分）（`dev-1`，`431a69f`）
  - 依赖：T1, T3a（与 T3b、T4 并行，零文件重叠）
  - 预计改动文件：`apps/api/src/auth.ts`, `apps/api/src/auth.test.ts`
  - 完成标准：`npx vitest run apps/api/src/auth.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；严格按 `PRD.md` §3.4 实现 `AuthMode`、`Permission`（13 项）、`ROLE_PERMISSIONS`（5 角色矩阵）、`hasPermission`、`extractAuthCredential`（支持 `X-API-Key` / `Authorization: ApiKey` / `Authorization: Bearer`，严禁读取 URL query 凭证，并区分缺失凭证与无效凭证）、`signHs256Token` / `verifyHs256Token`（原生 HMAC-SHA256 + `timingSafeEqual`，拒绝错签名、`alg: none`、过期、`nbf` 未生效、缺失 `tenantId`/`sub`/`roles`、非法角色）、复用并再导出 `hashApiKey`、`CompositeAuthenticator` 及默认单租户 `platform_admin` 回退主体构造。

### CI 修复任务（优先级最高，来源：CI run `51900258723` `macos-latest` 失败）

- [x] **CI-1** 修复 `apps/api/src/db/pg-approval-store.test.ts` 并发竞态循环中前轮 `decideApproval` 胜出遗留 `queued` Run 污染下轮 `claimNextRun` 的缺陷（`dev-3`，`cc36b1c`）
  - 依赖：无（高优插队）
  - 预计改动文件：`apps/api/src/db/pg-approval-store.test.ts`
  - 完成标准：`npx vitest run apps/api/src/db/pg-approval-store.test.ts` 连续运行 5 遍与 `node scripts/verify.mjs` 退出码均为 0；当并发竞态循环中 `decideApproval` 胜出将 `run_t5_race_i` 重新入队（`queued`）时，在进入下轮前显式将该遗留 `queued` Run 认领或取消清理（不删断言、不加 sleep、不放宽检查），并补充能稳定复现「上一轮 `decideApproval` 胜出后下一轮 `claimNextRun` 准确认领新 Run」的确定性用例。

- [x] **T4** 拆分 `PgScheduler` 公平调度器、升级 `RunStore` / `PgRunStore` / `PgApprovalStore` 租户隔离与原子准入配额（AC-2 拆分 + AC-3 准入与 PG 公平调度）（`dev-2`，`9f0ebff`）
  - 依赖：T2, T3a, CI-1（可与 T3b、T3c 并行，零文件重叠）
  - 预计改动文件：`apps/api/src/run-store.ts`, `apps/api/src/approvals.ts`, `apps/api/src/db/pg-scheduler.ts`, `apps/api/src/db/pg-run-store.ts`, `apps/api/src/db/pg-approval-store.ts`, `apps/api/src/fair-scheduling.pg.test.ts`
  - 完成标准：`npx vitest run --no-file-parallelism apps/api/src/fair-scheduling.pg.test.ts apps/api/src/durable-execution.pg.test.ts apps/api/src/distributed-scheduling.pg.test.ts apps/api/src/db/pg-approval-store.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；`apps/api/src/db/pg-run-store.ts` 抽离调度/租约/收割后行数 `<= 750` 且 `pg-scheduler.ts <= 1000`、`run-store.ts <= 1000`；在内存与真实 PG 16 上验证 `RunRecord` 持久 `tenantId`/`priority`/`principal`、跨租户 `getRun`/`getApproval`/`listApprovalsByRun`/`decideApproval` 隔离返回未找到、单事务租户锁原子准入（`suspended` / 超 `maxPriority` / `maxQueuedRuns` / `maxRunsPerMinute` / `dailyTokenQuota` 并发 0 穿透）、PG 公平调度 4 不变量（同租户优先级、多 Worker 并发抢单 `activeInFlight <= maxConcurrentRuns` 0 超卖且租约过期不自锁、加权公平份额、等待老化防饿死），以及终态/挂起/回收/释放租约时同事务 `pg_notify('run_available')` 唤醒。

- [x] **T5** 单机 `RunManager` 接入公平调度队列、FGA 与租户隔离，并升级 `DistributedRunManager`（AC-3 单机部分）（`dev-1`，`6b05bda`）
  - 依赖：T3b, T4
  - 预计改动文件：`apps/api/src/run-manager.ts`, `apps/api/src/distributed/distributed-run-manager.ts`, `apps/api/src/fair-scheduling-single.test.ts`
  - 完成标准：`npx vitest run apps/api/src/fair-scheduling-single.test.ts apps/api/src/thread-memory-single.test.ts apps/api/src/hitl-single.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；验证 `RunManager` 在未配 `maxConcurrency` 与 `tenantStore` 时完全保持旧行为，配置后严格按 `effectiveScore` + 单租户 `maxConcurrentRuns` + 全局 `maxConcurrency` 公平调度（验证优先级、并发硬上限、加权公平份额与老化防饿死），并贯通 `principal`、`toolPolicyEngine`、`authzAuditStore`、`tenantId`（含 `cancelRun`/`decideApproval` 租户隔离）；`DistributedRunManager` 贯通 `tenantId`/`priority`/`principal`/`enforceTenantQuota` 与 `cancelRun`/`decideApproval` 租户隔离；`apps/api/src/run-manager.ts` 行数 `<= 1000`。

- [x] **T6** 分布式 `WorkerExecutor` / `WorkerRuntime` 接入 FGA 策略引擎、受围栏鉴权审计与多租户上下文透传（AC-5 Worker 部分）（`dev-3`，`f074df6`）
  - 依赖：T3b, T4（与 T5 并行，零文件重叠）
  - 预计改动文件：`apps/api/src/distributed/worker-executor.ts`, `apps/api/src/distributed/worker-runtime.ts`, `apps/api/src/worker-authz-fencing.pg.test.ts`
  - 完成标准：`npx vitest run --no-file-parallelism apps/api/src/worker-authz-fencing.pg.test.ts apps/api/src/thread-memory-distributed.pg.test.ts apps/api/src/sandbox-distributed.pg.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；验证分布式 Worker 将 `run.principal`、`toolPolicyEngine`、受 `fence` 保护的 `onAuthzAudit`（遇 `LeaseLostError` 立即触发 `triggerLeaseLost` 且零脏写 `authz_audit_logs`）以及 `run.tenantId`（透传至 `sandboxAuditStore` 与 `contextAssembly`）接入 `runAgentLoop`；真实 PG 16 验证 FGA 拦截硬中断 `authorization_denied`、HITL 批准恢复重检 FGA，以及单槽位 Worker 遭崩溃/租约过期后不自锁租户并发配额、新 Worker 沿用 `runs.principal_json` 接管完成。

- [x] **T5-fix** 修复 `apps/api/src/fair-scheduling-single.test.ts` 中 `A1`/`A2` 同毫秒同优先级按随机 `runId` 打破平局导致的偶发抖动（`dev-2`，`879ffe2`）
  - 依赖：T5
  - 预计改动文件：`apps/api/src/fair-scheduling-single.test.ts`
  - 完成标准：`for i in 1 2 3 4 5; do npx vitest run apps/api/src/fair-scheduling-single.test.ts || exit 1; done` 与 `node scripts/verify.mjs` 退出码均为 0；在不删断言、不加 sleep 的前提下消除 `A1`/`A2` 同毫秒同优先级随机 `runId` 竞态（明确区分两者优先级或断言允许 `A1`/`A2` 任一先占单槽位，同时严格断言 Tenant A 活跃并发永不超过 1 且 Tenant B 立即占第 2 槽位零阻塞），确保确定性 100% 通过。

- [x] **T7** 实现统一 AuthN/RBAC 守卫、跨租户 HTTP/SSE 隔离与 10 条租户/密钥/策略/审计路由（AC-4）（`dev-1`，`25e2118`）
  - 登记：`apps/api/src/fair-scheduling-single.test.ts:114-120` 既有同毫秒同优随机 `runId` 抖动（已单独拆出 `T5-fix` 处理）。
  - 依赖：T3c, T5（可与 T6 并行，零文件重叠）
  - 预计改动文件：`apps/api/src/tenant-auth-routes.ts`, `apps/api/src/server.ts`, `apps/api/src/thread-memory-routes.ts`, `apps/api/src/multi-tenant-http-single.test.ts`
  - 完成标准：`npx vitest run apps/api/src/multi-tenant-http-single.test.ts apps/api/src/run-api.test.ts apps/api/src/thread-memory-routes.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；完整实现 `PRD.md` §3.4 10 条新路由与全部既有路由的 AuthN/RBAC/跨租户隔离（含 `CreateRunBodySchema.priority`、严禁 URL query 传凭证、`decidedBy` 防伪造、禁止非 `platform_admin` 签发 `platform_admin` 密钥、全部 401/403/404/409/429/501 错误严格匹配 §3.5 原文，以及 Thread 提交遇准入拒单零污染 Thread）；通过 AC-4 全量单机 HTTP/SSE 端到端测试（覆盖全部 12 类跨租户 404 路由、同 `resourceId` 记忆隔离与动态 FGA 策略 + SSE `tool.authorization` + `/authz-audits` 查询）。

- [x] **T8** 真实 PostgreSQL 16 双无状态 API + 多 Worker 分布式多租户与公平调度验收（AC-5）（`dev-2`，`252b59c`）
  - 依赖：T6, T7
  - 预计改动文件：`apps/api/src/multi-tenant-distributed.pg.test.ts`
  - 完成标准：`npx vitest run --no-file-parallelism apps/api/src/multi-tenant-distributed.pg.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；在真实 PG 16 + 双无状态 API（`API-1`/`API-2`）+ 多独立 Worker 集群上完整验证 AC-5 全部 4 项场景：跨节点租户注册/密钥吊销/配额与 FGA 策略热更新零延迟一致、跨双 API 并发洪峰命中 `maxQueuedRuns`/`maxRunsPerMinute` 零穿透与跨节点 SSE 404 隔离、噪声租户满载下他租户零阻塞 + 槽位释放 `pg_notify('run_available')` 秒级唤醒 + 老化防饿死，以及真实子进程 `SIGKILL` 故障转移（`maxConcurrentRuns=1` 不自锁、Worker-2 沿用 `runs.principal_json` 执行 FGA 完成、失租僵尸 Worker-1 向 `authz_audit_logs` 写入零脏行）。

- [x] **T9** `main.ts` 三模式贯通多租户 AuthN/FGA/公平调度装配、导出汇总与全量门禁验收（AC-6）（`dev-3`，`8c5d1e8`）
  - 依赖：T6, T7（与 T8 并行，零文件重叠）
  - 预计改动文件：`apps/api/src/main.ts`, `apps/api/src/index.ts`, `apps/api/src/multi-tenant-main.test.ts`
  - 完成标准：`npx vitest run --no-file-parallelism apps/api/src/multi-tenant-main.test.ts apps/api/src/thread-memory-main.test.ts apps/api/src/sandbox-main.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；验证 `validateRuntimeModeConfig` 对非法 `AUTH_MODE` 与 `AUTH_MODE=required` 缺/短 `AUTH_JWT_SECRET` 按 §3.5 原文 Fail-Fast 抛错并支持可选公平调度与单机并发环境变量；验证 `startRuntime` 在 `single`（内存 & PG 16、`disabled` & `required`）、`api`、`worker` 三模式完整装配 `TenantStore`/`AuthzAuditStore`/`CompositeAuthenticator`/动态 `DefaultToolPolicyEngine`/公平调度并干净停机，启动日志输出 §3.5 新增 10 行路由及 `16-table durable mode`；`apps/api/src/index.ts` 导出全部新增模块；全量测试与 smoke run 通过，全部手写源码文件 `<= 1000` 行。

### 整体审查追加任务（仅追加一轮，来源：`reviewer` 报告 `x54fpwzd4yaaton2q61zgr20`）

- [x] **T10** 对齐 `MODE=api` 在 `AUTH_MODE=disabled` 下将 `tenantStore` 接入 `DistributedRunManager`（与 `MODE=single`/`worker` 一致）并补回归测试（`dev-3`，`b2f8fa9`）
  - 依赖：T9
  - 预计改动文件：`apps/api/src/main.ts`, `apps/api/src/multi-tenant-main.test.ts`
  - 完成标准：`npx vitest run --no-file-parallelism apps/api/src/multi-tenant-main.test.ts apps/api/src/thread-memory-main.test.ts apps/api/src/sandbox-main.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；`apps/api/src/main.ts` 中 `MODE=api` 无条件将 `tenantStore` 传入 `DistributedRunManager`（与 `MODE=single` 一致），并在 `multi-tenant-main.test.ts` 新增先红后绿回归测试验证 `MODE=api`（`AUTH_MODE=disabled`）下停用 `default` 租户后 `POST /runs` 准确返回 `403`（不产生滞留 `queued` Run）。

### 登记问题与提案
- `[登记]` `apps/api/src/tenant-auth-routes.ts:150-173` — `parseJsonWithSchema` 与既有 `apps/api/src/thread-memory-routes.ts:55-79` 的 `parseValidatedBody`（以及 `apps/api/src/server.ts` 内联校验）为重复的 JSON + Zod 解析逻辑，属既有路由局部 helper 延续重复（来源：整体审查报告 `x54fpwzd4yaaton2q61zgr20`）。
