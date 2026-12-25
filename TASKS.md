# TASKS — 模块 6：工具沙箱与安全隔离层（Tool Sandbox & Process Isolation）

## 目标
严格按根目录 `PRD.md`（模块 6）实现跨平台 OS 子进程树沙箱（含可插拔 `ToolSandboxBackend` 契约）、执行循环 Fail-Closed 接入、单机与分布式 Worker 物理强杀集成、SSE 沙箱事件与 PostgreSQL `sandbox_executions` 审计持久化，并保持模块 1–5 全部基线零回归且三平台 `verify` 全绿。

### 基线与可度量目标值
- **基线（`d5ee00f`）**：`node scripts/verify.mjs` 退出码 `0`（45 个源码文件均 `<= 1000` 行、`tsc --noEmit` 0 错误、13 个测试文件 **84 / 84 通过**、smoke run 通过）。
- **目标值**：
  1. 非合作死循环及派生孙进程的沙箱工具，在 `timeoutMs`、`cancel` 或分布式 `LeaseLostError` 时被 OS 级物理强杀，子进程与孙进程存活数为 `0`，Worker 主进程不卡死。
  2. 未列进 `envAllowlist` 的宿主机敏感环境变量在沙箱内严格为 `undefined`；`../` 与符号链接逃逸、越权读写 100% 拦截返回 `SANDBOX_POLICY_VIOLATION`；临时工作目录清理率 `100%`。
  3. 超出 `maxOutputBytes` 输出立即强杀进程树并返回 `SANDBOX_OUTPUT_LIMIT`，宿主进程零 OOM。
  4. 声明 `sandbox` 的工具缺 `sandboxBackend` 时立即 Fail-Closed 抛错；非法参数或 HITL 未批准/被拒绝时沙箱启动次数严格为 `0`，批准后精确执行 `1` 次。
  5. 模块 1–5 既有 **84 / 84** 项测试零回归，模块 6 验收测试（AC-1 ~ AC-6）全量通过，全部手写源码文件 `<= 1000` 行，`node scripts/verify.mjs` 退出码 `0`。

### 需人工提供的外部项
- 无（本地 PostgreSQL 16 服务已就绪，离线 npm 依赖缓存可用）。

### 规则与决策记录
- 已确认方案：跨平台 OS 子进程树沙箱（默认内置，三平台 CI 真跑，含可插拔 `ToolSandboxBackend` 契约）+ 全链路贯通（core 契约 + 进程树物理强杀 + 单机/分布式 Worker 集成 + SSE 审计事件 + PG `sandbox_executions` + AC-1 ~ AC-6）。
- 文件行数约束：`apps/api/src/db/pg-run-store.ts` 当前为 995 行，模块 6 审计存储独立拆分为 `apps/api/src/sandbox-audit.ts` 与 `apps/api/src/db/pg-sandbox-audit-store.ts`，**绝不触碰 `pg-run-store.ts`**。
- 跨平台子进程执行器：采用纯 ESM JavaScript `packages/core/src/sandbox-child-runner.mjs`，由 `process.execPath` 直接拉起（不依赖 `vite-node`），确保 Linux / macOS / Windows 均具备低延迟启动与一致的进程树强杀行为（POSIX 进程组 `-pid` `SIGKILL` / Windows `taskkill /T /F`）。
- 不引入 Node 实验性权限 CLI 参数（避免 Node 22 与 26 之间标志差异导致跨版本失败）；内存硬限使用稳定跨版本 V8 参数 `--max-old-space-size`，文件系统与路径穿越由受控工作区 + `realpath` 校验强保证。

---

## 任务清单

- [ ] **T1** 定义 `@agent-infra/core` 沙箱策略/后端契约、错误码与事件类型映射
  - 依赖：无
  - 预计改动文件：`packages/core/src/sandbox.ts`, `packages/core/src/types.ts`, `packages/core/src/tool.ts`, `packages/core/src/index.ts`, `apps/api/src/run-store.ts`, `apps/api/src/loop-events.ts`
  - 完成标准：`node scripts/verify.mjs` 退出码为 0；新增 `ToolSandboxPolicy`、`ToolSandboxSpec`、`ToolSandboxBackend`、`SandboxExecutionRequest`、`SandboxExecutionTelemetry`、`SandboxExecutionResult`、`defineSandboxedTool`（Fail-Closed `execute` 占位）；`ToolDefinition` 新增可选 `sandbox?: ToolSandboxSpec`；扩展 4 个 `ToolErrorCode`、4 个 `LoopProgressEvent`、4 个 `RunEventType` 及 `mapLoopEvent` 穷尽映射，且全仓 `tsc --noEmit` 与既有 84 项测试零回归。

- [ ] **T2** 实现跨平台 OS 子进程树沙箱 `ProcessSandboxBackend` 与独立执行器（AC-2, AC-3）
  - 依赖：T1
  - 预计改动文件：`packages/core/src/process-sandbox.ts`, `packages/core/src/sandbox-child-runner.mjs`, `packages/core/src/index.ts`, `packages/core/src/process-sandbox.test.ts`
  - 完成标准：`npx vitest run packages/core/src/process-sandbox.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；完整覆盖 `module`/`script` 双入口、`observedLogLines` 回传、`timeoutMs` 物理强杀同步死循环工具、派生孙进程整树强杀（验证孙进程退出无残留）、`AbortSignal` 秒级强杀、`envAllowlist` 剥离宿主机敏感变量、`fsMode`（`none`/`readonly_workspace`/`readwrite_workspace`）与 `../`/符号链接逃逸拦截返回 `SANDBOX_POLICY_VIOLATION`、临时工作区 100% 自动清理、`maxOutputBytes` 输出防爆返回 `SANDBOX_OUTPUT_LIMIT`、V8 内存参数与 `dispose()` 停机清理。

- [ ] **T3** 扩展 PostgreSQL 8 表 Schema（`sandbox_executions`）与 `SandboxAuditStore`（内存 + 带 Fencing 的 PG 实现）
  - 依赖：T1（与 T2 并行，零文件重叠）
  - 预计改动文件：`apps/api/src/db/schema.ts`, `apps/api/src/sandbox-audit.ts`, `apps/api/src/db/pg-sandbox-audit-store.ts`, `apps/api/src/index.ts`, `apps/api/src/sandbox-audit.pg.test.ts`
  - 完成标准：`npx vitest run apps/api/src/sandbox-audit.pg.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；验证 `ensureSchema` 幂等创建 `sandbox_executions` 表与索引、`truncateAllTables` 正常清空、`InMemorySandboxAuditStore` 与 `PgSandboxAuditStore` 读写有序一致，以及 `PgSandboxAuditStore` 传 `fence` 时 `FOR SHARE` 校验拦截旧 `fencing_token` 并抛出 `LeaseLostError` 且不写入脏记录（不改动 `pg-run-store.ts`）。

- [ ] **T4** 在 `runAgentLoop` 中接入 `ToolSandboxBackend`、Fail-Closed 校验、沙箱事件与 HITL 联动（AC-1）
  - 依赖：T1, T2
  - 预计改动文件：`packages/core/src/loop.ts`, `packages/core/src/sandbox-loop.test.ts`
  - 完成标准：`npx vitest run packages/core/src/sandbox-loop.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；覆盖既有进程内工具零回归、存在 `tool.sandbox` 但缺 `sandboxBackend` 时立即 Fail-Closed 抛错、非法 Zod 参数不启动沙箱、正常沙箱执行回传 `observedLogLines` 通过证据门禁、沙箱错误码（`TOOL_TIMEOUT`/`SANDBOX_POLICY_VIOLATION`/`SANDBOX_OUTPUT_LIMIT`/`SANDBOX_KILLED`）确定性回喂模型、`aborted` 不伪装成工具错误而是 `stopped(aborted)`，以及与 `requiresApproval` 组合时挂起前和拒绝后沙箱启动次数严格为 `0`、批准后精确执行 `1` 次。

- [ ] **T5** 单机 `RunManager` 与 HTTP `GET /runs/:id/sandbox-executions` 接入与全链路验收（AC-4）
  - 依赖：T2, T3, T4
  - 预计改动文件：`apps/api/src/run-manager.ts`, `apps/api/src/server.ts`, `apps/api/src/sandbox-single.test.ts`
  - 完成标准：`npx vitest run apps/api/src/sandbox-single.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；覆盖单机 HTTP/SSE 全链路（产出 `tool.sandbox_started` / `tool.sandbox_finished` / `tool.sandbox_killed` / `tool.sandbox_violation`）、`GET /runs/:id/sandbox-executions`（200 与 404）、运行中非合作同步死循环沙箱工具遭 `POST /runs/:id/cancel` 物理强杀并收敛至 `cancelled`，以及与模块 5 HITL 审批组合的端到端 HTTP 验证。

- [ ] **T6** 分布式 `WorkerRuntime` / `WorkerExecutor` 接入沙箱执行、取消/失租物理强杀与 PG 16 验收（AC-5）
  - 依赖：T2, T3, T4（与 T5 并行，零文件重叠）
  - 预计改动文件：`apps/api/src/distributed/worker-executor.ts`, `apps/api/src/distributed/worker-runtime.ts`, `apps/api/src/sandbox-distributed.pg.test.ts`
  - 完成标准：`npx vitest run apps/api/src/sandbox-distributed.pg.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；在真实 PostgreSQL 16 上覆盖分布式沙箱工具执行与 `sandbox_executions` 审计落盘 + 跨节点 SSE 观测、跨节点 `cancel` 立即物理强杀非合作死循环沙箱进程树（验证子进程退出且 Run 收敛为 `cancelled`）、僵尸 Worker 失租后本地 TTL 死线物理强杀沙箱进程树且 `PgSandboxAuditStore` 围栏拦截旧 token 写入、Worker-2 干净接管完成任务，以及 `WorkerRuntime.stop()` 清理在途沙箱。

- [ ] **T7** `main.ts` 三模式默认沙箱与审计存储贯通、停机清理及全量门禁验收（AC-6）
  - 依赖：T5, T6
  - 预计改动文件：`apps/api/src/main.ts`, `apps/api/src/sandbox-main.test.ts`
  - 完成标准：`npx vitest run apps/api/src/sandbox-main.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；验证 `main.ts` 在 `single` / `api` / `worker` 三模式下贯通 `ProcessSandboxBackend` 与 `InMemorySandboxAuditStore`/`PgSandboxAuditStore` 并在停机时释放沙箱资源，既有 84 项与模块 6 全部测试全绿，所有手写源码文件 `<= 1000` 行，smoke run 通过。
