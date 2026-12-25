# TASKS — 模块 6：工具沙箱与安全隔离层（Tool Sandbox & Process Isolation）

## 目标
严格按根目录 `PRD.md`（模块 6）实现跨平台 OS 子进程树沙箱（含可插拔 `ToolSandboxBackend` 契约、Node `--permission` 运行时防护）、执行循环 Fail-Closed 接入、单机与分布式 Worker 物理强杀集成、SSE 沙箱事件与 PostgreSQL `sandbox_executions` 审计持久化，并保持模块 1–5 全部基线零回归且三平台 `verify` 全绿。

### 基线与可度量目标值
- **基线（`d5ee00f`）**：`node scripts/verify.mjs` 退出码 `0`（45 个源码文件均 `<= 1000` 行、`tsc --noEmit` 0 错误、13 个测试文件 **84 / 84 通过**、smoke run 通过）。
- **目标值**：
  1. 非合作同步死循环及 `allowChildProcess: true` 派生孙进程的沙箱工具，在 `timeoutMs`、`cancel` 或分布式 `LeaseLostError` 时被 OS 级物理强杀，子进程与同树孙进程存活数为 `0`，宿主事件循环持续响应（无阻塞）。
  2. 未列进 `envAllowlist` 的宿主机敏感环境变量在沙箱 `process.env` 中严格为 `undefined`；受控 API（含 `try/catch` 吞异常）与直接 `import('node:fs')` 越界读写均 100% 拦截并返回 `SANDBOX_POLICY_VIOLATION`；临时工作区清理率 `100%`。
  3. 超出 `maxOutputBytes` 输出（stdout/stderr 或 IPC 结果）立即强杀进程树并返回 `SANDBOX_OUTPUT_LIMIT`，宿主进程零崩溃。
  4. 声明 `sandbox` 的工具缺 `sandboxBackend` 时立即 Fail-Closed 抛错；非法参数或 HITL 未批准/被拒绝时沙箱启动次数严格为 `0`，批准后精确执行 `1` 次。
  5. 模块 1–5 既有 **84 / 84** 项测试零回归，模块 6 验收测试（AC-1 ~ AC-6）全量通过，全部手写源码文件 `<= 1000` 行，`node scripts/verify.mjs` 退出码 `0`。

### 需人工提供的外部项
- 无（本地 PostgreSQL 16 服务已就绪，离线 npm 依赖缓存可用）。

### 规则与决策记录
- 已确认方案：跨平台 OS 子进程树沙箱（默认内置，三平台 CI 真跑，含可插拔 `ToolSandboxBackend` 契约）+ 全链路贯通（core 契约 + 进程树物理强杀 + 单机/分布式 Worker 集成 + SSE 审计事件 + PG `sandbox_executions` + AC-1 ~ AC-6）。
- 文件行数约束：`apps/api/src/db/pg-run-store.ts` 当前为 995 行，模块 6 审计存储独立拆分为 `apps/api/src/sandbox-audit.ts` 与 `apps/api/src/db/pg-sandbox-audit-store.ts`，**绝不触碰 `pg-run-store.ts`**。
- 计划审查修订（吸收 `reviewer` 报告 `qk2e7myaeek6tl6jd2lz6o4d` 全部 1 项阻断、12 项待修及 2 项登记优化）：
  - **安全边界与 `--permission`**：启用 Node 22.13+ 稳定 `--permission` + `--allow-fs-read/write` + 按需 `--allow-child-process`，并补反向绕过测试（直接 `import('node:fs')` 越界读写必须被拒）；在 `PRD.md` §2.2 诚实界定非容器/非内核边界（cgroup 原生内存、`Worker SIGKILL` 孤儿、`detached: true` 恶意逃逸）。
  - **精确契约与文案原文**：在 `PRD.md` §3.1–§3.5 补齐全部接口字段、入口签名、SQL DDL（含 `seq_id BIGSERIAL` 平序键）、审计脱敏铁律及全部用户可见文案原文。
  - **拆分 T2 为 T2a + T2b**：T2a 聚焦子进程底座、强杀/事件循环无阻塞/孙进程/Abort/`dispose()` 与共享 `.mjs` fixture + `.gitignore`（`.sandbox-tmp/`，默认工作区位于项目内满足规则 6）；T2b 聚焦 `--permission`、env 白名单、`fsMode`/跨平台 symlink+junction、sticky 违规标记（防 `try/catch` 吞异常）与输出防爆。
  - **跨节点查询闭环与围栏复用**：将 `server.ts` `GET /runs/:id/sandbox-executions` 纳入 T3 并复用 `pg-side-effects.ts` 的 `withFencedChildTransaction`，使 T5 与 T6 保持零重叠并行且 T6 可直接覆盖 AC-5 跨节点 HTTP 查询。
  - **`dispose()` 归属与 `main.ts` 可测性**：`WorkerRuntime` 不主动 `dispose()` 外部注入的 backend（仅 abort 自身在途 Run）；`MODE=api` 不创建 `ProcessSandboxBackend`；`main.ts` 抽出 `startRuntime(env)` 并在 `DEMO_SANDBOX=1` 下支持沙箱演示工具，使 T7 可真实命令验证。
  - **Windows 非阻塞强杀**：Windows 强杀改用异步 `execFile('taskkill', ...)` 避免同步阻塞事件循环。

---

## 任务清单

- [x] **T1** 定义 `@agent-infra/core` 沙箱策略/后端契约、错误码与 `@agent-infra/api` 事件映射（`dev-1`，`0e8a5e3`）
  - 依赖：无
  - 预计改动文件：`packages/core/src/sandbox.ts`, `packages/core/src/types.ts`, `packages/core/src/tool.ts`, `packages/core/src/index.ts`, `apps/api/src/run-store.ts`, `apps/api/src/loop-events.ts`
  - 完成标准：`node scripts/verify.mjs` 退出码为 0；严格按 `PRD.md` §3.1 与 §3.5 实现全部类型契约（`SandboxFsMode`、`SandboxExecutionStatus`、`SandboxKillReason`、`ToolSandboxPolicy`、`ResolvedToolSandboxPolicy`、`ToolSandboxEntrypoint`、`ToolSandboxSpec`、`SandboxExecutionRequest`、`SandboxExecutionTelemetry`、`SandboxExecutionResult`、`SandboxExecutionAuditInput`、`ToolSandboxBackend`、`defineSandboxedTool`）、`ToolDefinition.sandbox`、4 个新 `ToolErrorCode`、4 个新 `LoopProgressEvent`、4 个新 `RunEventType` 及 `mapLoopEvent` 穷尽映射，既有 84 项测试零回归。

- [x] **T2a** 实现 `ProcessSandboxBackend` 进程树执行底座、超时/取消物理强杀与共享 fixture（AC-2）（`dev-2`，`2655fcb`）
  - 依赖：T1
  - 预计改动文件：`.gitignore`, `packages/core/src/process-sandbox.ts`, `packages/core/src/sandbox-child-runner.mjs`, `packages/core/src/index.ts`, `packages/core/src/test-fixtures/sample-sandbox-tool.mjs`, `packages/core/src/process-sandbox.test.ts`
  - 完成标准：`npx vitest run packages/core/src/process-sandbox.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；`.gitignore` 加入 `.sandbox-tmp/` 且默认工作区位于项目内 `.sandbox-tmp/`；覆盖 `module`（使用 `pathToFileURL`）与 `script` 双入口、`observedLogLines` 回传、`timeoutMs` 物理强杀同步 CPU 死循环且**断言宿主事件循环定时器在死循环期间正常触发无阻塞**、`allowChildProcess: true` 派生孙进程超时强杀后子进程与孙进程全部退出（验证孙进程 PID 不存活）、POSIX 正常退出收尾清理同组孙进程、`AbortSignal` 秒级强杀返回 `aborted`、异步 `taskkill`（Windows）与进程组 `SIGKILL`（POSIX）、`maxMemoryMb` 参数透传校验及幂等 `dispose()` 清理在途进程。

- [x] **T2b** 实现 `--permission` 防绕过、环境剥离、路径穿越/sticky 违规标记与输出防爆（AC-3）（`dev-2`，`90f082b`）
  - 依赖：T2a
  - 预计改动文件：`packages/core/src/process-sandbox.ts`, `packages/core/src/sandbox-child-runner.mjs`, `packages/core/src/process-sandbox-security.test.ts`
  - 完成标准：`npx vitest run packages/core/src/process-sandbox-security.test.ts packages/core/src/process-sandbox.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；覆盖宿主机敏感 env（`DATABASE_URL`、`SECRET_API_KEY`）剥离与 `envAllowlist` 透传、`fsMode`（`none`/`readonly_workspace`/`readwrite_workspace`）校验、`../` 与跨平台符号链接逃逸（POSIX symlink / Windows junction）拦截、工具 `try/catch` 吞受控 API 违规仍强制返回 `SANDBOX_POLICY_VIOLATION`、**反向绕过测试**（工具直接 `import('node:fs')` 读写工作区外文件及 `allowChildProcess: false` 下直接 `child_process.spawn` 均被 Node `--permission` 拒绝并返回 `SANDBOX_POLICY_VIOLATION`）、临时工作区 100% 自动清理、以及 stdout/stderr 与超限 IPC 结果触发 `SANDBOX_OUTPUT_LIMIT` 并强杀进程树。

- [x] **T3** 扩展 PG 8 表 Schema（`sandbox_executions`）、复用围栏实现 `SandboxAuditStore` 并接入 `GET /runs/:id/sandbox-executions`（`dev-3`，`4a64a18`）
  - 依赖：T1（与 T2a/T2b 并行，零文件重叠）
  - 预计改动文件：`apps/api/src/db/schema.ts`, `apps/api/src/db/pg-side-effects.ts`（仅导出 `withFencedChildTransaction`）, `apps/api/src/sandbox-audit.ts`, `apps/api/src/db/pg-sandbox-audit-store.ts`, `apps/api/src/server.ts`, `apps/api/src/index.ts`, `apps/api/src/sandbox-audit.pg.test.ts`
  - 完成标准：`npx vitest run apps/api/src/sandbox-audit.pg.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；验证 `ensureSchema` 幂等创建 `sandbox_executions` 表（含 `seq_id BIGSERIAL` 与 `idx_sandbox_executions_run_order`）、`truncateAllTables` 清空生效、`InMemorySandboxAuditStore` 与 `PgSandboxAuditStore` 按 `(started_at ASC, seq_id ASC)` 有序读写、`PgSandboxAuditStore` 复用 `withFencedChildTransaction`（含 `lease_expires_at IS NULL` 检查）拦截旧 `fencing_token` 并抛出 `LeaseLostError` 且不写入脏行、以及 `GET /runs/:id/sandbox-executions` 的 200/404 行为（不修改 `pg-run-store.ts`）。

- [x] **T4** 在 `runAgentLoop` 中接入 `ToolSandboxBackend`、Fail-Closed 校验、沙箱事件与 HITL 联动（AC-1）（`dev-1`，`28f1c9e`）
  - 依赖：T1, T2b
  - 预计改动文件：`packages/core/src/loop.ts`, `packages/core/src/sandbox-loop.test.ts`
  - 完成标准：`npx vitest run packages/core/src/sandbox-loop.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；覆盖既有进程内工具零回归、存在 `tool.sandbox` 但缺 `sandboxBackend` 时立即按 `PRD.md` §3.5 原文 Fail-Closed 抛错、非法 Zod 参数不启动沙箱、正常沙箱执行（含 `module` 与 `script`）回传 `observedLogLines` 通过证据门禁、4 类沙箱错误码确定性回喂模型、`aborted` 返回 `stopped(aborted)`、`onSandboxExecution` 与 4 类沙箱事件按序发射，以及与 `requiresApproval` 组合时挂起前和拒绝后沙箱启动次数严格为 `0`、批准后精确执行 `1` 次。

- [x] **T5** 单机 `RunManager` 接入沙箱与审计存储及单机 HTTP/SSE/取消/HITL 全链路验收（AC-4）（`dev-3`，`71cb740`）
  - 依赖：T2b, T3, T4
  - 预计改动文件：`apps/api/src/run-manager.ts`, `apps/api/src/sandbox-single.test.ts`
  - 完成标准：`npx vitest run apps/api/src/sandbox-single.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；覆盖单机 `RunManager` 注入 `sandboxBackend` + `sandboxAuditStore`、SSE 完整产出 `tool.sandbox_started` / `tool.sandbox_finished` / `tool.sandbox_killed` / `tool.sandbox_violation`、`GET /runs/:id/sandbox-executions` 返回准确脱敏记录、运行中非合作同步死循环沙箱工具遭 `POST /runs/:id/cancel` 物理强杀并收敛至 `cancelled`，以及 `requiresApproval: true` + `sandbox` 组合工具端到端 HTTP 审批验收。

- [x] **T6** 分布式 `WorkerRuntime` / `WorkerExecutor` 接入沙箱执行、跨节点取消/失租物理强杀与 PG 16 验收（AC-5）（`dev-2`，`04a1db5`）
  - 依赖：T2b, T3, T4（与 T5 并行，零文件重叠）
  - 预计改动文件：`apps/api/src/distributed/worker-executor.ts`, `apps/api/src/distributed/worker-runtime.ts`, `apps/api/src/sandbox-distributed.pg.test.ts`
  - 完成标准：`npx vitest run apps/api/src/sandbox-distributed.pg.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；在真实 PostgreSQL 16 上覆盖分布式沙箱工具执行、`sandbox_executions` 落盘与跨节点 API `GET /runs/:id/sandbox-executions` + SSE 观测、跨节点 `cancel` 立即物理强杀非合作死循环沙箱进程树（验证子进程退出且 Run 收敛为 `cancelled`）、失租僵尸 Worker-1 沙箱进程树被本地 TTL 死线物理强杀且 `sandbox_executions` 无旧 token 脏行、Worker-2 干净接管完成任务（验证停 Worker-1 不误杀共享或独立的 Worker-2 沙箱），以及 `WorkerRuntime.stop()` 仅终止本 Worker 在途沙箱。

- [x] **T7** `main.ts` 抽出 `startRuntime` 贯通三模式沙箱/审计与停机清理并完成全量门禁验收（AC-6）（`dev-2`，`57294a6`）
  - 依赖：T5, T6
  - 预计改动文件：`apps/api/src/main.ts`, `apps/api/src/sandbox-main.test.ts`
  - 完成标准：`npx vitest run apps/api/src/sandbox-main.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；验证 `startRuntime` 在 `single`（含 `DEMO_SANDBOX=1` 走完 `POST /runs` -> SSE 沙箱事件 -> `GET /runs/:id/sandbox-executions`）、`api`（仅配 `PgSandboxAuditStore`，不创建 `ProcessSandboxBackend`）、`worker` 三模式下均正常启动且 `close()` 干净释放沙箱与数据库连接；既有 84 项与模块 6 全量测试全绿，所有手写源码文件 `<= 1000` 行，smoke run 通过。
