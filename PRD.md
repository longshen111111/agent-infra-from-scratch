# PRD：模块 6 — 工具沙箱与安全隔离层（Tool Sandbox & Process Isolation）

## 1. 背景与目标

当前 `agent-infra-from-scratch` 已完成模块 1–5（受控执行循环、异步 HTTP/SSE API、PostgreSQL 16 持久执行与副作用幂等、分布式多 Worker 调度与 Fencing 防脑裂、Human-in-the-Loop 人工审批挂起与恢复），基线为 `d5ee00f`（13 个测试文件，**84 / 84** 通过，`node scripts/verify.mjs` 全绿）。

但截至模块 5，所有工具的 `execute()` 仍在主 Worker Node.js 进程内直接执行，存在四类生产隐患（其中模块 2 设计笔记已明确将「非合作工具物理隔离与强杀」移交模块 6）：
1. **非合作工具无法取消**：若工具内部陷入同步死循环（`while (true) {}`）或忽略 `AbortSignal`，主 Worker 事件循环被锁死，既无法响应 `POST /runs/:id/cancel`，也会阻断心跳续租导致整机失联；
2. **进程树与孤儿泄漏**：工具若派生孙进程，仅中断父 Promise 无法清理底层子/孙进程；
3. **宿主机敏感信息与文件系统暴露**：工具与 Worker 共享 `process.env`（含 `DATABASE_URL` 等凭据）及宿主机文件系统读写权限；
4. **资源失控与输出防爆缺失**：单个失控工具的内存膨胀或海量 stdout/stderr 输出可能直接拖垮同进程内的其他并发 Run。

**本阶段目标**：在不破坏模块 1–5 现有架构与 84 项验收基线的前提下，为 `@agent-infra/core` 与 `@agent-infra/api`（单机与分布式多 Worker）补齐**跨平台 OS 子进程树沙箱（默认内置，三平台 CI 真跑）+ 可插拔 `ToolSandboxBackend` 契约 + 审计持久化与 SSE 观测**，实现：
- **可插拔沙箱后端**：通过 `ToolSandboxBackend` 抽象隔离执行底座，默认提供零外部依赖、原生兼容 Linux / macOS / Windows 的 `ProcessSandboxBackend`；
- **非合作工具物理强杀**：超时、Run 取消（`cancel`）、分布式失租（`LeaseLostError`）或 Worker 停机时，操作系统级强杀整棵子进程树（POSIX 进程组 `-pid` `SIGKILL` / Windows `taskkill /T /F`）；
- **四重隔离护栏**：环境变量白名单剥离（默认空集，零宿主机密钥泄露）、独立临时工作目录与路径穿越/符号链接逃逸拦截（`fsMode`）、V8 堆内存上限（`--max-old-space-size`）、stdout/stderr/IPC 输出字节硬限（`maxOutputBytes`）；
- **全链路观测与组合兼容**：SSE 实时输出沙箱生命周期事件，PostgreSQL 新增 `sandbox_executions` 审计表（带 Fencing 保护）与 `GET /runs/:id/sandbox-executions` 查询接口，并与模块 5 HITL 审批无缝组合（审批未通过绝不拉起沙箱子进程）。

### 核心可度量目标值
- 非合作同步死循环工具及派生孙进程的沙箱工具，在触发 `timeoutMs`、`POST /runs/:id/cancel` 或分布式 `LeaseLostError` 时被 OS 物理强杀，子进程与孙进程全部退出（存活数为 `0`），Worker 主进程事件循环持续响应。
- 未列进 `envAllowlist` 的宿主机敏感环境变量（如 `DATABASE_URL`、`SECRET_API_KEY`）在沙箱内严格为 `undefined`；`../` 路径穿越与越权写入 100% 拦截并返回 `SANDBOX_POLICY_VIOLATION`；临时工作目录在执行完成后清理率为 `100%`。
- 超限输出（`> maxOutputBytes`）在沙箱内立即触发进程树强杀并返回 `SANDBOX_OUTPUT_LIMIT`，Worker 进程零 OOM 崩溃。
- 声明 `sandbox` 的工具在未配置 `sandboxBackend` 时严格 Fail-Closed 抛错（绝不静默降级为进程内执行）；参数非法（Zod 校验失败）或 HITL 未批准/被拒绝时，沙箱子进程启动次数严格为 `0`。
- 模块 1–5 既有 **84 / 84** 项测试保持全绿（0 回归），新增模块 6 验收测试（AC-1 ~ AC-6）全量通过，全部手写源码文件 `<= 1000` 行，跨平台 `node scripts/verify.mjs` 退出码为 `0`。

---

## 2. 范围界定

### 2.1 本期包含（In Scope）
1. **沙箱契约与错误码扩展（`@agent-infra/core`）**：
   - 新增 `ToolSandboxPolicy`、`ToolSandboxSpec`、`SandboxExecutionRequest`、`SandboxExecutionTelemetry`、`SandboxExecutionResult`、`ToolSandboxBackend` 契约与 `defineSandboxedTool` 辅助工厂；
   - `ToolDefinition` 新增可选 `sandbox?: ToolSandboxSpec`（100% 向后兼容既有进程内工具）；
   - 扩展 `ToolErrorCode`（`TOOL_TIMEOUT`、`SANDBOX_KILLED`、`SANDBOX_POLICY_VIOLATION`、`SANDBOX_OUTPUT_LIMIT`）与 `LoopProgressEvent`（`tool_sandbox_started`、`tool_sandbox_killed`、`tool_sandbox_violation`、`tool_sandbox_finished`）。
2. **跨平台 OS 子进程树沙箱后端（`@agent-infra/core`）**：
   - 新增 `ProcessSandboxBackend` 与独立 ESM 子进程执行器 `sandbox-child-runner.mjs`（支持 `module` 与 `script` 两种入口）；
   - 实现进程组/进程树物理强杀、超时硬停、`AbortSignal` 秒级强杀、env 白名单剥离、独立临时 workspace 与路径/符号链接逃逸拦截、`--max-old-space-size` 内存硬限、`maxOutputBytes` 输出字节硬限、`observedLogLines` 安全回传以及 `dispose()` 停机清理。
3. **执行循环集成（`@agent-infra/core`）**：
   - `runAgentLoop` 支持注入 `sandboxBackend` 与 `onSandboxExecution` 回调；
   - 启动期 Fail-Closed 校验（存在 `tool.sandbox` 但未传入 `sandboxBackend` 立即抛错）；
   - 严格保证顺序：`repeated_tool_call_limit` -> Zod 参数校验 -> HITL `requiresApproval` 挂起 -> 沙箱隔离执行 -> 审计与 `observedLogLines` 登记。
4. **PostgreSQL 8 表 Schema 与 Fencing 审计存储（`@agent-infra/api`）**：
   - `schema.ts` 新增 `sandbox_executions` 表与索引，并纳入 `truncateAllTables`；
   - 新增独立模块 `sandbox-audit.ts`（`SandboxAuditStore` + `InMemorySandboxAuditStore`）与 `db/pg-sandbox-audit-store.ts`（`PgSandboxAuditStore`，支持可选 `RunFence` 行级 `FOR SHARE` 校验防僵尸写库，不触碰已达 995 行的 `pg-run-store.ts`）。
5. **SSE 事件、HTTP API 与单机/分布式全链路接入（`@agent-infra/api`）**：
   - `RunEventType` 与 `mapLoopEvent` 新增 `tool.sandbox_started`、`tool.sandbox_killed`、`tool.sandbox_violation`、`tool.sandbox_finished`；
   - `server.ts` 新增 `GET /runs/:id/sandbox-executions`；
   - `RunManager`、`WorkerRuntime` / `WorkerExecutor` 与 `main.ts` 接入 `sandboxBackend` 与 `sandboxAuditStore`，保证 `cancel`、`LeaseLostError` 与 `stop()` 均能物理强杀在途沙箱进程树并清理资源。
6. **完整单测与真实 PostgreSQL 16 分布式集成验收（AC-1 ~ AC-6）**。

### 2.2 本期不包含（Out of Scope）
- Docker / Firecracker / gVisor 容器化后端实现（本期提供 `ToolSandboxBackend` 可插拔契约，但不引入 Docker Daemon 依赖以保障三平台 CI 稳定运行）；
- 内核级 eBPF / seccomp / iptables 网络命名空间隔离（Node.js 跨平台进程沙箱不依赖 Linux root/CAP_SYS_ADMIN 权限）；
- 多租户 RBAC/FGA 策略引擎与前端 Web 监控面板。

---

## 3. 核心设计规格

### 3.1 `@agent-infra/core` 沙箱策略与可插拔后端契约

1. **策略与入口规格**（`packages/core/src/sandbox.ts`）：
   ```ts
   export type SandboxFsMode = 'none' | 'readonly_workspace' | 'readwrite_workspace';

   export interface ToolSandboxPolicy {
     /** 单次执行墙钟超时（毫秒，必须为正整数） */
     timeoutMs: number;
     /** 子进程 V8 堆内存上限（MB，正整数，默认 128，经 --max-old-space-size 注入） */
     maxMemoryMb?: number;
     /** stdout + stderr + 序列化结果总字节上限（正整数，默认 262144 = 256 KiB） */
     maxOutputBytes?: number;
     /** 允许透传给沙箱子进程的宿主机环境变量白名单；默认空数组（剥离全部宿主机环境变量） */
     envAllowlist?: string[];
     /** 文件系统隔离模式；默认 'readwrite_workspace' */
     fsMode?: SandboxFsMode;
   }

   export type ToolSandboxEntrypoint =
     | { kind: 'module'; modulePath: string; exportName?: string }
     | { kind: 'script'; code: string };

   export interface ToolSandboxSpec {
     policy: ToolSandboxPolicy;
     entrypoint: ToolSandboxEntrypoint;
     /** 可选预置只读/可写初始工作区文件（相对路径 -> UTF-8 内容） */
     workspaceFiles?: Record<string, string>;
   }
   ```

2. **`ToolDefinition` 扩展与 `defineSandboxedTool`**：
   - `ToolDefinition` 新增可选字段 `sandbox?: ToolSandboxSpec`。
   - 新增辅助工厂 `defineSandboxedTool({ name, description, inputSchema, requiresApproval?, sandbox })`，内部保留与 `ToolDefinition` 完全兼容的签名，其 `execute` 占位函数直接抛出 Fail-Closed 错误（防止绕过沙箱在进程内直接调用）。

3. **错误码与循环事件扩展**（`packages/core/src/types.ts`）：
   - `ToolErrorCode` 扩展为：
     `'TOOL_NOT_FOUND' | 'INVALID_ARGUMENTS' | 'TOOL_EXECUTION_ERROR' | 'APPROVAL_REJECTED' | 'TOOL_TIMEOUT' | 'SANDBOX_KILLED' | 'SANDBOX_POLICY_VIOLATION' | 'SANDBOX_OUTPUT_LIMIT'`
   - `LoopProgressEvent` 新增：
     - `tool_sandbox_started`: `{ type: 'tool_sandbox_started'; step: number; toolCallId: string; toolName: string; backend: string; timeoutMs: number; maxMemoryMb: number; maxOutputBytes: number; fsMode: SandboxFsMode }`
     - `tool_sandbox_killed`: `{ type: 'tool_sandbox_killed'; step: number; toolCallId: string; toolName: string; backend: string; reason: 'timeout' | 'aborted' | 'output_limit' | 'oom_or_signal'; durationMs: number; killedProcessTree: boolean; exitCode: number | null; signal: string | null }`
     - `tool_sandbox_violation`: `{ type: 'tool_sandbox_violation'; step: number; toolCallId: string; toolName: string; backend: string; violation: string; detail: string; durationMs: number }`
     - `tool_sandbox_finished`: `{ type: 'tool_sandbox_finished'; step: number; toolCallId: string; toolName: string; backend: string; status: SandboxExecutionStatus; durationMs: number; outputBytes: number; exitCode: number | null; signal: string | null; killedProcessTree: boolean; errorCode?: ToolErrorCode }`

4. **可插拔后端契约**（`ToolSandboxBackend`）：
   - `name: string`
   - `execute(request: SandboxExecutionRequest): Promise<SandboxExecutionResult>`
   - `dispose?(): Promise<void>`

### 3.2 `ProcessSandboxBackend` 与 `sandbox-child-runner.mjs` 隔离规范

1. **进程组隔离与跨平台整树强杀**：
   - 使用 `child_process.spawn(process.execPath, ['--max-old-space-size=<mb>', childRunnerPath], { cwd: workspaceDir, env: sanitizedEnv, stdio: ['ignore', 'pipe', 'pipe', 'ipc'], detached: process.platform !== 'win32', windowsHide: true })`。
   - 强杀函数 `killProcessTree(child)`:
     - POSIX（Linux / macOS）：先 `process.kill(-child.pid, 'SIGKILL')` 杀死整个进程组（含全部孙进程），捕获 `ESRCH` 后兜底 `child.kill('SIGKILL')`；
     - Windows：执行 `spawnSync('taskkill', ['/PID', String(child.pid), '/T', '/F'], { windowsHide: true })` 杀死整棵进程树，再兜底 `child.kill('SIGKILL')`。
   - `ProcessSandboxBackend` 维护所有在途子进程集合，`dispose()` 遍历强杀全部存活子进程树并等待退出与临时目录清理。

2. **环境变量白名单剥离**：
   - 默认仅向子进程注入最小非敏感运行变量（`SANDBOX_MODE=process`、`SANDBOX_WORKSPACE_DIR=<workspaceDir>`、`NODE_ENV=sandbox`；Windows 上仅按需透传保证 Node 启动与 `taskkill` 无异常的系统基础变量 `SYSTEMROOT` / `COMSPEC` / `WINDIR`，**严禁透传任意用户变量或凭据**）。
   - 仅当变量名显式出现在 `policy.envAllowlist` 中时，才从宿主机 `env` 读取并透传该键。

3. **临时工作区与路径安全护栏**：
   - 每次调用通过 `fs.mkdtemp` 创建独占临时工作目录，预置 `workspaceFiles`（同样做相对路径安全校验，禁止 `..` 与绝对路径），并在 `finally` 中 `fs.rm(..., { recursive: true, force: true })` 彻底删除。
   - `sandbox-child-runner.mjs` 向工具暴露受控 `sandbox` API（`workspaceDir`、`fsMode`、`readFile(relPath)`、`writeFile(relPath, content)`、`listFiles(relDir?)`、`recordObservedLogLines(lines)`）：
     - `fsMode === 'none'`：任何文件读取/写入/列目录均抛出 `SANDBOX_POLICY_VIOLATION`；
     - `fsMode === 'readonly_workspace'`：拒绝写入并抛出 `SANDBOX_POLICY_VIOLATION`；
     - 路径校验：解析目标路径及现有父目录 `realpathSync`，验证其严格位于 `realpathSync(workspaceDir)` 之内，拒绝 `../` 路径穿越、绝对路径逃逸与符号链接逃逸，抛出 `SANDBOX_POLICY_VIOLATION`。

4. **输出字节上限与 IPC 协议**：
   - 父进程实时累计 `stdout` + `stderr` 字节数，一旦超出 `maxOutputBytes` 立即强杀进程树并返回 `SANDBOX_OUTPUT_LIMIT`；
   - 子进程返回结果经 `ensureSerializable` 序列化后计算 UTF-8 字节数，若总输出字节数超出 `maxOutputBytes` 同样返回 `SANDBOX_OUTPUT_LIMIT`；
   - 成功时仅采纳正整数数组形式的 `observedLogLines`，供宿主引擎写入可信 `LoopState.observedLogLines`。

### 3.3 `runAgentLoop` 沙箱执行流与 HITL 兼容

1. 启动前置校验（Fail-Closed）：若 `tools` 中存在任意声明了 `sandbox` 的工具，且未传入 `sandboxBackend`，`runAgentLoop` 立即抛出明确错误。
2. 工具调用顺序严格保持：
   `abortSignal` 检查 -> `repeated_tool_call_limit` -> Zod 参数校验 -> HITL `requiresApproval` 检查与挂起 -> 若工具声明 `sandbox` 则通过 `sandboxBackend.execute(...)` 执行，否则走原有 `executeValidatedTool(...)`。
3. 沙箱事件发射顺序：
   `tool_started` -> `tool_sandbox_started` ->（按结果发射 `tool_sandbox_killed` 或 `tool_sandbox_violation`）-> `tool_sandbox_finished` -> `onSandboxExecution` 审计落盘 -> `tool_finished`。
4. 若沙箱返回 `status: 'aborted'`，与模块 2/4/5 一致直接返回 `stopped(aborted)`，绝不伪装成普通工具错误回喂模型；若返回 `TOOL_TIMEOUT` / `SANDBOX_KILLED` / `SANDBOX_POLICY_VIOLATION` / `SANDBOX_OUTPUT_LIMIT`，按确定性 `tool` 错误消息回喂模型（`retryable: false`），并记录进 `trace`。

### 3.4 PostgreSQL 审计表、HTTP API 与单机/分布式接入

1. **PostgreSQL 表结构**（`apps/api/src/db/schema.ts`）：
   - 新增第 8 张表 `sandbox_executions`（外键 `run_id REFERENCES runs(run_id) ON DELETE CASCADE`）与索引 `idx_sandbox_executions_run_id (run_id, created_at ASC)`；
   - `truncateAllTables` 同步清理 `sandbox_executions`。
2. **独立审计存储**（不增加 `pg-run-store.ts` 行数）：
   - `SandboxAuditStore`：`recordSandboxExecution(input, fence?)`、`listSandboxExecutionsByRun(runId)`；
   - `InMemorySandboxAuditStore`（内存实现，供单机无 DB 模式与单测使用）；
   - `PgSandboxAuditStore`（PostgreSQL 实现；当提供 `fence` 时在事务内执行 `SELECT lease_owner, fencing_token FROM runs WHERE run_id = $1 FOR SHARE` 校验围栏，不匹配直接抛出 `LeaseLostError`，防止僵尸 Worker 污染审计表）。
3. **HTTP API**（`apps/api/src/server.ts`）：
   - `GET /runs/:id/sandbox-executions`：Run 不存在返回 `404`，存在返回 `200 OK` `{ runId, executions }`（按执行先后排序）。
4. **单机与分布式集成**：
   - `RunManager` 支持可选 `sandboxBackend` 与 `sandboxAuditStore`；
   - `WorkerRuntime` / `WorkerExecutor` 支持可选 `sandboxBackend` 与 `sandboxAuditStore`：
     - `cancel` / `lease_lost` / `shutdown` 触发 `active.abortController.abort(...)`，穿透至 `sandboxBackend.execute(...)` 立即物理强杀沙箱进程树；
     - 审计写入携带 `fence`，遇到 `LeaseLostError` 时触发 `triggerLeaseLost` 并静默退出；
     - `WorkerRuntime.stop()` 结束后调用 `sandboxBackend?.dispose?.()`，确保进程池退出无遗留子进程；
   - `main.ts` 在 `single` / `api` / `worker` 三模式下贯通默认 `ProcessSandboxBackend` 与 `InMemorySandboxAuditStore` / `PgSandboxAuditStore`，并在优雅停机钩子中调用 `sandboxBackend.dispose()`。

---

## 4. 验收标准（AC-1 ~ AC-6）

- **AC-1（核心契约、向后兼容与 Fail-Closed）**：既有进程内工具零回归；沙箱工具未提供 `sandboxBackend` 时立即抛错（Fail-Closed）；非法 Zod 参数不启动沙箱子进程；`module` 与 `script` 入口均可正常执行并通过 `observedLogLines` 证据门禁。
- **AC-2（非合作工具超时强杀与进程树清理）**：同步 CPU 死循环工具在 `timeoutMs` 后被物理强杀返回 `TOOL_TIMEOUT` 且不阻塞宿主事件循环；派生孙进程的沙箱工具超时强杀后，子进程与孙进程均彻底退出（验证孙进程 PID 不存活）。
- **AC-3（环境剥离、路径穿越拦截与输出防爆）**：宿主机敏感 env（`DATABASE_URL` 等）对沙箱不可见，仅 `envAllowlist` 透传；`fsMode`（`none` / `readonly_workspace` / `readwrite_workspace`）与 `../` / 符号链接逃逸 100% 拦截并返回 `SANDBOX_POLICY_VIOLATION`，临时工作目录自动清理；超限输出立即强杀返回 `SANDBOX_OUTPUT_LIMIT`。
- **AC-4（单机 HTTP/SSE + 取消物理强杀 + HITL 组合）**：单机跑通沙箱工具与 SSE 事件流及 `GET /runs/:id/sandbox-executions`；运行中同步死循环沙箱工具收到 `POST /runs/:id/cancel` 后被物理强杀并收敛为 `cancelled`；`requiresApproval: true` + `sandbox` 组合工具挂起前与拒绝后沙箱执行 `0` 次，批准后精确执行 `1` 次。
- **AC-5（分布式 PG 16 多 Worker：跨节点取消、失租 Fencing 物理强杀与审计围栏）**：分布式模式下 `sandbox_executions` 落盘且跨节点查询/SSE 一致；跨节点取消立即物理强杀非合作死循环沙箱进程树；失租僵尸 Worker 的沙箱进程树被本地 TTL 死线物理强杀、其围栏审计写入被 `PgSandboxAuditStore` 拒绝，新 Worker 干净接管完成任务。
- **AC-6（跨平台全量门禁与零回归）**：模块 1–5 既有 84 项测试全绿，模块 6 全量测试通过，`node scripts/verify.mjs`（含单文件 `<= 1000` 行、`tsc --noEmit`、`vitest`、smoke run）退出码为 `0`，无平台专属假设。
