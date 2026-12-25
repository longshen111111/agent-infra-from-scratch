# PRD：模块 6 — 工具沙箱与安全隔离层（Tool Sandbox & Process Isolation）

## 1. 背景与目标

当前 `agent-infra-from-scratch` 已完成模块 1–5（受控执行循环、异步 HTTP/SSE API、PostgreSQL 16 持久执行与副作用幂等、分布式多 Worker 调度与 Fencing 防脑裂、Human-in-the-Loop 人工审批挂起与恢复），基线为 `d5ee00f`（13 个测试文件，**84 / 84** 通过，`node scripts/verify.mjs` 全绿）。

但截至模块 5，所有工具的 `execute()` 仍在主 Worker Node.js 进程内直接执行，存在四类生产隐患（模块 2 笔记已明确将「非合作工具物理隔离与强杀」移交模块 6）：
1. **非合作工具无法取消**：若工具内部陷入同步死循环（`while (true) {}`）或忽略 `AbortSignal`，主 Worker 事件循环会被锁死，无法响应 `POST /runs/:id/cancel`，且会阻断心跳续租导致整机失联；
2. **进程树清理缺失**：若工具派生了孙进程，仅中断父 Promise 无法清理底层进程树；
3. **宿主机敏感环境变量与文件系统暴露**：工具与 Worker 共享 `process.env`（含 `DATABASE_URL` 等凭据）及宿主机文件系统读写权限；
4. **资源与输出失控**：单个失控工具的堆内存膨胀或海量 stdout/stderr 输出可能直接拖垮同进程内的其他并发 Run。

**本阶段目标**：在不破坏模块 1–5 现有架构与 84 项验收基线的前提下，为 `@agent-infra/core` 与 `@agent-infra/api`（单机与分布式多 Worker）补齐**跨平台 OS 子进程树沙箱（默认内置，三平台 CI 真跑）+ 可插拔 `ToolSandboxBackend` 契约 + 审计持久化与 SSE 观测**：
- **可插拔沙箱后端**：通过 `ToolSandboxBackend` 抽象隔离执行底座，默认提供零外部依赖、原生兼容 Linux / macOS / Windows 的 `ProcessSandboxBackend`；
- **非合作工具物理强杀**：超时、Run 取消（`cancel`）、分布式失租（`LeaseLostError`）或进程停机时，操作系统级强杀整棵子进程树（POSIX 进程组 `-pid` `SIGKILL` / Windows 异步 `taskkill /T /F`）；
- **运行时隔离护栏**：
  - 启用 Node 22.13+ 稳定特性 `--permission` 在运行时层拦截未授权 `node:fs` 越界读写（含 Linux `/proc/<ppid>/environ` 等工作区外文件）及默认禁止派生子进程（`allowChildProcess: false`）；
  - 子进程 `process.env` 经白名单严格剥离（默认空集，不传入宿主机 `DATABASE_URL` 等敏感 env）；
  - 独立临时工作区（默认位于项目内被 `.gitignore` 忽略的 `.sandbox-tmp/`，可配置）+ `realpath` 路径穿越/符号链接逃逸拦截 + 不可被 `try/catch` 抹除的违规标记；
  - V8 JS 堆上限通过 `--max-old-space-size` 约束，stdout/stderr/IPC 总输出字节数由父进程实时硬限（`maxOutputBytes`）；
- **全链路观测与组合兼容**：SSE 实时输出沙箱生命周期事件，PostgreSQL 新增 `sandbox_executions` 审计表（复用 `withFencedChildTransaction` 实现 `FOR SHARE` 围栏保护）与 `GET /runs/:id/sandbox-executions` 查询接口，并与模块 5 HITL 审批无缝组合（审批未通过绝不拉起沙箱子进程）。

### 核心可度量目标值
- 非合作同步死循环工具及显式允许派生孙进程（`allowChildProcess: true`）的沙箱工具，在触发 `timeoutMs`、`POST /runs/:id/cancel` 或分布式 `LeaseLostError` 时被 OS 物理强杀，子进程与同树孙进程存活数为 `0`，宿主机事件循环在死循环期间仍能按时触发定时器（零阻塞）。
- 未列进 `envAllowlist` 的宿主机敏感环境变量在沙箱子进程 `process.env` 中严格为 `undefined`；无论走受控 `sandbox.*` API（含被工具 `try/catch` 吞掉异常）还是直接 `import('node:fs')` 越界读写工作区外文件，均被拦截并返回 `SANDBOX_POLICY_VIOLATION`；临时工作目录执行结束后清理率为 `100%`。
- 超限输出（`> maxOutputBytes`）立即触发进程树强杀并返回 `SANDBOX_OUTPUT_LIMIT`，宿主进程存活零崩溃。
- 声明 `sandbox` 的工具在未配置 `sandboxBackend` 时严格 Fail-Closed 抛错；参数非法（Zod 校验失败）或 HITL 未批准/被拒绝时，沙箱子进程启动次数严格为 `0`，批准后精确执行 `1` 次。
- 模块 1–5 既有 **84 / 84** 项测试零回归，新增模块 6 验收测试（AC-1 ~ AC-6）全量通过，全部手写源码文件 `<= 1000` 行，跨平台 `node scripts/verify.mjs` 退出码为 `0`。

---

## 2. 范围界定

### 2.1 本期包含（In Scope）
1. **沙箱契约与错误码扩展（`@agent-infra/core`）**：完整类型契约、`defineSandboxedTool` 辅助工厂、4 个新 `ToolErrorCode`、4 个新 `LoopProgressEvent` 与 `@agent-infra/api` 中 4 个对应 `RunEventType` 及 `mapLoopEvent` 穷尽映射。
2. **跨平台 OS 子进程树沙箱后端（`@agent-infra/core`）**：`ProcessSandboxBackend` 与独立 ESM 子进程执行器 `sandbox-child-runner.mjs`（支持 `module` 与 `script` 双入口），包含超时/取消/输出超限物理强杀、Node `--permission` 底层文件系统与子进程权限拦截、env 白名单、受控 workspace + sticky 违规标记、V8 堆参数透传与幂等 `dispose()`。
3. **执行循环集成（`@agent-infra/core`）**：`runAgentLoop` 注入 `sandboxBackend` 与 `onSandboxExecution`，启动期 Fail-Closed 校验，严格保证 `repeated_tool_call_limit` -> Zod 校验 -> HITL 审批 -> 沙箱执行顺序。
4. **PostgreSQL 8 表 Schema、Fencing 审计存储与查询路由（`@agent-infra/api`）**：`schema.ts` 新增 `sandbox_executions` 表与有序索引、`sandbox-audit.ts`（`InMemorySandboxAuditStore`）、`db/pg-sandbox-audit-store.ts`（复用 `pg-side-effects.ts` 的 `withFencedChildTransaction`）、`server.ts` 新增 `GET /runs/:id/sandbox-executions`（不触碰已达 995 行的 `pg-run-store.ts`）。
5. **单机、分布式 Worker 与 `main.ts` 接入（`@agent-infra/api`）**：`RunManager`、`WorkerRuntime` / `WorkerExecutor`、`main.ts` 三模式贯通（`api` 模式仅持 `PgSandboxAuditStore`，不创建 `ProcessSandboxBackend`）与停机资源清理。
6. **完整单测与真实 PostgreSQL 16 分布式集成验收（AC-1 ~ AC-6）**。

### 2.2 本期不包含（Out of Scope）与安全边界说明
- **非容器/非内核强隔离边界**：本期基于 Node 22+ `--permission` 与 OS 子进程组实现跨平台进程隔离，**不**提供以下内核级能力（留待后续通过 `ToolSandboxBackend` 接入 Docker / Firecracker / gVisor 后端解决）：
  - cgroup 物理内存上限（`--max-old-space-size` 约束 V8 JS 堆，不限制原生 `Buffer`/`ArrayBuffer` 堆外分配）；
  - Linux `PR_SET_PDEATHSIG` / Windows Job Object（不覆盖「Worker 自身遭 `SIGKILL` 硬杀后已 detached 的沙箱孤儿回收」及「显式启用 `allowChildProcess: true` 后恶意代码主动 `detached: true` 脱离进程组」）；
  - 网络命名空间 / seccomp / iptables 级网络封锁。
- 不引入 Docker Daemon 依赖（保障 Linux / macOS / Windows 三平台 CI 离线稳定运行）。
- 不含多租户 RBAC/FGA 策略引擎与前端 Web 审批/监控面板。

---

## 3. 核心设计规格

### 3.1 `@agent-infra/core` 精确契约定义

1. **沙箱策略、入口与状态类型**（`packages/core/src/sandbox.ts`）：
   ```ts
   export type SandboxFsMode = 'none' | 'readonly_workspace' | 'readwrite_workspace';

   export type SandboxExecutionStatus =
     | 'success'
     | 'timeout'
     | 'killed'
     | 'policy_violation'
     | 'output_limit'
     | 'aborted'
     | 'error';

   export type SandboxKillReason = 'timeout' | 'aborted' | 'output_limit' | 'oom_or_signal';

   export interface ToolSandboxPolicy {
     /** 单次执行墙钟超时（毫秒，正整数） */
     timeoutMs: number;
     /** 子进程 V8 堆内存上限（MB，正整数，默认 128，通过 --max-old-space-size 注入） */
     maxMemoryMb?: number;
     /** stdout + stderr + 序列化 IPC 结果总字节上限（正整数，默认 262144） */
     maxOutputBytes?: number;
     /** 允许透传给子进程 process.env 的宿主机环境变量名白名单；默认 [] */
     envAllowlist?: string[];
     /** 文件系统隔离模式；默认 'readwrite_workspace' */
     fsMode?: SandboxFsMode;
     /** 是否允许沙箱内派生子进程；默认 false（由 Node --permission 底层拦截） */
     allowChildProcess?: boolean;
   }

   export interface ResolvedToolSandboxPolicy {
     timeoutMs: number;
     maxMemoryMb: number;
     maxOutputBytes: number;
     envAllowlistCount: number;
     fsMode: SandboxFsMode;
     allowChildProcess: boolean;
   }

   export type ToolSandboxEntrypoint =
     | { kind: 'module'; modulePath: string; exportName?: string }
     | { kind: 'script'; code: string };

   export interface ToolSandboxSpec {
     policy: ToolSandboxPolicy;
     entrypoint: ToolSandboxEntrypoint;
     /** 可选预置工作区初始文件（相对路径 -> UTF-8 文本，禁止 .. 与绝对路径） */
     workspaceFiles?: Record<string, string>;
   }

   export interface SandboxExecutionRequest {
     runId: string;
     step: number;
     toolCallId: string;
     toolName: string;
     args: unknown;
     spec: ToolSandboxSpec;
     abortSignal?: AbortSignal;
   }

   export interface SandboxExecutionTelemetry {
     backend: string;
     status: SandboxExecutionStatus;
     startedAt: string;
     finishedAt: string;
     durationMs: number;
     pid?: number;
     exitCode: number | null;
     signal: string | null;
     killedProcessTree: boolean;
     killReason?: SandboxKillReason;
     outputBytes: number;
     policy: ResolvedToolSandboxPolicy;
     errorCode?: ToolErrorCode;
     violation?: string;
     violationDetail?: string;
   }

   export interface SandboxExecutionResult {
     outcome: ExecuteToolOutcome;
     observedLogLines?: number[];
     telemetry: SandboxExecutionTelemetry;
   }

   export interface SandboxExecutionAuditInput {
     runId: string;
     step: number;
     toolCallId: string;
     toolName: string;
     telemetry: SandboxExecutionTelemetry;
   }

   export interface ToolSandboxBackend {
     readonly name: string;
     execute(request: SandboxExecutionRequest): Promise<SandboxExecutionResult>;
     /** 幂等清理钩子：强杀当前 backend 名下全部在途沙箱进程树并清理临时工作区 */
     dispose?(): Promise<void>;
   }
   ```

2. **`module` 与 `script` 入口精确调用签名**：
   - 子进程向工具传入 `(args, ctx)`，其中：
     ```ts
     // 子进程内工具收到的上下文对象（零宿主机闭包引用）
     ctx = {
       runId: string,
       step: number,
       toolCallId: string,
       toolName: string,
       sandbox: {
         workspaceDir: string,
         fsMode: SandboxFsMode,
         readFile(relPath: string): string,
         writeFile(relPath: string, content: string): void,
         listFiles(relDir?: string): string[],
         recordObservedLogLines(lines: number[]): void,
       },
     }
     ```
   - `kind: 'module'`：子进程使用 `pathToFileURL(path.resolve(modulePath)).href` 动态 `import()`（支持 `.mjs` / `.js`），读取 `exportName ? mod[exportName] : mod.default`（必须为函数），调用 `await fn(args, ctx)`。
   - `kind: 'script'`：子进程构造 `const AsyncFunction = Object.getPrototypeOf(async function () {}).constructor; const fn = new AsyncFunction('args', 'ctx', code);`，调用 `await fn(args, ctx)`。

3. **`ToolDefinition` 扩展与 `defineSandboxedTool`**：
   - `ToolDefinition` 新增可选字段 `sandbox?: ToolSandboxSpec`。
   - `defineSandboxedTool({ name, description, inputSchema, requiresApproval?, sandbox })` 返回兼容 `ToolDefinition` 的对象，其 `execute` 占位直接抛出 Fail-Closed 错误（原文见 §3.5）。

4. **错误码与循环事件扩展**（`packages/core/src/types.ts` & `apps/api/src/run-store.ts` & `apps/api/src/loop-events.ts`）：
   - `ToolErrorCode` 新增：`'TOOL_TIMEOUT' | 'SANDBOX_KILLED' | 'SANDBOX_POLICY_VIOLATION' | 'SANDBOX_OUTPUT_LIMIT'`
   - `LoopProgressEvent` 新增 4 种事件（1:1 映射为 `RunEventType`）：
     - `tool_sandbox_started` -> `'tool.sandbox_started'`：`{ step, toolCallId, toolName, backend, timeoutMs, maxMemoryMb, maxOutputBytes, fsMode, allowChildProcess }`
     - `tool_sandbox_killed` -> `'tool.sandbox_killed'`：`{ step, toolCallId, toolName, backend, reason: SandboxKillReason, durationMs, killedProcessTree, exitCode, signal }`
     - `tool_sandbox_violation` -> `'tool.sandbox_violation'`：`{ step, toolCallId, toolName, backend, violation, detail, durationMs }`
     - `tool_sandbox_finished` -> `'tool.sandbox_finished'`：`{ step, toolCallId, toolName, backend, status, durationMs, outputBytes, exitCode, signal, killedProcessTree, errorCode? }`
   - **审计与事件脱敏铁律**：所有 SSE 事件与 `sandbox_executions` 审计记录**严禁写入原始 `args`、原始 `stdout`/`stderr` 内容或环境变量值**。

### 3.2 `ProcessSandboxBackend` 与 `sandbox-child-runner.mjs` 隔离规范

1. **工作区根目录与 `.gitignore`**：
   - 构造函数：`new ProcessSandboxBackend({ workspaceBaseDir?: string, defaultMaxMemoryMb?: number, defaultMaxOutputBytes?: number, hostEnv?: NodeJS.ProcessEnv })`。
   - `workspaceBaseDir` 默认为 `path.join(process.cwd(), '.sandbox-tmp')`（不往项目目录外写东西，满足 `AGENTS.md` 规则 6），并在 `.gitignore` 中添加 `.sandbox-tmp/`。
   - 每次调用通过 `fs.promises.mkdtemp(path.join(workspaceBaseDir, 'sbx-'))` 创建独占临时工作区，预置 `workspaceFiles`（拒绝 `..` / 绝对路径 / 路径逃逸），并在 `finally` 中 `fs.promises.rm(workspaceDir, { recursive: true, force: true })` 彻底删除。

2. **Node `--permission` 与 `--max-old-space-size` 参数构造**：
   - 必选参数：`--max-old-space-size=${maxMemoryMb}`、`--permission`；
   - `--allow-fs-read`：始终包含 `childRunnerPath`（及 `kind === 'module'` 时的 `resolvedModulePath`）；仅当 `fsMode === 'readonly_workspace' || fsMode === 'readwrite_workspace'` 时追加 `workspaceDir`；
   - `--allow-fs-write`：仅当 `fsMode === 'readwrite_workspace'` 时传入 `workspaceDir`；
   - `--allow-child-process`：仅当 `policy.allowChildProcess === true` 时传入。
   - 暴露只读方法或内部构建函数便于单测核验实际传给子进程的 V8/权限参数。

3. **跨平台整树物理强杀（异步非阻塞）**：
   - `spawn(process.execPath, [...nodeArgs, childRunnerPath], { cwd: workspaceDir, env: sanitizedEnv, stdio: ['ignore', 'pipe', 'pipe', 'ipc'], detached: process.platform !== 'win32', windowsHide: true })`。
   - `killProcessTree(child)` 返回 `Promise<void>`：
     - POSIX：`process.kill(-child.pid, 'SIGKILL')`（捕获 `ESRCH` 后兜底 `child.kill('SIGKILL')`）；
     - Windows：使用异步 `execFile('taskkill', ['/PID', String(child.pid), '/T', '/F'], { windowsHide: true })`（不阻塞事件循环），出错时兜底 `child.kill('SIGKILL')`。
   - 触发时机：`timeoutMs` 到期、`abortSignal` 触发、`stdout + stderr` 超出 `maxOutputBytes`、`dispose()` 调用；此外当 `allowChildProcess === true` 且在 POSIX 上子进程正常退出后，收尾发送一次 `process.kill(-pgid, 'SIGKILL')`（忽略 `ESRCH`）清理同组残留孙进程。
   - **`dispose()` 生命周期归属与幂等性**：`ProcessSandboxBackend.dispose()` 严格幂等（可重复调用安全返回）。`WorkerRuntime` **不**主动 `dispose()` 外部注入的 `sandboxBackend`（避免多 Worker 共享同一 backend 时停一个误杀另一个）；`WorkerRuntime.stop()` 仅 abort 本 Worker 名下在途 Run（从而精确强杀属于本 Worker 的沙箱进程树）；由创建 `ProcessSandboxBackend` 的所有者（`main.ts` 停机钩子或测试 `afterEach`）调用 `dispose()`。

4. **环境变量白名单剥离**：
   - 子进程 `env` 默认仅含 `SANDBOX_MODE=process`、`SANDBOX_WORKSPACE_DIR=<workspaceDir>`、`NODE_ENV=sandbox`（Windows 额外仅透传保证 Node 与系统运行时启动所需的 `SYSTEMROOT` / `COMSPEC` / `WINDIR` 若存在）。
   - 仅当变量名显式在 `policy.envAllowlist` 中时才从 `hostEnv` 拷贝该值。

5. **受控 API、Sticky 违规标记与输出字节硬限**：
   - `sandbox-child-runner.mjs` 维护不可被工具代码清除的模块级 `recordedViolation: { violation: string; detail: string } | null`。
   - 任何受控 `sandbox.*` 校验失败（`FS_DISABLED` / `FS_READONLY` / `PATH_TRAVERSAL` / `SYMLINK_ESCAPE`）均先写入 `recordedViolation` 再抛出 `SandboxPolicyViolationError`；即使工具 `try/catch` 吞掉该异常并返回正常值，runner 发送结果前检查 `recordedViolation`，仍强制上报 `policy_violation`！
   - 若工具代码绕过 `sandbox.*` 直接调用 `node:fs` 或 `node:child_process` 触发 Node `--permission` 的 `ERR_ACCESS_DENIED`（未捕获），runner 统一映射为 `policy_violation`（`violation: 'PERMISSION_DENIED'`）。
   - 父进程实时统计 `stdout` + `stderr` 字节数，一旦超出 `maxOutputBytes` 立即强杀进程树并返回 `SANDBOX_OUTPUT_LIMIT`；IPC 返回结果同样在父进程校验总 UTF-8 字节数（`stdoutBytes + stderrBytes + ipcPayloadBytes > maxOutputBytes` 则返回 `SANDBOX_OUTPUT_LIMIT`，防止子进程绕过检查）。

### 3.3 `runAgentLoop` 沙箱执行流与 HITL 兼容

1. `RunAgentLoopParams` 新增可选字段：
   - `sandboxBackend?: ToolSandboxBackend`
   - `onSandboxExecution?: (input: SandboxExecutionAuditInput) => Promise<void> | void`
2. 启动前置校验（Fail-Closed）：若 `tools` 中存在声明了 `sandbox` 的工具且未传入 `sandboxBackend`，立即抛出错误（原文见 §3.5）。
3. 工具执行顺序：`abortSignal` 检查 -> `repeated_tool_call_limit` -> Zod 校验 -> HITL `requiresApproval` 检查与挂起 -> 若 `tool.sandbox` 存在则经 `sandboxBackend.execute(...)` 执行，否则沿用 `executeValidatedTool(...)`。
4. 沙箱事件发射顺序：
   `tool_started` -> `tool_sandbox_started` ->（若 `telemetry.killedProcessTree && telemetry.killReason` 发 `tool_sandbox_killed`；若 `telemetry.status === 'policy_violation'` 发 `tool_sandbox_violation`）-> `tool_sandbox_finished` -> `onSandboxExecution` -> `tool_finished`。
5. 沙箱成功返回 `observedLogLines` 时校验正整数后登记至 `state.observedLogLines`；返回 `aborted` 时直接退出返回 `stopped(aborted)`；返回 `TOOL_TIMEOUT` / `SANDBOX_KILLED` / `SANDBOX_POLICY_VIOLATION` / `SANDBOX_OUTPUT_LIMIT` 时按确定性 tool error 回喂模型（`retryable: false`）。

### 3.4 PostgreSQL 审计表、Fencing 审计存储与 HTTP API

1. **PostgreSQL 表结构**（`apps/api/src/db/schema.ts`）：
   ```sql
   CREATE TABLE IF NOT EXISTS sandbox_executions (
     seq_id              BIGSERIAL NOT NULL,
     execution_id        TEXT PRIMARY KEY,
     run_id              TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
     step                INTEGER NOT NULL,
     tool_call_id        TEXT NOT NULL,
     tool_name           TEXT NOT NULL,
     backend             TEXT NOT NULL,
     status              TEXT NOT NULL CHECK (status IN ('success', 'timeout', 'killed', 'policy_violation', 'output_limit', 'aborted', 'error')),
     duration_ms         INTEGER NOT NULL,
     exit_code           INTEGER,
     signal              TEXT,
     killed_process_tree BOOLEAN NOT NULL DEFAULT FALSE,
     output_bytes        INTEGER NOT NULL DEFAULT 0,
     policy_json         JSONB NOT NULL,
     error_code          TEXT,
     violation_detail    TEXT,
     started_at          TIMESTAMPTZ NOT NULL,
     finished_at         TIMESTAMPTZ NOT NULL,
     created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
   );

   CREATE INDEX IF NOT EXISTS idx_sandbox_executions_run_order
     ON sandbox_executions (run_id, started_at ASC, seq_id ASC);
   ```
   `truncateAllTables(pool)` 同步纳入 `sandbox_executions`。

2. **审计记录契约与双实现**（`apps/api/src/sandbox-audit.ts` & `apps/api/src/db/pg-sandbox-audit-store.ts`）：
   ```ts
   export interface SandboxExecutionRecord {
     executionId: string;
     runId: string;
     step: number;
     toolCallId: string;
     toolName: string;
     backend: string;
     status: SandboxExecutionStatus;
     durationMs: number;
     exitCode: number | null;
     signal: string | null;
     killedProcessTree: boolean;
     outputBytes: number;
     policy: ResolvedToolSandboxPolicy;
     errorCode?: ToolErrorCode;
     violationDetail?: string;
     startedAt: string;
     finishedAt: string;
   }

   export interface SandboxAuditStore {
     recordSandboxExecution(
       input: SandboxExecutionAuditInput,
       fence?: RunFence,
     ): Promise<SandboxExecutionRecord>;
     listSandboxExecutionsByRun(runId: string): Promise<SandboxExecutionRecord[]>;
   }
   ```
   - `PgSandboxAuditStore` 复用 `apps/api/src/db/pg-side-effects.ts` 导出的 `withFencedChildTransaction`（含 `runs FOR SHARE` + `lease_owner` + `fencing_token` + `lease_expires_at !== null` 完整围栏语义），并支持 `.withFence(fence)` 便捷绑定；不修改 `pg-run-store.ts`。

3. **HTTP API**（`apps/api/src/server.ts`）：
   - `CreateRunServerOptions` 新增可选 `sandboxAuditStore?: SandboxAuditStore`。
   - 新增路由 `GET /runs/:id/sandbox-executions`：
     - Run 不存在 -> `404` `{ error: 'Run "<runId>" not found' }`；
     - Run 存在 -> `200 OK` `{ runId, executions }`（未注入 `sandboxAuditStore` 时返回 `[]`）。

4. **`main.ts` 三模式贯通与可测启动入口**：
   - 抽取 `startRuntime(env)`（返回 `{ mode, address?, close(): Promise<void> }`，不注册 `process.exit`），`bootstrap(env)` 调用 `startRuntime(env)` 并绑定信号处理至 `close()`；
   - `MODE=single`：创建 `ProcessSandboxBackend` + (`PgSandboxAuditStore` 若配 `DATABASE_URL` 否则 `InMemorySandboxAuditStore`)，接入 `RunManager` 与 `createRunServer`；当 `DEMO_SANDBOX=1` 时演示工具 `read_logs` 使用沙箱模式执行；`close()` 关闭 HTTP server、pool 并 `await sandboxBackend.dispose()`；
   - `MODE=api`：仅创建 `PgSandboxAuditStore` 传入 `createRunServer`（服务 `GET /runs/:id/sandbox-executions`，**不**创建 `ProcessSandboxBackend`）；
   - `MODE=worker`：创建 `ProcessSandboxBackend` + `PgSandboxAuditStore` 传入 `WorkerRuntime`，`close()` 先 `worker.stop()` 再 `sandboxBackend.dispose()`、关闭 `eventBus` 与 `pool`。

### 3.5 用户可见文案原文清单（严格遵守 AGENTS 规则 7）

开发者在实现中涉及下列用户可见错误、日志或描述文案时，必须使用以下原文模板：
1. `runAgentLoop` Fail-Closed 缺后端报错：
   ``Tool "${toolName}" declares sandbox execution, but no sandboxBackend was provided to runAgentLoop``
2. `defineSandboxedTool` 占位 `execute` 报错：
   ``Sandboxed tool "${name}" cannot be executed directly in-process; provide a ToolSandboxBackend``
3. `GET /runs/:id/sandbox-executions` 404 错误：
   ``Run "${runId}" not found``
4. `main.ts` 启动路由清单新增行（`single` 与 `api` 模式）：
   ``  GET  http://${host}:${actualPort}/runs/:id/sandbox-executions``
5. `main.ts` `DEMO_SANDBOX=1` 沙箱演示工具描述：
   `Read diagnostic log lines in an isolated sandbox process`
6. 沙箱工具回喂给模型的确定性错误文案模板：
   - `TOOL_TIMEOUT`：``Tool "${toolName}" timed out after ${timeoutMs}ms and its sandbox process tree was killed``
   - `SANDBOX_OUTPUT_LIMIT`：``Tool "${toolName}" exceeded sandbox output limit (${maxOutputBytes} bytes) and was killed``
   - `SANDBOX_POLICY_VIOLATION`：``Tool "${toolName}" violated sandbox policy (${violation}): ${detail}``
   - `SANDBOX_KILLED`：``Tool "${toolName}" sandbox process terminated abnormally (exitCode=${exitCode}, signal=${signal})``

---

## 4. 验收标准（AC-1 ~ AC-6）

- **AC-1（核心契约、向后兼容与 Fail-Closed）**：既有进程内工具零回归；存在 `tool.sandbox` 但未提供 `sandboxBackend` 时立即按 §3.5 原文 Fail-Closed 抛错；非法 Zod 参数不启动沙箱子进程；`module` 与 `script` 入口均可正常执行并通过 `observedLogLines` 证据门禁；与 HITL `requiresApproval` 组合时，挂起前与拒绝后沙箱执行次数严格为 `0`，批准后精确执行 `1` 次。
- **AC-2（非合作工具超时强杀、事件循环零阻塞与进程树清理）**：同步 CPU 死循环工具在 `timeoutMs` 后被 OS 物理强杀返回 `TOOL_TIMEOUT`，且执行期间宿主事件循环定时器正常触发（证明无阻塞）；显式开启 `allowChildProcess: true` 并派生孙进程的沙箱工具超时强杀后，子进程与同树孙进程全部退出（验证孙进程 PID 不存活）；`AbortSignal` 触发时秒级强杀并返回 `aborted`；`dispose()` 幂等且强杀在途进程。
- **AC-3（`--permission` 防绕过、环境剥离、路径穿越拦截与输出防爆）**：宿主机敏感 env（`DATABASE_URL`、`SECRET_API_KEY`）在沙箱 `process.env` 中严格为 `undefined`，仅 `envAllowlist` 透传；`fsMode`（`none` / `readonly_workspace` / `readwrite_workspace`）与 `../` / 跨平台符号链接（POSIX symlink / Windows junction）逃逸 100% 拦截返回 `SANDBOX_POLICY_VIOLATION`；工具 `try/catch` 吞掉受控 API 违规异常仍强制返回 `SANDBOX_POLICY_VIOLATION`；**反向安全测试**：绕过 `sandbox.*` 直接 `import('node:fs')` 读写工作区外文件被 Node `--permission` 拒绝并返回 `SANDBOX_POLICY_VIOLATION`；临时工作目录执行后 100% 清理；超限输出（stdout/stderr 或 IPC 结果）立即强杀返回 `SANDBOX_OUTPUT_LIMIT`。
- **AC-4（单机 HTTP/SSE + 取消物理强杀 + HITL 组合）**：单机跑通沙箱工具与 SSE 事件流（`tool.sandbox_started` / `tool.sandbox_finished` / `tool.sandbox_killed` / `tool.sandbox_violation`）及 `GET /runs/:id/sandbox-executions`；运行中同步死循环沙箱工具收到 `POST /runs/:id/cancel` 后被物理强杀并收敛为 `cancelled`；`requiresApproval: true` + `sandbox` 组合工具经 HTTP 审批端到端验证。
- **AC-5（分布式 PG 16 多 Worker：跨节点查询/SSE、跨节点取消与失租物理强杀）**：分布式模式下 `sandbox_executions` 落盘且跨节点 API `GET /runs/:id/sandbox-executions` 与 SSE 可见；跨节点 `cancel` 立即物理强杀非合作死循环沙箱进程树并收敛为 `cancelled`；失租僵尸 Worker-1 的沙箱进程树被本地 TTL 死线物理强杀、不落入任何旧 token 脏审计行，Worker-2 干净接管完成任务并写入正确审计记录（且不因停止 Worker-1 而误杀共享或独立的 Worker-2 沙箱）。
- **AC-6（`main.ts` 三模式贯通与跨平台全量门禁）**：`startRuntime` 在 `single`（含 `DEMO_SANDBOX=1`）、`api`、`worker` 三模式下均可正常启动并优雅停机清理沙箱资源；模块 1–5 既有 84 项测试零回归，模块 6 全量测试通过，`node scripts/verify.mjs` 退出码为 `0`，全部手写源码文件 `<= 1000` 行。
