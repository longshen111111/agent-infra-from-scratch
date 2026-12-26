# 模块 6：工具沙箱与安全隔离层（Tool Sandbox & Process Isolation） — 学习笔记与架构设计

## 0. 核心源码与任务索引

| 层次 | 文件 | 职责说明 |
| :--- | :--- | :--- |
| 交互式架构图（HTML） | [module-06-principles.html](./module-06-principles.html) | 纯矢量 SVG 交互式 8 步架构图（Fail-Closed、`--permission`、双层防绕过、整树强杀与围栏审计，支持 `← / →` 步进） |
| 历史任务账本 | [TASKS-module-06.md](../TASKS-module-06.md) | 模块 6 完整拆分、计划审查修订记录与基线/目标指标 |
| 沙箱契约 | [packages/core/src/sandbox.ts](../packages/core/src/sandbox.ts) · [packages/core/src/tool.ts](../packages/core/src/tool.ts) | `ToolSandboxBackend`、`ToolSandboxPolicy`、`defineSandboxedTool` 与 4 个沙箱错误码 |
| 进程树沙箱实现 | [packages/core/src/process-sandbox.ts](../packages/core/src/process-sandbox.ts) · [packages/core/src/sandbox-child-runner.mjs](../packages/core/src/sandbox-child-runner.mjs) | `ProcessSandboxBackend`、Node `--permission` 组装、跨平台进程树强杀与受控子进程加载器 |
| 执行循环接入 | [packages/core/src/loop.ts](../packages/core/src/loop.ts) · [apps/api/src/loop-events.ts](../apps/api/src/loop-events.ts) | Fail-Closed 缺失后端拦截、4 类沙箱事件发射、HITL 联动与 `observedLogLines` 回传 |
| 审计存储与路由 | [apps/api/src/sandbox-audit.ts](../apps/api/src/sandbox-audit.ts) · [apps/api/src/db/pg-sandbox-audit-store.ts](../apps/api/src/db/pg-sandbox-audit-store.ts) · [apps/api/src/server.ts](../apps/api/src/server.ts) | `sandbox_executions` 脱敏审计、复用 `withFencedChildTransaction` 围栏与 `GET /runs/:id/sandbox-executions` |

---

## 1. 模块目标与安全边界声明

### 1.1 为什么进程内 `execute()` 不够安全？
模块 1–5 的工具与 Agent 主循环运行在同一个 Node.js 进程和事件循环中。一旦工具执行不受信任脚本、解析畸形输入或误触死循环，就会引发四类致命风险：
1. **同步死循环卡死宿主事件循环**：`while (true) {}` 会令单线程 Node.js 既无法响应 `AbortSignal`，也无法发送 Worker 心跳续租和 SSE 心跳。
2. **宿主机敏感环境变量泄露**：进程内代码可直接读取 `process.env.DATABASE_URL`、`AUTH_JWT_SECRET` 等机密。
3. **文件系统越界与子进程逃逸**：工具代码直接 `import('node:fs')` 或 `child_process.spawn` 可读写宿主任意文件或留下孤儿孙进程。
4. **海量输出打爆宿主内存**：恶意或失控输出会撑爆 IPC / 缓冲区导致整个 API 或 Worker 进程 OOM 崩溃。

### 1.2 诚实的安全边界界定
本模块提供**可插拔的 `ToolSandboxBackend` 契约**，并内置零 Docker 依赖、可在 Linux / macOS / Windows 三平台 CI 真跑的默认实现 `ProcessSandboxBackend`：
- **本后端提供的隔离**：独立 OS 子进程隔离事件循环、Node 22 稳定版 `--permission` 运行时权限模型（`--allow-fs-read` / `--allow-fs-write` / 按需 `--allow-child-process`）、`--max-old-space-size` V8 堆上限、白名单环境变量剥离、临时隔离工作区（`.sandbox-tmp/sbx-*`）及 100% 清理、输出字节流截断强杀、跨平台整树物理强杀。
- **非容器/非内核级边界（已知限制）**：不包含 Linux cgroups 原生 RSS 硬限、网络命名空间隔离、或防范恶意开启 `detached: true` 脱离进程组的内核逃逸——生产高危多租户代码执行可通过实现同一 `ToolSandboxBackend` 接口替换为容器 / MicroVM（如 Firecracker / gVisor）后端，上层循环与审计零改动。

---

## 2. 沙箱架构与执行链路

```mermaid
flowchart LR
    Loop["runAgentLoop\n(参数 Zod 校验 -> FGA -> HITL)"] -->|tool.sandbox 存在| Check{"sandboxBackend\n是否注入?"}
    Check -->|缺失| FailClosed["Fail-Closed 立即抛错\n(零降级执行)"]
    Check -->|已注入| Spawn["ProcessSandboxBackend.execute\n1. mkdtemp .sandbox-tmp/sbx-*\n2. buildChildEnv (剥离宿主 env)\n3. buildNodeArgs (--permission)"]
    Spawn --> Child["OS 子进程\nsandbox-child-runner.mjs\n(POSIX detached 独立进程组)"]
    Child -->|IPC / stdout / stderr| Monitor["宿主监控器\n- timeoutMs 定时器\n- AbortSignal 监听\n- maxOutputBytes 累加"]
    Monitor -->|超限 / 超时 / 取消| Kill["killProcessTree\nPOSIX: kill(-pid, SIGKILL)\nWin: taskkill /PID /T /F"]
    Child -->|正常返回 / 违规标记| Result["SandboxExecutionResult\n(outcome + observedLogLines + telemetry)"]
    Result --> Audit["onSandboxExecution\n-> PgSandboxAuditStore (withFence)"]
    Result --> Cleanup["finally: rm -rf 临时工作区"]
```

---

## 3. 核心设计护栏深度拆解

### 3.1 `ToolSandboxPolicy` 与 Node `--permission` 参数构造
[process-sandbox.ts](../packages/core/src/process-sandbox.ts) 的 `resolvePolicy` 与 `buildNodeArgs` 严格校验并构造子进程启动参数：

| 策略字段 | 默认值 | 底层强制手段 |
| :--- | :--- | :--- |
| `timeoutMs` | 必填（正整数） | 宿主墙钟定时器到期立即调用 `killProcessTree`，同步死循环期间宿主事件循环保持响应 |
| `maxMemoryMb` | `128` | 注入 `--max-old-space-size=<N>` 限制子进程 V8 堆内存 |
| `maxOutputBytes` | `262144`（256 KB） | 累计 `stdout + stderr + 序列化 IPC 结果` 字节数，超限立刻强杀进程树并返回 `SANDBOX_OUTPUT_LIMIT` |
| `envAllowlist` | `[]` | `buildChildEnv` 默认仅提供 `NODE_ENV=sandbox`、`SANDBOX_MODE=process`、`SANDBOX_WORKSPACE_DIR`（Windows 额外保留 `SYSTEMROOT`/`COMSPEC`/`WINDIR` 系统运行键）与白名单键；未列出的宿主敏感变量在子进程内严格为 `undefined` |
| `fsMode` | `'readwrite_workspace'` | `'none'` 仅授予读取 `sandbox-child-runner.mjs`（与模块入口文件）；`'readonly_workspace'` 增加 `--allow-fs-read=<workspaceDir>`；`'readwrite_workspace'` 再增加 `--allow-fs-write=<workspaceDir>` |
| `allowChildProcess` | `false` | 仅当显式为 `true` 时附加 `--allow-child-process`，否则 Node `--permission` 在底层直接拒绝 `child_process.spawn` |

### 3.2 双层防绕过与 Sticky 违规标记
- **受控 API 层 + 底层 `--permission` 双保险**：`sandbox-child-runner.mjs` 向工具暴露受控工作区路径校验（拦截 `../`、绝对路径、空字节以及 POSIX symlink / Windows junction 符号链接逃逸）；即使用户脚本绕过受控 API 直接 `import('node:fs')` 越界读写，也会被 Node `--permission` 抛出 `ERR_ACCESS_DENIED` 拒绝。
- **防 `try/catch` 吞违规（Sticky Violation Flag）**：如果恶意脚本捕获了受控 API 抛出的路径越界异常并强行 `return { ok: true }`，子进程内的 sticky 违规标记会覆盖成功结果，强制上送 `SANDBOX_POLICY_VIOLATION`，杜绝伪装成功。

### 3.3 跨平台非阻塞整树强杀（`killProcessTree`）
- **POSIX（Linux / macOS）**：以 `detached: true` 让子进程成为独立进程组组长，强杀时调用 `process.kill(-pid, 'SIGKILL')` 一并清除子进程与所有同组孙进程；即使子进程正常退出，也会对进程组做一次静默收尾清理，杜绝残留孙进程。
- **Windows**：采用异步 `execFile('taskkill', ['/PID', String(pid), '/T', '/F'])`，**绝不使用同步阻塞的 `execFileSync`**，保证强杀过程不阻塞宿主事件循环。
- **`dispose()` 归属边界**：`ProcessSandboxBackend.dispose()` 会强杀当前 backend 名下全部在途沙箱并等待清理完成；`WorkerRuntime` 停止时仅 abort 自身在途 Run，由进程顶层（`main.ts`）统一拥有并调用 `sandboxBackend.dispose()`；`MODE=api` 纯网关模式不创建 `ProcessSandboxBackend`。

### 3.4 四类沙箱错误码、SSE 事件与脱敏审计
- **错误码回喂模型（可控自修/止损）**：`SANDBOX_TIMEOUT`、`SANDBOX_POLICY_VIOLATION`、`SANDBOX_OUTPUT_LIMIT`、`SANDBOX_EXECUTION_ERROR`；被取消/失租中断则返回 `aborted`，不回喂模型。
- **4 类脱敏 SSE 事件**（[loop-events.ts](../apps/api/src/loop-events.ts)）：
  - `tool.sandbox_started`（含策略摘要，**不含**原始环境变量值与脚本源码）
  - `tool.sandbox_killed`（含 `reason`、`killedProcessTree`、`exitCode`、`signal`）
  - `tool.sandbox_violation`（含 `violation` 与脱敏 `detail`）
  - `tool.sandbox_finished`（含终态 `status`、`durationMs`、`outputBytes`、`errorCode`）
- **第 8 张表 `sandbox_executions` 与围栏保护**：
  - 按 `(run_id, started_at ASC, seq_id ASC)` 确定性有序存储（`seq_id BIGSERIAL` 解决同毫秒平局）；
  - `policy_json` 仅存 `envAllowlistCount`（数量），绝不存白名单值或敏感参数；
  - `PgSandboxAuditStore` 复用 [pg-side-effects.ts](../apps/api/src/db/pg-side-effects.ts) 的 `withFencedChildTransaction`，对父表 `runs` 加 `FOR SHARE` 校验活跃租约与 `fencing_token`，阻止失租僵尸 Worker 写入脏审计行。

---

## 4. 验收证据与测试覆盖

| 测试文件 | 覆盖重点 |
| :--- | :--- |
| [packages/core/src/sandbox-contract.test.ts](../packages/core/src/sandbox-contract.test.ts) | `defineSandboxedTool`、策略参数校验与契约类型守卫 |
| [packages/core/src/process-sandbox.test.ts](../packages/core/src/process-sandbox.test.ts) | `module`/`script` 双入口、`observedLogLines` 回传、死循环超时强杀且宿主事件循环不阻塞、孙进程树强杀与 `dispose()` 清理 |
| [packages/core/src/process-sandbox-security.test.ts](../packages/core/src/process-sandbox-security.test.ts) | 敏感 env 剥离、三种 `fsMode`、`../`/symlink/junction 逃逸、sticky 违规防 `try/catch` 吞错、直接 `import('node:fs')` 与 `spawn` 反向绕过测试、输出超限强杀与工作区 100% 清理 |
| [packages/core/src/sandbox-loop.test.ts](../packages/core/src/sandbox-loop.test.ts) | 缺 `sandboxBackend` Fail-Closed、非法参数 0 启动、4 类错误码回喂、与 HITL 审批组合时挂起前/拒绝后 0 启动 |
| [apps/api/src/sandbox-audit.pg.test.ts](../apps/api/src/sandbox-audit.pg.test.ts) | `sandbox_executions` 建表与列契约、有序读写、`withFencedChildTransaction` 拦截旧 `fencing_token` 零脏写 |
| [apps/api/src/sandbox-single.test.ts](../apps/api/src/sandbox-single.test.ts) · [sandbox-distributed.pg.test.ts](../apps/api/src/sandbox-distributed.pg.test.ts) · [sandbox-main.test.ts](../apps/api/src/sandbox-main.test.ts) | 单机/分布式跨节点 HTTP `GET /runs/:id/sandbox-executions`、取消/失租物理强杀与 `DEMO_SANDBOX=1` 三模式装配 |
