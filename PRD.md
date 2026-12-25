# PRD：模块 5 — Human-in-the-Loop（人工审批挂起与恢复）

## 1. 背景与目标

当前 `agent-infra-from-scratch` 已完成模块 1–4（受控执行循环、异步 HTTP/SSE API、PostgreSQL 16 持久执行与副作用幂等、分布式多 Worker 调度与 Fencing 防脑裂）。

但在生产级 Agent 场景中，当模型决定调用**高风险写操作工具**（如创建生产工单、发起变更操作、发送外部通知）时：
- 直接自动执行存在不可控业务风险；
- 如果在 Worker 内存里同步阻塞等待人工审批，会占死并发槽位（`maxConcurrency`）、触发租约心跳超时，且进程重启即丢失审批上下文。

**本阶段目标**：在不破坏模块 1–4 现有架构与 41 项验收基线的前提下，为单机模式（`MODE=single`，内存 / PG）与分布式模式（`MODE=api` + `MODE=worker`）统一补齐**“挂起即释放资源、审批即唤醒续跑、全链路防脑裂与超时收敛”**的 Human-in-the-Loop（HITL）审批机制。

### 核心可度量目标值
- 高风险工具在未获人工批准前，实际执行次数严格为 **`0`**；批准后精确执行 **`1`** 次；拒绝后严格为 **`0`** 次。
- 任务挂起进入 `waiting_approval` 后，Worker 并发槽位与数据库租约（`lease_owner` / `lease_expires_at`）立即释放，同一 `maxConcurrency=1` 的 Worker 可立刻认领并完成其他排队任务。
- 审批恢复后复用挂起前 Checkpoint，**不重跑挂起前的 LLM 推理、不重跑同轮已成功的前置只读工具**，`stepCount` 与 `usage` 零重复计费。
- 模块 1–4 既有 41 项测试保持 **41 / 41 全绿（0 回归）**，新增模块 5 验收测试（AC-1 ~ AC-6）全量通过。

---

## 2. 范围界定

### 2.1 本期包含（In Scope）
1. **工具审批声明契约**（`@agent-infra/core`）：支持工具静态或动态声明需要人工审批，同时向后兼容不声明该字段的既有工具。
2. **执行循环精确断点挂起与恢复**（`@agent-infra/core`）：支持同轮多 `toolCalls` 场景下的精确中断、挂起 Checkpoint 落盘、批准执行与拒绝回注上下文。
3. **7 态状态机与 SSE 事件扩展**（`@agent-infra/api`）：新增 `waiting_approval` 状态及审批生命周期 SSE 事件，全链路支持断线续传。
4. **PostgreSQL 持久化与兼容演进**（`@agent-infra/api`）：新增 `run_approvals` 表、扩展 `runs.status` 约束与 `checkpoints` 挂起断点字段，兼容 `InMemoryRunStore` 与 `PgRunStore`。
5. **审批管理 HTTP API**：查询 Run 审批列表、查询单条审批详情、提交人工审批决策（带并发互斥与幂等重放语义）。
6. **分布式调度集成**：挂起释放租约与槽位、审批通过/拒绝原子入队并发 `run_available` 门铃唤醒、不误增 `attempt_count`、全路径 `fencing_token` 防僵尸挂起、挂起期取消收敛、Reaper 审批超时自动收敛。
7. **完整单测与真实 PostgreSQL 16 多进程集成验收测试**（AC-1 ~ AC-6）。

### 2.2 本期不包含（Out of Scope）
- 真实 LLM Provider 接入（继续使用可确定性验证的 `ScriptedMockModel` 与演示工具）。
- 完整多租户 RBAC / SSO 用户体系（审批人 `decidedBy` 先作为调用方传入的审计字符串落盘）。
- 前端 Web 审批控制台 UI（本期以 HTTP REST API + SSE 事件流交付）。
- 审批时人工修改工具参数（本期仅支持 `approved` / `rejected` 二元决策 + 审批意见 `comment`）。

---

## 3. 核心设计规格

### 3.1 状态机扩展（6 态 → 7 态）

在 [apps/api/src/state-machine.ts](apps/api/src/state-machine.ts) 中新增 `waiting_approval`（非终态）：

```text
queued           -> running | cancelled
running          -> completed | failed | cancelling | waiting_approval
waiting_approval -> queued | cancelled | failed
cancelling       -> cancelled | failed
completed        -> (终态，不可变)
failed           -> (终态，不可变)
cancelled        -> (终态，不可变)
```

关键约束：
- `waiting_approval` **不是终态**；客户端订阅 SSE 收到 `run.suspended` 后流不关闭，可保持连接或断开后凭 `Last-Event-ID` 续传。
- `waiting_approval -> cancelled`：挂起态无任何 Worker 占用槽位，取消时直接原子迁入终态 `cancelled`（不经过 `cancelling`），并同步将未决 `pending` 审批单原子标为 `cancelled`。
- `waiting_approval -> failed`：仅用于审批超时过期（`stopReason: 'approval_expired'`）等不可恢复收敛。
- `waiting_approval -> queued`：人工提交 `approved` 或 `rejected` 后重新入队，等待单机调度器或分布式 Worker 认领续跑。

### 3.2 核心执行循环挂起与恢复契约（`@agent-infra/core`）

1. **工具声明扩展**（[packages/core/src/types.ts](packages/core/src/types.ts)）：
   - `ToolDefinition<TInput, TOutput>` 新增可选字段：
     ```ts
     requiresApproval?:
       | boolean
       | ((args: TInput, ctx: ToolExecutionContext) => boolean | Promise<boolean>);
     ```
   - 审批判定在**参数归一化与 Zod 校验通过之后、工具 `execute()` 调用之前**进行（避免把明显非法的工具参数送去打扰人工审批；参数非法走原有 `INVALID_ARGUMENTS` 工具错误回流模型修正）。

2. **挂起数据结构与 `LoopOutcome` 扩展**：
   - 新增 `PendingToolApproval`：
     ```ts
     export interface PendingToolApproval {
       approvalId?: string;
       step: number;
       toolCall: ToolCallRequest;
       /** 同轮 LLM 返回的 toolCalls 中，排在当前需审批工具之后尚未执行的剩余调用 */
       remainingToolCalls: ToolCallRequest[];
     }
     ```
   - 新增 `ApprovalResolution`：
     ```ts
     export interface ApprovalResolution {
       approvalId: string;
       toolCallId: string;
       decision: 'approved' | 'rejected';
       decidedBy?: string;
       comment?: string;
     }
     ```
   - `LoopCheckpoint` 新增可选字段 `pendingApproval?: PendingToolApproval`。
   - `LoopInitialState` 新增可选字段 `pendingApproval?: PendingToolApproval` 与 `approvalResolution?: ApprovalResolution`。
   - `LoopOutcome` 新增第三种返回形态：
     ```ts
     | {
         status: 'suspended';
         runId: string;
         suspendReason: 'tool_approval';
         pendingApproval: PendingToolApproval;
         stepCount: number;
         usage: TokenUsage;
         observedLogLines: number[];
         trace: StepTraceEntry[];
       }
     ```
   - `StopReason` 新增 `'approval_expired'`（供外层终态落盘时使用）。

3. **同轮多工具与精确恢复语义**（[packages/core/src/loop.ts](packages/core/src/loop.ts)）：
   - 假设第 `k` 步 LLM 返回 `toolCalls = [T1, T2, T3]`，其中 `T1` 无需审批、`T2` 需审批、`T3` 无需审批：
     1. 正常执行 `T1`，并将 `assistant` 消息与 `T1` 的 `tool` 结果追加进 `messages`；
     2. 检查 `T2`：完成参数校验后命中 `requiresApproval`，**不执行 `T2`**，立即调用 `onCheckpoint` 提交本步增量消息与带 `pendingApproval = { step: k, toolCall: T2, remainingToolCalls: [T3] }` 的 Checkpoint，随后返回 `status: 'suspended'`；
     3. 人工决策后恢复进入 `runAgentLoop(initialState)`：
        - **不再递增 `stepCount`、不再调用 LLM、不再重跑 `T1`**；
        - 若 `approvalResolution.decision === 'approved'`：执行 `T2`（正常触发 `tool_started` / `tool_finished` 事件及重复调用计数/日志行号登记），将结果追加进 `messages`；
        - 若 `approvalResolution.decision === 'rejected'`：**跳过 `T2.execute()`**，向 `messages` 追加一条确定性的拒绝 `tool` 消息（JSON 结构包含 `ok: false`, `code: 'APPROVAL_REJECTED'`, `message`, `decidedBy`, `comment`），并触发 `tool_finished` 事件；
        - 接着顺序处理 `remainingToolCalls`（如 `T3`；若其中仍有需审批工具，可按同样规则再次挂起）；
        - 本轮全部工具结清后，提交清除 `pendingApproval` 的 Checkpoint（同一 `step = k` 支持原子覆盖更新书签，且 `run_messages` 继续只写增量 `msgSeq`），再进入下一轮 `while (true)` 调 LLM。

### 3.3 持久化 Schema 与 Store 契约

1. **PostgreSQL 表结构演进**（[apps/api/src/db/schema.ts](apps/api/src/db/schema.ts)）：
   - 兼容升级已有 `runs` 表的 `status` 约束以允许 `'waiting_approval'`（幂等 `DROP CONSTRAINT IF EXISTS` + `ADD CONSTRAINT`）。
   - `checkpoints` 表新增可空列：`pending_approval_json JSONB`（幂等 `ALTER TABLE ... ADD COLUMN IF NOT EXISTS`）；`commitStepCheckpoint` 在同一 `(run_id, step)` 存在时支持 `ON CONFLICT (run_id, step) DO UPDATE` 更新书签，而 `run_messages` 仍严格按 `msg_seq` 增量追加（`ON CONFLICT (run_id, msg_seq) DO NOTHING` 防重）。
   - 新增第 7 张表 `run_approvals`：
     - `approval_id TEXT PRIMARY KEY`
     - `run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE`
     - `step INTEGER NOT NULL`
     - `tool_call_id TEXT NOT NULL`
     - `tool_name TEXT NOT NULL`
     - `arguments_json JSONB NOT NULL`
     - `status TEXT NOT NULL CHECK (status IN ('pending', 'approved', 'rejected', 'cancelled', 'expired'))`
     - `decision_idempotency_key TEXT`
     - `decided_by TEXT`
     - `decision_comment TEXT`
     - `expires_at TIMESTAMPTZ`
     - `created_at TIMESTAMPTZ NOT NULL`
     - `decided_at TIMESTAMPTZ`
     - 唯一约束：`UNIQUE (run_id, step, tool_call_id)`
     - 部分索引：`idx_run_approvals_pending_expires ON run_approvals (expires_at ASC) WHERE status = 'pending' AND expires_at IS NOT NULL`
     - 索引：`idx_run_approvals_run_id ON run_approvals (run_id, created_at ASC)`
   - `truncateAllTables` 同步包含 `run_approvals`。

2. **新增 `RunEventType`**（[apps/api/src/run-store.ts](apps/api/src/run-store.ts)）：
   - `approval.requested`：payload 包含 `{ approvalId, step, toolCallId, toolName, arguments, expiresAt }`
   - `run.suspended`：payload 包含 `{ status: 'waiting_approval', approvalId, reason: 'tool_approval' }`
   - `approval.decided`：payload 包含 `{ approvalId, decision, decidedBy?, comment?, reason? }`

3. **`RunStore` 原子操作扩展**（`InMemoryRunStore` 与 `PgRunStore` 均实现）：
   - `suspendRunForApproval(params)`：单事务完成（支持可选 `fence` 围栏校验）：
     1. 锁 `runs` 父行，若传 `fence` 严格校验 `lease_owner` + `fencing_token`（不匹配抛 `LeaseLostError`）；
     2. 校验当前状态为 `running`；
     3. 写入 `run_approvals`（`status = 'pending'`）；
     4. 将 `runs.status` 迁入 `'waiting_approval'`，**清空 `lease_owner = NULL`、`lease_expires_at = NULL`**；
     5. 顺序追加 `approval.requested` 与 `run.suspended` 两条事件，事务 `COMMIT` 后广播。
   - `decideApproval(params)`：单事务完成：
     1. 锁 `run_approvals` 行与对应 `runs` 父行（固定锁序：先 `runs` 后 `run_approvals`，杜绝与取消/Reaper 死锁）；
     2. 若审批单已非 `pending`：
        - 若请求携带 `idempotencyKey` 且与库中 `decision_idempotency_key` 相同且 `decision === approval.status`：幂等返回 `{ kind: 'idempotent', approval, run }`；
        - 否则返回 `{ kind: 'conflict', approval, run }`；
     3. 若 `runs.status !== 'waiting_approval'`：返回 `{ kind: 'conflict', approval, run }`；
     4. 更新 `run_approvals` 为 `approved` / `rejected`（记录 `decided_by`、`decision_comment`、`decision_idempotency_key`、`decided_at`）；
     5. 将 `runs.status` 从 `waiting_approval` 迁回 `queued`，设置 `next_attempt_at = clock_timestamp()`（**不增加 `attempt_count`**）；
     6. 顺序追加 `approval.decided` 与 `run.queued` 事件；在 PG 事务内发送 `pg_notify('run_available')` 与 `pg_notify('run_events')`；`COMMIT` 后广播，返回 `{ kind: 'applied', approval, run }`。
   - `getApproval(approvalId)` / `listApprovalsByRun(runId)` / `loadRecoveryState(runId)`：
     - `loadRecoveryState` 读取最新 Checkpoint 时，若存在 `pendingApproval`，一并读取对应 `run_approvals` 决策结果填入 `approvalResolution`。
   - 取消联动：当 `runs.status === 'waiting_approval'` 触发取消时，单事务内同时将 `runs` 迁入 `cancelled`、将所有 `status = 'pending'` 的 `run_approvals` 置为 `cancelled`，并顺序写入 `approval.decided`（`decision: 'cancelled'`）与 `run.cancelled` 事件。
   - Reaper 联动（`reapExpiredApprovals` / 集成进既有 Reaper 周期）：扫描 `status = 'pending' AND expires_at <= clock_timestamp()` 的审批单，按固定锁序（先 `runs` 后 `run_approvals`）将其置为 `expired`，将对应 `waiting_approval` Run 迁入 `failed`（`stopReason: 'approval_expired'`），写入 `approval.decided`（`decision: 'expired'`）与 `run.failed` 事件。

### 3.4 HTTP API 规格（[apps/api/src/server.ts](apps/api/src/server.ts)）

在原有 4 条路由基础上新增 3 条路由，保持原生 `node:http` + Zod 校验 + 统一 JSON 错误结构：

| 路由 | 状态码 | 说明 |
| :--- | :---: | :--- |
| `GET /runs/:id/approvals` | `200` / `404` | 返回 `{ runId, approvals: ApprovalRecord[] }`（按 `createdAt` 升序） |
| `GET /approvals/:approvalId` | `200` / `404` | 返回单条 `ApprovalRecord` 详情 |
| `POST /approvals/:approvalId/decision` | `200` / `400` / `404` / `409` | 提交审批决定并触发恢复入队 |

`POST /approvals/:approvalId/decision` 请求体校验（Zod）：
- `decision`: `'approved' | 'rejected'`（必填）
- `decidedBy`: 非空字符串（可选，trim 后长度 ≥ 1）
- `comment`: 字符串（可选）
- `idempotencyKey`: 非空字符串（可选，用于客户端重试幂等）

`POST /approvals/:approvalId/decision` 响应：
- 首次生效：`200 OK` + `{ approval, run: { runId, status }, changed: true, alreadyDecided: false }`
- 幂等重放（相同 `idempotencyKey` 且 `decision` 一致）：`200 OK` + `{ approval, run: { runId, status }, changed: false, alreadyDecided: true }`
- 冲突（审批单已决/已取消/已过期，或 Run 状态非 `waiting_approval`）：`409 Conflict` + `{ error, approvalStatus, runStatus }`
- 入参非法：`400 Bad Request`；审批单不存在：`404 Not Found`。

`POST /runs` 可选扩展字段：
- `approvalTimeoutMs?: number`（正整数，可选；为该 Run 触发的审批单设置过期时间，默认走服务配置）。

`GET /runs/:id` 非破坏性扩展：
- 当 Run 处于 `waiting_approval` 时，返回对象包含 `pendingApprovalId?: string`。

### 3.5 分布式 Worker 与单机 RunManager 协同规则

1. **槽位与租约立即释放**：
   - 无论单机 `RunManager` 还是分布式 `WorkerRuntime`，当 `runAgentLoop` 返回 `status: 'suspended'` 时，调用 `store.suspendRunForApproval(...)`，成功后立刻退出当前执行协程、清理本地 `AbortController` / `deadlineTimer` 并释放 `activeRuns` 槽位。
2. **不误计失败重试次数（`attempt_count`）**：
   - 在 PG 抢单逻辑中，当一个 Run 是因人工审批恢复（从 `waiting_approval -> queued`）而被重新认领时，不应把它视作崩溃重试耗尽 `max_attempts`（可在挂起或决策重新入队时保持/不消耗失败重试额度，确保即使多次审批也不会触发毒丸回收）。
3. **代码模块化与文件行数红线**：
   - [apps/api/src/distributed/worker-runtime.ts](apps/api/src/distributed/worker-runtime.ts) 当前已超过 1000 行（1070 行），不符合 [AGENTS.md](AGENTS.md) 单文件 ≤ 1000 行要求。
   - 本次实现应将新增审批/Reaper/事件映射逻辑拆分到独立小文件（顺带在合理边界拆出子模块以保持所有手写源码单文件 ≤ 1000 行）。

---

## 4. 验收标准（AC-1 ~ AC-6）

所有验收项必须通过自动化测试命令（`npm run typecheck` + `npm test` 及后续 `verify` 门禁）提供可复现输出证据：

- **AC-1（核心循环挂起与恢复单测 — `packages/core`）**：
  - 同一 LLM 步骤返回 `[readLogs(无需审批), createTicket(需审批), postNotice(无需审批)]`；
  - 首次运行执行 `readLogs` 1 次后在 `createTicket` 前返回 `status: 'suspended'`，`createTicket` 和 `postNotice` 执行次数均为 `0`；
  - 传入 `approved` 恢复后：不重跑 LLM 与 `readLogs`（总计仍为 1 次），依次执行 `createTicket`（1 次）与 `postNotice`（1 次），并完成最终报告，`stepCount` 与 `usage` 零重复计费；
  - 传入 `rejected` 恢复后：`createTicket` 执行次数严格为 `0`，拒绝消息回注模型，`postNotice` 与后续推理按契约完成。
- **AC-2（单机 HTTP/SSE 审批闭环与并发幂等 — `apps/api`）**：
  - 单机模式下完整走通 `POST /runs` → SSE 收到 `approval.requested` + `run.suspended` → `GET /runs/:id` 返回 `waiting_approval` 与 `pendingApprovalId` → `GET /runs/:id/approvals` → `POST /approvals/:id/decision` → SSE 收到 `approval.decided` + `run.queued` + `run.resumed` + `run.completed`；
  - 并发发送 1 个 `approved` 和 1 个 `rejected`：严格 1 个返回 `200`（`changed: true`）、另 1 个返回 `409`；
  - 携带相同 `idempotencyKey` 重复发送相同决策返回 `200`（`changed: false, alreadyDecided: true`）；
  - 覆盖 `400`（非法决策/空 JSON）与 `404`（未知 `approvalId` / `runId`）边界。
- **AC-3（分布式挂起释放槽位与跨 Worker 接管 — Real PG 16）**：
  - 启动 `maxConcurrency = 1` 的 Worker，提交需审批 Run A 与普通 Run B；
  - Run A 挂起为 `waiting_approval` 后，PG 中 `lease_owner IS NULL` 且 `lease_expires_at IS NULL`，Worker 立即认领并跑完 Run B（无需等待 Run A 审批）；
  - 通过 `DistributedRunManager` / API 批准 Run A 后，Run A 重新入队并由 Worker（或第二个 Worker）接管恢复跑通；连续挂起批准 2 次以上（超过 `maxAttempts=2`）也不会被误判为毒丸失败。
- **AC-4（双无状态 API 跨节点审批、挂起期取消与断线续传 — Real PG 16）**：
  - 场景 A：API-1 提交 Run、API-2 订阅 SSE；Run 挂起后向 API-1 提交审批，API-2 无缝收到后续事件直到 `run.completed`；中途断连携 `Last-Event-ID` 切至 API-1 续传实现 **0 丢失、0 重复**；
  - 场景 B：Run 处于 `waiting_approval` 时，调用 `POST /runs/:id/cancel`，Run 与审批单原子收敛为 `cancelled`；随后对审批单提交 `approved` 返回 `409 Conflict` 且任务保持 `cancelled`。
- **AC-5（Fencing 防脑裂与审批后外部副作用幂等 — Real PG 16）**：
  - 持过期 `fencing_token` 的僵尸 Worker 调用 `suspendRunForApproval` 被 `LeaseLostError` 拦截，不修改 `runs.status`、不产生幽灵 `run_approvals` 记录；
  - 审批通过后执行带幂等保护的外部工单工具，若工具调用成功后崩溃转移，重新接管后外部工单严格仅创建 **1 张**。
- **AC-6（审批超时 Reaper 自动收敛 — Real PG 16）**：
  - 提交带短 `approvalTimeoutMs` 的需审批 Run，等待超时后 Reaper 自动将审批单标为 `expired`、将 Run 迁入 `failed`（`stopReason: 'approval_expired'`）并广播 `approval.decided` + `run.failed`；
  - 超时后迟到的 `POST /approvals/:id/decision` 返回 `409 Conflict`，任务状态保持 `failed`。

---

## 5. 工程与并发门禁要求

- 严格遵守仓库根目录 [AGENTS.md](AGENTS.md) 与 [REVIEW.md](REVIEW.md)。
- 多 Worktree 并行开发时，`verify` 需能安全运行（动态端口、不扫描 `.cindy-worktrees/`，并注意多 Worktree 并发访问本地 PostgreSQL 时的数据隔离）。
- 既有 41 项模块 1–4 验收测试保持全部通过，零回归。
