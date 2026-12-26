# 模块 5：Human-in-the-Loop（HITL）人工审批与跨节点恢复 — 学习笔记与架构设计

## 0. 核心源码与测试索引

| 层次 | 文件 | 职责说明 |
| :--- | :--- | :--- |
| 交互式架构图（HTML） | [module-05-principles.html](./module-05-principles.html) | 纯矢量 SVG 交互式 8 步架构图（挂起释槽、固定锁序、幂等决策与跨 Worker 恢复，支持 `← / →` 步进） |
| 核心执行循环 | [packages/core/src/types.ts](../packages/core/src/types.ts) · [packages/core/src/loop.ts](../packages/core/src/loop.ts) | `ToolDefinition.requiresApproval`、`PendingToolApproval`、`ApprovalResolution`、挂起与恢复闭环 |
| 状态机与审批契约 | [apps/api/src/state-machine.ts](../apps/api/src/state-machine.ts) · [apps/api/src/approvals.ts](../apps/api/src/approvals.ts) | 7 态状态机（新增 `waiting_approval`）、5 态审批单类型与接口定义 |
| PG 持久层与事务 | [apps/api/src/db/schema.ts](../apps/api/src/db/schema.ts) · [apps/api/src/db/pg-approval-store.ts](../apps/api/src/db/pg-approval-store.ts) | `run_approvals` 表、`checkpoints.pending_approval_json`、固定锁序防死锁与超时 Reaper |
| 编排与 HTTP 路由 | [apps/api/src/run-manager.ts](../apps/api/src/run-manager.ts) · [apps/api/src/distributed/worker-executor.ts](../apps/api/src/distributed/worker-executor.ts) · [apps/api/src/server.ts](../apps/api/src/server.ts) | 单机/分布式挂起释放槽位、批准重新入队、4 条审批查询/决策路由 |
| 自动化验收测试 | `packages/core/src/approval.test.ts` · `apps/api/src/hitl-single.test.ts` · `apps/api/src/db/pg-approval-store.test.ts` · `apps/api/src/hitl-distributed-flow.pg.test.ts` · `apps/api/src/hitl-distributed-faults.pg.test.ts` | 核心挂起/恢复、并发竞态、跨 Worker 接管、超时收敛与取消联动 |

---

## 1. 模块目标与核心问题

模块 1–4 完成了受控循环、异步 SSE、PostgreSQL 持久执行与分布式多 Worker 故障转移，但所有工具调用默认自动执行。面对高危副作用操作（删表、变更生产配置、大额审批、外部写工单），系统需要引入**人工审批闸门（Human-in-the-Loop, HITL）**，同时必须满足分布式运行时的四条硬性工程约束：

1. **挂起期间绝不占住 Worker 槽位**：审批可能需要几分钟甚至数小时，Worker 必须在持久化检查点与审批单后立即释放并发槽位与租约（`lease_owner = NULL, lease_expires_at = NULL`），而不是在内存里 `await` 挂死。
2. **批准后可由任意健康 Worker 无损接管**：恢复运行只需重新入队（`waiting_approval -> queued`）并广播 `run_available`，任意空闲 Worker 抢单后加载最新 `checkpoints.pending_approval_json` 与 `run_approvals` 决策结果无缝继续。
3. **审批决策幂等且与取消/超时严格互斥**：人工重复点击、并发取消（`POST /runs/:id/cancel`）与后台超时收割（Reaper）可能同时到达，必须靠固定行锁顺序与 `decision_idempotency_key` 消除死锁和状态错乱。
4. **正常挂起不消耗故障重试配额**：审批挂起不是 Worker 崩溃，挂起时将 `attempt_count` 回拨 `GREATEST(attempt_count - 1, 0)`，避免多轮人工审批把任务误判为毒丸（`attempt_count >= max_attempts`）。

---

## 2. 7 态 Run 状态机与 5 态审批单状态机

模块 5 将模块 2 的 6 态状态机扩展为 **7 态有限状态机**（[state-machine.ts](../apps/api/src/state-machine.ts)）：

```mermaid
stateDiagram-v2
    [*] --> queued
    queued --> running: Worker 抢单 / 单机启动
    queued --> cancelled: POST /cancel
    running --> waiting_approval: 命中 requiresApproval / FGA require_approval
    running --> cancelling: 运行中收到 cancel
    running --> completed: 正常产出最终报告
    running --> failed: 不可恢复错误 / 毒丸超限
    waiting_approval --> queued: 审批决定 (approved / rejected) 重新入队
    waiting_approval --> cancelled: 挂起期间被 cancel
    waiting_approval --> failed: 审批单超时 (Reaper)
    cancelling --> cancelled: 取消收敛完成
    cancelling --> failed: 收尾异常
```

- **审批单 5 态（`ApprovalStatus`）**：`pending` → 终态之一：`approved` | `rejected` | `cancelled` | `expired`。
- **为何 `rejected` 也要让 Run 回到 `queued` 重新执行？**
  - 审批拒绝并不强制杀死整个任务：Worker 恢复后将一条结构化的拒绝结果（`TOOL_APPROVAL_REJECTED`）以 `role: 'tool'` 写回上下文，让模型知晓该操作被人工拒绝（含审批人 `comment`），从而调整方案或给出解释性终态报告。

---

## 3. 核心架构与数据模型

### 3.1 数据库 Schema 增量（第 7 张表 `run_approvals`）

| 表 / 字段 | 关键约束与索引 | 作用说明 |
| :--- | :--- | :--- |
| `runs.status` | `CHECK (... 'waiting_approval' ...)` | 允许 Run 合法迁入挂起态，挂起时清空 `lease_owner` / `lease_expires_at` |
| `runs.approval_timeout_ms` | 可选正整数（ms） | Run 级审批超时覆盖，缺省回退环境变量 `APPROVAL_TIMEOUT_MS` |
| `checkpoints.pending_approval_json` | `JSONB` | 精确保存挂起瞬间的 `{ step, toolCall, remainingToolCalls, approvalId }`，保证多工具调用批次不丢后续工具 |
| `run_approvals` | `UNIQUE (run_id, step, tool_call_id)` | 保证同一步同一工具调用最多生成 1 张审批单，天然防重 |
| `idx_run_approvals_pending_expires` | 部分索引 `WHERE status = 'pending' AND expires_at IS NOT NULL` | 让 Reaper 仅扫描极少量待审且带过期时间的记录，避免全表扫 |

### 3.2 端到端全链路流程（跨节点挂起 → 决策 → 恢复）

```mermaid
sequenceDiagram
    participant C as Client / Approver
    participant A1 as API-1
    participant PG as PostgreSQL 16
    participant W1 as Worker-1
    participant W2 as Worker-2

    W1->>W1: runAgentLoop 参数校验通过 -> 命中 requiresApproval
    W1->>PG: 1. saveCheckpoint(pendingApproval) [带 fence]
    W1->>PG: 2. suspendRunForApproval [TX: 锁 runs FOR UPDATE -> 插 run_approvals -> runs=waiting_approval, lease=NULL -> 插 approval.requested & run.suspended -> pg_notify]
    W1->>W1: 释放本地并发槽位（零空占）

    C->>A1: POST /approvals/:approvalId/decision { decision: "approved", idempotencyKey }
    A1->>PG: decideApproval [TX: 先锁 runs FOR UPDATE -> 再锁 run_approvals FOR UPDATE -> 更新审批单 -> runs=queued -> 插 approval.decided & run.queued -> pg_notify('run_available')]
    A1-->>C: 200 OK { approval, run }

    PG-->>W2: NOTIFY run_available
    W2->>PG: claimNextRun -> 认领 Run（新 fencing_token）
    W2->>PG: 加载最新 Checkpoint + loadApprovalResolutionForPending
    W2->>W2: 跳过 LLM 重复调用，直接执行该 toolCall 及 remainingToolCalls
```

---

## 4. 关键工程护栏与防并发死锁设计

### 4.1 固定锁序防死锁（`runs` → `run_approvals`）
在并发场景下，以下三条事务可能同时操作同一个 Run 和它的审批单：
1. `decideApproval`（审批人点击批准/拒绝）；
2. `cancelRun`（用户取消处于 `waiting_approval` 的任务，需级联 `cancelPendingApprovalsForRun`）；
3. `reapExpiredApprovals`（Reaper 扫描超时审批单，需同时将审批单标 `expired` 并将 Run 标 `failed`）。

[pg-approval-store.ts](../apps/api/src/db/pg-approval-store.ts) 对全部三条路径强制统一加锁顺序：**先 `SELECT ... FROM runs WHERE run_id = $1 FOR UPDATE`，再 `SELECT ... FROM run_approvals ... FOR UPDATE`**，从根源消除 AB-BA 行锁死锁。

### 4.2 幂等决策与冲突分流
`decideApproval` 返回四态判别联合类型 `DecideApprovalResult`：
- `not_found` → HTTP `404`；
- `applied` → 首次合法变更，HTTP `200`；
- `idempotent` → 审批单已非 `pending`，但请求携带相同 `idempotencyKey` 且 `decision === approval.status`，幂等返回原结果（HTTP `200`）；
- `conflict` → 审批单已处理但 `decision` 或 `idempotencyKey` 不一致，或 Run 已取消/终态，返回 HTTP `409 Conflict`。

### 4.3 挂起窗口与 `remainingToolCalls` 保全
当一次 LLM 响应同时返回多个工具调用 `[tool_A, tool_B, tool_C]`，且 `tool_B` 需要审批时：
- `tool_A` 正常执行完并将 `role: 'tool'` 结果写入 `messages`；
- 走到 `tool_B` 时立即挂起，在 `PendingToolApproval` 中保存 `toolCall: tool_B` 与 `remainingToolCalls: [tool_C]`；
- 恢复时先按审批结果处理 `tool_B`，再按原序执行 `tool_C`，最后才进入下一步 LLM 推理，确保 `assistant(toolCalls)` 与 `tool` 消息严格配对，且不会重复执行 `tool_A`。

### 4.4 与前置/后续模块的联动边界
- **与模块 1 工具防火墙的顺序**：参数 Zod 校验在审批闸门之前执行——参数非法的工具调用直接作为校验错误回喂模型自修，**绝不创建无意义的审批单**。
- **与模块 6 沙箱的顺序**：挂起前与审批拒绝后，沙箱启动次数严格为 `0`；仅在批准恢复后进入沙箱执行。
- **与模块 8 FGA 的顺序**：FGA 策略 `require_approval` 可动态触发 HITL 挂起；审批批准恢复执行前，会**二次重检 FGA 策略**，防止挂起期间策略已升级为 `deny` 被绕过。

---

## 5. HTTP 路由与 SSE 事件契约

| 接口 / 事件 | 行为说明 |
| :--- | :--- |
| `GET /runs/:id/approvals` | 按创建时间升序返回指定 Run 下的全部审批单 |
| `GET /approvals/:approvalId` | 查询单个审批单详情（模块 8 接入后按租户隔离） |
| `POST /approvals/:approvalId/decision` | 提交 `{ decision: "approved" \| "rejected", decidedBy?, comment?, idempotencyKey? }` |
| `approval.requested` / `run.suspended` | 挂起事务原子追加的两条 SSE 事件 |
| `approval.decided` / `run.queued` | 人工决策事务原子追加的两条事件（取消/超时也会记录 `approval.decided`） |

---

## 6. 验收证据与测试覆盖

| 测试文件 | 覆盖重点 |
| :--- | :--- |
| [packages/core/src/approval.test.ts](../packages/core/src/approval.test.ts) | 同步/异步 `requiresApproval`、多工具调用 `remainingToolCalls`、批准与拒绝恢复、`AbortSignal` 与非法参数不挂起 |
| [apps/api/src/approval-schema.test.ts](../apps/api/src/approval-schema.test.ts) · [in-memory-approval-store.test.ts](../apps/api/src/in-memory-approval-store.test.ts) | 7 态迁移合法性、`run_approvals` Schema 幂等与内存版审批存储行为 |
| [apps/api/src/db/pg-approval-store.test.ts](../apps/api/src/db/pg-approval-store.test.ts) | PG 挂起事务、幂等决策/冲突、`decideApproval` 与 `cancelRun`/`reapExpiredApprovals` 并发竞态零死锁 |
| [apps/api/src/hitl-single.test.ts](../apps/api/src/hitl-single.test.ts) | 单机 HTTP/SSE 完整审批挂起、批准/拒绝续跑、挂起取消与超时收敛 |
| [apps/api/src/hitl-distributed-flow.pg.test.ts](../apps/api/src/hitl-distributed-flow.pg.test.ts) · [hitl-distributed-faults.pg.test.ts](../apps/api/src/hitl-distributed-faults.pg.test.ts) | 多 Worker 跨节点接管、挂起不占槽位、批准后 `SIGKILL` 故障转移与僵尸围栏拦截 |
