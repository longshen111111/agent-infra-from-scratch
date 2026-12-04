# 模块 2：异步 Run API 与进度流 — 设计与验收笔记

## 1. 核心架构与 6 态状态机

本模块在 `apps/api/src` 中基于原生 `node:http` 与 `EventEmitter` 从零实现了异步 Run 生命周期服务，并复用模块 1 的 `runAgentLoop`（新增可选 `onEvent` 进度回调）。

### 合法状态迁移约束（`state-machine.ts`）

```text
queued     ──▶ running | cancelled
running    ──▶ completed | failed | cancelling
cancelling ──▶ cancelled | failed
completed  ──▶ (终态，不可变)
failed     ──▶ (终态，不可变)
cancelled  ──▶ (终态，不可变)
```

- **终态不可变**：`completed` / `failed` / `cancelled` 一旦落盘，任何重复取消或晚到回调均不得覆写。
- **工程价值**：状态机不仅是字段枚举，更是异步世界的并发锁与事实权威来源——防止重复执行、定义取消边界、保证接口幂等。

## 2. 四大核心机制

1. **异步提交与 `queued` 竞态守卫（`run-manager.ts`）**：
   - `POST /runs` 同步落盘 `queued` 状态并写入 `run.queued` 事件后，通过 `setImmediate` 派发后台执行，立即返回 `202 Accepted` + `runId`。
   - `executeRun` 入口先校验 `if (snapshot.status !== 'queued') return;`，拦截“排队期间已被取消、随后又被事件循环启动”的经典竞态。
2. **Write-Ahead 事件账本（`run-store.ts`）**：
   - `appendEvent` 严格保证**先分配单调 `seq` 并写入 `EventLog` 账本，再通过 `EventBus` 广播**，确保任何看到事件的客户端都能在账本中找到一致记录。
3. **SSE 无间隙断线续传协议（`sse.ts`）**：
   - 解析 `Last-Event-ID`（优先）或 `?afterSeq=` 游标。
   - **先订阅后补发**：先向 `EventBus` 注册监听并将补发期间到达的实时事件暂存至 `liveBuffer`，再异步读取 `EventLog` 历史切片，随后循环排空 `liveBuffer` 并按 `event.seq <= lastSentSeq` 严格去重，最后切入实时直推。
   - 相比“先查账本再订阅”，该协议彻底封死了“读账本到订阅之间漏事件”的竞态窗口。
4. **取消语义与零泄漏清理（`run-manager.ts` + `sse.ts`）**：
   - `queued` 取消直接迁入 `cancelled`；`running` 取消先入 `cancelling` 并调用 `AbortController.abort()` 穿透至模块 1 的 `runAgentLoop`；终态取消幂等返回 `alreadyTerminal: true`。
   - `RunManager` 在 `finally` 中无条件清理 `activeControllers`；SSE 在收到终态事件或 `req.on('close')` / `res.on('close')` 时立即 `unsubscribe()` 并 `clearInterval(heartbeatTimer)`，杜绝监听器与定时器内存泄漏。

## 3. Mastra 源码对照结论

| 能力 | Mastra 源码位置 | Mastra 现状 | 本项目模块 2 处理 |
| :--- | :--- | :--- | :--- |
| 创建与后台异步启动 | `packages/server/.../workflows.ts` (`CREATE` + `START` + fire-and-forget) | 拆分接口，无统一 `202` | 统一 `POST /runs` -> `202 Accepted` |
| 终态防重放/防覆写 | `workflows.ts` (`TERMINAL_RUN_STATUSES`, 409 拦截) | 已内置 | 严格 6 态迁移表 + 终态幂等保护 |
| 实时流缓存与观测 | `workflows.ts` (`cacheRunStream`, `source.tee()`) | 仅双写缓存，存在时序窗口 | Write-Ahead：先落 `EventLog(seq)` 再 `emit` |
| 断线续传与并发去重 | `core/src/stream/caching-transform-stream.ts` (`createReplayStream`) | 先读历史再订阅，无单调 `seq` 与 `liveBuffer` 去重 | 先订阅 `liveBuffer` + 读账本 + `seq` 去重 + 切直推 |
| 取消穿透执行器 | `core/src/workflows/workflow.ts` (`Run.cancel()`) | 触发 `abortController.abort()` 并落盘终态 | 对接模块 1 `AbortSignal` + `finally` 清理 |

## 4. 验收证据

运行 `npm run typecheck && npm test`（[run-api.test.ts](../apps/api/src/run-api.test.ts)）：
- `tsc --noEmit`：0 错误通过。
- `vitest run`：15 / 15 测试全部通过（模块 1 `loop.test.ts` 8/8 + 模块 2 `run-api.test.ts` 7/7），覆盖：
  1. 6 态状态机合法迁移与非法覆写拦截；
  2. `POST /runs` 立即返回 `202 Accepted`（不阻塞在慢工具上）；
  3. 完整 SSE 进度流单调 `seq` 递增、终态自动关闭、监听器与控制器清零；
  4. 中途主动断开后携带 `Last-Event-ID` 续传，零丢失、零重复；
  5. 异步 `EventLog` 读取间隙并发注入新事件，经 `liveBuffer` + `seq` 去重实现无缝衔接；
  6. `queued` 阶段取消命中竞态守卫（模型 0 次调用）；
  7. `running` 阶段取消穿透 `AbortSignal` 中断模块 1，且终态再次取消保持不可变。

## 5. 向模块 3 演进的衔接点

模块 3（持久执行与副作用幂等）将保留本模块的 `RunStore` 接口契约，把内存实现平滑替换为 PostgreSQL 持久化存储，并在此基础上叠加：
1. 事务与唯一约束保护下的 `runs` / `run_events` / `checkpoints` 持久化；
2. 进程崩溃（含 crash-before-ack）后的检查点恢复与续跑；
3. 外部写副作用的幂等键（`idempotency_key`）与对账机制。
