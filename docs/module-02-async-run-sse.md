# 模块 2：异步 Run API 与进度流 — 设计、树形链路与验收笔记

## 0. 配套可视化文档与核心源码索引

| 类型 | 文件 | 用途说明 |
| :--- | :--- | :--- |
| 架构原理图（HTML 预览） | [module-02-principles.html](./module-02-principles.html) | 阶段二 Excalidraw 白板架构全景图（异步提交、状态机、Write-Ahead 事件账本、SSE 续传与取消穿透） |
| 架构原理原图（JPG） | [module2-arch.jpg](./assets/module2-arch.jpg) | 供离线查阅或嵌入其他文档的原始架构图 |
| Mastra 源码交互流程图（SVG HTML） | [module-02-mastra-source-map.html](./module-02-mastra-source-map.html) | 阶段三全画布 SVG 源码流程图（支持点击节点与键盘 `← / →` 步进高亮） |
| 状态机定义 | [state-machine.ts](../apps/api/src/state-machine.ts) | 6 态迁移表、`TERMINAL_RUN_STATUSES`、`assertValidTransition` |
| 事件账本与存储 | [run-store.ts](../apps/api/src/run-store.ts) | `RunStore` 接口（异步 `listEventsAfter`）与 Write-Ahead `InMemoryRunStore` |
| 生命周期编排 | [run-manager.ts](../apps/api/src/run-manager.ts) | `createRun` / `executeRun` / `cancelRun` 与模块 1 `runAgentLoop` 对接 |
| SSE 断线续传协议 | [sse.ts](../apps/api/src/sse.ts) | `parseAfterSeq`、`handleSseStream`（`liveBuffer` + 历史补发 + `seq` 去重 + 心跳清理） |
| HTTP 路由入口 | [server.ts](../apps/api/src/server.ts) | 原生 `node:http` 路由与 Zod 请求体校验 |
| 本地调试启动入口 | [main.ts](../apps/api/src/main.ts) | `npm run dev` 演示服务（带可中断延迟的 Demo Model / Tool） |
| 自动化验收测试 | [run-api.test.ts](../apps/api/src/run-api.test.ts) | 7 组核心场景验收测试 |

---

## 1. 前置基础知识与核心概念边界

### 1.1 前置基础知识速查（A1–A4 / B1–B3）

| 编号 | 知识点 | 核心原理与工程要点 |
| :---: | :--- | :--- |
| **A1** | **HTTP 异步任务模式（`202 Accepted`）** | 耗时任务（LLM 多轮推理 + 工具调用）绝不能阻塞 HTTP 同步等待；`POST /runs` 先登记 `queued` 状态，通过 `setImmediate` 将执行逻辑投递到下一轮事件循环，**立即返回 `202 Accepted` + `runId`**，客户端再按 `runId` 订阅进度或轮询结果。 |
| **A2** | **SSE（Server-Sent Events）协议格式** | 单向服务端推流协议，响应头设置 `Content-Type: text/event-stream; charset=utf-8`、`Cache-Control: no-cache, no-transform`、`X-Accel-Buffering: no`；每条消息由 `id: <seq>\nevent: <type>\ndata: <json>\n\n` 组成（**双换行 `\n\n` 标志一条完整事件结束**），定期发送 `: ping\n\n` 注释帧保活防网关断链。 |
| **A3** | **`Last-Event-ID` 与断线重连** | 客户端断网重连时，通过 HTTP 请求头 `Last-Event-ID`（浏览器 `EventSource` 自动携带）或查询参数 `?afterSeq=N` 告知服务端“已消费到第 `N` 条”，服务端精准补发 `seq > N` 的历史事件并无缝衔接实时流。 |
| **A4** | **Node.js HTTP 长连接与内部 `EventEmitter`** | 服务端通过多次 `res.write(...)` 持续推送而不立即调用 `res.end()`，通过 `req.on('close')` / `res.on('close')` 感知断链并释放资源；`EventEmitter` 是**纯后端进程内**“后厨（执行引擎）→ 前台（SSE 接口）”的内存广播总线，前端完全触碰不到 `bus`。 |
| **B1** | **有限状态机（FSM）与终态不可逆** | 任务一生只能处于有限合法状态之一，且只能沿预设迁移表流转；进入终态（`completed` / `failed` / `cancelled`）后**彻底锁定不可变**，任何迟到回调或重复取消均不得覆写。 |
| **B2** | **单调递增序号（`seq`）与游标（Cursor）** | 同一 `runId` 下每条事件分配严格递增整数 `1, 2, 3...`，不依赖时间戳（避免同毫秒撞车与多机时钟回拨）；客户端只需记住 `lastSentSeq` 即可实现零误差断点续传。 |
| **B3** | **幂等性（Idempotency）与事件去重** | 重复调用 `POST /runs/:id/cancel` 不报错、不覆写终态，返回一致结果；SSE 补发与实时流重叠窗口内，按 `if (event.seq <= lastSentSeq) return;` 过滤旧序号即可保证零重复。 |

### 1.2 易混淆核心概念边界

1. **`Run`（单次执行） vs `Thread`（会话/工单）**：
   - `Run` 对应一次具体执行指令（几秒～几分钟，执行完毕/报错/取消即进入终态结束），是模块 2 调度、SSE 流与取消的**核心一等公民**。
   - `Thread` 对应整个排查工单或聊天会话窗口（下挂多次 `Run`），由用户关闭或策略归档结束；模块 2 仅预留关联概念，真正的多轮持久化与租户隔离在模块 3 与模块 5 落地。
2. **`Run` 状态（模块 2 外层） vs `LoopState`（模块 1 内层）**：
   - `Run` 状态面向外部接口，描述任务生命周期阶段（`queued → running → cancelling → completed/failed/cancelled`），排队期即存在、结束后仍可查。
   - `LoopState` 仅在进入 `running` 启动 `runAgentLoop` 后创建，记录循环内部 `stepCount`、`usage`、`callSignatureCounts`、`observedLogLines`，循环退出即随 `LoopOutcome` 结算销毁。

---

## 2. 核心架构、前后端联调边界与 6 态状态机

### 2.1 前后端联调边界与分层职责

| 层级 | 文件 | 是否直接与前端联调 | 核心职责 |
| :--- | :--- | :---: | :--- |
| **HTTP 协议入口层** | `server.ts` | ✅ 直接联调 | 暴露 4 个 HTTP/SSE 接口、解析路由参数、Zod 校验请求体、输出标准状态码与 JSON |
| **SSE 流式推送层** | `sse.ts` | ✅ 直接联调 | 处理 `GET /runs/:id/events` 长连接、读取 `Last-Event-ID` / `?afterSeq=`、补发去重与 `: ping` 心跳 |
| **执行编排层** | `run-manager.ts` | ❌ 纯后端内部 | 异步派发任务、维护 `activeControllers`、驱动模块 1 `runAgentLoop`、落盘权威终态 |
| **状态与事件存储层** | `run-store.ts` | ❌ 纯后端内部 | 校验状态机迁移、Write-Ahead 写入单调 `seq` 事件账本并通过 `EventEmitter` 广播 |

**对外 4 个 HTTP / SSE 路由契约**：
- `POST /runs` ──▶ 立即返回 `202 Accepted` + `{ runId, status: "queued", createdAt }`
- `GET /runs/:id` ──▶ 返回 `200 OK` + 当前 `RunRecord` 快照（轮询/刷新页面恢复）
- `GET /runs/:id/events` ──▶ 返回 `200 OK` (`text/event-stream`) 实时进度流，支持 `Last-Event-ID` 请求头或 `?afterSeq=` 参数续传
- `POST /runs/:id/cancel` ──▶ 返回 `200 OK` + `{ runId, status, changed, alreadyTerminal }`（支持幂等重复取消）

### 2.2 合法状态迁移约束（`state-machine.ts`）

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

---

## 3. 核心执行链路纯文本树形图

### 3.1 链路 A：异步提交与 Write-Ahead 事件落盘

```text
Client ──▶ POST /runs { userPrompt, budget? }
├─ Step 1: server.ts 校验 JSON 与 CreateRunBodySchema（非法直接 400）
├─ Step 2: runManager.createRun(input)
│  ├─ store.createRun({ status: 'queued' })            ──▶ 同步写入 runs 账本
│  ├─ store.appendEvent(runId, 'run.queued')
│  │  ├─ 1) 分配单调递增 seq = lastSeq + 1              ✅ 先写权威账本（Write-Ahead）
│  │  ├─ 2) eventLog.push(event)
│  │  └─ 3) eventBus.emit(runId, event)                ⚡ 后向实时订阅者广播
│  └─ setImmediate(() => executeRun(runId, input))     ──▶ 异步投递到下一轮事件循环
└─ Step 3: 立即返回 HTTP 202 Accepted { runId, status: 'queued' }（绝不阻塞在 LLM/工具上）

后台异步事件循环触发 executeRun(runId, input)
├─ 守卫检查: snapshot.status !== 'queued' ?
│  ├─ ✅ 是（排队期间已被取消） ──▶ 直接 return（模型 0 次调用，封死 queued 竞态）
│  └─ ❌ 否（仍为 queued）
│     ├─ 注册 activeControllers.set(runId, new AbortController())
│     ├─ store.transitionRun(runId, 'running') + appendEvent('run.started')
│     ├─ await runAgentLoop({ ..., abortSignal: controller.signal, onEvent })
│     │  └─ 每次触发 step/llm/tool/evidence 进度回调
│     │     └─ 校验非终态后 mapLoopEvent() ──▶ store.appendEvent(...)（Write-Ahead）
│     ├─ 正常返回 ──▶ finalizeFromOutcome()（结算 completed / cancelled / failed + 终态事件）
│     ├─ 抛异常   ──▶ finalizeFromError()  （按 wasAborted / cancelling 区分 cancelled 或 failed）
│     └─ finally  ──▶ activeControllers.delete(runId)  ✅ 无条件清理，杜绝控制器泄漏
```

### 3.2 链路 B：SSE 无间隙断线续传与并发去重协议（`sse.ts`）

```text
Client ──▶ GET /runs/:id/events (Header: Last-Event-ID 或 Query: ?afterSeq=N)
├─ Step 0: parseAfterSeq(req, url)
│  └─ 优先读取 Last-Event-ID，其次 ?afterSeq=，非法/缺失回退为 0
├─ Step 1: 响应 SSE 头（Content-Type: text/event-stream, Cache-Control: no-cache, X-Accel-Buffering: no）
│  ├─ 初始化 state.phase = 'replaying'，lastSentSeq = afterSeq，liveBuffer = []
│  ├─ 绑定 req.on('close', cleanup) & res.on('close', cleanup)
│  ├─ ⚡ 先订阅 EventBus（store.subscribe）：
│  │  ├─ phase === 'replaying' ──▶ liveBuffer.push(event)  ✅ 封死“查账本到订阅之间漏事件”窗口
│  │  └─ phase === 'live'      ──▶ sendEvent(event)
│  └─ 启动 heartbeatTimer（定时发送 `: ping\n\n` 保活）
├─ Step 2: 异步拉取历史切片 history = await store.listEventsAfter(runId, afterSeq)
│  └─ 逐条调用 sendEvent(event)：
│     ├─ 若 event.seq <= lastSentSeq ──▶ 跳过（幂等去重）
│     ├─ 更新 lastSentSeq = event.seq 并写入 `id / event / data`
│     └─ 若为终态事件（completed / failed / cancelled）──▶ cleanup() + res.end() 自动收尾
├─ Step 3: 循环排空 liveBuffer（while liveBuffer.length > 0）
│  └─ 复用 sendEvent(liveBuffer.shift())：
│     ├─ 已被 Step 2 补发过的重叠事件（seq <= lastSentSeq）──▶ ✅ 自动去重丢弃
│     └─ 补发期间新产生的高 seq 事件                        ──▶ ✅ 严格按序无缝衔接
└─ Step 4: state.phase = 'live' ──▶ 切入纯实时直推模式
   └─ 客户端断开或终态到达 ──▶ cleanup() 幂等释放 unsubscribe() + clearInterval(heartbeatTimer) ✅ 零泄漏
```

### 3.3 链路 C：取消语义与 `cancelling → cancelled` 三棒接力

```text
Client ──▶ POST /runs/:id/cancel
└─ runManager.cancelRun(runId)
   ├─ 分支 1：已处于终态（completed / failed / cancelled）
   │  └─ ❌ 绝不覆写状态 ──▶ 返回 { changed: false, alreadyTerminal: true }（终态幂等保护）
   ├─ 分支 2：处于 queued（尚未进入执行循环）
   │  └─ ✅ 直接 transitionRun('cancelled') + appendEvent('run.cancelled')
   │     （后续 setImmediate 触发 executeRun 时会被 queued 竞态守卫拦截）
   ├─ 分支 3：已处于 cancelling（重复点取消）
   │  └─ ✅ 幂等返回 { status: 'cancelling', changed: false }
   └─ 分支 4：处于 running ──▶ 启动【三棒接力】
      ├─ 第 1 棒（cancelRun 同步完成）：
      │  ├─ transitionRun(runId, 'cancelling') + appendEvent('run.cancelling')
      │  ├─ activeControllers.get(runId)?.abort()   ⚡ 仅置 controller.signal.aborted = true 并触发 abort 事件
      │  └─ 立即返回 HTTP 200 { status: 'cancelling', changed: true }（注意：此时尚未变成 cancelled）
      ├─ 第 2 棒（模块 1 runAgentLoop / executeToolSafely 异步感知）：
      │  ├─ 监听到 abortSignal 中断（模型等待或工具执行 Promise 竞速被拒）
      │  └─ 提前退出循环，返回 { status: 'stopped', stopReason: 'aborted' } 或抛出中断异常
      └─ 第 3 棒（executeRun 恢复执行并收尾）：
         ├─ finalizeFromOutcome / finalizeFromError 检测到 wasAborted || current.status === 'cancelling'
         ├─ ✅ 正式执行 transitionRun(runId, 'cancelled') + appendEvent('run.cancelled')
         └─ finally 清理 activeControllers.delete(runId)
```

---

## 4. Mastra 源码对照结论与调用链对比

### 4.1 核心能力对照表

| 能力 | Mastra 源码位置 | Mastra 现状 | 本项目模块 2 处理 |
| :--- | :--- | :--- | :--- |
| 创建与后台异步启动 | `packages/server/.../workflows.ts` (`CREATE` + `START` + fire-and-forget) | 拆分接口，无统一 `202` | 统一 `POST /runs` -> `202 Accepted` |
| 终态防重放/防覆写 | `workflows.ts` (`TERMINAL_RUN_STATUSES`, 409 拦截) | ✅ 已内置 | 严格 6 态迁移表 + 终态幂等保护 |
| 实时流缓存与观测 | `workflows.ts` (`cacheRunStream`, `source.tee()`) | ⚠️ 仅双写内存缓存，存在时序窗口 | Write-Ahead：先落 `EventLog(seq)` 再 `emit` |
| 断线续传与并发去重 | `core/src/stream/caching-transform-stream.ts` (`createReplayStream`) | ❌ 先读历史再订阅，无单调 `seq` 与 `liveBuffer` 去重 | 先订阅 `liveBuffer` + 读账本 + `seq` 去重 + 切直推 |
| 取消穿透执行器 | `core/src/workflows/workflow.ts` (`Run.cancel()`) | ✅ 触发 `abortController.abort()` 并落盘终态 | 对接模块 1 `AbortSignal` + 三棒接力 + `finally` 清理 |

### 4.2 Mastra 源码调用链与边界树（框架保什么 / 不保什么）

```text
Mastra Server & Core Workflow Run 链路对照
├─ 创建与启动（packages/server/src/server/handlers/workflows.ts）
│  ├─ CREATE_WORKFLOW_RUN_ROUTE ──▶ workflow.createRun()
│  ├─ START_WORKFLOW_RUN_ROUTE  ──▶ ✅ 校验 TERMINAL_RUN_STATUSES（终态返回 409）
│  └─ Fire-and-forget 执行 + cacheRunStream(source.tee())
│     └─ ⚠️ 内存 serverCache 仅按 runId 缓存分片，进程重启即丢失
├─ 断线重连观测（packages/core/src/stream/caching-transform-stream.ts）
│  └─ createReplayStream()
│     ├─ 先把已有 cachedChunks 推入流，再订阅后续新 chunk
│     ├─ ❌ 无单调递增 seq 与 SSE Last-Event-ID 游标协议
│     └─ ❌ 异步读取与订阅之间缺少 liveBuffer + seq <= lastSentSeq 去重护栏
└─ 运行中取消（packages/core/src/workflows/workflow.ts）
   └─ Run.cancel()
      ├─ ✅ 触发内部 abortController.abort() 中断执行引擎
      ├─ ✅ 更新并持久化终态快照
      └─ ⚠️ 若外部非合作工具忽略 abortSignal，物理隔离与强杀需留待模块 6 沙箱层兜底
```

---

## 5. 本地运行与调试入口（`npm run dev`）

[main.ts](../apps/api/src/main.ts) 提供了纯后端本地调试入口，内置带可控延迟且感知 `AbortSignal` 的演示模型与 `read_logs` 工具，便于直接用 `curl` 验证 `202` 异步提交、SSE 实时流、断线续传与中途取消。

```bash
# 默认监听 http://127.0.0.1:3000，每步模拟耗时 1200ms
npm run dev

# 自定义端口与模拟耗时
PORT=3099 DEMO_STEP_DELAY_MS=2000 npm run dev
```

常用联调命令示例：

```bash
# 1. 提交 Run（立即返回 202 + runId）
curl -i -X POST http://127.0.0.1:3000/runs \
  -H 'Content-Type: application/json' \
  -d '{"userPrompt":"排查 checkout 超时根因"}'

# 2. 订阅实时 SSE 进度流
curl -N http://127.0.0.1:3000/runs/<runId>/events

# 3. 模拟断线续传（从 seq=2 之后补发并衔接实时流）
curl -N -H 'Last-Event-ID: 2' http://127.0.0.1:3000/runs/<runId>/events

# 4. 取消执行中的 Run
curl -i -X POST http://127.0.0.1:3000/runs/<runId>/cancel

# 5. 查询 Run 状态快照
curl -s http://127.0.0.1:3000/runs/<runId>
```

---

## 6. 验收证据

运行 `npm run typecheck && npm test`（[run-api.test.ts](../apps/api/src/run-api.test.ts)）：
- `tsc --noEmit`：0 错误通过。
- `vitest run`：24 / 24 测试全部通过（模块 1 `loop.test.ts` 12/12 + 模块 2 `run-api.test.ts` 12/12），模块 2 覆盖：
  1. 6 态状态机合法迁移与非法覆写拦截；
  2. `POST /runs` 立即返回 `202 Accepted`（不阻塞在慢工具上）；
  3. 完整 SSE 进度流单调 `seq` 递增、终态自动关闭、监听器与控制器清零；
  4. 中途主动断开后携带 `Last-Event-ID` 续传，零丢失、零重复；
  5. 异步 `EventLog` 读取间隙并发注入新事件，经 `liveBuffer` + `seq` 去重实现无缝衔接；
  6. `queued` 阶段取消命中竞态守卫（模型 0 次调用）；
  7. `running` 阶段取消穿透 `AbortSignal` 中断模块 1，且终态再次取消保持不可变；
  8. 客户端侧重复事件消费去重（携带过期 `Last-Event-ID` 重连后按 `seq <= lastSeenSeq` 精准丢弃重复帧）；
  9. 失败终态（`failed`）全链路 + 可解释 `stopReason` / `errorMessage` + 拒绝被取消覆写；
  10. SSE `: ping` 心跳保活帧验证与 `cancelling` 阶段重复取消幂等；
  11. `Last-Event-ID` 请求头优先于 `?afterSeq=` 以及非法/负数游标安全回退为 `0`；
  12. HTTP 错误边界校验（`400` 非法 JSON / 参数缺失、`404` 未知 `runId` 与未知路由）。

---

## 7. 向模块 3 演进的衔接点

模块 3（持久执行与副作用幂等）将保留本模块的 `RunStore` 接口契约，把内存实现平滑替换为 PostgreSQL 持久化存储，并在此基础上叠加：
1. 事务与唯一约束保护下的 `runs` / `run_events` / `checkpoints` 持久化；
2. 进程崩溃（含 crash-before-ack）后的检查点恢复与续跑；
3. 外部写副作用的幂等键（`idempotency_key`）与对账机制。
