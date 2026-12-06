# 模块 1–3 单机总览：操作系统、进程、线程、协程与前后端全链路架构

> **配套交互式可视化与白板图**：
> - 单机全链路 SVG 步进流程图：[single-node-os-runtime-flow.html](../docs/single-node-os-runtime-flow.html)（支持点击节点与键盘 `← / →` 逐步高亮 8 个运行阶段）
> - 单机白板原理图（前端 ↔ OS / 进程 / 线程 / 协程 / 端口）：[os-process-thread-coroutine.html](../docs/os-process-thread-coroutine.html)
> - 多机分布式架构白板图（Nginx ↔ API ↔ MQ + PG + Redis ↔ Worker）：[multi-node-architecture.html](../docs/multi-node-architecture.html)
> - 通俗白话版单机到多机完整指南：[single-node-to-multi-node-architecture-guide.md](./single-node-to-multi-node-architecture-guide.md)  
> **覆盖范围**：模块 1（执行循环与工具契约）+ 模块 2（异步 Run API 与进度流）+ 模块 3（持久执行与副作用幂等）

---

## 1. 总览定位：为什么模块 1–3 合称「单机单进程期」？

在 9 模块演进路线中，模块 1 至模块 3 已经构建出一套**完整、抗崩溃、副作用幂等、可实时推流的单机生产级 Agent Runtime**，其三层能力叠加关系如下：

| 模块 | 核心职责 | 落地组件 | 运行边界 |
| :--- | :--- | :--- | :--- |
| **模块 1** | 单个任务的推理闭环与 5 道安全护栏 | `packages/core/src/{loop,tool,stable-json,types}.ts` | 纯内存同步/异步执行引擎 |
| **模块 2** | 异步 HTTP API、6 态状态机、SSE 断线续传与取消 | `apps/api/src/{server,run-manager,sse,state-machine}.ts` | 单进程内 `setImmediate` 调度、`EventEmitter` 广播、`Map<runId, AbortController>` 取消 |
| **模块 3** | PostgreSQL 六表 $O(N)$ 持久化、短事务并发锁、断点续跑与副作用幂等 | `packages/core/src/{retry,idempotency}.ts` + `apps/api/src/db/*` | **状态已外移至独立 PostgreSQL 进程**，但 **API 接入与任务执行仍耦合在同一个 Node.js 进程内** |

**核心特征**：
- 「接 HTTP 请求」「跑多轮 Agent 循环」「推 SSE 进度流」「触发 `AbortController` 取消」全部运行在**同一份 Node.js 进程内存**中；
- 进程本身一旦崩溃或重启，可依靠 PostgreSQL 的 `checkpoints`、`run_messages` 与幂等约束（`UNIQUE(idempotency_key)` / `side_effects`）完整续跑且不产生重复副作用；
- 尚未引入多 Worker 并发抢单、租约心跳与防脑裂（这些从**模块 4：分布式调度与故障转移**正式开始）。

---

## 2. 底层基石对齐：OS 内核、进程、线程与协程

要真正看懂单机后端是如何一边接 HTTP 请求、一边挂着成百上千条 SSE 连接、一边并发跑多个 Agent Run 的，必须先分清操作系统与运行时的四个核心层级：

| 概念 | 调度主体与模式 | 内存空间关系 | 切换开销 | 在本项目单机运行时的具体对应 |
| :--- | :--- | :--- | :--- | :--- |
| **操作系统内核（OS Kernel）** | 直接管控 CPU、物理内存、网卡、磁盘（Ring 0 内核态） | 掌管全部进程页表与内核缓冲区 | — | macOS / Linux 内核：负责 TCP 协议栈、`kqueue/epoll` 事件通知、抢占式 CPU 时间片调度 |
| **进程（Process）** | OS 内核（抢占式） | **完全隔离**（独立虚拟内存与 PID，彼此绝对不可见） | 最大（需切换页表，约微秒~数十微秒） | ① 前端浏览器标签页进程<br>② Node.js 后端单进程（`main.ts`）<br>③ Docker 中的 PostgreSQL 容器进程 |
| **线程（Thread）** | OS 内核（抢占式） | **共享所属进程内存**，各自持有独立调用栈 | 中等（需陷入内核态保存寄存器，微秒级） | Node 进程内部的 **1 条 JS 主线程** + **4 条 libuv 后台线程** + V8 GC 辅助线程 |
| **协程（Coroutine）** | **用户态运行时自行调度**（协作式，无需进入内核） | 共享同一线程与堆内存，仅保存轻量状态机与局部变量 | 极小（几十纳秒，接近普通函数调用） | JS 中的每一次 `async` 函数调用（如同时挂起或运行的 `run_A`、`run_B`、`run_C` 的 `runAgentLoop()` 实例） |

### 关键底层原理说明

1. **JS 中的 `async / await` 本质是「无栈协作式协程」**
   - 每次调用 `async function runAgentLoop()`，V8 都会在堆上创建一个轻量级状态机对象，保存当前 `stepCount`、`messages`、`state` 等上下文；
   - 遇到 `await`（如等 LLM 响应、等 PG 事务提交、等退避定时器）时，当前协程主动保存断点并**让出 JS 主线程**；待 I/O 就绪后，由 EventLoop 将恢复回调放进微任务/事件队列，从 `await` 的下一行继续执行。
2. **操作系统 I/O 多路复用（macOS `kqueue` / Linux `epoll`）**
   - 每条 TCP 连接在内核里都对应一个整数编号——**文件描述符（File Descriptor, `fd`）**；
   - Node.js 借助 `kqueue/epoll` 让 **1 条 JS 主线程同时监听上万个 `fd`**。当没有任何连接有数据到达时，主线程直接休眠（占 0% CPU）；一旦某个 `fd` 收到网卡数据包或写缓冲区就绪，内核立刻精准唤醒主线程处理对应协程，彻底消除忙等轮询。
3. **常见误区纠偏：`libuv` 后台线程池（默认 4 条线程）到底干什么？**
   - **所有网络 I/O**（前端 HTTP 请求、SSE 长连接、连接 PostgreSQL、调用 LLM HTTPS、外部工单 HTTP 请求）：**100% 直接走 OS 内核的 `kqueue/epoll`，完全不占用 `libuv` 线程池**；
   - **真正丢给 `libuv` 线程池的**：仅限操作系统缺乏统一非阻塞多路复用接口的阻塞调用，包括本地文件读写（`fs.readFile`）、同步域名解析（`dns.lookup`）、重密码学哈希（`crypto.pbkdf2` / `scrypt`）与数据压缩（`zlib`）。后台线程执行完毕后，通过内核信号通知主线程 EventLoop 执行回调。

---

## 3. 单机物理拓扑与真实进程切面

即使所有服务都运行在同一台开发机上，操作系统层面也至少同时运行着 3 个彼此内存隔离的进程，以及外部远端网络服务：

```text
单机宿主机（macOS / Linux）
├─ [进程 A] 前端浏览器进程
│    └─ 负责 UI 渲染、发 fetch('POST /runs')、维持 EventSource SSE 长连接、触发取消
│
├─ [操作系统内核 OS Kernel]  ◀── 一切跨进程通信、网络收发、磁盘落盘与 CPU 调度的总枢纽
│    ├─ TCP/IP 协议栈与 FD 表（如 fd=12: POST /runs, fd=15: SSE, fd=18: PG, fd=21: LLM）
│    ├─ I/O 多路复用器（kqueue / epoll）
│    └─ 抢占式 CPU 调度器（将多核 CPU 时间片分给浏览器、Node、PostgreSQL 等进程）
│
├─ [进程 B] Node.js 单进程（PID = 1001 · apps/api）
│    ├─ 【1 条 JS 主线程】
│    │    ├─ HTTP 路由与协议层（server.ts / sse.ts）
│    │    ├─ 生命周期调度层（RunManager）
│    │    ├─ 多协程并发池（同时运行的 run_A / run_B / run_C 的 runAgentLoop 状态机）
│    │    ├─ 内存事件总线（PgRunStore.bus: EventEmitter，Post-Commit 广播给同进程 SSE）
│    │    └─ 内存急停索引（activeControllers: Map<runId, AbortController>）
│    └─ 【4 条 libuv 后台 OS 线程】
│         └─ 承接 fs / dns.lookup / crypto / zlib 等阻塞系统调用
│
└─ [进程 C] PostgreSQL 独立进程（Docker 容器 · 127.0.0.1:5432）
     ├─ 主进程 postmaster + 每条连接池连接对应 1 个 PG Backend 子进程
     └─ 6 张持久化表（runs / run_events / run_messages / checkpoints / action_drafts / side_effects）
```

---

## 4. 前后端与 OS 单机全链路推演（5 大阶段）

假设前端同时提交并观察多个 Run（`run_A`、`run_B`、`run_C`），完整执行路径如下：

### 阶段 1：前端提交任务 `POST /runs` → 秒回 `202 Accepted`

```text
前端浏览器：fetch('/runs', { method: 'POST', body: JSON.stringify({ userPrompt }) })
  │
  ├─▶ OS 内核：TCP 三次握手 → 接收 HTTP 字节流至内核缓冲 → 分配 fd=12 → kqueue 唤醒 Node 主线程
  │
  ├─▶ Node JS 主线程（全程仅耗 ~1–3ms CPU）：
  │     ├─ 解析 JSON + Zod 契约校验（非法直接返回 400）
  │     ├─ await store.createRunWithEvent(...)
  │     │    ├─ 通过 fd=18 向 PG 发短事务：INSERT runs(status='queued', last_seq=1) + INSERT run_events(seq=1, 'run.queued')
  │     │    └─ 等待 PG COMMIT 回包期间，请求协程挂起让出主线程；PG 回包后由 kqueue 唤醒
  │     ├─ setImmediate(() => launchRun(runId))  ◀── 将后台执行循环排入下一轮 EventLoop
  │     └─ res.end(202, { runId, status: 'queued' })  ◀── 立即返回，绝不阻塞在几十秒的 Agent 循环上
  │
  └─▶ 前端浏览器：毫秒级拿到 202 + runId，界面立刻展示“任务已入队”
```

### 阶段 2：前端建立 SSE 长连接 `GET /runs/:id/events`

```text
前端浏览器：new EventSource('/runs/run_A/events')（断线重连自动携带 Last-Event-ID）
  │
  ├─▶ OS 内核：分配长连接 fd=15
  │
  └─▶ Node JS 主线程（sse.ts 四步无间隙续传协议）：
        ├─ 1. 写回 200 OK + Content-Type: text/event-stream，【刻意不调用 res.end()】保持 TCP 打开
        ├─ 2. 先订阅内存总线 bus.on('run:run_A', listener)，将 phase 设为 'replaying'，新事件暂存 liveBuffer
        ├─ 3. 异步查 PG run_events（WHERE run_id=$1 AND seq > afterSeq ORDER BY seq ASC）补发历史事件
        ├─ 4. 排空 liveBuffer（按 seq <= lastSentSeq 严格去重），切入 phase='live' 直推模式，启动心跳定时器（: ping）
        └─ ⚡ 资源真相：空等期间该连接只是内核 fd 表中的静默条目 + 数 KB 内存，占用 0% CPU
```

### 阶段 3：1 条 JS 主线程如何“同时”跑多个 Run 与接新请求？

```text
Node JS 主线程（协作式多协程调度）：
  ├─ 协程 run_A 执行 Step 1：
  │    ├─ 护栏 1（maxSteps 前置检查）→ 发出 step.started
  │    ├─ 调用 await withRetry(() => model.generate(...)) 向外部 LLM 发 HTTPS 请求（fd=21）
  │    └─ 【主动挂起】：保存 run_A 上下文并让出主线程，fd=21 交由 OS kqueue 监听
  │
  ├─ 主线程立刻切换（耗时几十纳秒，无需进内核）：
  │    ├─ 跑协程 run_B 的工具校验（护栏 3 重复调用熔断 → 护栏 4 Tool Firewall Zod 校验）
  │    ├─ 响应新用户的 GET /runs/:id 查询请求
  │    └─ 触发 SSE 心跳 res.write(': ping\n\n')
  │
  ├─ 2 秒后 LLM 响应到达网卡：
  │    ├─ 网卡硬中断 → OS 内核写入 fd=21 接收缓冲 → kqueue 通知主线程“fd=21 可读”
  │    └─ EventLoop 精准唤醒协程 run_A 从 await 下一行继续：
  │         ├─ 护栏 2（真实 Token 预算结算）
  │         ├─ 执行工具（只读日志登记 observedLogLines / 写操作走幂等护栏）
  │         ├─ 护栏 5（Evidence Gate 校验 JSON 结构与真实行号，防幻觉编造）
  │         └─ 提交本步增量 Checkpoint（见阶段 4）
  │
  └─ ⚠️ 协作式铁律：绝对禁止在主线程写长时间同步 CPU 密集计算（如同步大循环），
        否则不触发 await 就无法让出主线程，会导致同一进程内所有 Run、心跳与 HTTP 全部卡死！
```

### 阶段 4：PostgreSQL 六表短事务、Post-Commit 推流与副作用幂等

1. **短事务原则**：数据库事务绝不包裹 LLM 推理或外部 HTTP 调用，只在步骤边界毫秒级提交。
2. **行锁串行化**：`PgRunStore` 在状态迁移与事件追加时执行 `SELECT ... FROM runs WHERE run_id = $1 FOR UPDATE`，串行递增 `runs.last_seq` 并写入 `run_events(UNIQUE(run_id, seq))`，彻底消除并发 `MAX(seq)+1` 导致的 `23505` 冲突。
3. **Post-Commit Broadcast**：`this.bus.emit('run:' + runId, event)` 严格写在 `await client.query('COMMIT')` 成功之后；若事务回滚，在线 SSE 订阅者收到 **0 条幻影事件**。一旦提交成功，内存总线同步回调 SSE 的 `res.write(...)`，OS 内核经 `fd=15` 实时刷给前端。
4. **$O(N)$ 增量 Checkpoint**：`commitStepCheckpoint` 在单事务内仅追加本步新增消息至 `run_messages(UNIQUE(run_id, msg_seq))`，并写入轻量书签 `checkpoints(step, last_msg_seq, usage, observedLogLines, callSignatureCounts)`，彻底消除全量拷贝的 $O(N^2)$ 写放大。
5. **双类型副作用去重边界**：
   - **事务型本地副作用（`action_drafts`）**：依赖 PG `UNIQUE(idempotency_key)` + `ON CONFLICT DO NOTHING` + 反查原 `draftId`；幂等键仅对稳定结构化业务字段做 `stableStringify` + SHA-256（排除 `randomUUID()` 与 LLM 自由文本 `summary`）。即使在 `action_drafts` 提交后、Checkpoint 前遭遇真实 `SIGKILL`，重启恢复后仍严格保留 **1 条草稿**。
   - **非事务外部副作用（`side_effects`）**：Write-Ahead 先占位 `in_progress`；若外部 API 支持 `Idempotency-Key`（Mode A）则透传重放，若不支持（Mode B）则在 `in_progress` 或写超时（`unknown_outcome`）时先执行只读 `GET` 对账，确认远端不存在才允许 `POST`。

### 阶段 5：前端点击取消 `POST /runs/run_A/cancel` 与资源清理

```text
前端浏览器：fetch('/runs/run_A/cancel', { method: 'POST' })
  │
  ├─▶ Node JS 主线程：
  │     ├─ 若当前为终态（completed/failed/cancelled）：幂等返回 changed=false，绝不覆写终态
  │     ├─ 若当前为 queued：单事务直达 cancelled，后续 setImmediate 竞态守卫阻止启动
  │     └─ 若当前为 running：
  │          ├─ 单事务迁入 cancelling + 落盘 run.cancelling + Post-Commit 推 SSE
  │          └─ 查本进程内存 activeControllers.get('run_A')?.abort()（精准急停，完全不影响 run_B/run_C）
  │               ├─ 若正在退避等待：sleepWithAbort 立即 clearTimeout 并抛 AbortError（毫秒级响应）
  │               └─ 若正在外部请求：中止底层 HTTP/fetch socket 并唤醒挂起协程
  │
  ├─▶ 协程 run_A 被唤醒并走取消收敛：
  │     ├─ 单事务迁入 cancelled + 写 run.cancelled + Post-Commit 推 SSE
  │     ├─ SSE 监听到终态事件：unsubscribe() + clearInterval(heartbeat) + res.end() 释放 fd=15
  │     └─ finally 块执行 activeControllers.delete('run_A')，零内存泄漏
  │
  └─▶ 前端浏览器：收到 run.cancelled 帧，EventSource 连接干净关闭
```

---

## 5. 单机模型的三道物理天花板（为什么模块 4 必须拆成分布式）

单机单进程配合「协程 + `kqueue/epoll` + PostgreSQL」已经能扛住很高的 I/O 并发，但在真实生产环境中存在 3 道无法在单进程内突破的物理天花板：

| 维度 | 模块 1–3 单机单进程现状 | 物理天花板 / 生产隐患 | 模块 4（分布式调度与故障转移）演进方向 |
| :--- | :--- | :--- | :--- |
| **任务调度** | API 进程内直接 `setImmediate(() => launchRun)` | API 与重执行耦合，单核 CPU 吃满时接口跟着抖动，无法横向扩 Worker | 拆为 **API 进程 + N 个独立 Worker 进程**；API 只写 `queued`，多 Worker 通过 `SELECT ... FOR UPDATE SKIP LOCKED` 原子领单 |
| **故障转移与脑裂** | 假设单进程独占，重启后调用 `recoverIncompleteRuns()` 全部接管 | 多 Worker 并存时，若 Worker-1 假死（GC 卡顿/网络分区）后复活，会与接盘的 Worker-2 同时写同一个 Run 造成脏数据 | 引入 **租约（Lease）+ 心跳续租（Heartbeat）+ 单调递增 `fencing_token` 栅栏**（过期执行者写入一律被数据库拒之门外） |
| **跨进程取消与推流** | 依赖同进程内存的 `activeControllers` Map 与 `EventEmitter` bus | 用户请求打到 API 进程，任务跑在 Worker-2，彼此内存隔离，完全拿不到对方的 Map 与 bus | **取消**：API 改 PG 为 `cancelling` + `NOTIFY`，由持有该 Run 的 Worker 查自己本地 Map 触发 `abort()`（心跳兜底）<br>**推流**：跨进程事件通过 PG `LISTEN/NOTIFY` 或轮询桥接到 API 进程的 SSE 连接 |

---

## 6. 核心源码索引（模块 1–3）

- **核心执行引擎（`@agent-infra/core`）**
  - 循环与护栏：`packages/core/src/loop.ts`、`packages/core/src/tool.ts`、`packages/core/src/types.ts`、`packages/core/src/stable-json.ts`
  - 错误三分类、可中断重试与外部幂等：`packages/core/src/retry.ts`、`packages/core/src/idempotency.ts`
- **API、SSE 与六表 PostgreSQL 持久化（`@agent-infra/api`）**
  - HTTP 与 SSE 协议：`apps/api/src/server.ts`、`apps/api/src/sse.ts`、`apps/api/src/state-machine.ts`、`apps/api/src/run-manager.ts`
  - PostgreSQL 持久化与幂等：`apps/api/src/db/schema.ts`、`apps/api/src/db/pg-run-store.ts`、`apps/api/src/db/pg-side-effects.ts`、`apps/api/src/tools/durable-tools.ts`
- **可视化与自动化验收**
  - 单机全链路交互流程图：`docs/single-node-os-runtime-flow.html`
  - 35 项自动化测试（含真实 PG 16 与子进程 `SIGKILL`）：`packages/core/src/*.test.ts`、`apps/api/src/*.test.ts`
