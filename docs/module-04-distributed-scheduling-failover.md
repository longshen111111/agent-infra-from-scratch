# 模块 4：分布式调度与故障转移 — 学习笔记与架构设计

## 0. 配套可视化文档索引

| 类型 | 文件 | 用途说明 |
| :--- | :--- | :--- |
| 架构原理白板（HTML 预览） | [module-04-principles.html](./module-04-principles.html) | 阶段二 4 栏端到端白板图（入口网络 Nginx → 无状态 API → PG 中枢 → 无状态 Worker 池 + 双模式） |
| 架构原理原图（JPG） | [module4-distributed-arch.jpg](./assets/module4-distributed-arch.jpg) | 阶段二原始白板图（v3 完整版） |
| PG `LISTEN / NOTIFY` 原理图 | [pg-listen-notify.html](./pg-listen-notify.html) | 阶段一门铃总线专题图（长连接、事务提交语义、8KB 上限与防丢设计） |
| 跨节点路由与广播模式（SVG） | [module-04-routing-patterns.html](./module-04-routing-patterns.html) | 5 大跨节点通信场景交互图（派单、Mastra 两跳取消、模块 4 一跳广播、SSE 命中） |
| Mastra 源码白板对照图（HTML 预览） | [http://127.0.0.1:4173/module-04-mastra-whiteboard.html](http://127.0.0.1:4173/module-04-mastra-whiteboard.html)（本地：[module-04-mastra-whiteboard.html](./module-04-mastra-whiteboard.html) · 原图：[module4-mastra-whiteboard.jpg](./assets/module4-mastra-whiteboard.jpg)） | 阶段三 Mastra 分布式归属权、围栏与防僵尸手绘白板对照图 |
| Mastra 源码交互流程图（SVG） | [module-04-mastra-source-map.html](./module-04-mastra-source-map.html) | 阶段三全画布 SVG 源码流程图（`run-fencing.ts` / `claimRunOwnership` / `ExecutionOwnershipGuard` / `PubSub`） |

---

## 1. 模块目标、双模式决策与验收标准

### 1.1 核心问题与双模式保留策略

模块 1–3 已冻结为单机基线标签 `v0.3-single-node`（35 项测试全绿）。模块 4 在不破坏单机基线的前提下，将系统演进为支持 **`MODE=single`（单进程）** 与 **`MODE=distributed`（无状态 API 集群 + 独立多 Worker 进程池）** 自由切换的分布式 Agent Runtime：

- **统一抽象三条接缝（Seams）**：任务派发（Dispatch）、跨进程取消信号（Cancel Signal）、进度事件广播（Progress Event Bus）。
- **本模块基础设施选型**：只用 **PostgreSQL 16** 承载事务队列（`FOR UPDATE SKIP LOCKED`）、持久账本与 `LISTEN/NOTIFY` 门铃总线；同时抽象 `ClusterEventBus` 接口，便于后续无痛替换为 Redis Streams / Kafka / NATS。

### 1.2 六项核心验收标准（AC-1 ~ AC-6）

1. **AC-1 双模式与单机回归**：`MODE=single` 完整保留且模块 1–3 的 35 项测试 100% 通过；`MODE=distributed` 可独立拉起多 API 进程 + 多 Worker 进程。
2. **AC-2 并发抢单无双跑**：多 Worker 并发拉取一批 `queued` 任务，`FOR UPDATE SKIP LOCKED` 保证每条任务在同一租约窗口内仅被 1 个 Worker 持有，且严格遵守 `maxConcurrency` 槽位上限。
3. **AC-3 真实 `SIGKILL` 故障转移与断点续跑**：正在执行 Step 2 的 Worker 遭 `kill -9` 后，租约到期由健康 Worker 自动接管、`fencing_token` 单调递增、复用 Step 1 检查点无损续跑至 `completed`。
4. **AC-4 僵尸 Worker 围栏拦截**：旧 Worker 持过期 `fencing_token` 苏醒后，对其心跳、检查点、事件、副作用和终态写入全部拒绝（返回 0 行并抛出 `LeaseLostError`），旧 Worker 仅静默自我 `abort()`，绝不污染健康任务状态。
5. **AC-5 跨 API 创建、SSE 实时推流与跨节点取消**：支持 `API-1` 创建任务、`API-2` 建立 SSE 实时流、再由 `API-1` 发起 `POST /cancel` 精准中止 `Worker-2` 上正在运行的任务；支持 `Last-Event-ID` 跨 API 无缝断线重连（0 丢失、0 乱序、无需 Sticky Session）。
6. **AC-6 毒丸熔断、Reaper 兜底与优雅停机**：反复崩溃至 `attempt_count >= max_attempts` 的毒丸任务由 Reaper 终止为 `failed`；`cancelling` 期间 Worker 宕机由 Reaper 兜底收尾为 `cancelled`；`SIGTERM` 停止领新单并优雅排空在途任务。

---

## 2. 核心架构与关键设计护栏

![模块 4 分布式调度与故障转移原理白板图](./assets/module4-distributed-arch.jpg)

| 架构分栏 | 核心职责 | 关键护栏（防丢 / 防乱序 / 防双写） |
| :--- | :--- | :--- |
| **0. 入口网络层（Edge Network）** | Client/Browser ⇄ Nginx L7 负载均衡 | **严禁依赖 Sticky Session**；SSE 路由关闭 `proxy_buffering off`；API 崩溃时浏览器带 `Last-Event-ID` 自动重连至任意健康 API |
| **1. 无状态 API 层（Stateless API）** | 接命令写库（`POST /runs`、`/cancel`）+ 挂载 SSE 长连接（`GET /events`） | 绝不在 API 进程执行 Agent 循环；靠「`LISTEN run_events` 门铃 + 单游标排空泵（Cursor Drain Pump）」保证 0 丢失、0 乱序 |
| **2. PostgreSQL 中枢（Queue + Ledger + Bus）** | 唯一真相源（`runs` + 子表）+ 3 频道 `LISTEN/NOTIFY` 门铃总线 | **单一时钟源**：租约全部以 PG `clock_timestamp()` 为准（绝不用 Worker `Date.now()`，亦避免 `NOW()` 在等锁期冻结）；门铃仅传 `runId`（≤ 8KB，仅 `COMMIT` 后触发），业务完整数据始终落表 |
| **3. 无状态 Worker 池（Stateless Worker Pool）** | 抢单执行、批量心跳、僵尸退场、Reaper 兜底与 `SIGTERM` 优雅退出 | `CTE FOR UPDATE SKIP LOCKED` 零阻塞抢单；4 类写路径全加 `fencing_token` 围栏；`LeaseLostError` 只本地 `abort` 绝不改 `failed`；外部写靠确定性 `idem_key` 构成端到端 Exactly-Once |

### 写路径加锁与围栏矩阵（与 Mastra 分表设计的权衡）

本模块将租约字段合并在 `runs` 表中以换取单表 `FOR UPDATE SKIP LOCKED` 的极简调度，因此在事务内按写入目标区分行锁级别，彻底规避 **`FOR SHARE` → `UPDATE` 锁升级死锁**：

- **修改 `runs` 本身或分配连续序号**（写 `run_steps`、`run_events`、更新 `next_event_seq`、改终态）：对 `runs` 行加 **`FOR UPDATE`**，同时完成围栏校验与无空洞发号。
- **仅写子表 `side_effects`（不改 `runs` 行）**：对 `runs` 行加 **`FOR SHARE`**，仅验证租约与 `fencing_token` 依然有效。

---

## 3. 端到端完整运行过程：单条任务 `r1` 的 6 阶段全链路推演

假设集群拓扑为：
- **入口**：`Browser` ⇄ `Nginx`
- **API 层**：`API-1`、`API-2`（完全对等、无状态）
- **中枢**：`PostgreSQL`（`runs` + `run_steps` / `run_events` / `side_effects` + 三频道 `LISTEN/NOTIFY`）
- **Worker 池**：`Worker-1`、`Worker-2`（槽位上限 `slots=5`）

### 阶段 1：创建任务入队（对应白板图箭头 `1. TX: INSERT`）

```text
T = 0.00s  Browser 发起 POST /runs（提交诊断任务）
├─▶ Nginx 收到请求，按 Round-Robin / Least-Conn 随机转发给 API-1
├─▶ API-1 开启单个 PG 事务：
│   ├─ INSERT INTO runs (id='r1', status='queued', lease_owner=NULL,
│   │                    fencing_token=0, attempt_count=0, max_attempts=3, next_event_seq=0)
│   ├─ INSERT INTO run_events (run_id='r1', seq=1, type='run.queued', ...)  [更新 next_event_seq=1]
│   └─ SELECT pg_notify('run_available', 'r1')   ← 仅在事务 COMMIT 成功瞬间才真正发出
├─▶ PG 事务 COMMIT 成功
│   ├─ API-1 立刻向 Browser 返回 HTTP 202 { runId: 'r1' }（不阻塞等待执行）
│   └─ PG 通过 run_available 频道，向所有在线 Worker 广播 2 字节门铃 'r1'
```

> **本阶段状态**：`r1` 已安全持久化为 `queued`，`API-1` 内存不保留任何任务执行状态。

### 阶段 2：建立 SSE 实时进度流（对应白板图 `GET /runs/r1/events`）

```text
T = 0.05s  Browser 拿到 runId='r1' 后，发起 GET /runs/r1/events（SSE 长连接）
├─▶ Nginx 随机转发给 API-2（与创建任务的 API-1 不同节点，无需 Sticky Session）
│   └─ Nginx 配置 proxy_buffering off，确保 SSE 帧即时透传、不攒包缓冲
├─▶ API-2 接管这条 HTTP 长连接（TCP fd 钉在 API-2 进程内存中，直至断开）
│   ├─ 本地登记：subscribers Map['r1'].add(Browser 的 res 对象)
│   ├─ 为该连接初始化专属「单游标排空泵（Cursor Drain Pump）」：
│   │   { lastSentSeq: 0, draining: false, dirty: false }
│   └─ （API-2 启动时已用独立连接 LISTEN run_events，并挂载 2 秒兜底定时器）
└─▶ API-2 立刻执行首轮排空（对应白板图箭头 5）：
    ├─ SELECT * FROM run_events WHERE run_id='r1' AND seq > 0 ORDER BY seq ASC
    ├─ 查出 seq=1 (run.queued)，立即写入 SSE 流推给 Browser
    └─ 推进游标：lastSentSeq = 1
```

### 阶段 3：Worker-1 抢单、执行 Step 1、心跳与流式推送（对应白板图箭头 `2` → `3` → `4` → `5`）

```text
T = 0.08s  Worker-1 与 Worker-2 同时收到 NOTIFY run_available 'r1'
├─▶ 处于退避休眠（100ms..2s + jitter）的两个 Worker 瞬间被 sleepOrWake() 唤醒
├─▶ 双方校验本地槽位有空余，并发向 PG 发起抢单 CTE：
│   WITH picked AS (
│     SELECT id FROM runs
│     WHERE (status = 'queued' AND next_attempt_at <= clock_timestamp())
│        OR (status = 'running' AND lease_expires_at < clock_timestamp())
│     ORDER BY created_at ASC
│     FOR UPDATE SKIP LOCKED
│     LIMIT 1
│   )
│   UPDATE runs SET
│     status = 'running', lease_owner = $workerId,
│     fencing_token = fencing_token + 1,
│     attempt_count = attempt_count + 1,
│     lease_expires_at = clock_timestamp() + interval '30 seconds'
│   WHERE id = (SELECT id FROM picked)
│   RETURNING *;
├─▶ 竞争结果（FOR UPDATE SKIP LOCKED 保证绝不双跑、绝不阻塞等待）：
│   ├─ Worker-1 胜出：owner='W-1', token=1, attempt=1, lease_expires_at = T + 30s
│   │   └─ 本地登记 activeRuns.set('r1', AbortCtrl_0)，占用槽位 1/5
│   └─ Worker-2 自动跳过已加锁的 r1，未查到其余待执行单，重新退避休眠

T = 0.10s ~ 10.0s  Worker-1 执行 Step 1 并运行后台批量心跳
├─▶ [每 10 秒] Worker-1 发 1 条批量 SQL，为手里全部 activeRuns 续租至 clock_timestamp()+30s
├─▶ [Step 1 落盘] Worker-1 开启 PG 事务（对应白板图箭头 3）：
│   ├─ SELECT id, next_event_seq FROM runs
│   │  WHERE id='r1' AND lease_owner='W-1' AND fencing_token=1 FOR UPDATE
│   ├─ INSERT INTO run_steps (run_id='r1', step_index=1, result=...)
│   ├─ INSERT INTO run_events (run_id='r1', seq=2..5, payload=完整 JSON) & 更新 next_event_seq=5
│   ├─ SELECT pg_notify('run_events', 'r1')
│   └─ COMMIT
└─▶ [实时推送闭环]（对应白板图箭头 4 → 5）：
    ├─ PG 向所有 API 广播 run_events 'r1'
    ├─ API-1 查本地 subscribers Map：无 'r1'，静默忽略
    ├─ API-2 查本地 subscribers Map：命中 Browser，触发 Cursor Drain Pump：
    │   ├─ 置 draining=true，【先在查库前清零 dirty=false】，再查 seq > 1 ORDER BY seq ASC
    │   ├─ 拿到 seq=2, 3, 4, 5 顺序推给 Browser，推进 lastSentSeq = 5
    │   └─ 若查库期间又来了新门铃把 dirty 置为 true，则立即再排空一轮；否则 draining=false
    └─ Browser 实时收到 Step 1 的全部进度事件
```

> **为何必须在查库前清零 `dirty = false`？** 若在查库返回之后才清零，查库期间新到达的门铃把 `dirty` 置为 `true` 会被误清掉，导致那条新事件被迫等到 2 秒兜底定时器才被推出；先清零再查库可保证任何并发到达的门铃必然触发下一轮排空，彻底封死丢通知竞态。

### 阶段 4：故障爆发！Worker-1 假死 40 秒，Worker-2 自动接管续跑

对应白板图右上角**红色虚线框 `Worker-1 (ZOMBIE)`** 与右下角**绿色实线框 `Worker-2 (HEALTHY)`**：

```text
T = 15.0s  Worker-1 在执行 Step 2 中途突然故障（40s Full GC 卡死 / 网络孤岛 / SIGKILL）
├─▶ 10 秒心跳协程停摆，无法续租
└─▶ r1 的 lease_expires_at 停留在 T = 40.0s

T = 40.0s  租约到期（完全以 PG 单一时钟 clock_timestamp() 判定）
├─▶ Worker-2 退避醒来跑抢单 CTE，命中 status='running' AND lease_expires_at < clock_timestamp()
├─▶ Worker-2 原子接管 r1（对应白板图绿色箭头 2）：
│   ├─ lease_owner:   'W-1' ──▶ 'W-2'
│   ├─ fencing_token:   1   ──▶   2     （令牌严格单调递增，旧令牌 1 永久失效）
│   ├─ attempt_count:   1   ──▶   2     （< max_attempts=3，未触发毒丸熔断）
│   └─ lease_expires_at = clock_timestamp() + 30s
└─▶ Worker-2 无缝断点续跑：
    ├─ 查 run_steps 发现 step_index=1 已有持久化检查点，直接跳过 Step 1
    ├─ 从 Step 2 继续执行（若涉外部写操作，带确定性 idem_key 经 side_effects 幂等防重）
    ├─ 凭 token=2 通过围栏，写入 run_steps(step=2) 与 run_events(seq=6, 7, 8)
    ├─ 同事务 NOTIFY run_events 'r1'
    └─ API-2 收到门铃，从 lastSentSeq=5 拉取 seq=6, 7, 8 推给 Browser（用户完全无感切机）
```

### 阶段 5：僵尸苏醒，被 Fencing Token 绝杀（对应白板图红色大叉 `BLOCKED (token 1!=2)`）

```text
T = 55.0s  卡死 40 秒的 Worker-1 恢复运行，仍手持过期的 token=1
├─▶ 尝试向 PG 写心跳、检查点、事件、副作用或终态：
│   ├─ 写 runs / run_steps / run_events：
│   │   WHERE id='r1' AND lease_owner='W-1' AND fencing_token=1 FOR UPDATE ──▶ 命中 0 行！
│   └─ 仅写 side_effects：
│       WHERE id='r1' AND lease_owner='W-1' AND fencing_token=1 FOR SHARE  ──▶ 命中 0 行！
├─▶ PG 持久层立刻抛出 LeaseLostError
└─▶ Worker-1 必须遵守的生死红线：
    ├─ ✅ 触发本地 AbortCtrl_0.abort()，立刻终止残余执行并释放槽位，静默退场
    └─ ❌ 严禁在 catch 中把 runs.status 改写为 'failed'（避免误杀正在健康接管的 Worker-2）
```

### 阶段 6：正常终态、跨节点取消、API 崩溃与优雅停机

1. **正常完成**：`Worker-2` 凭 `token=2` 在同一事务更新 `runs.status='completed'`、写入终态事件 `run.completed` 并 `NOTIFY run_events 'r1'`；`API-2` 排空推完终态后关闭 SSE 连接并清理 `subscribers Map`。
2. **跨节点取消（`POST /runs/r1/cancel`）**：
   - Nginx 将取消请求随机路由到 **`API-1`**（尽管 SSE 在 `API-2`，任务跑在 `Worker-2`）。
   - 若 `r1` 尚为 `queued`：`API-1` 一步直接 `UPDATE runs SET status='cancelled'`。
   - 若 `r1` 已为 `running`：`API-1` 改库为 `cancelling`，并同时广播 `NOTIFY run_cancel 'r1'` 与 `NOTIFY run_events 'r1'`。
   - `Worker-2` 收到广播后命中本地 `activeRuns['r1']` 触发 `AbortCtrl_1.abort()`，迅速中断并收尾落盘 `cancelled`。
   - **5 秒 Reaper 兜底**：若 `cancelling` 期间 `Worker-2` 恰好崩溃无法收尾，Reaper 在租约过期后自动代为置为 `cancelled`；同时对 `attempt_count >= max_attempts` 的毒丸任务统一收尾为 `failed`。
3. **API-2 崩溃断线重连**：浏览器 `EventSource` 自动携带 `Last-Event-ID: 7` 重连 `GET /runs/r1/events`；Nginx 转发至健康的 **`API-1`**；`API-1` 直接将游标设为 `lastSentSeq=7`，从 `seq > 7` 补齐推送，全程零状态丢失。
4. **Worker 优雅停机（`SIGTERM`）**：立即停止领新单（`stop claim`），在宽限期内等待手里 `activeRuns` 尽量提交当前步骤；超时后统一 `abort` 退出，由其他健康 Worker 接手。

---

## 4. 高频核心追问深度拆解

### 4.1 为什么 PG 广播 `run_events 'r1'` 时，`API-1` 和 `API-2` 都能收到？

**本质原因**：不是 PG 突然“反向去连” API，而是**每台 API 进程在启动时，就已经主动与 PG 建好了一条永不断开的专用全双工 TCP 长连接，并通过 `LISTEN` 在 PG 服务端登记了订阅名单**。

#### 1）启动阶段：独立长连接建连与登记

```ts
// 每台 API 启动时单独创建 1 条专用 Client（与查询池 pg.Pool 严格分离）
const listenClient = new pg.Client(DATABASE_URL);
await listenClient.connect();                  // 1. 建立持久全双工 TCP 长连接
await listenClient.query('LISTEN run_events'); // 2. 向 PG 服务端内存登记频道名单
listenClient.on('notification', (msg) => {     // 3. 挂到 Node.js 事件循环等待唤醒
  // msg = { channel: 'run_events', payload: 'r1' }
});
```

登记完成后，PG 服务端内存形成如下映射（空闲时 0 轮询、几乎 0% CPU）：

```text
PG 服务端监听登记表：
channel = 'run_events'
  ├─ Backend 进程 #101  ◀═══ 持久全双工 TCP 长连接 ═══▶  API-1 (listenClient)
  └─ Backend 进程 #102  ◀═══ 持久全双工 TCP 长连接 ═══▶  API-2 (listenClient)
```

#### 2）运行阶段：从 `NOTIFY` 到 Node.js 回调触发的底层链路

```text
Worker-1 执行 pg_notify('run_events', 'r1') 并 COMMIT
├─▶ [PG 内部] 将 ('run_events', 'r1') 写入 PG 共享内存的 Async 通知环形队列
├─▶ [PG 内部] 向所有监听了 'run_events' 的 Backend 进程（#101、#102）发 OS 信号唤醒
├─▶ [TCP + 线协议] Backend #101 与 #102 沿已建好的双向 TCP 管道主动写回异步帧：
│     PostgreSQL Wire Protocol Message Type 'A' (NotificationResponse)
│     内容：{ channel: 'run_events', payload: 'r1' }
└─▶ [API 进程] 网卡到达 → OS 内核（epoll / kqueue）唤醒 Node.js libuv
      → pg 驱动解析 'A' 帧 → 触发 listenClient.emit('notification', msg)
      ├─ API-1：查本地 subscribers.get('r1') ──▶ undefined ──▶ 直接 return（微秒级忽略，不查库）
      └─ API-2：查本地 subscribers.get('r1') ──▶ 命中 Browser res ──▶ 触发 Cursor Drain Pump 查库推流
```

#### 3）工程落地必防的 2 个实战坑（`dedicated conn, auto-reconnect`）

1. **绝不能复用 `pg.Pool` 执行 `LISTEN`**：连接池连接会在查询后归还、复用或空闲回收，一旦断连或被占用就会“失聪”；必须为监听器**独占 1 条常驻 `pg.Client`**，且不混跑业务 SQL。
2. **断线必须自动重连 + 重新 `LISTEN` + 触发补偿排空**：TCP 闪断后 PG 会自动注销旧 Backend 的监听资格；重连成功后必须重新执行 `LISTEN run_events`，并立即对本地所有存活 SSE 连接触发一次补拉，把断线窗口错过的事件从 `run_events` 表全数补齐。

---

### 4.2 跨节点路由铁律与通信模式对比（本模块 vs Mastra）

| 问题维度 | 核心结论 |
| :--- | :--- |
| **Nginx 会把请求随机打到不同 API 吗？** | **会，而且本来就应该这样。** 所有 API 副本代码与连接配置完全同构；只要不把业务真相放进 API 进程内存，Nginx 按 Round-Robin / `least_conn` 任意分发（无 Sticky Session）才是高可用与水平扩展的前提。 |
| **什么时候走随机单节点，什么时候走全员广播？** | **铁律**：目标操作**无进程内状态**（如写库创建任务、抢单执行）→ 任意 1 台节点即可（负载均衡 / 竞争消费）；目标资源**钉死在某台节点的进程内存里**（Worker 的 `AbortController`、API 的 SSE TCP `res` 句柄）→ **全员广播 + 各节点查本地 `Map` 精准命中**（未命中者静默忽略）。 |
| **Worker 如何把数据传给 API？** | **绝不直连 API。** 本模块走「**账本 + 门铃分离**」：Worker 事务内将完整 JSON 写入 PG `run_events` 表并 `NOTIFY run_events 'r1'`（仅 2 字节 ID），命中订阅的 API 再按游标反查 PG 推给浏览器。 |
| **Mastra 中也是这样做的吗？** | **核心哲学完全一致（绝不点对点直连、状态与广播解耦）**，但传输介质不同：Mastra 默认引入 **Redis Streams（`PubSub`）** 承载实时事件——Worker 直接 `XADD` 完整事件 JSON 到 `agent.stream.<runId>`，API 通过 `subscribeFromOffset`（`XREAD BLOCK`）直接拿到完整 JSON 推给客户端，同时异步归档到 PG 并在终态清理热缓存；取消链路方面，Mastra 走「API 发队列 → 任意 Worker 接单再广播 `WORKFLOW_CONTROL_TOPIC`」的**两跳接力**，本模块则优化为「API 改库 + 直接广播 `run_cancel`」的**一跳直达**（详见 [module-04-routing-patterns.html](./module-04-routing-patterns.html)）。 |

---

## 5. 阶段三：Mastra 分布式归属权与围栏核心源码对照

配套白板对照图：[http://127.0.0.1:4173/module-04-mastra-whiteboard.html](http://127.0.0.1:4173/module-04-mastra-whiteboard.html)（本地：[module-04-mastra-whiteboard.html](./module-04-mastra-whiteboard.html) · SVG 源码图：[module-04-mastra-source-map.html](./module-04-mastra-source-map.html)）

![模块 4 Mastra 源码对照白板图](./assets/module4-mastra-whiteboard.jpg)

### 5.1 源码块 1：`stores/pg/src/storage/db/run-fencing.ts`（单时钟源、`FOR SHARE` 与 `BIGINT` 解析）

- **单时钟源铁律（`clock_timestamp()`）**：Mastra 在租约校验与到期比较中全部使用 PostgreSQL 的 **`clock_timestamp()`**，而**绝不使用 `NOW()` 或 Node.js `Date.now()`**——`NOW()` 返回的是事务开始时间（等锁期间冻结），而不同宿主机之间的 `Date.now()` 存在时钟漂移风险。
- **`FOR SHARE` 锁分离模型**：Mastra 将租约元信息拆在独立的归属权表（`mastra_run_ownership`），因此业务写入（如写 `mastra_workflow_entries` / `mastra_messages`）在事务开头对归属权行加 **`SELECT ... FOR SHARE`** 即可安全校验 `owner_id`、`generation`（即 `fencing_token`）与 `lease_expires_at > clock_timestamp()`，不与同执行者的并发写冲突、但与新 Worker 的 `FOR UPDATE` 抢占严格互斥。
- **`BIGINT` 必须显式转 `Number()`**：`node-postgres`（`pg`）驱动默认将 PostgreSQL `BIGINT` 列以**字符串**（如 `"2"`）返回；若直接用 `===` 与 JS `number` 比较会恒为 `false`，所有读取 `fencing_token` / `generation` 处必须统一 `Number(row.fencing_token)`。

### 5.2 源码块 2：`stores/pg/src/storage/domains/workflows/index.ts`（归属权三原语）

- **`claimRunOwnership`**：单条原子 SQL 完成「首次认领或过期接管」，同时将 `generation = generation + 1` 并推进 `lease_expires_at = clock_timestamp() + interval`。
- **`renewRunOwnership`**：仅当 `owner_id`、`generation` 全部匹配且租约仍有效时才续租；若受影响行数为 `0`，说明该任务已被其他 Worker 接管或已释放/终结，立刻向上汇报丢租。
- **`releaseRunOwnership`**：仅将 `lease_expires_at` 置空（或标记释放）而不删除行、更不重置 `generation`，保证历史单调递增令牌链永不断裂，防止迟到僵尸以旧 `token=1` 复生。

### 5.3 源码块 3：`ExecutionOwnershipGuard`（`TTL / 3` 心跳 + 本地 `#armDeadline` + `NonRetryable` 静默退场）

- **双保险防僵尸（心跳 + 本地死线）**：
  1. 后台心跳以 **`TTL / 3`** 周期批量续租，若远端续租返回值中丢掉某个 `runId`，立刻对其本地 `AbortController` 触发 `abort(new LeaseLostError(...))`；
  2. 每次抢单或续租成功同时重置本地 **`#armDeadline`** 定时器（时长 ≈ 租约 TTL）：即使 Worker 与 PostgreSQL 之间发生网络黑洞导致续租请求挂死，本地死线到期仍会强制自断，避免僵尸继续白烧 LLM Token 或发起无效外部调用。
- **静默退场红线**：`LeaseLostError` 标记为 `non_retryable`（0 次重试），外层捕获后**只做本地清理与槽位释放，严禁改写数据库 `runs.status`**，防止误杀已健康接管的继任 Worker。

### 5.4 源码块 4：`WORKFLOW_CONTROL_TOPIC`、`abortRunsCanceledInStorage` 与反面教材 `NoopLeaseProvider`

- **跨节点取消与断线补偿**：Mastra 通过 PubSub 广播 `WORKFLOW_CONTROL_TOPIC` 通知持有任务的 Worker 中断本地 `AbortController`，并配合 **`abortRunsCanceledInStorage`** 在重连/周期扫描时回查存储中已标记 `cancelling` 的任务，修补消息总线瞬断期间的漏通知窗口。
- **架构反面教材：坚决摒弃 `NoopLeaseProvider` 静默降级**：部分框架在未配置数据库/租约后端时会静默回退到空实现的 `NoopLeaseProvider`，在线上配置漏填环境变量时极易引发“多副本无锁双跑”灾难。模块 4 明确要求 **Fail-Fast 启动校验（`validateRuntimeModeConfig`）**：只要 `MODE=api` 或 `MODE=worker` 缺少 `DATABASE_URL` 立即抛错拒绝启动。

### 5.5 阶段三收束：Mastra 分布式能力与模块 4 落地边界树

```text
分布式调度与故障转移能力对照（Mastra vs 模块 4 自研实现）
├─ 归属权与围栏（Ownership & Fencing）
│  ├─ ✅ Mastra 保：独立 ownership 表 + clock_timestamp() + generation 单调递增 + FOR SHARE 校验
│  ├─ ✅ 模块 4 落：runs 单表合并租约列 + 写 runs/events/checkpoints 用 FOR UPDATE、纯子表(action_drafts/side_effects)用 FOR SHARE
│  └─ ⚠️ 关键避坑：所有 BIGINT fencing_token 必须 Number(...) 解析；assertRunFence 须同时校验 lease_expires_at IS NOT NULL
├─ 心跳与防僵尸（Heartbeat & Zombie Isolation）
│  ├─ ✅ Mastra 保：ExecutionOwnershipGuard（TTL/3 心跳 + 本地 #armDeadline + NonRetryable 静默退出）
│  ├─ ✅ 模块 4 落：WorkerRuntime 进程级单次 unnest 批量 renewLeases + 每任务独立 deadlineTimer + 工具包装拦截 LeaseLostError
│  └─ ❌ 严禁行为：任何 catch 分支遇到 LeaseLostError 都不得调用 transitionRunWithEvent(..., to: 'failed')
├─ 跨节点取消与进度流（Cancel & SSE）
│  ├─ ✅ Mastra 保：Redis Streams 载体 + 两跳 WORKFLOW_CONTROL_TOPIC + abortRunsCanceledInStorage 补偿
│  ├─ ✅ 模块 4 落：PG 独占 pg.Client LISTEN/NOTIFY（run_available/run_cancel/run_events）一跳直达 + SSE Cursor Drain Pump + onReconnect 取消对账
│  └─ ⚠️ 启动防呆：拒绝 NoopLeaseProvider 静默降级，MODE=api/worker 缺 DATABASE_URL 时启动即 Fail-Fast 抛错
└─ 毒丸熔断与停机（Reaper & Graceful Shutdown）
   ├─ ✅ 模块 4 落：reapExpiredRuns() 统一收尾毒丸(attempt_count >= max_attempts → failed)与孤儿 cancelling(→ cancelled)
   └─ ✅ 模块 4 落：SIGTERM 宽限期内保活心跳排空在途任务，超时后 releaseLease(lease_expires_at=NULL) 并立刻 pg_notify('run_available') 交接
```

---

## 6. 阶段四：四大关键边界自检结论

围绕分布式调度中最容易引发线上死锁、数据错乱、丢事件或永久僵死的 4 个核心边界，沉淀明确工程红线：

1. **边界一：`FOR UPDATE` vs `FOR SHARE` 锁升级死锁**
   - **风险**：模块 4 将租约字段合并在 `runs` 表中。若事务先对 `runs` 执行 `SELECT ... FOR SHARE` 校验围栏，随后又在同一事务内 `UPDATE runs`（如递增 `last_seq`、改 `status` 或写 `step_count`），当两个事务同时持有 `FOR SHARE` 并试图升级为排他锁时会立刻触发 PostgreSQL 死锁（`40P01`）。
   - **铁律**：凡是同一事务内会修改 `runs` 行的写路径（`transitionRunWithEvent`、`appendEvent`、`commitStepCheckpoint`）**一律直接 `FOR UPDATE`**；只有纯粹写子表、绝不触碰 `runs` 行的写路径（`PgActionDraftStore`、`PgSideEffectStore`）才允许使用 **`FOR SHARE`**。
2. **边界二：僵尸 Worker 围栏截杀 + 确定性 `idempotency_key` 双重兜底**
   - **风险**：Worker-1 在发出外部工单 HTTP 请求前发生 GC 停顿丢租，Worker-2 以 `token=2` 接管并已建单；随后 Worker-1 苏醒。
   - **铁律**：内部 PG 写路径靠 `LeaseLostError`（`non_retryable`）瞬间拦截并**静默 `abort()` 退场**（绝不污染 `runs.status`）；对于已经跨出进程边界到达第三方系统的写请求，由模块 3 的**确定性 `idempotency_key`（透传 `Idempotency-Key` / `GET` 对账）**完成端到端去重，构成「内围栏 + 外幂等」双层闭环。
3. **边界三：SSE 游标排空泵必须在查库前清零 `dirty = false`**
   - **风险**：若在 `await store.listEventsAfter(...)` 返回之后才执行 `dirty = false`，则在 SQL 查询耗时窗口内新到达的 `NOTIFY run_events` 所置的 `dirty = true` 会被误抹掉，造成事件滞留直至 2 秒兜底轮询才补发。
   - **铁律**：`while (!closed && dirty)` 循环体首行**必须先 `dirty = false` 再 `await store.listEventsAfter(...)`**，并在 `eventBus.subscribe` 与 `eventBus.onReconnect` 注册完成后再启动首次 `drain()`；遇到终态事件或 `isTerminalStatus(run.status)` 时再做一次尾事件排空并幂等关闭流。
4. **边界四：Reaper 孤儿 `cancelling` 兜底与单一时钟 `clock_timestamp()`**
   - **风险**：① 仅用 `NOW()` 在高并发等锁事务中会冻结时间戳导致误判租约未过期；② 若 Worker 在收到 `cancelling` 后被 `SIGKILL`，无人收尾将导致任务永久卡死在 `cancelling`；③ 若 `releaseLease` 将 `lease_expires_at` 置空但 `claimNextRun` / `reapExpiredRuns` 只扫 `lease_expires_at IS NOT NULL`，优雅停机释放的任务会被永久孤立。
   - **铁律**：全部租约计算统一使用 PG `clock_timestamp()`；Reaper 同时处理超限毒丸（`running` → `failed`）与失联取消任务（`cancelling` → `cancelled`）；将 `(lease_expires_at IS NULL AND lease_owner IS NOT NULL)` 纳入可立即接管/收尾集合（同时保留 `lease_owner IS NULL` 的单机行不受影响），并在 `assertRunFence` 中强制要求 `lease_expires_at IS NOT NULL`。

---

## 7. 阶段五：从零实现、审计加固与真实多进程 PG 16 验收证据

### 7.1 核心交付文件清单

| 层级 | 文件路径 | 核心职责与导出 |
| :--- | :--- | :--- |
| **围栏与错误模型** | `apps/api/src/distributed/fencing.ts` | `RunFence`、`LeaseLostError`（`errorCategory = 'non_retryable'`）、`isLeaseLostError` |
| **集群事件总线** | `apps/api/src/distributed/event-bus.ts` | `ClusterEventBus`、`PgListenEventBus`（独占 `pg.Client`、频道白名单、抖动指数退避重连 + 重 `LISTEN` + `onReconnect`）、`InProcessClusterEventBus` |
| **分布式 SSE** | `apps/api/src/sse.ts` | 保留无 `eventBus` 单机路径；新增分布式 Cursor Drain Pump（`dirty = false` 先清零、终态尾排空、`fallbackPollMs` + `heartbeatMs` 均 `.unref()`） |
| **持久化与调度存储** | `apps/api/src/db/schema.ts`<br>`apps/api/src/run-store.ts`<br>`apps/api/src/db/pg-run-store.ts`<br>`apps/api/src/db/pg-side-effects.ts` | 扩展 `runs` 6 个分布式列 + 3 个部分索引；实现 `claimNextRun`（CTE `FOR UPDATE SKIP LOCKED`）、`renewLeases`（`unnest` 批量续租）、`releaseLease`（置空到期时间 + 广播 `run_available`）、`reapExpiredRuns`、事务内 `pg_notify`，以及 `FOR UPDATE` / `FOR SHARE` 围栏与 `withFence(fence)` 包装 |
| **无状态 API 与 Worker 运行时** | `apps/api/src/distributed/distributed-run-manager.ts`<br>`apps/api/src/distributed/worker-runtime.ts`<br>`apps/api/src/server.ts`<br>`apps/api/src/main.ts`<br>`apps/api/src/index.ts` | `DistributedRunManager`（仅写库发门铃 + CAS 取消）；`WorkerRuntime`（槽位控制、批量心跳 + 本地死线、围栏工具拦截、Reaper、`SIGTERM` 优雅停机）；`validateRuntimeModeConfig`（Fail-Fast 校验 `single` / `api` / `worker`） |
| **真实多进程验收测试** | `apps/api/src/test-helpers/distributed-worker-proc.ts`<br>`apps/api/src/distributed-scheduling.pg.test.ts` | 真实子进程 `SIGKILL` / `SIGTERM` Worker 脚手架与覆盖 `AC-1` ~ `AC-6` 的真实 PG 16 分布式集成验收套件 |

### 7.2 独立代码审计发现并修复的 4 项生产加固

在阶段五独立审计与真实多进程压测中，捕获并修复了 4 个高价值并发与工程隐患：

1. **封堵 Reaper / `releaseLease` 后的僵尸偷写漏洞**：最初 `assertRunFence`（`pg-run-store.ts`）与 `withFencedChildTransaction`（`pg-side-effects.ts`）仅核对 `lease_owner` 与 `fencing_token`；在 Reaper 终结或 `releaseLease` 将 `lease_expires_at` 置空后，旧 Worker 仍能通过校验。修复为强制校验 **`lease_expires_at IS NOT NULL`**（与 `renewLeases` 对齐，并在 `InMemoryRunStore.assertFence` 同步保持一致）。
2. **修复 `releaseLease()` 导致在途任务被永久孤立的边界**：当 `WorkerRuntime.stop()` 宽限期超时调用 `releaseLease(fence)` 后，`lease_expires_at` 变为 `NULL` 但 `status` 仍为 `running`/`cancelling`。修复 `claimNextRun()` 与 `reapExpiredRuns()` 同时接管 `(lease_expires_at IS NULL AND lease_owner IS NOT NULL)`（严格不碰单机模式 `lease_owner IS NULL` 的行），并在 `releaseLease()` 事务内对 `running` 任务立即 `pg_notify('run_available', run_id)` 实现毫秒级交接。
3. **封堵 `run_cancel` 门铃瞬时漏接窗口**：若取消命令恰好落在 `claimNextRun` 提交与 `activeRuns` 登记之间，或落在 `PgListenEventBus` 闪断重连窗口内，Worker 会漏掉取消信号。在 `WorkerRuntime` 中补齐两道保险：① 启动 `runAgentLoop` 前先 `store.getRun(runId)` 复核 `cancelling` 状态并短路收尾；② `onReconnect` 回调新增 `reconcileActiveCancels()` 主动对账所有在途任务。
4. **修复多 PG 测试文件并行清空表竞态**：根 `package.json` 的 `test` 脚本调整为 `vitest run --no-file-parallelism`，彻底避免 `durable-execution.pg.test.ts` 与 `distributed-scheduling.pg.test.ts` 在共享 PG 16 实例上并行执行 `truncateAllTables` 互相清数据。

### 7.3 真实多进程 + PostgreSQL 16 自动化验收证据（41 / 41 全绿）

执行 `npm run typecheck` 与连续 2 轮 `npm test`（直连本地 Docker `postgres:16-alpine`，0 警告、0 偶发失败、耗时 ~6.4s）：

| 验收项 | 测试文件 / 用例 | 实测结果 |
| :--- | :--- | :--- |
| TypeScript 严格类型检查 | `npm run typecheck`（`tsc --noEmit`） | **0 错误** |
| 模块 1–3 基线回归 | `loop.test.ts` (12) + `retry-idempotency.test.ts` (5) + `run-api.test.ts` (12) + `durable-execution.pg.test.ts` (6) | **35 / 35 通过（0 回归）** |
| **AC-1** 双模式与 Fail-Fast 配置校验 | `distributed-scheduling.pg.test.ts` | 验证 `single` / `api` / `worker` 与非法 `MODE` 校验；`api`/`worker` 缺失或空白 `DATABASE_URL` 立即抛错拒绝降级 |
| **AC-2** 多 Worker 并发抢单与槽位上限 | `distributed-scheduling.pg.test.ts` | 2 个并发 `WorkerRuntime`（`maxConcurrency=2`）争抢 6 条 `queued` 任务：0 次重复认领、并发峰值严格不超过槽位上限、6/6 完成且 `fencingToken=1` |
| **AC-3** 真实 OS `SIGKILL` 故障转移 | `distributed-scheduling.pg.test.ts` + `distributed-worker-proc.ts` | 子进程 Worker-1 完成 Step 1 Checkpoint 后在 Step 2 停顿并遭真实 `SIGKILL` → 租约过期 → 子进程 Worker-2 接管（`fencingToken: 1 → 2`，`isRecovery=true`）、复用 Step 1 书签（`readLogsExecuted === 0`）并顺利完成 |
| **AC-4** 僵尸围栏截杀 + 外部幂等 + 终态后围栏 | `distributed-scheduling.pg.test.ts` | 失租 Worker-1 被 `renewLeases` 剔除后以 `LeaseLostError` 静默退出、不破坏 Worker-2 状态；`appendEvent` / `commitStepCheckpoint` / `transitionRunWithEvent` / `PgActionDraftStore.withFence` / `PgSideEffectStore.withFence` 全部拦截旧 token 与已释放/已收尾任务；跨故障转移外部工单严格仅创建 **1 张** |
| **AC-5** 双无状态 API 跨节点 SSE、取消与断点续传 | `distributed-scheduling.pg.test.ts` | 独立双端口 `API-1` / `API-2` + 独立 `PgListenEventBus` + 真实 Worker：`API-1` 提交、`API-2` SSE 顺序推流并终态自动关闭；`API-1` 跨节点取消触发 `API-2` 收到 `run.cancelled`；`API-2` 中途断连后携 `Last-Event-ID` 切至 `API-1` 续传实现 **0 丢失、0 重复** |
| **AC-6** Reaper 兜底与优雅停机 | `distributed-scheduling.pg.test.ts` + `distributed-worker-proc.ts` | 毒丸任务（`maxAttempts=2`）被 Reaper 终止为 `failed`/`run.failed`；`cancelling` 期间 `SIGKILL` 的孤儿任务收敛为 `cancelled`/`run.cancelled`；真实 `SIGTERM` 优雅排空在途 Run A 且不领新单 Run B；`stop()` 宽限期超时调用 `releaseLease` 后 Worker-2 通过 `run_available` 秒级接管（`token 1 → 2`） |

### 7.4 待演进点（移交模块 5 及后续扩展）

- **人工审批挂起与恢复（Human-in-the-Loop Suspend / Resume）**：在高风险工具执行前支持 `waiting_approval` 挂起释放 Worker 槽位，审批通过后写库发门铃重新入队续跑；
- **可插拔外部事件总线实现**：基于已抽象的 `ClusterEventBus` 接口，按需扩展 Redis Streams / NATS / Kafka 适配器以突破单 PG 连接数与吞吐上限；
- **多租户隔离、鉴权与公平调度**：引入 `tenant_id` 级联隔离、FGA 工具策略鉴权及按租户配额/优先级防饿死队列；
- **生产可观测性（OpenTelemetry / Prometheus）**：为抢单延迟、租约续租耗时、丢租次数、Reaper 回收数与 SSE 活跃连接数补齐指标与分布式 Trace 链路。
