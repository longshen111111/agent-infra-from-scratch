# 模块 4：分布式调度与故障转移 — 学习笔记与架构设计（持续更新）

## 0. 配套可视化文档索引

| 类型 | 文件 | 用途说明 |
| :--- | :--- | :--- |
| 架构原理白板（HTML 预览） | [module-04-principles.html](./module-04-principles.html) | 阶段二 4 栏端到端白板图（入口网络 Nginx → 无状态 API → PG 中枢 → 无状态 Worker 池 + 双模式） |
| 架构原理原图（JPG） | [module4-distributed-arch.jpg](./assets/module4-distributed-arch.jpg) | 阶段二原始白板图（v3 完整版） |
| PG `LISTEN / NOTIFY` 原理图 | [pg-listen-notify.html](./pg-listen-notify.html) | 阶段一门铃总线专题图（长连接、事务提交语义、8KB 上限与防丢设计） |
| 跨节点路由与广播模式（SVG） | [module-04-routing-patterns.html](./module-04-routing-patterns.html) | 5 大跨节点通信场景交互图（派单、Mastra 两跳取消、模块 4 一跳广播、SSE 命中） |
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

## 5. Mastra 核心源码对照（进行中）

- **已完成**：源码背景上下文与模块概念全局映射（详见交互式 SVG 流程图 [module-04-mastra-source-map.html](./module-04-mastra-source-map.html)）。
- **待补充精讲笔记**：
  - [ ] 源码块 1：`stores/pg/src/storage/db/run-fencing.ts`（`clock_timestamp()` 与 `FOR SHARE` 围栏机制）
  - [ ] 源码块 2：`stores/pg/src/storage/domains/workflows/index.ts`（`claimRunOwnership` / `renewRunOwnership` / `releaseRunOwnership`）
  - [ ] 源码块 3：`packages/core/src/agent/durable/execution-fence.ts` & `execution-ownership-guard.ts`
  - [ ] 源码块 4：`packages/core/src/events/pubsub.ts` & `workflow-event-processor/index.ts` + 框架边界树状总结
- **阶段四（关键边界自检）与阶段五（从零实现、验收测试与实测证据）**：完成后持续沉淀至本笔记。
