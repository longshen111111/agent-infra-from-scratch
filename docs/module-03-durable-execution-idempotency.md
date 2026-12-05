# 模块 3：持久执行与副作用幂等 — 学习笔记与架构设计（持续更新）

## 0. 配套可视化文档索引

| 类型 | 文件 | 用途说明 |
| :--- | :--- | :--- |
| 架构原理图（HTML 预览） | [module-03-principles.html](./module-03-principles.html) | 阶段二 Excalidraw 白板架构全景图（4 大可靠性边界、PostgreSQL 持久账本、副作用幂等闸门与对账） |
| 架构原理原图（JPG） | [module3-arch.jpg](./assets/module3-arch.jpg) | 原始白板架构图 |
| Mastra 源码交互流程图 | [module-03-mastra-source-map.html](./module-03-mastra-source-map.html) | 阶段三全画布 SVG 源码流程图（Mastra 崩溃恢复、V1→V2 增量存储、重试缺口与 PG 并发锁） |

---

## 1. 模块目标、验收标准与前后模块边界

### 1.1 核心问题
将模块 2 的纯内存异步 Run 服务升级为**基于 PostgreSQL 的持久化、可崩溃恢复、副作用幂等的执行引擎**——即使进程在运行中途（包括外部 API 执行成功、本地落库前 1 毫秒）被 `kill -9` 强杀，重启后仍能从最后一个已提交检查点无缝续跑，且外部非只读副作用绝不重复触发。

### 1.2 验收标准
1. **持久化替换内存**：`runs`、`run_events`、`checkpoints`、`side_effects`、`action_drafts` 全部落入 PostgreSQL；服务重启后 `GET /runs/:id` 与 `GET /runs/:id/events`（含 `Last-Event-ID` 续传）完整可用。
2. **事务与唯一约束兜底**：状态推进与事件写入在同一事务中原子提交，`UNIQUE(run_id, seq)` 与 `UNIQUE(idempotency_key)` 兜底拦截并发重复写。
3. **步骤级检查点与断点续跑**：第 `N` 步完成后注入进程崩溃，恢复后直接从第 `N+1` 步继续（前 `N` 步模型与只读工具不重复调用，且 `usage`、`observedLogLines`、`callSignatureCounts` 完整保留）。
4. **可重试错误分类与单次重试护栏**：区分 `retryable` / `non_retryable` / `unknown_outcome`，支持有上限退避重试、等待期响应 `AbortSignal`、且绝不盲目重发结果未知的写操作。
5. **草稿写入后、任务确认前终止进程（事务型去重验收）**：在 `action_drafts` 草稿已 `COMMIT` 落库、但 Checkpoint / Run 确认提交前直接 `SIGKILL` 终止子进程；新进程恢复跑完后，PostgreSQL 中仅保留 **1 份草稿**，并明确举证由 **PostgreSQL `UNIQUE(idempotency_key)` + `ON CONFLICT DO NOTHING`** 层保证去重。
6. **非事务型外部工具幂等键与 Crash-Before-Ack 对账**：注入“外部已建好工单但本地 ACK 前崩溃 / 写超时”故障，验证透传 `Idempotency-Key` 与 `in_progress` 意图 + 只读 `GET` 对账两条路径，确保外部系统最终只有 **1 条** 副作用记录。

### 1.3 前后模块边界
- **模块 2（已完成）**：单进程异步 Run API、6 态状态机、SSE 无间隙续传与取消；本模块复用 `RunStore` 接口并将内存实现替换为 PostgreSQL。
- **模块 3（当前）**：PostgreSQL 持久化、单事务一致性、Checkpoint 崩溃恢复、副作用幂等键与对账。
- **模块 4（后续）**：多 Worker 独立进程并发抢占、原子 Claim、Lease 租约、Heartbeat 心跳、Fencing Token 防脑裂（本模块暂不引入多 Worker 调度，但预留表结构演进字段）。

---

## 2. 前置基础知识（1 ~ 6）与高频追问精要

### 2.1 PostgreSQL 事务与 ACID 基础
- **`BEGIN` / `COMMIT` / `ROLLBACK`**：标记事务开始、无误提交生效、出错整体回滚到事务前状态。
- **ACID 四性质在 Agent Runtime 中的落地**：
  | 性质 | 核心含义 | 运行时意义 |
  | :--- | :--- | :--- |
  | **A — Atomicity（原子性）** | 事务内多条 SQL 要么全成、要么全败 | 保证 `UPDATE runs` 与 `INSERT run_events` 同生共死，不出现状态已 `completed` 但缺终态事件 |
  | **C — Consistency（一致性）** | 事务前后数据始终满足所有约束与业务不变量 | 结合唯一索引、`NOT NULL`、外键与应用逻辑守住状态与事件连续一致 |
  | **I — Isolation（隔离性）** | 并发事务彼此隔离，读不到未提交的半成品 | 默认 `Read Committed` 下，并发 SSE 查询不会读到只改了一半的脏数据 |
  | **D — Durability（持久性）** | `COMMIT` 返回成功后断电不丢（底层靠 WAL 预写日志） | 已提交的检查点与事件在 `kill -9` 后一定可完整读回 |

### 2.2 唯一约束（`UNIQUE`）与冲突处理（`ON CONFLICT`）
- **`UNIQUE` ≠ 只有主键**：每张表只有 1 个 `PRIMARY KEY`，但可以建多个单列或联合唯一约束，例如 `UNIQUE(idempotency_key)` 与 `UNIQUE(run_id, seq)`。
- **为何不能只靠 `if (!exists) insert`**：两步之间存在 **TOCTOU（Check-Then-Act）并发竞态**，两个并发请求可能同时查到“不存在”并插入两条重复记录；必须靠数据库唯一索引兜底。
- **PostgreSQL `ON CONFLICT` 两种核心用法**：
  1. **原子防重抢占（`DO NOTHING`）**：
     ```sql
     INSERT INTO side_effects (idempotency_key, status)
     VALUES ('draft_001', 'pending')
     ON CONFLICT (idempotency_key) DO NOTHING
     RETURNING id;
     ```
     返回 1 行代表抢占成功；返回 0 行代表已存在，直接转查已有记录走复用或对账。
  2. **原子覆盖写（`DO UPDATE` / Upsert）**：
     ```sql
     INSERT INTO checkpoints (run_id, step, state_json, updated_at)
     VALUES ('run_123', 3, '{"step":3}', NOW())
     ON CONFLICT (run_id, step) DO UPDATE
     SET state_json = EXCLUDED.state_json, updated_at = NOW();
     ```
     `EXCLUDED` 指代冲突时准备插入的新行。

### 2.3 悲观行级锁与乐观锁 / CAS
- **悲观行级锁（`SELECT ... FOR UPDATE`）**：仅锁住命中的那一行（不锁整表），并发事务会阻塞等待直至持有者 `COMMIT` / `ROLLBACK` 后读到最新已提交值；适合“锁 `runs` 行 → `last_seq + 1` → 插 `run_events`”这类同事务强依赖读写。
- **乐观锁 vs CAS 的关系**：
  - **乐观锁**是**并发控制思想/策略**（读时不加锁，写入瞬间校验数据未被篡改）；
  - **CAS（Compare-And-Swap，比较并交换）**是实现乐观锁的**底层原子操作/具体手段**。
- **`version` 的来源与流转（无需外部缓存）**：
  - `version` 直接就是数据库 `runs` 表的整数列（初始 `1`）。
  - 流程：① `SELECT status, version` 读入当前函数**局部变量** `expectedVersion`；② 业务校验（不占数据库锁）；③ 发回原子条件更新 `UPDATE runs SET status = ..., version = version + 1 WHERE run_id = $1 AND version = $2`；④ 检查 `rowCount === 1` 判成败（`0` 代表已被并发修改）。
  - 使用单调递增 `version` 还能天然免疫 **ABA 问题**。

### 2.4 检查点（Checkpoint / Snapshot）
- **定义**：恢复 Agent 继续执行所需的**最小可序列化核心状态集合**。
- **存储红线**：
  - ✅ 只存可 JSON 序列化的纯数据：`messages[]`、`stepCount`、`usage`、`observedLogLines`（转数组）、`callSignatureCounts`（转普通对象）。
  - ❌ 绝不存进程内活对象：`AbortController`、`model`、`tools` 函数闭包、连接句柄（重启后由新进程重新装配）。

### 2.5 至少一次（At-Least-Once）、幂等键与双层防线
- **为何无法免费获得恰好一次（Exactly-Once）**：网络超时存在**二义性**——无法区分“去程丢包（对方没收到）”与“回程丢包（对方已执行成功但回执丢失）”。不重试会丢任务（At-Most-Once），必须重试就变成 **At-Least-Once**。
- **核心公式**：`Effectively-Once（业务恰好一次） = At-Least-Once（至少一次重试） + Idempotency（业务幂等去重）`。
- **幂等键 3 条工程铁律**：
  1. **确定性派生**：绝不能重试时随机生成 `uuid()`，必须基于稳定坐标派生，例如 `sha256(runId + step + toolName + stableStringify(args))`。
  2. **命中时回放原结果**：返回第一次成功时持久化下来的结果（如 `TK-8848`），不能空白退出导致上下文断链。
  3. **双层防线分工**：
     | 防线 | 查重位置 | 挡住哪类故障 | 拦截时机 |
     | :--- | :--- | :--- | :--- |
     | **第 1 层：本地防重** | 本地 PostgreSQL `side_effects` 表（`UNIQUE(idempotency_key)`） | **写回本地库之后**的崩溃重放 / 同一步重跑 | 发 HTTP 请求**之前**（直接读库返回） |
     | **第 2 层：透传外部** | 外部 API 服务端（HTTP Header `Idempotency-Key`） | **外部已建好、但本地落库前崩溃/断网**的 1ms 空窗 | 外部服务器入口**之内**（返回原 `TK-8848`） |

### 2.6 Crash-Before-Ack 与对账（Reconciliation）
当外部老旧系统**不支持 `Idempotency-Key`** 时，发生“外部已建好工单，但本地落库前 `kill -9`”的兜底 3 步闭环：

```text
【正常路径】
1. 发外部请求【之前】：本地先落意图 INSERT side_effects (key='k1', status='in_progress')
2. 调外部 POST /tickets（在备注 / external_ref 字段写入 'k1' 指纹）
3. 收到 TK-8848 后：UPDATE side_effects SET status='succeeded', result='TK-8848'

【Crash-Before-Ack 重启恢复】
查本地 side_effects 表：
├─ status === 'succeeded'   ──▶ 直接复用本地缓存 TK-8848（不发请求）
└─ status === 'in_progress' ──▶ ⚠️ 悬而未决！绝不盲目重发 POST，先触发同步对账：
   └─ 调外部只读查询 GET /tickets?ref=k1
      ├─ 查到 TK-8848 ──▶ 补标本地 status='succeeded', result='TK-8848' 并返回（0 重复建单）
      └─ 确实未查到   ──▶ 安全发起 POST /tickets，成功后落盘 succeeded
```

- **实时自愈 + 异步兜底**：单条 Run 恢复时走上述**同步对账**；生产环境再配**后台定时巡检对账任务**扫描长时间悬停在 `in_progress` 的僵尸记录，双保险闭环。

---

## 3. 整体架构全景：4 大可靠性边界

对照 [module-03-principles.html](./module-03-principles.html)，模块 3 将系统拆分为 4 个虚线边界：

| 区域 | 角色定位 | 崩溃/断电表现 | 核心职责 |
| :--- | :--- | :--- | :--- |
| **① `RUNTIME & CRASH RECOVERY`** | 易失计算进程（`runAgentLoop` + `RunManager`） | RAM 瞬间清零 | 重启先加载最新检查点还原内存状态，再按步推进并及时落账 |
| **② `POSTGRESQL DURABLE LEDGER (ACID)`** | 内部执行事实账本（`runs` / `run_events` / `checkpoints`） | 断电不丢、事务原子 | 持久化任务总状态、SSE 事件流水与步骤检查点 |
| **③ `SIDE-EFFECT IDEMPOTENCY LEDGER`** | 外部写副作用闸门（`side_effects` 表） | 断电不丢、`UNIQUE` 兜底 | 区分只读工具与写工具；发外部请求前先落意图，重启按状态复用或对账 |
| **④ `EXTERNAL SYSTEM & RECONCILE`** | 不可控外部系统（如运维工单 API） | 不受本地事务控制 | 透传 `Idempotency-Key` + 提供只读 `GET` 对账回查 |

> **为什么有了 Checkpoint（区域 ②）还需要单独一层 `side_effects`（区域 ③）？**
> Checkpoint 保的是“内部推理状态不丢，已提交步骤不重跑”；但只要崩溃发生在“工具刚调完外部 API、本步 Checkpoint 尚未提交”的空窗内，重启后该步骤仍会被重跑一次——必须靠区域 ③ 挡住重复外部副作用。

---

## 4. 跨模块映射：模块 1 核心四对象 ──▶ 模块 3 存储归宿

模块 1 内存中的 4 个隔离对象，在模块 3 中精准映射至 PostgreSQL 4 张表与代码装配层：

| 模块 1 原对象（RAM） | 模块 3 形态与变形要点 | 存储归宿 |
| :--- | :--- | :--- |
| **1. `ModelContext` (`messages[]`)** | 序列化为 JSON 数组；重启后 `structuredClone` 还原继续喂给 LLM | `checkpoints.state_json`（`JSONB`） |
| **2. `ToolRegistry`** | 函数代码与 Zod Schema **不进数据库**（重启由代码重装）；工具定义区分 `readonly` 与 `write`，写工具调用经幂等闸门拦截 | 定义留代码；写工具意图与回执存 **`side_effects`** 表（`UNIQUE(idempotency_key)`） |
| **3. `LoopState`** | 一分为二：<br>① 恢复护栏状态：`stepCount` 提为独立列；`usage`、`observedLogLines`（**`Set` 必须 `Array.from()` 转数组**）、`callSignatureCounts`（**`Map` 必须 `Object.fromEntries()` 转对象**）进检查点，防 `JSON.stringify` 变成 `{}` 静默丢数据；<br>② 轨迹 `trace[]` 演化为带单调 `seq` 的结构化进度流 | ① **`checkpoints`** 表（`step` 整型列 + `state_json` `JSONB`）；<br>② **`run_events`** 表（`UNIQUE(run_id, seq)`） |
| **4. `LoopOutcome`** | 循环结案后不再销毁，在**同一事务**内固化为任务永久终态 + 最后一条终态事件 | **`runs`** 表（`status` / `stop_reason` / `report_json` / `usage_json` / `finished_at`）+ **`run_events`** 终态行 |

---

## 5. `runs`、`run_events` 与 `checkpoints` 三张表的关系与写入节奏

### 5.1 1:N 主从关系与分工

```text
runs（父表 / 主档案：1 个 Run 永远 1 行，PK: run_id，高频 UPDATE）
 ├── 1 : N ──▶ run_events （对外轻量进度流水：UNIQUE(run_id, seq)，Append-Only，服务 SSE 与断线续传）
 └── 1 : N ──▶ checkpoints（对内重量级存档：UNIQUE(run_id, step)，每步 1 行，服务崩溃重启 Hydrate）
```

- **`runs`** 回答：“任务现在什么状态？最新 `last_seq` / `version` 是多少？最终报告是什么？”
- **`run_events`** 回答：“任务一路上发生了哪些脱敏进度事件，给前端补发到第几条了？”
- **`checkpoints`** 回答：“机器断电后，新进程如何把完整 `messages[]` 与 5 道护栏状态原样还原进内存？”

### 5.2 `run_events` 的 9 个写入节点与三表节奏时间轴

- **外层生命周期（4 类，与 `runs` 状态迁移同事务）**：`run.queued`、`run.started`、`run.cancelling`、`run.completed` / `run.failed` / `run.cancelled`。
- **内层循环进度（5 类，由 `runAgentLoop` 的 `onEvent` 随发生随 Write-Ahead 落库）**：`step.started`、`llm.finished`、`tool.started`、`tool.finished`、`evidence.gate`（模块 3 恢复重启可追加 `run.resumed`）。

```text
t0  POST /runs 提交        ──▶ 【TX】写 runs(queued) + run_events(seq=1: run.queued)
t1  引擎启动执行            ──▶ 【TX】写 runs(running) + run_events(seq=2: run.started)
── Step 1 ──
t2  进入第 1 步            ──▶ 写 run_events(seq=3: step.started)
t3  LLM 返回调工具         ──▶ 写 run_events(seq=4: llm.finished)
t4  开始执行 read_logs     ──▶ 写 run_events(seq=5: tool.started)
t5  read_logs 返回日志     ──▶ 写 run_events(seq=6: tool.finished)
t6  Step 1 全部结束        ──▶ 【TX】写 checkpoints(step=1) + 更新 runs(step_count=1, usage)
── Step 2 ──
t7  进入第 2 步            ──▶ 写 run_events(seq=7: step.started)
t8  LLM 返回诊断 JSON      ──▶ 写 run_events(seq=8: llm.finished)
t9  证据门禁核验通过        ──▶ 写 run_events(seq=9: evidence.gate)
t10 结算终态               ──▶ 【TX】写 checkpoints(step=2) + 更新 runs(completed, report) + run_events(seq=10: run.completed)
```

> **若崩在 `t5`（已写 `seq=6` 事件）与 `t6`（尚未写 `step=1` 检查点）之间**：
> 重启后引擎因未见到 `step=1` 存档会重跑 Step 1；而 `run_events` 严格 **Append-Only（不删不改旧行）**，重跑产生的新事件顺着 `runs.last_seq` 继续编 `seq=7, 8, ...`，既保证 SSE 游标严格单调递增不断链，又完整保留真实故障重试轨迹便于线上排障。

---

## 6. 核心工程护栏：短事务、WAL、Post-Commit 广播与恢复触发器

1. **短事务铁律（Short Transactions Only）**：
   - LLM 生成与外部 HTTP 调用（耗时数百毫秒至数十秒）**绝不可放进 `BEGIN ... COMMIT` 数据库事务内**，否则会长期占用数据库连接与 `FOR UPDATE` 行锁，迅速拖垮连接池。
   - 正确节奏：数据库事务只包裹纯本地状态迁移、事件写入、检查点持久化（毫秒级完成），网络 I/O 全部放在事务外。
2. **Post-Commit Broadcast（先提交、再广播 SSE）**：
   - 必须等 PostgreSQL `COMMIT` 真正返回成功后，才调用内存 `eventBus.emit()` 向在线 SSE 订阅者推送事件。
   - 若先发 SSE 再 `COMMIT`，一旦事务回滚，客户端会收到“幽灵事件”且断线重连后在库里查不到该 `seq`。
3. **WAL（Write-Ahead Logging，预写日志）**：
   - PostgreSQL 每次 `COMMIT` 前先把变更顺序追加到磁盘 WAL 日志并 `fsync` 落盘，再异步刷脏页到数据文件；即使机器瞬间掉电，重启回放 WAL 即可保证已提交的检查点与事件零丢失。
4. **谁来触发 `resume`（断点续跑）？**
   - **进程重启自动扫描（Part 3 主路径）**：服务启动时执行 `RunManager.recoverIncompleteRuns()`，扫描 `runs` 表中处于 `queued` / `running` / `cancelling` 的未终结任务，读取最新 `checkpoints` 还原状态并继续执行；
   - **按需人工/API 恢复**：提供 `resumeRun(runId)` 入口显式拉起；
   - **后续模块演进**：Part 4 升级为多 Worker 租约超时自动接管（Lease Reaper），Part 5 增加人工审批通过后的 `resume`。

---

## 7. 可重试错误三分法与单次重试 3 条底线

“能不能自动重试”不是单看错误码，而是由 **错误码 × 操作是否会产生副作用** 共同决定（集群级退避调优、防惊群与背压留给 Part 4）：

| 错误类别 | 判定标准 | 典型示例 | 处理策略 |
| :--- | :--- | :--- | :--- |
| **1. 可重试（Retryable）** | 请求未生效或属瞬态抖动，稍后重发大概率成功 | LLM/只读 HTTP `429 / 502 / 503 / 504`、`ECONNREFUSED`、只读超时；PG 死锁 `40P01`、序列化冲突 `40001`、瞬断 `57P01` | 当前步内部透明重试（有上限如 `maxAttempts = 3` + 简单退避），**不涨 `stepCount`** |
| **2. 不可重试（Non-Retryable）** | 请求本身或前提条件有错，重发多少次结果都相同 | `400` / Zod 参数非法、`401 / 403`、`404`、`422`；PG `22P02 / 23502 / 23503`、`23505`（转幂等查重）；`AbortError` | **0 次底层重试**：模型可自修错按模块 1 回喂 LLM；权限/硬故障/取消直接终止 Run |
| **3. 结果未知（Unknown-Outcome）** | **写操作**已发出但超时/断连，无法区分对方未收到还是已执行丢回执 | 写外部接口 `POST` 超时（`ETIMEDOUT / ECONNRESET / 504`）；PG 发 `COMMIT` 后断连 | **严禁盲目重发！** 支持 `Idempotency-Key` 则带原键重发；否则保留 `in_progress` 先走 `GET` 对账 |

**单次重试 3 条硬底线**：
1. **有穷上限（`maxAttempts`）**：绝不无限重试，耗尽后升级上报；
2. **等待期响应 `AbortSignal`**：`sleep(delayMs, abortSignal)` 必须监听取消信号，用户取消时毫秒级唤醒退出；
3. **复用同一幂等键且不重跑已提交步**：重试绝不重新生成 `uuid()`，已落盘的 Checkpoint 步骤永远跳过。

---

## 8. 工具副作用的去重边界：事务型草稿 vs 非事务型外部工具

| 对比维度 | 类型 A：本地事务型工具（`action_drafts` 草稿表） | 类型 B：非事务型外部工具（外部工单 HTTP API） |
| :--- | :--- | :--- |
| **与运行时是否同库** | 是（同 PostgreSQL 实例） | 否（跨网络第三方系统，本地事务管不到） |
| **典型崩溃窗口** | 草稿已 `COMMIT` 落库，但 `checkpoint` / Run 确认前进程被 `SIGKILL` | 外部 `POST` 已建好 `TK-8848`，但本地 `side_effects` 标 `succeeded` 前被杀或超时 |
| **保证去重的核心层** | ① **拆事务场景（验收核心）**：**PostgreSQL 唯一约束层**（`action_drafts` 上的 `UNIQUE(idempotency_key) + ON CONFLICT DO NOTHING`）原子拦截第二份草稿，应用层冲突回查拿回原 `draft_id`；<br>② **同事务绑定场景**：**PostgreSQL ACID 原子回滚层**（未提交则整条回滚） | ① 已确认后重跑：**本地 `side_effects` 账本层**（命中 `succeeded` 本地回放，不发 HTTP）；<br>② 确认前崩溃/超时：**外部 `Idempotency-Key` 层**（首选）或 **Write-Ahead `in_progress` + `GET` 对账层**（兜底） |
| **共同前提** | 必须使用**确定性幂等键**（禁止重试时随机 `uuid()`），且拦截重复后**回放原结果**以保持上下文连贯 | 同左，且发外部请求前必须先在本地落 `in_progress` 意图 |

---

## 9. 阶段三：Mastra 持久执行与 PostgreSQL Storage 核心源码对照

配套交互式 SVG 流程图：[module-03-mastra-source-map.html](./module-03-mastra-source-map.html)

### 9.1 架构定位：`WorkflowRunState`（`snapshot`）与 `messages` 的归属边界
- **持久执行落点**：Mastra 的 Agent 单轮执行循环本身不做步骤级持久化；真正的崩溃恢复与持久执行位于 **Workflows 引擎 + PostgreSQL Storage**。
- **`WorkflowRunState`（`snapshot`）不含顶层 `messages` 字段**（`packages/core/src/workflows/types.ts:409-463`）：它是面向通用工作流引擎的断点快照结构，顶层只保存执行位置与通用容器（`runId`、`status`、`value` 共享状态、`context` 步骤结果字典、`activePaths`、`activeStepsPath`、`suspendedPaths`、`waitingPaths`、`serializedStepGraph` 等）。
- **对话消息 `messages` 的 3 种真实归宿**：
  1. **常规 Agent 多轮对话**：走独立的 **Memory 域**（如 `mastra_messages` 表按 `threadId` / `resourceId` 持久化），与 Workflow `snapshot` 职责分离；
  2. **Agent 执行中途挂起（`suspend`）**：藏在 `snapshot.context[stepId].suspendPayload.__streamState.messageList` 中，并通过 `packages/core/src/loop/suspended-stream-state.ts:17-70` 做**脱水/注水优化**——落盘前 `dehydrateStreamState` 将已入 Memory 的旧消息替换为轻量引用 `MemoryMessageRef`，恢复时 `hydrateSuspendedStreamState` 回表拼回完整正文，避免 `snapshot` 膨胀；
  3. **自定义 Workflow 业务状态**：若开发者自行在 `state`（`value`）或步骤 `output` 中保存消息，则按普通业务 JSON 由 V2 的 `state-patch` / `step-patch` 增量记录。

### 9.2 存储演进（V1 → V2）、`RunJournal(seed)` 与幂等 `state-patch`
- **为什么从 V1 升级到 V2（4 个生产痛点）**：

  | 维度 | V1（单表 `mastra_workflow_snapshot` 整行 JSONB） | V2（薄头表 `runs` + 追加明细表 `entries`） |
  | :--- | :--- | :--- |
  | **写入量（以 50 步 × 100KB 为例）** | $O(N^2)$（约 127.5 MB），每次 `UPDATE` 触发 PG MVCC 整行复制膨胀 | $O(N)$（约 5 MB），每步只 `INSERT` 增量明细与极薄头表 |
  | **持锁与并发吞吐** | `SELECT FOR UPDATE` 拉回大 JSON 合并再写回，持锁长 | 单条 CTE 原地抢号并追加明细，持锁微秒级 |
  | **列表查询与内存占用** | 扫列表易牵连大 JSON；历史步骤常驻内存 | 头表极轻适合快速扫描；老步骤支持内存驱逐（`evict`）与按需回读（`hydrate`） |
  | **历史回溯与补丁** | 覆盖写，只留最后一份 | 按单调 `seq` 追加，支持增量补丁与按任意 `seq` 回放状态 |

- **幂等数组补丁与自动压缩**：`state-patch.ts` 对数组追加生成**绝对下标赋值**（如 `{ op: 'set', path: ['messages', 1], value: m1 }`）而非相对 `push`，确保补丁重放天然幂等；当累计补丁字节超过完整状态大小时，`run-journal.ts` 自动重打完整 `kind='state'` 防止回放变慢。
- **`RunJournal` 与 `seed` 的本质**：
  - **读（输入）**：重启时直接从数据库加载 `snapshot`（`restart.stepResults`）放入内存，供下一步作为输入；
  - **写（存盘）**：`RunJournal` 是挡在“全量传参的老引擎”与“V2 增量表”之间的**增量记账员**，内部用 `#written` Map 记录哪些步骤已入库；重启时把旧 `stepResults` 当作 **`seed`** 喂给它，防止它把老步骤重复写进增量表。
  - **架构取舍**：`RunJournal + seed` 主要是兼容 V1 引擎接口并处理共享 `state` 原地修改的适配层；我们从零设计的模块 3 无 V1 包袱，每步直接追加 `INSERT` 到 `checkpoints` / `run_events`，更干净直接。

### 9.3 断点续跑起点修正：`getRestartStartIndex` 防空窗期重跑
- 位置：`packages/core/src/workflows/default.ts:986-994` + `packages/core/src/workflows/utils.ts:678-687`。
- **防什么坑（真实 Bug `#24615`）**：第 `k` 步刚跑完并成功落盘（`stepResults[step_k].status === 'success'`，`activeStepsPath` 已清空为 `{}`），但引擎还没来得及启动第 `k+1` 步就把 `activePaths` 留在 `[k]` 时崩溃。若直接用 `activePaths[0]` 重启，会把已成功的第 `k` 步重跑一遍。
- **修正规则**：同时满足 ① 顶层单路径（`activePaths.length === 1`）、② 无在途步骤（`activeStepsPath` 为空）、③ 当前下标对应步骤结果全为 `'success'` 时，安全前移至 `startIdx + 1`（并清空 `entryRestart`）；且最多只跳 1 步，避免循环图中复用相同 `stepId` 被误判为已完成。

### 9.4 步骤重试循环：`executeStepWithRetry` 的 3 个真实生产缺口
位置：`packages/core/src/workflows/default.ts:520-623`。主流程是固定延迟循环重试 + `AsyncLocalStorage` 传递 `retryCount`，对照生产标准暴露出 **3 个缺口**：
1. **无错误三分类**：仅判断 `e instanceof MastraNonRetryableError`，默认一切异常全盲目重试——既会白重试 `400 / 401 / 403`，也会直接重发**结果未知的写超时（Unknown-Outcome）**导致重复副作用；
2. **`setTimeout` 忽略 `AbortSignal`**：重试等待期无法响应取消或优雅停机，会白等满 `delay`；
3. **无内置副作用幂等账本与外部对账**：框架仅提供 `at-least-once` 执行保证，`side_effects` 预写意图、确定性 `idempotencyKey` 与外部 `GET` 对账全部留给业务方自己实现。

### 9.5 PostgreSQL 持久化与并发控制：V2 四种行锁与三种并发锁全景对比
位置：`stores/pg/src/storage/domains/workflows/index.ts`、`stores/pg/src/storage/db/run-fencing.ts`。

1. **V2 单条 CTE 原子记账（`index.ts:1040-1050, 1189-1195`）**：
   - `WITH h AS (INSERT INTO runs ... ON CONFLICT DO UPDATE SET "lastSeq" = r."lastSeq" + $7 WHERE r.status = ANY($15) RETURNING "lastSeq"), e AS (INSERT INTO entries SELECT ..., h."lastSeq" - $7 + e.ord FROM h, ...) SELECT ... FROM h`。
   - **1 条 SQL 原子完成 4 件事**：`DO UPDATE` 自动锁头表行防撞号 + `WHERE r.status = ANY(...)` 做 CAS 状态守卫 + 原子预占连续号段 + `FROM h` 联动保证状态不符时头表与明细表同时 0 写入。
2. **Mastra V2 按场景使用的 4 种 PostgreSQL 行级锁**：
   - **`UPDATE` 隐式排他行锁**：`appendWorkflowRunEntries` 命中 `ON CONFLICT DO UPDATE` 时自动锁住头表行，微秒级完成抢号与追加；
   - **显式 `FOR UPDATE`**：`updateWorkflowRunHeader` 修改 `header` JSONB 前锁住头表行，防并发丢字段；
   - **共享行锁 `FOR SHARE`**：`assertRunFence` 在写事务开头锁住归属权表核对 `generation`，同执行者不互斥、与新 Worker 抢占互斥（防过期僵尸执行者偷写，模块 4 详学）；
   - **键共享锁 `FOR KEY SHARE`**：嵌套子工作流引用父状态时防父行被删，且不阻塞父 Run 正常写入。
3. **三种核心并发控制机制全景对比**：

   | 对比维度 | 悲观锁（`SELECT ... FOR UPDATE`） | 乐观锁（CAS：`UPDATE ... WHERE`） | 唯一约束冲突控制（`INSERT ... ON CONFLICT`） |
   | :--- | :--- | :--- | :--- |
   | **底层机制** | 提前加排他行锁，事务全程独占 | 不提前占锁，提交瞬间比对 `version`/`status` | 混合机制（**推测插入**）：先尝试插，撞唯一索引则在 PG 内核等锁裁决 |
   | **撞车表现** | 阻塞排队，等待前序 `COMMIT` | 影响 `0` 行，应用层决定报错或重试 | 原子裁决：`DO NOTHING` 静默跳过，或 `DO UPDATE` 锁行更新 |
   | **行不存在时是否有效** | **无效 ❌**（锁不住不存在的行） | **无效 ❌**（找不到更新目标） | **有效 ✅**（唯一索引兜底，专治先查后插竞态） |
   | **持锁时长与复杂度** | 持锁跨整个事务；适合复杂代码计算与多表联动 | 持锁微秒级；高冲突易产生重试风暴 | 持锁微秒级；适合纯 SQL 幂等去重、原地累加 |
   | **模块 3 典型落点** | 锁已存在的 `runs` 行，联动写 `run_events` + `checkpoints` | 状态流转防非法覆盖（`WHERE status = 'running'`） | `action_drafts` 草稿去重、`side_effects` 幂等账本占位 |

   > **3 条选型红线**：① 绝不用 `FOR UPDATE` 防重复插入（必须用 `UNIQUE` + `ON CONFLICT`）；② 绝不在 `FOR UPDATE` 事务内执行 LLM 或外部 HTTP 调用；③ 生产常打组合拳（如 `ON CONFLICT DO UPDATE` + `WHERE status = ...`）。

### 9.6 阶段三收官：Mastra 持久执行调用链与框架边界对照树

```text
崩溃重启 / 恢复主链路（Mastra Workflows + PG Storage）
├─ Step 1 · 扫描未终结任务 [workflow.ts:3795-3862]
│  └─ restartAllActiveWorkflowRuns() ──▶ 查 status IN ('running','waiting') 的 Run
│     └─ ✅ 保：重启自动发现未完成 Run；⚠️ 需配合 ownership 租约防多副本重复接管
├─ Step 2 · 加载快照 [run-storage.ts:207-236]
│  ├─ V1：整行读 mastra_workflow_snapshot（大 JSONB）
│  └─ V2：读薄头表 runs + 按 seq 重放 entries（含 state-patch 幂等补丁）
│     └─ ✅ 保：V2 将写放大从 O(N²) 降至 O(N)，支持大步骤按需加载
├─ Step 3 · 定位断点与初始化记账 [default.ts:956-1006, utils.ts:678-687]
│  ├─ new RunJournal({ seed }) ──▶ 防止重启后把旧步骤重写进增量表
│  └─ getRestartStartIndex()   ──▶ 若 activeStepsPath 为空且当前步已 success，前移 startIdx+1（防空窗期重跑）
│     └─ ✅ 保：已提交步骤不重跑
├─ Step 4 · 步骤执行与重试 [default.ts:520-623]
│  └─ executeStepWithRetry()
│     ├─ ✅ 保：失败后至少一次重试（at-least-once）与 retryCount 透传
│     ├─ ❌ 不保：错误三分类（默认盲目重试 400/403 与写超时）
│     ├─ ❌ 不保：重试等待期响应 AbortSignal（裸 setTimeout 死等）
│     └─ ❌ 不保：工具副作用去重账本（side_effects）与外部 GET 对账
└─ Step 5 · PostgreSQL 原子落盘 [stores/pg/.../workflows/index.ts]
   ├─ V1：tx + SELECT ... FOR UPDATE + ON CONFLICT DO UPDATE
   ├─ V2：单条 CTE（隐式行锁 + WHERE status CAS 守卫 + 原子 lastSeq 发号 + entries 追加）
   └─ ✅ 保：数据库层单事务原子性、不丢更新、序号严格连续、头表与明细表一致
      ⚠️ 我们在模块 3 阶段五要补齐的三道防线：
         ① classifyError 三分类 + AbortSignal 可中断重试；
         ② 本地事务型 action_drafts（UNIQUE(idempotency_key) + ON CONFLICT DO NOTHING）；
         ③ 非事务外部工具 side_effects（Write-Ahead in_progress + Idempotency-Key + GET 对账）。
```

---

---

## 10. 阶段四关键边界自检结论

围绕模块 3 最易踩坑的四类分布式与持久化边界，形成明确工程结论：

1. **事务型副作用 `Crash-After-Commit-Before-Checkpoint`**：去重边界绝对不在应用层内存或 Checkpoint 中，而是由 PostgreSQL **`UNIQUE(idempotency_key)` + `ON CONFLICT DO NOTHING`** 兜底；冲突后立即 `SELECT` 反查原始记录并返回原 `draftId`。
2. **非事务外部工单写超时 / `Crash-Before-Ack`**：
   - **情况 A（外部 API 支持 `Idempotency-Key`）**：本地先 `claim` 占位 `in_progress`，遇重入或写超时可携带完全相同的 `Idempotency-Key` 安全重放 `POST`，由远端去重返回原工单号并回填 `succeeded`。
   - **情况 B（外部 API 不支持 `Idempotency-Key`）**：严禁盲目重发 `POST`；遇 `in_progress` 或写超时（`unknown_outcome`）必须先执行只读 `GET /tickets?clientRef=...` 对账，确认远端已存在则直接回填 `succeeded`，确认不存在后才可安全 `POST`。
3. **LLM 场景下的确定性幂等键**：严禁使用 `randomUUID()`（崩溃后必变），也严禁把 LLM 自由文本（如 `summary` / `title`）纳入哈希；必须只用稳定结构化业务身份字段（`tenantId`、`service`、`actionType/incidentCode`、排序去重后的 `evidenceLineNumbers`）经 `stableStringify` + SHA-256 派生。
4. **PostgreSQL 短事务、并发发号与 Post-Commit Broadcast**：
   - 严禁在 `FOR UPDATE` 事务内执行 LLM 推理或外部 HTTP 请求；
   - 严禁用 `MAX(seq)+1` 并发发号（易触发 `23505`），改用父表 `runs` 行锁 `SELECT ... FOR UPDATE` 串行递增 `last_seq`；
   - SSE 广播必须严格位于 `await client.query('COMMIT')` 之后，防止事务回滚后向前端推送幻影事件。

---

## 11. 阶段五从零实现、六表升级与真实 PostgreSQL 验收证据

### 11.1 架构升级：真正 $O(N)$ 的六表 PostgreSQL Schema（方案 3）

在阶段四深入讨论中发现：若每步 Checkpoint 都复制全量 `messages[]`，存储会退化为 $O(N^2)$ 写放大。最终落地升级为 **6 张 PostgreSQL 表**（`apps/api/src/db/schema.ts`），全面实现 $O(N)$ 增量写入：

| 表名 | 核心约束 / 索引 | 职责与边界 |
| :--- | :--- | :--- |
| `runs` | `PRIMARY KEY (run_id)`、`idx_runs_status_updated` | 权威父表、行锁锚点（`FOR UPDATE`）、`last_seq` 单调发号器、崩溃恢复扫描入口 |
| `run_events` | `UNIQUE (run_id, seq)` | 纯 Append-Only SSE 进度流与审计账本（崩溃重试刻意不去重，完整保留重试与恢复轨迹） |
| `run_messages` | `UNIQUE (run_id, msg_seq)` | 纯 Append-Only 模型对话历史表；每条消息仅落盘 1 次，彻底消除 $O(N^2)$ 写放大 |
| `checkpoints` | `UNIQUE (run_id, step)` | 轻量级步骤书签表；仅记录 `last_msg_seq`、`usage`、`observed_log_lines`、`call_signature_counts` |
| `action_drafts` | `UNIQUE (idempotency_key)` | 事务型本地副作用表，通过 `ON CONFLICT DO NOTHING` + 反查保证 `Exactly-Once` |
| `side_effects` | `PRIMARY KEY (idempotency_key)` | 非事务外部工具幂等账本（Write-Ahead `in_progress` → `succeeded` / `failed`） |

### 11.2 核心交付文件清单

- **基础设施**：
  - `docker-compose.yml`：本地真实 PostgreSQL 16（`postgres:16-alpine`）健康检查编排。
- **核心引擎层（`packages/core/src`）**：
  - `retry.ts`：`classifyError` 三分类错误模型、`sleepWithAbort`（修复 Mastra 裸 `setTimeout` 取消挂起缺陷）、`withRetry` 有界退避重试（严禁对 `unknown_outcome` 盲目重试）。
  - `idempotency.ts`：`buildIdempotencyKey` 确定性幂等键、`SideEffectStore` 契约、`executeIdempotentExternalWrite`（双模式支持 `Idempotency-Key` 透传与 `in_progress` + 只读 `GET` 对账）。
  - `types.ts` / `loop.ts`：支持 `initialState` 断点续跑、增量 `onCheckpoint`（仅推送本步新增 `msgSeq` 增量）与 `llmRetryPolicy`（发出 `retry_scheduled` 事件）。
- **API 与持久化层（`apps/api/src`）**：
  - `db/schema.ts`：6 表 DDL、`ensureSchema`、`truncateAllTables`。
  - `db/pg-run-store.ts`：`PgRunStore`（短事务 + `FOR UPDATE` 串行状态迁移与发号 + **Post-Commit Broadcast** + 增量 `commitStepCheckpoint` + `loadRecoveryState`）。
  - `db/pg-side-effects.ts`：`PgActionDraftStore`（`UNIQUE(idempotency_key) + ON CONFLICT DO NOTHING` + 反查原 `draftId`）与 `PgSideEffectStore`。
  - `tools/durable-tools.ts`：`createActionDraftTool` 与 `createExternalTicketTool`。
  - `run-manager.ts` / `server.ts` / `main.ts`：异步持久化生命周期管理、`recoverIncompleteRuns()` 崩溃恢复与 `DATABASE_URL` 自动切换。

### 11.3 真实 PostgreSQL 16 自动化验收证据

执行 `npm run typecheck` 与 `npm test`（直连本地 Docker `postgres:16-alpine`，0 跳过、35/35 全绿）：

| 验收项 | 覆盖测试 | 实测结果 |
| :--- | :--- | :--- |
| TypeScript 严格类型检查 | `tsc --noEmit` | 0 错误 |
| 模块 1 & 2 回归 | `loop.test.ts` (12) + `run-api.test.ts` (12) | 24/24 通过 |
| 模块 3 核心单测 | `retry-idempotency.test.ts` (5) | 5/5 通过（三分类、不盲重 `unknown_outcome`、`AbortSignal` <400ms 中断 5s 退避、增量断点恢复） |
| **AC-1** 6 表持久化与重启续传 | `durable-execution.pg.test.ts` | 服务彻底重启后 `GET /runs/:id` 与 `Last-Event-ID` 完整回放；`run_messages` 严格 5 行（$O(N)$） |
| **AC-2** 并发锁与 Post-Commit SSE | `durable-execution.pg.test.ts` | 20 并发 `appendEvent` 0 次 `23505` 冲突；注入 `COMMIT` 前异常回滚后，在线 SSE 订阅者收到 0 条幻影事件 |
| **AC-3** Checkpoint 断点续跑 | `durable-execution.pg.test.ts` | `recoverIncompleteRuns()` 从 Step 1 书签接续，`read_logs` 恢复后调用 0 次；崩溃中的 `cancelling` 自动收敛为 `cancelled` |
| **AC-4** LLM 瞬态重试与退避取消 | `durable-execution.pg.test.ts` | 2 次 429 后第 3 次成功并落盘 2 条 `retry.scheduled`；5s 退避期间取消在 <500ms 内收敛为 `cancelled` |
| **AC-5** 真实子进程 `SIGKILL` | `durable-execution.pg.test.ts` + `sigkill-worker.ts` | 真实 `kill -9` 发生在 `action_drafts` `COMMIT` 之后、Step 2 Checkpoint 之前；新进程恢复后改写 `summary` 重入，命中 PG `UNIQUE(idempotency_key)` 返回 `deduplicated=true` 与同一原 `draftId`，`action_drafts` 严格保留 **1 条** |
| **AC-6** 非事务外部工单双模式 | `durable-execution.pg.test.ts` | 真实 HTTP 工单服务注入写超时/断包：Mode A（`Idempotency-Key` 透传）与 Mode B（`in_progress` + 只读 `GET` 对账，覆盖写超时、远端已建单、远端未建单三分支）均严格保留 **1 张工单** |

### 11.4 待演进点（移交模块 4：分布式调度与故障转移）

本模块已解决单机进程崩溃后的持久化、断点续跑与副作用去重，但多 Worker 并发抢占场景下的以下问题将作为**模块 4** 的核心攻克目标：
- 多 Worker 原子领取队列任务（`SELECT ... FOR UPDATE SKIP LOCKED`）；
- 租约（`lease_expires_at`）与心跳续租（Heartbeat）；
- 脑裂与过期执行者（Stale Worker / Zombie）的写入隔离（`fencing_token` 严格单调递增校验 / `FOR SHARE`）；
- 集群级退避与背压控制。
