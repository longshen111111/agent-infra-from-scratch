# 从单机到多机：操作系统、进程、线程、协程、FD、Nginx 与分布式完整白话指南

> **配套白板原理图（支持顶部区域聚焦）**：
> - 单机全链路白板图：[os-process-thread-coroutine.html](../docs/os-process-thread-coroutine.html)（原图：[os-process-thread-coroutine.jpg](../docs/assets/os-process-thread-coroutine.jpg)）
> - 多机分布式架构白板图：[multi-node-architecture.html](../docs/multi-node-architecture.html)（原图：[multi-node-architecture.jpg](../docs/assets/multi-node-architecture.jpg)）
> - 模块 1–3 技术源码版总览：[modules-01-03-single-node-overview.md](./modules-01-03-single-node-overview.md)

---

## 一、先看单机白板图：操作系统、进程、线程与协程

![前端与操作系统、进程、线程、协程原理图](../docs/assets/os-process-thread-coroutine.jpg)

### 1. 四个层级的直观定位（从下往上）

1. **物理硬件（Physical Hardware）**
   真正干活的只有 4 样硬件：**CPU 核心**、**内存（RAM）**、**硬盘（SSD）**、**网卡（NIC）**。普通程序绝对不能直接触碰它们。
2. **操作系统内核（OS Kernel / Ring 0 — “大楼总物业管家”）**
   - `Ring 0`（内核态）与 `Ring 3`（用户态）是 CPU 芯片硬件级别的安全权限隔离；
   - 任何用户程序（Node.js、PostgreSQL、浏览器）想读写网络、访问硬盘、创建进程，都必须跨过 **`Syscall Boundary`** 发起**系统调用（`syscall`）**，由内核里的 4 大模块代劳：
     - **网络与 FD 表（`Network & FD Table`）**：掌管 TCP 连接、`fd` 号牌与 `kqueue / epoll`；
     - **CPU 调度器（`CPU Scheduler`）**：把各线程轮流放到物理 CPU 核心上分时运行；
     - **虚拟内存（`Virtual Memory`）**：给每个进程发一套独立假地址并映射到物理内存不同区域，确保进程间绝对无法互相偷看内存；
     - **磁盘与信号（`Disk & Signals`）**：管理文件读写、定时器及 `SIGTERM`（优雅退出）/ `SIGKILL (kill -9)`（直接拉电闸）。
3. **进程（Process — “独立内存房间”）**
   - 例如左边的 **`Process A: Node.js (pid=1001, :3000)`** 和右边的 **`Process B: PostgreSQL (pid=2002, :5432)`**；
   - **内存强隔离**：Process A 的 `Heap`（堆内存，存放 `activeControllers Map`、`SSE bus`、`messages[]` 等长期存活对象）对 Process B 完全不可见；
   - **同生共死**：操作系统一旦对 Process A 下发 `SIGKILL`，它房间内的所有线程、协程、内存和打开的 `fd` 会瞬间清零，但 Process B 与硬盘上的 **WAL（预写日志）** 毫发无损。
4. **线程（Thread — “被 OS 调度干活的工人”）与代码加载**
   - CPU 不能直接读硬盘上的 `.ts / .js` 源代码文件：启动进程时，操作系统把程序加载进内存，V8 引擎把业务代码编译成可执行指令**常驻内存**；
   - 操作系统把**线程**放到物理 CPU 核心上，CPU 顺着线程记录的“指令指针”逐条从内存取指令执行；
   - 同一个进程里的所有线程**共享该进程内存**。在 Node.js 进程里主要有：
     - **1 条 JS 主线程（`Main Thread`）**：唯一执行我们业务 JS/TS 代码的线程；
     - **4 条 `libuv` 后台辅助线程（`Worker Threads`）**：专门承接会阻塞线程的本地磁盘文件读写（`fs`）、重型加密哈希（`crypto`）、压缩（`zlib`）和传统 `dns.lookup`，绝不卡死主线程。
5. **协程（Coroutine — “单线程内夹书签轮换的 `async/await` 任务”）**
   - `Run #1`、`Run #2`、`Run #3` 全都在 **1 条 JS 主线程**中通过 `async / await` 主动让权、由 Event Loop 在用户态切换推进（几十纳秒，无需操作系统切换线程）。

---

## 二、彻底搞懂 `fd`、端口、SSE 与 `AbortController`

### 1. `fd`（File Descriptor，文件描述符）具体是什么？
- **在程序（用户态）眼里**：`fd` 就是一个**普通的非负整数**（如 `11`、`12`、`15`），相当于总管给每条电话线插好的**分机孔位编号**（底层对应内核 `fd_table[]` 的数组下标）；
- **在代码里藏在哪**：平时写 `res.write("...")` 时，`res` 对象底层偷偷存着一个整数 `_fd: 15`，调用时会向内核发出 `write(15, "...")`，内核查自己的 `fd_table[15]` 找到对应的客户端 IP 与发送缓冲区，经网卡发出。
- **迎宾口 vs 业务口**：
  - **`fd=11 listen (:3000)`**：Node.js 执行 `server.listen(3000)` 时领到的**迎宾口**，只守在 `:3000` 门口迎接新连接并 `accept(11)` 派生新编号，**绝不读写具体业务数据**；
  - **`fd=12` / `fd=15` / `fd=16`**：每个连接建立后分配的**专属业务口**（不同用户永远是不同 `fd`；同一用户一前一后普通请求可通过 HTTP/1.1 `Keep-Alive` 复用空闲 `fd`，但一旦被 **SSE 长连接**占线或并发请求，就会另开新 `fd`）。

### 2. 端口（Port）是什么？
- **IP 地址** = 写字楼地址（哪台机器），**端口（`0 ~ 65535`）** = 楼内房间号（机器里的哪个进程）：
  - `:3000` 归 **Process A（Node.js）**，`:5432` 归 **Process B（PostgreSQL）**；
  - 同一台机器上同一端口同时只能被 1 个进程监听（重复监听报 `EADDRINUSE`）。

### 3. 1 条主线程并发 + SSE 挂几百条为何占 0% CPU？
- **所有网络 I/O（HTTP、SSE、连 PG、调 LLM）全部走操作系统内核 `kqueue / epoll`，完全不占用 `libuv` 4 条线程池**；
- 遇到 `await fetch(LLM)` 时，协程夹书签挂起，主线程切去跑别的 Run；没事干时主线程在 `kqueue / epoll` 里休眠（0% CPU），谁的 `fd` 收到网卡回包，内核就精准叫醒主线程；
- **SSE 长连接**：向 `fd=15` 写回 `Content-Type: text/event-stream` 后**故意不调用 `res.end()`**，只在内存 `SSE bus` 中登记回调。没有新事件时占 **0 条线程、0% CPU**（只占几 KB 内存和 1 个 `fd` 槽位；前端断开时必须监听 `close` 清理防内存泄漏）。

### 4. `AbortController` 如何让同一个 Run 里的多个工具协程一起停？
- **不同 Run 之间（`Run #1` vs `Run #2`）**：各自独立拥有自己的 `AbortController`（存在 `activeControllers` Map），取消 `Run #1` 完全不影响 `Run #2`；
- **同一个 Run 内部**：把同一个 `controller.signal` 引用向下传给 LLM `fetch`、并发工具 `Promise.all` 和 `sleepWithAbort`（就像全队共用一个对讲机频道）。一旦触发 `controller.abort()`，同步广播给同频道所有监听者关闭底层连接/定时器并退出；
- **注意**：它是**协作式取消**，因此工具和重试等待必须接入 `signal`（这也是模块 3 手写 `sleepWithAbort` 替代裸 `setTimeout` 的原因）。

---

## 三、单机完整 6 步闭环（从启动到取消）

1. **第 0 步（启动就位）**：启动 `PostgreSQL (:5432)` 和 `Node.js (:3000)`；业务代码加载进内存常驻；Node.js 拿到迎宾口 `fd=11 listen (:3000)`，主线程休眠待命（0% CPU）。
2. **第 1 步（提交任务 `POST /runs`）**：浏览器敲 `:3000` → `fd=11` `accept` 分配 `fd=12` → `read(12)` 解析请求 → 经内核 `TCP loopback (127.0.0.1:5432)` 写 PG（WAL 落盘）→ 在 `Heap` 登记协程 `Run #1` 与 `activeControllers` → `write(12)` 秒回 `202 { runId }`。
3. **第 2 步（建 SSE 长连接）**：浏览器发 `GET /runs/:id/events` → `fd=11` 分配 `fd=15` → 写响应头且不 `res.end()` → 订阅内存 `SSE bus`（空闲 0% CPU）。
4. **第 3 步（并发推进 + Post-Commit 推流）**：`Run #1` `await LLM` 让权，主线程并发跑 `Run #2 / #3`（磁盘/加密甩给 `libuv x4`）→ 大模型回包经 `kqueue/epoll` 唤醒主线程 → 写 PG `COMMIT`（WAL 落盘）→ 确认成功后 `SSE bus.emit()` → `write(15)` 实时推回浏览器。
5. **第 4 步（点击取消 `POST /runs/:id/cancel`）**：浏览器新开业务口 `fd=16` → 主线程改 PG 状态并查内存 `activeControllers.get(runId)?.abort()` → `Run #1` 及子工具精准刹停，不误伤其他 Run。
6. **第 5 步（崩溃与单机天花板）**：`Process A` 遭 `SIGKILL` 后内存全清，但 PG 和 WAL 无损，重启可续跑；一旦扩为多进程/多机，内存里的 `activeControllers` 和 `SSE bus` 跨进程立刻失效，必须升级分布式架构。

---

## 四、同机 IPC、跨机通信与单机 vs 多机演进

### 1. 同机进程通信（共用 1 个 OS 内核） vs 跨机通信（各自独立内核）
- **同机 5 种 IPC**：`TCP loopback (127.0.0.1)`、`Unix Domain Socket`、`管道 (Pipe)`、`共享内存 (Shared Memory)`、`信号 (Signal)`；
- **跨机瞬间失效 4 种**：共享内存、管道、UDS、信号全部无法跨网线，**唯一活下来的底层底座只有：物理网卡 `NIC` + 网络协议 `TCP / UDP`**；
- **跨机两大模式**：点对点直连（HTTP / gRPC / 数据库 TCP）与**通过公共中转站间接交换（共享 PostgreSQL / Redis / MQ）**。

### 2. 单机 vs 多机（以及模块 1～4 的存储演进）

| 阶段 / 架构 | 持久账本（Run / Checkpoint / 幂等） | 实时协作（领单 / 取消 / SSE 广播） | 容错与扩展能力 |
| :--- | :--- | :--- | :--- |
| **模块 1–2（单机纯内存）** | Node.js 单机内存 | Node.js 单机内存 | 重启即全丢 |
| **模块 3（单机 + PG）** | **PostgreSQL 6 表 + WAL** | 仍在单机内存（`activeControllers` / `SSE bus`） | 单机崩溃可恢复，无法横向拆多进程 |
| **模块 4（多进程 / 多机分布式）** | **PostgreSQL 主从集群** | **PG `SKIP LOCKED` + `LISTEN/NOTIFY`（大规模可拆 MQ + Redis）** | 任意 API / Worker 宕机自动接管、按层独立扩容 |

---

## 五、再看多机白板图：Nginx、API、MQ + PG + Redis 与 Worker

![多机分布式架构原理图](../docs/assets/multi-node-architecture.jpg)

### 1. 各层核心职责与避坑点

- **Nginx / ALB（大门总前台）**：
  - 统一域名入口（`HTTPS :443`），按 **域名 → URL 路径（`location`） → 后端机器群算法（`upstream`，SSE 场景推荐 `least_conn` 最少连接）** 路由；
  - 自动剔除宕机 API，隐藏内网 IP，统一管 HTTPS 与限流；
  - **Agent SSE 必加护栏**：必须配置 **`proxy_buffering off`**（禁止攒包缓冲，吐一行推一行）。
- **无状态 `API` 机器（`API-1 / API-2`，跑 `server.ts`）**：
  - 前台服务员：只接 HTTP / 取消请求、挂前端 SSE 长连接，**绝不调大模型、不跑重型工具**；
  - **“无状态”不是内存为空**：它内存里依然存着活着的 SSE 连接（`fd=15`）和连接池，但随时断电也不丢永久数据（前端带 `Last-Event-ID` 重连到另一台 API 从 PG 补齐）。
- **共享数据与中间件层（第 4 列，有状态高可用三车道）**：
  - **上车道 `Message Queue (Kafka / RabbitMQ)`**：高并发任务排队、削峰填谷、重试与死信队列（DLQ）；
  - **中车道 `PostgreSQL Cluster (Primary + Replica)`**：**唯一拍板算数的永久总账本**（ACID + WAL，存 `runs`、`checkpoints`、`idempotency`、`leases`）；单步写 PG 仅需 1~5 ms，相比 LLM 的 2~15 秒几乎零感知；
  - **下车道 `Redis Cluster (In-Memory HA)`**：超高速纯内存 `Pub/Sub`（SSE 实时流 + 取消广播）与极高频租户限流 / 热缓存；
  - **务实起步**：中小规模（以及模块 4 实现）只需 **PostgreSQL 一家**即可同时胜任三车道（表 + `FOR UPDATE SKIP LOCKED` + `LISTEN/NOTIFY`），大规模时再平滑拆出 MQ 与 Redis。
- **无状态 `Worker` 机器（`Worker-1 / Worker-2`，跑 `loop.ts`）**：
  - 后厨厨师：不开 HTTP 端口、不见前端，只领单、跑协程、写 Checkpoint、发租约心跳；
  - **核心解耦**：**API 根本不知道有哪些 Worker，Worker 也不知道 SSE 挂在哪台 API**——双方只和中间第 4 列交互！

---

## 六、多机完整 6 步闭环（含宕机接管 + 跨机取消）

1. **第 0 步（集群就位）**：`Nginx` 守公网 `:443`；`API-1 / API-2` 听内网 `:3001`；`Worker-1 / Worker-2` 不开 HTTP 端口，订阅取消频道；中间第 4 列 `MQ + PG + Redis` 高可用运行。
2. **第 1 步（提交任务 `POST /runs`）**：浏览器 → `Nginx` → `API-1` → Redis 校验限流 → 写 **PG**（`queued`）+ 往 **MQ** 放纸条 `{ runId: "run_1" }`（箭头 `1`）→ `API-1` 秒回 `202`。
3. **第 2 步（建 SSE 长连接）**：浏览器发 `GET /runs/run_1/events` → `Nginx (proxy_buffering off)` → 挂在 **`API-1`** 的 `fd=15`，并向 **Redis** 订阅 `sse:run_1`（箭头 `5`）。
4. **第 3 步（`Worker-1` 领单执行与推流）**：`Worker-1` 从 **MQ** 消费 `run_1`（箭头 `2`）→ 本机内存建 `controller1` → 向 **PG** 领租约并跑 Step 1 → `COMMIT` 写 **PG**（箭头 `3`）→ 往 **Redis** `PUBLISH sse:run_1`（箭头 `4`）→ **`API-1`** 收到后经 `fd=15` 实时推回浏览器。
5. **第 4 步（`Worker-1` 突发断电，`Worker-2` 自动接管）**：`Worker-1` 断电，30 秒后租约过期 → **`Worker-2`** 原子接管 `run_1` → **在 `Worker-2` 自己内存里重新新建 `controller2` 并登记进 `activeControllers`** → 核对一次 PG 确认未取消 → 从 PG 加载 Step 1 Checkpoint 无缝续跑 Step 2！
6. **第 5 步（跨机精准取消 `POST /runs/run_1/cancel`）**：浏览器点停止 → `Nginx` 分给 **`API-2`** → `API-2` 改 **PG** 为取消状态并往 **Redis** `PUBLISH cancel "run_1"` → **`Worker-2`** 收到广播，查自己内存 `activeControllers.get("run_1")?.abort()` 精准刹停 → 写终态 `cancelled` 进 PG + 发最后一条 Redis 通知 → **`API-1`** 通过 `fd=15` 推送 `run.cancelled` 并关闭连接！
