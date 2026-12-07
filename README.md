# agent-infra-from-scratch

一个**从零构建生产级 Agent Infrastructure（Agent 运行时基础设施）**的工程化学习与源码实践仓库。

本项目不依赖黑盒封装的 Agent 框架，而是对照 [Mastra](https://github.com/mastra-ai/mastra) 等现代运行时源码的核心机制，使用原生 TypeScript、Node.js HTTP/SSE、Zod 与 PostgreSQL 16，按模块渐进搭建一套**可控、可流式观测、可崩溃恢复、副作用幂等**的 Agent Runtime，并配套完整的架构白板图、交互式源码流程图与真实故障注入验收测试。

---

## 核心特性（当前已完成：模块 1–4 分布式可故障转移架构）

截至目前，模块 1 至模块 4 已形成一套完整、抗崩溃、可水平扩展的生产级 Agent Runtime（同时兼容 `MODE=single` 单机基线与 `MODE=api` + `MODE=worker` 分布式集群模式）：

- **确定性受控执行循环（`@agent-infra/core`）**：严格隔离不可信数据面（`messages[]`）与可信控制面（`LoopState`），内置步数上限、真实 Token 预算硬停、按键排序指纹（`stableStringify`）重复调用熔断、工具契约防火墙（Nullish 归一化 + Zod 校验 + `FGADeniedError` / `AbortSignal` 三态分流 + 序列化防爆）与日志行号防幻觉证据门禁。
- **异步 Run API 与无间隙 SSE 进度流（`@agent-infra/api`）**：基于原生 `node:http` 实现 `202 Accepted` 异步提交、6 态不可逆有限状态机（`queued` / `running` / `cancelling` / `completed` / `failed` / `cancelled`）、Write-Ahead 单调递增序号（`seq`）事件账本、支持 `Last-Event-ID` / `?afterSeq=` 断线续传（单机 `liveBuffer` 与分布式 Cursor Drain Pump）与全链路协作式取消。
- **PostgreSQL 16 持久执行与副作用幂等**：采用真正 $O(N)$ 增量写入的 6 表 Schema，结合短事务 + 父表 `SELECT ... FOR UPDATE` 并发发号 + **Post-Commit Broadcast**（杜绝回滚幻影事件）、三分类可中断退避重试（`retryable` / `non_retryable` / `unknown_outcome` + `sleepWithAbort`）、步骤级增量 Checkpoint 断点续跑，以及事务型 `UNIQUE(idempotency_key)` + 非事务型外部工单双模式幂等（`Idempotency-Key` 透传与 `in_progress` 意图 + 只读 `GET` 对账）。
- **分布式调度、Fencing 防脑裂与自动故障转移（模块 4）**：支持无状态多 API 进程 + 独立多 Worker 进程池，通过单时钟源 `clock_timestamp()`、`FOR UPDATE SKIP LOCKED` 并发抢单、`unnest` 批量心跳续租 + 本地 TTL 死线、`fencing_token` 全路径围栏（`FOR UPDATE` / `FOR SHARE` + `LeaseLostError` 静默退场）、独占 `pg.Client` `LISTEN/NOTIFY` 自动重连门铃总线、无 Sticky Session 跨节点 SSE 游标排空泵、Reaper 毒丸/孤儿回收及 `SIGTERM` 优雅停机。

---

## 整体架构概览

![agent-infra-from-scratch Overall Architecture (Modules 1–3)](./docs/assets/overall-architecture.jpg)

> **架构边界速览**：
> - **Node.js 单进程 Runtime（`:3000`）**：负责非阻塞 HTTP/SSE 接入（`server.ts` / `sse.ts`）、6 态任务生命周期与急停取消（`run-manager.ts`）、受控推理循环与 5 道安全护栏（`packages/core`），以及通过 `RunStore` 实现的短事务 `FOR UPDATE` 发号与 **Post-Commit Broadcast**。
> - **外部系统调用边界**：LLM 推理与外部工单写操作严格位于 PostgreSQL 事务之外，经由三分类可中断重试（`retry.ts`）与确定性幂等闸门（`Idempotency-Key` 透传 / 只读 `GET` 对账）保护。
> - **PostgreSQL 16 持久化账本（`:5432`，6 表 $O(N)$ Schema）**：`runs`（父表与行锁锚点）、`run_events`（SSE 审计账本）、`run_messages`（$O(N)$ 对话历史）、`checkpoints`（步骤书签）、`action_drafts`（事务去重）与 `side_effects`（外部写意图账本），确保进程遭 `SIGKILL` 后仍可无损续跑。

---

## 模块演进路线与进度

| 模块 | 主题 | 状态 | 核心交付与能力 | 配套笔记与可视化 |
| :--- | :--- | :---: | :--- | :--- |
| **模块 1** | 执行循环与工具契约 | ✅ 已完成 | 数据面/控制面隔离、5 道安全护栏、`ScriptedMockModel`、12 项核心单测 | [设计笔记](./docs/module-01-execution-loop.md) · [Mastra 源码图](./docs/module-01-mastra-source-map.html) |
| **模块 2** | 异步 Run API 与进度流 | ✅ 已完成 | 原生 HTTP 4 路由、6 态状态机、Write-Ahead 事件日志、SSE 无间隙续传与取消、12 项 API 测试 | [设计笔记](./docs/module-02-async-run-sse.md) · [架构白板](./docs/module-02-principles.html) · [Mastra 源码图](./docs/module-02-mastra-source-map.html) |
| **模块 3** | 持久执行与副作用幂等 | ✅ 已完成 | PostgreSQL 16 六表 $O(N)$ Schema、短事务并发锁、三分类可中断重试、Checkpoint 恢复、`SIGKILL` 事务去重与外部工单对账、11 项单测/集成验收 | [设计笔记](./docs/module-03-durable-execution-idempotency.md) · [架构白板](./docs/module-03-principles.html) · [Mastra 源码图](./docs/module-03-mastra-source-map.html) |
| **模块 4** | 分布式调度与故障转移 | ✅ 已完成 | 双模式（`single`/`api`/`worker` + Fail-Fast）、`FOR UPDATE SKIP LOCKED` 并发抢单、批量心跳 + 本地死线、`fencing_token` 全路径围栏、独占 `pg.Client` `LISTEN/NOTIFY`、跨节点 SSE Cursor Drain Pump、Reaper 与 `SIGTERM` 优雅停机、6 组多进程 PG 16 验收 | [设计笔记](./docs/module-04-distributed-scheduling-failover.md) · [架构白板](./docs/module-04-principles.html) · [Mastra 白板](./docs/module-04-mastra-whiteboard.html) · [Mastra 源码图](./docs/module-04-mastra-source-map.html) |

> **单机到多机阶段性复盘**：模块 1–3 已完成单机完整闭环，可查阅 [模块 1–3 单机总览（OS / 进程 / 线程 / 协程与前后端全链路）](./notes/modules-01-03-single-node-overview.md) 与交互式流程图 [single-node-os-runtime-flow.html](./docs/single-node-os-runtime-flow.html)。

---

## 目录结构

```text
agent-infra-from-scratch/
├── package.json                                  # npm workspaces 根配置与脚本
├── docker-compose.yml                            # 本地 PostgreSQL 16 (postgres:16-alpine) 编排
├── tsconfig.base.json / tsconfig.json            # 严格 TypeScript 配置
├── vitest.config.ts                              # Vitest 测试配置
├── packages/
│   └── core/src/                                 # @agent-infra/core：纯核心执行引擎
│       ├── types.ts                              # 模型、工具、预算、LoopState 与 LoopOutcome 契约
│       ├── loop.ts                               # 受控执行循环、5 道护栏、增量 Checkpoint 与 LLM 重试
│       ├── tool.ts                               # 工具契约防火墙（Nullish 归一化、Zod 校验、三态异常分流）
│       ├── stable-json.ts                        # 按键排序稳定序列化（重复调用指纹与幂等键基石）
│       ├── retry.ts                              # 错误三分类、sleepWithAbort 与有界退避重试
│       ├── idempotency.ts                        # 确定性幂等键派生与外部写工具双模式幂等闸门
│       ├── mock-model.ts                         # 确定性脚本化 Mock 模型（供验收与故障注入）
│       ├── loop.test.ts                          # 模块 1 验收测试（12 例）
│       └── retry-idempotency.test.ts             # 模块 3 核心单测（5 例）
├── apps/
│   └── api/src/                                  # @agent-infra/api：异步 HTTP/SSE 服务、PG 持久层与分布式调度
│       ├── main.ts                               # 三模式启动入口（MODE=single|api|worker，Fail-Fast 校验与优雅停机）
│       ├── server.ts                             # 原生 node:http 路由、Zod 校验与分布式 SSE 接入
│       ├── sse.ts                                # 单机 liveBuffer SSE 与分布式 Cursor Drain Pump 游标排空泵
│       ├── state-machine.ts                      # 6 态状态机合法迁移表与终态不可变守卫
│       ├── run-store.ts                          # RunStore 接口契约、分布式调度类型与 Write-Ahead 内存实现
│       ├── run-manager.ts                        # 单机模式异步任务派发、取消穿透与重启恢复编排
│       ├── distributed/
│       │   ├── fencing.ts                        # RunFence、non_retryable LeaseLostError 与判定守卫
│       │   ├── event-bus.ts                      # ClusterEventBus、独占 pg.Client PgListenEventBus 与内存测试总线
│       │   ├── distributed-run-manager.ts        # 无状态 API 控制器（仅写库发门铃 + CAS 跨节点取消）
│       │   └── worker-runtime.ts                 # Worker 抢单循环、批量心跳 + 本地死线、围栏执行、Reaper 与优雅停机
│       ├── db/
│       │   ├── schema.ts                         # PostgreSQL 6 表 + 租约/围栏列与 3 个部分索引 DDL
│       │   ├── pg-run-store.ts                   # PgRunStore（短事务发号、SKIP LOCKED 抢单、unnest 续租、Reaper、围栏写）
│       │   └── pg-side-effects.ts                # PgActionDraftStore 与 PgSideEffectStore（支持 FOR SHARE withFence）
│       ├── tools/
│       │   └── durable-tools.ts                  # 事务型草稿工具与非事务型外部工单工具封装
│       ├── test-helpers/
│       │   ├── sigkill-worker.ts                 # 模块 3 真实子进程 SIGKILL 故障注入测试脚手架
│       │   └── distributed-worker-proc.ts        # 模块 4 真实多进程 SIGKILL/SIGTERM 分布式 Worker 脚手架
│       ├── run-api.test.ts                       # 模块 2 验收测试（12 例）
│       ├── durable-execution.pg.test.ts          # 模块 3 真实 PostgreSQL 16 集成验收测试（6 组）
│       └── distributed-scheduling.pg.test.ts     # 模块 4 真实多进程 + PG 16 分布式验收测试（6 组，AC-1 ~ AC-6）
├── docs/                                         # 分模块设计笔记、Excalidraw 白板图与 SVG 源码流程图
└── notes/                                        # 跨模块架构总览、OS 运行时机制与单机到多机指南
```

---

## 快速开始

### 1. 环境要求与依赖安装

- **Node.js**：推荐 `v22+`（项目使用 `@types/node@^22.10.0` 与 ESM `type: "module"`）
- **npm**：自带 workspaces 支持
- **Docker**（可选）：运行 PostgreSQL 16 持久模式与模块 3 真实数据库验收测试时必需

```bash
npm install
```

### 2. 启动本地服务（单机模式 & 分布式多进程模式）

`apps/api/src/main.ts` 通过 `MODE=single | api | worker` 支持三种运行模式（`MODE=api` / `MODE=worker` 缺失 `DATABASE_URL` 时立即 Fail-Fast 抛错，绝不静默降级）：

**模式 A：单机纯内存模式（`MODE=single`，无需数据库，开箱即用）**

```bash
# 默认监听 http://127.0.0.1:3000，每步模拟延迟 1200ms
npm run dev

# 自定义端口与模拟耗时
PORT=3099 DEMO_STEP_DELAY_MS=2000 npm run dev
```

**模式 B：单机 PostgreSQL 16 持久恢复模式（`MODE=single` + `DATABASE_URL`）**

```bash
# 1. 启动本地 PostgreSQL 16 容器
docker compose up -d

# 2. 传入 DATABASE_URL 启动单机持久模式（自动建表 + 重启自动恢复未完成 Run）
DATABASE_URL=postgresql://agent_infra:agent_infra_dev@127.0.0.1:5432/agent_infra npm run dev
```

**模式 C：分布式无状态 API + 多 Worker 进程池模式（`MODE=api` + `MODE=worker`）**

```bash
# 1. 启动本地 PostgreSQL 16 容器
docker compose up -d

# 2. 终端 1 & 2：拉起多个对等无状态 API 实例（可跨节点提交 / SSE / 取消）
DATABASE_URL=postgresql://agent_infra:agent_infra_dev@127.0.0.1:5432/agent_infra PORT=3001 npm run dev:api
DATABASE_URL=postgresql://agent_infra:agent_infra_dev@127.0.0.1:5432/agent_infra PORT=3002 npm run dev:api

# 3. 终端 3 & 4：拉起多个无状态 Worker 进程（FOR UPDATE SKIP LOCKED 并发抢单与自动故障转移）
DATABASE_URL=postgresql://agent_infra:agent_infra_dev@127.0.0.1:5432/agent_infra npm run dev:worker
DATABASE_URL=postgresql://agent_infra:agent_infra_dev@127.0.0.1:5432/agent_infra npm run dev:worker
```

**环境变量说明**

| 变量名 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `MODE` | `single` | 运行模式：`single`（单进程）、`api`（无状态 HTTP/SSE 网关）、`worker`（独立调度执行器）；`api`/`worker` 强制要求 `DATABASE_URL` |
| `HOST` | `127.0.0.1` | HTTP 服务监听地址（`single` / `api` 模式生效） |
| `PORT` | `3000` | HTTP 服务监听端口（`single` / `api` 模式生效） |
| `DEMO_STEP_DELAY_MS` | `1200` | 演示模型与工具每步模拟耗时（毫秒），便于观察 SSE 与测试中途取消 |
| `DATABASE_URL` | 未设置（`single` 走内存模式） | PostgreSQL 16 连接串；`single` 下启用持久模式，`api` / `worker` 下必填 |
| `TEST_DATABASE_URL` | 见下方默认值 | 覆盖模块 3 / 4 PostgreSQL 集成测试连接串（默认优先 `TEST_DATABASE_URL` → `DATABASE_URL` → `postgresql://agent_infra:agent_infra_dev@127.0.0.1:5432/agent_infra`） |

### 3. HTTP / SSE 路由与 `curl` 联调示例

| 路由 | 返回状态码 | 说明 |
| :--- | :---: | :--- |
| `POST /runs` | `202 Accepted` | 异步提交执行任务，立即返回 `{ runId, status: "queued", createdAt }` |
| `GET /runs/:id` | `200 OK` | 查询 `RunRecord` 最新状态快照（含终态报告与 Token 统计） |
| `GET /runs/:id/events` | `200 OK` (`text/event-stream`) | 订阅实时 SSE 进度流，支持 `Last-Event-ID` 请求头或 `?afterSeq=N` 断线续传 |
| `POST /runs/:id/cancel` | `200 OK` | 幂等取消任务（`queued` 直达 `cancelled`，`running` 穿透 `AbortSignal`，终态不可覆写） |

```bash
# 1. 异步提交一个诊断 Run（立即返回 202 + runId）
curl -i -X POST http://127.0.0.1:3000/runs \
  -H 'Content-Type: application/json' \
  -d '{"userPrompt":"排查 checkout 超时根因"}'

# 2. 订阅实时 SSE 进度流（将 <runId> 替换为上一步返回的 runId）
curl -N http://127.0.0.1:3000/runs/<runId>/events

# 3. 模拟断线续传（仅补发 seq > 2 的事件并无缝衔接实时流）
curl -N -H 'Last-Event-ID: 2' http://127.0.0.1:3000/runs/<runId>/events

# 4. 中途取消运行中的 Run
curl -i -X POST http://127.0.0.1:3000/runs/<runId>/cancel

# 5. 查询 Run 最终状态快照
curl -s http://127.0.0.1:3000/runs/<runId>
```

---

## 类型检查与自动化验收测试

### 严格类型检查

```bash
npm run typecheck
```

### 全量测试（41 / 41）

全量测试包含针对真实 PostgreSQL 16 的集成测试与真实多进程 `SIGKILL` / `SIGTERM` 验收（通过 `vitest run --no-file-parallelism` 隔离共享 PG 清表），运行前请确保 Docker PostgreSQL 容器已就绪：

```bash
docker compose up -d
npm test
```

如果本地暂未启动 PostgreSQL，也可以仅运行纯内存与核心单测（29 例）：

```bash
npx vitest run packages/core/src apps/api/src/run-api.test.ts
```

### 测试套件覆盖一览

| 测试文件 | 用例数 | 依赖 PG | 覆盖重点 |
| :--- | :---: | :---: | :--- |
| [packages/core/src/loop.test.ts](./packages/core/src/loop.test.ts) | 12 | 否 | 正常闭环、非法参数拦截自修、换序重复调用熔断、Token 预算硬停、行号防幻觉门禁、`FGADeniedError` / `AbortSignal` 硬中断、序列化防爆等 |
| [apps/api/src/run-api.test.ts](./apps/api/src/run-api.test.ts) | 12 | 否 | 6 态状态机校验、`202` 非阻塞提交、SSE 顺序与 `Last-Event-ID` 断线续传、`liveBuffer` 并发防漏与去重、`: ping` 心跳、排队期/运行期取消与 HTTP 错误边界 |
| [packages/core/src/retry-idempotency.test.ts](./packages/core/src/retry-idempotency.test.ts) | 5 | 否 | 错误三分类、严禁盲目重试 `unknown_outcome`、`AbortSignal` 秒断退避等待、确定性幂等键派生与增量断点续跑 |
| [apps/api/src/durable-execution.pg.test.ts](./apps/api/src/durable-execution.pg.test.ts) | 6 | **是** | **AC-1** 6 表持久化与重启续传、**AC-2** 20 并发发号零冲突与回滚零幻影 SSE、**AC-3** Checkpoint 断点续跑、**AC-4** LLM 429 重试与退避取消、**AC-5** 真实子进程 `SIGKILL` 后草稿去重、**AC-6** 外部工单写超时双模式幂等与对账 |
| [apps/api/src/distributed-scheduling.pg.test.ts](./apps/api/src/distributed-scheduling.pg.test.ts) | 6 | **是** | **AC-1** 三模式 Fail-Fast 校验、**AC-2** 多 Worker `SKIP LOCKED` 抢单与槽位上限、**AC-3** 真实 `SIGKILL` 故障转移与断点续跑、**AC-4** 僵尸围栏拦截与外部工单去重、**AC-5** 双无状态 API 跨节点 SSE / 取消 / `Last-Event-ID` 切机续传、**AC-6** Reaper 毒丸与孤儿回收及 `SIGTERM` 优雅停机 |

---

## 文档与交互式可视化索引

本仓库的 `docs/` 与 `notes/` 沉淀了每一阶段的白板原理图、Mastra 源码交互式 SVG 流程图与工程复盘笔记（HTML 文件可直接在浏览器或 Orca 内嵌浏览器中打开，支持节点点击与键盘 `← / →` 步进高亮）：

| 主题 | Markdown 笔记 | 交互式可视化 HTML |
| :--- | :--- | :--- |
| **模块 1：执行循环与工具契约** | [docs/module-01-execution-loop.md](./docs/module-01-execution-loop.md) · [notes/module-01-execution-loop.md](./notes/module-01-execution-loop.md) | [docs/module-01-mastra-source-map.html](./docs/module-01-mastra-source-map.html) |
| **模块 2：异步 Run API 与进度流** | [docs/module-02-async-run-sse.md](./docs/module-02-async-run-sse.md) | [docs/module-02-principles.html](./docs/module-02-principles.html) · [docs/module-02-mastra-source-map.html](./docs/module-02-mastra-source-map.html) |
| **模块 3：持久执行与副作用幂等** | [docs/module-03-durable-execution-idempotency.md](./docs/module-03-durable-execution-idempotency.md) | [docs/module-03-principles.html](./docs/module-03-principles.html) · [docs/module-03-mastra-source-map.html](./docs/module-03-mastra-source-map.html) |
| **模块 4：分布式调度与故障转移** | [docs/module-04-distributed-scheduling-failover.md](./docs/module-04-distributed-scheduling-failover.md) | [docs/module-04-principles.html](./docs/module-04-principles.html) · [docs/module-04-mastra-whiteboard.html](./docs/module-04-mastra-whiteboard.html) · [docs/module-04-mastra-source-map.html](./docs/module-04-mastra-source-map.html) · [docs/module-04-routing-patterns.html](./docs/module-04-routing-patterns.html) |
| **单机 OS / 进程 / 线程 / 协程总览** | [notes/modules-01-03-single-node-overview.md](./notes/modules-01-03-single-node-overview.md) | [docs/single-node-os-runtime-flow.html](./docs/single-node-os-runtime-flow.html) · [docs/os-process-thread-coroutine.html](./docs/os-process-thread-coroutine.html) |
| **单机到多机分布式演进指南** | [notes/single-node-to-multi-node-architecture-guide.md](./notes/single-node-to-multi-node-architecture-guide.md) | [docs/multi-node-architecture.html](./docs/multi-node-architecture.html) |
