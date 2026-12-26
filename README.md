# agent-infra-from-scratch

一个**从零构建生产级 Agent Infrastructure（Agent 运行时基础设施）**的工程化学习与源码实践仓库。

本项目不依赖黑盒封装的 Agent 框架，而是对照 [Mastra](https://github.com/mastra-ai/mastra) 等现代运行时源码的核心机制，使用原生 TypeScript、Node.js HTTP/SSE、Zod 与 PostgreSQL 16，按模块渐进搭建一套**可控、可流式观测、可崩溃恢复、可人工审批、沙箱隔离、多轮记忆与多租户治理**的 Agent Runtime，并配套完整的架构白板图、交互式源码流程图与真实故障注入验收测试。

---

## 核心特性（当前已完成：模块 1–8 完整生产级多租户 Agent Infrastructure）

截至目前，模块 1 至模块 8 已形成一套完整、抗崩溃、可水平扩展、支持多租户治理与公平调度的生产级 Agent Runtime（同时兼容 `MODE=single` 单机基线与 `MODE=api` + `MODE=worker` 分布式集群模式）：

- **确定性受控执行循环（模块 1，`@agent-infra/core`）**：严格隔离不可信数据面（`messages[]`）与可信控制面（`LoopState`），内置步数上限、真实 Token 预算硬停、按键排序指纹（`stableStringify`）重复调用熔断、工具契约防火墙（Nullish 归一化 + Zod 校验 + `FGADeniedError` / `AbortSignal` 三态分流 + 序列化防爆）与日志行号防幻觉证据门禁。
- **异步 Run API 与无间隙 SSE 进度流（模块 2，`@agent-infra/api`）**：基于原生 `node:http` 实现 `202 Accepted` 异步提交、7 态有限状态机（`queued` / `running` / `waiting_approval` / `cancelling` / `completed` / `failed` / `cancelled`）、Write-Ahead 单调递增序号（`seq`）事件账本、支持 `Last-Event-ID` / `?afterSeq=` 断线续传（单机 `liveBuffer` 与分布式 Cursor Drain Pump）与全链路协作式取消。
- **PostgreSQL 16 持久执行与副作用幂等（模块 3）**：采用真正 $O(N)$ 增量写入的 16 表 Schema，结合短事务 + 父表 `SELECT ... FOR UPDATE` 并发发号 + **Post-Commit Broadcast**（杜绝回滚幻影事件）、三分类可中断退避重试（`retryable` / `non_retryable` / `unknown_outcome` + `sleepWithAbort`）、步骤级增量 Checkpoint 断点续跑，以及事务型 `UNIQUE(idempotency_key)` + 非事务型外部工单双模式幂等（`Idempotency-Key` 透传与 `in_progress` 意图 + 只读 `GET` 对账）。
- **分布式调度、Fencing 防脑裂与自动故障转移（模块 4）**：支持无状态多 API 进程 + 独立多 Worker 进程池，通过单时钟源 `clock_timestamp()`、`FOR UPDATE SKIP LOCKED` 并发抢单、`unnest` 批量心跳续租 + 本地 TTL 死线、`fencing_token` 全路径围栏（`FOR UPDATE` / `FOR SHARE` + `LeaseLostError` 静默退场）、独占 `pg.Client` `LISTEN/NOTIFY` 自动重连门铃总线、无 Sticky Session 跨节点 SSE 游标排空泵、Reaper 毒丸/孤儿回收及 `SIGTERM` 优雅停机。
- **Human-in-the-Loop（HITL）人工审批挂起与跨节点恢复（模块 5）**：高危工具声明 `requiresApproval` 后在执行前挂起并迁入 `waiting_approval`，释放 Worker 槽位零空占；通过审批单（`run_approvals`）支持幂等 `approved` / `rejected` 决策（`decision_idempotency_key`）、超时自动收敛（`approvalTimeoutMs` + Reaper）与批准后跨任意 Worker 无损恢复执行。
- **跨平台 OS 子进程树沙箱与安全隔离层（模块 6）**：提供可插拔 `ToolSandboxBackend` 契约与默认 `ProcessSandboxBackend`（Node 22 `--permission` 运行时防护 + 按需 `--allow-fs-read/write` / `--allow-child-process`），实现宿主机敏感环境变量剥离、路径穿越/符号链接逃逸与 sticky 违规拦截、`maxOutputBytes` 输出防爆、非合作死循环与孙进程树的超时/取消/失租 OS 级物理强杀，以及受围栏保护的 `sandbox_executions` 脱敏审计持久化。
- **多轮会话（Thread）、双轨上下文压缩与长期记忆（模块 7）**：提供 `Thread` / `ThreadTurn` 串行互斥与崩溃自愈、历史工具结果本地头尾裁剪 + 软硬双水位同步/后台异步 LLM 上下文压缩（Single-Flight 合流、水位锚点复用与崩溃恢复前缀一致）、可插拔混合向量+全文（`tsvector` GIN + 余弦相似度）长期记忆召回与 `(tenant_id, resource_id, idempotency_key)` 幂等去重，以及全链路脱敏 SSE 事件与围栏保护。
- **多租户隔离、离线 AuthN/RBAC（FGA）与公平调度（模块 8）**：全链路 `tenant_id` 物理与逻辑隔离（跨租户 12 类接口统一 `404` 零泄露）、零外部依赖离线双凭证认证（SHA-256 API Key + 原生 HS256 JWT + `timingSafeEqual`）、5 角色 13 权限 RBAC 矩阵、声明式细粒度工具策略引擎（Default-Deny / Explicit-Deny-Overrides / `require_approval` / ABAC 参数条件 + HITL 恢复二次 FGA 重检 + 受围栏 `authz_audit_logs`）、单事务租户锁原子准入配额，以及防饿死加权公平调度（独立 `PgScheduler`：并发硬上限、权重公平份额、等待老化防饿死与槽位释放 `pg_notify('run_available')` 秒级唤醒）。

---

## 整体架构概览

![agent-infra-from-scratch Overall Architecture (Modules 1–8)](./docs/assets/overall-architecture.svg)

> 浏览器打开交互式全景图（支持按安全、调度、执行、记忆、数据库视角一键高亮与节点详情检查）：[docs/overall-architecture.html](./docs/overall-architecture.html)（历史模块 1–3 单机基线白板图保留于 [overall-architecture.jpg](./docs/assets/overall-architecture.jpg)）。

> **架构边界速览（模块 1–8 当前全貌）**：
> - **接入与治理层（`MODE=single` / `MODE=api`）**：原生 `node:http` 提供 27 条 HTTP/SSE 路由（`server.ts` / `thread-memory-routes.ts` / `tenant-auth-routes.ts` / `sse.ts`），前置离线双凭证 AuthN（API Key / HS256 JWT）、5 角色 RBAC、跨租户隔离守卫与单事务租户准入配额校验。
> - **执行与安全边界（`MODE=single` / `MODE=worker`）**：7 态任务生命周期由 `RunManager`（单机）或 `DistributedRunManager` + `WorkerRuntime` / `WorkerExecutor`（分布式）驱动；`packages/core` 串联上下文压缩（`context-manager.ts`）、FGA 工具策略闸门（`authorization.ts`）、HITL 审批挂起、OS 子进程树沙箱（`process-sandbox.ts`）、三分类可中断重试（`retry.ts`）与外部写双模式幂等（`idempotency.ts`）。
> - **PostgreSQL 16 持久化账本（`:5432`，16 表 $O(N)$ Schema）**：
>   - 核心执行与幂等（6 表）：`runs`、`run_events`、`run_messages`、`checkpoints`、`action_drafts`、`side_effects`
>   - 审批与沙箱审计（2 表）：`run_approvals`、`sandbox_executions`
>   - 会话与长期记忆（4 表）：`threads`、`thread_turns`、`memory_items`、`run_compactions`
>   - 多租户与权限治理（4 表）：`tenants`、`tenant_api_keys`、`tool_policies`、`authz_audit_logs`

---

## 模块演进路线与进度

| 模块 | 主题 | 状态 | 核心交付与能力 | 配套笔记与可视化 |
| :--- | :--- | :---: | :--- | :--- |
| **模块 1** | 执行循环与工具契约 | ✅ 已完成 | 数据面/控制面隔离、5 道安全护栏、`ScriptedMockModel`、核心单测 | [设计笔记](./docs/module-01-execution-loop.md) · [Mastra 源码图](./docs/module-01-mastra-source-map.html) |
| **模块 2** | 异步 Run API 与进度流 | ✅ 已完成 | 原生 HTTP 路由、状态机、Write-Ahead 事件日志、SSE 无间隙续传与取消 | [设计笔记](./docs/module-02-async-run-sse.md) · [架构白板](./docs/module-02-principles.html) · [Mastra 源码图](./docs/module-02-mastra-source-map.html) |
| **模块 3** | 持久执行与副作用幂等 | ✅ 已完成 | PostgreSQL 16 $O(N)$ Schema、短事务并发锁、三分类可中断重试、Checkpoint 恢复、`SIGKILL` 事务去重与外部工单对账 | [设计笔记](./docs/module-03-durable-execution-idempotency.md) · [架构白板](./docs/module-03-principles.html) · [Mastra 源码图](./docs/module-03-mastra-source-map.html) |
| **模块 4** | 分布式调度与故障转移 | ✅ 已完成 | 三模式（`single`/`api`/`worker` + Fail-Fast）、`FOR UPDATE SKIP LOCKED` 抢单、批量心跳 + 本地死线、`fencing_token` 围栏、独占 `pg.Client` `LISTEN/NOTIFY`、跨节点 SSE 排空泵、Reaper 与 `SIGTERM` 优雅停机 | [设计笔记](./docs/module-04-distributed-scheduling-failover.md) · [架构白板](./docs/module-04-principles.html) · [Mastra 白板](./docs/module-04-mastra-whiteboard.html) · [Mastra 源码图](./docs/module-04-mastra-source-map.html) |
| **模块 5** | HITL 人工审批与恢复 | ✅ 已完成 | 7 态状态机（`waiting_approval`）、`run_approvals` 表与超时 Reaper、幂等审批决策、挂起释放槽位与批准后跨 Worker 断点续跑 | [设计笔记](./docs/module-05-hitl-approval-resume.md) · [交互架构图](./docs/module-05-principles.html) |
| **模块 6** | 工具沙箱与进程隔离 | ✅ 已完成 | 可插拔 `ToolSandboxBackend`、Node `--permission` 子进程树沙箱、环境变量剥离、路径穿越/输出防爆、跨平台物理强杀与围栏化 `sandbox_executions` 审计 | [设计笔记](./docs/module-06-tool-sandbox-isolation.md) · [交互架构图](./docs/module-06-principles.html) · [任务记录](./TASKS-module-06.md) |
| **模块 7** | Thread、上下文压缩与长期记忆 | ✅ 已完成 | `Thread`/`ThreadTurn` 串行互斥与自愈、本地裁剪 + 同步/异步双轨 LLM 水位压缩、混合向量/全文长期记忆召回与围栏化沉淀 | [设计笔记](./docs/module-07-thread-compaction-memory.md) · [交互架构图](./docs/module-07-principles.html) · [任务记录](./TASKS-module-07.md) |
| **模块 8** | 多租户隔离、AuthN/RBAC（FGA）与公平调度 | ✅ 已完成 | 16 表 `tenant_id` 全链路隔离、离线 API Key + HS256 JWT、5 角色 RBAC、声明式 FGA/ABAC 策略与 HITL 恢复重检、原子配额与独立 `PgScheduler` 防饿死公平调度 | [设计笔记](./docs/module-08-multi-tenant-authz-fair-scheduling.md) · [交互架构图](./docs/module-08-principles.html) · [PRD.md](./PRD.md) · [TASKS.md](./TASKS.md) |

> **单机到多机阶段性复盘**：可查阅 [模块 1–3 单机总览（OS / 进程 / 线程 / 协程与前后端全链路）](./notes/modules-01-03-single-node-overview.md)、[单机到多机分布式演进指南](./notes/single-node-to-multi-node-architecture-guide.md) 与交互式流程图 [single-node-os-runtime-flow.html](./docs/single-node-os-runtime-flow.html)。

---

## 目录结构

```text
agent-infra-from-scratch/
├── package.json                                  # npm workspaces 根配置与脚本（dev / test / typecheck / verify）
├── docker-compose.yml                            # 本地 PostgreSQL 16 (postgres:16-alpine) 编排
├── tsconfig.base.json / tsconfig.json            # 严格 TypeScript 配置（含 noUnusedLocals / noUnusedParameters）
├── vitest.config.ts                              # Vitest 测试配置
├── AGENTS.md / REVIEW.md / PRD.md / TASKS.md     # 工程门禁规则、审查标准、模块 8 PRD 与任务账本
├── scripts/
│   ├── verify.mjs                                # 跨平台统一门禁（文件行数 <=1000、typecheck、临时库全量测试、smoke-run）
│   └── smoke-run.mjs                             # 真实 HTTP/SSE 端到端冒烟验证脚本
├── packages/
│   └── core/src/                                 # @agent-infra/core：纯核心执行引擎（12 个源码模块 + 12 个测试文件）
│       ├── types.ts                              # 模型、工具、预算、LoopState、审批、沙箱、记忆与鉴权契约
│       ├── loop.ts                               # 受控执行循环、护栏、FGA 闸门、HITL 挂起恢复、沙箱与压缩集成
│       ├── tool.ts                               # 工具契约防火墙（Nullish 归一化、Zod 校验、三态异常分流）
│       ├── stable-json.ts                        # 按键排序稳定序列化（重复调用指纹与幂等键基石）
│       ├── retry.ts                              # 错误三分类、sleepWithAbort 与有界退避重试
│       ├── idempotency.ts                        # 确定性幂等键派生与外部写工具双模式幂等闸门
│       ├── authorization.ts                      # 声明式 FGA/ABAC 策略引擎（Default-Deny / Explicit-Deny / 原型污染防护）
│       ├── sandbox.ts                            # ToolSandboxBackend 契约与 defineSandboxedTool
│       ├── process-sandbox.ts                    # 跨平台 OS 子进程树沙箱（Node --permission、env 剥离、强杀与清理）
│       ├── sandbox-child-runner.mjs              # 沙箱子进程隔离加载器与受控 fs/IPC 桥
│       ├── context-manager.ts                    # 原子分组、工具裁剪、同步/异步双轨 LLM 水位压缩协调器
│       ├── memory.ts                             # 长期记忆契约、DeterministicHashEmbeddingProvider 与余弦相似度
│       └── mock-model.ts                         # 确定性脚本化 Mock 模型（供验收与故障注入）
├── apps/
│   └── api/src/                                  # @agent-infra/api：HTTP/SSE 服务、16 表 PG 持久层与分布式集群
│       ├── main.ts                               # 三模式启动入口（MODE=single|api|worker，Fail-Fast 校验与优雅停机）
│       ├── server.ts                             # 原生 node:http 路由分发、AuthN 守卫、Run/Approval/SSE/Sandbox 路由
│       ├── thread-memory-routes.ts               # Thread 与 Memory HTTP 路由（含零孤儿互斥绑定与租户隔离）
│       ├── tenant-auth-routes.ts                 # 租户、配额、API Key、FGA 策略与 Authz 审计 10 条治理路由
│       ├── sse.ts                                # 单机 liveBuffer SSE 与分布式 Cursor Drain Pump 游标排空泵
│       ├── state-machine.ts                      # 7 态状态机合法迁移表与终态不可变守卫
│       ├── loop-events.ts                        # LoopProgressEvent -> RunEventType 穷尽脱敏事件映射
│       ├── auth.ts                               # 离线双凭证认证（SHA-256 API Key + HS256 JWT）与 5 角色 RBAC 矩阵
│       ├── fair-scheduling.ts                    # 租户配额默认值、有效调度评分算法（老化+公平份额）与准入错误类
│       ├── run-store.ts / run-manager.ts         # RunStore 契约/内存实现与单机公平调度/FGA/HITL/沙箱/记忆编排器
│       ├── approvals.ts / sandbox-audit.ts       # 审批与沙箱审计存储接口及内存实现
│       ├── thread-store.ts / memory-store.ts     # Thread 与 Memory 存储接口及内存实现
│       ├── tenant-store.ts / authz-audit.ts      # 租户/密钥/策略与鉴权审计存储接口及内存实现
│       ├── context-assembly.ts                   # 多轮上下文、滚动摘要与长期记忆跨租户隔离拼装器
│       ├── distributed/
│       │   ├── fencing.ts                        # RunFence、non_retryable LeaseLostError 与判定守卫
│       │   ├── event-bus.ts                      # ClusterEventBus、独占 pg.Client PgListenEventBus 与内存总线
│       │   ├── distributed-run-manager.ts        # 无状态 API 控制器（原子准入写库发门铃 + 租户隔离取消/审批）
│       │   ├── worker-runtime.ts                 # Worker 公平抢单循环、批量心跳 + 本地死线、Reaper 与优雅停机
│       │   └── worker-executor.ts                # Worker 单 Run 围栏执行器（FGA、HITL、沙箱、压缩与记忆沉淀）
│       ├── db/
│       │   ├── schema.ts                         # PostgreSQL 16 表幂等升级 DDL 与 truncateAllTables
│       │   ├── pg-scheduler.ts                   # 独立 PG 公平调度器（租户锁、并发上限、老化评分、续租与 Reaper）
│       │   ├── pg-run-store.ts                   # PgRunStore（短事务发号、原子准入配额、Checkpoint 与围栏状态迁移）
│       │   ├── pg-approval-store.ts              # 审批单原子挂起/决策/超时事务模块
│       │   ├── pg-side-effects.ts                # PgActionDraftStore、PgSideEffectStore 与共享 withFencedChildTransaction
│       │   ├── pg-sandbox-audit-store.ts         # 围栏化沙箱执行审计 PG 存储
│       │   ├── pg-thread-store.ts                # 围栏化 Thread/ThreadTurn/RunCompaction PG 存储与 CAS 摘要推进
│       │   ├── pg-memory-store.ts                # 混合全文+向量检索与租户级幂等去重 PG 记忆存储
│       │   ├── pg-tenant-store.ts                # 租户、API Key 哈希吊销与 FGA 策略 PG 存储
│       │   └── pg-authz-audit-store.ts           # 围栏化鉴权与工具裁决审计 PG 存储
│       ├── tools/
│       │   └── durable-tools.ts                  # 事务型草稿工具与非事务型外部工单工具封装
│       └── test-helpers/
│           ├── sigkill-worker.ts                 # 单机 SIGKILL 故障注入脚手架
│           └── distributed-worker-proc.ts        # 分布式多进程 SIGKILL/SIGTERM 真实 Worker 脚手架
├── docs/                                         # 分模块设计笔记、Excalidraw 白板图与 SVG 源码流程图
└── notes/                                        # 跨模块架构总览、OS 运行时机制与单机到多机指南
```

---

## 快速开始

### 1. 环境要求与依赖安装

- **Node.js**：推荐 `v22.13+`（项目使用 ESM `type: "module"`、`@types/node@^22.10.0` 及稳定版 `--permission` 沙箱权限模型）
- **npm**：自带 workspaces 支持
- **Docker**（可选）：运行 PostgreSQL 16 持久模式、分布式模式与全量 `verify` 门禁时必需

```bash
npm install
```

### 2. 启动本地服务（单机、分布式与多租户鉴权模式）

`apps/api/src/main.ts` 通过 `MODE=single | api | worker` 支持三种运行模式（`MODE=api` / `MODE=worker` 缺失 `DATABASE_URL` 时立即 Fail-Fast 抛错，绝不静默降级）：

**模式 A：单机纯内存模式（`MODE=single`，无需数据库，开箱即用）**

```bash
# 默认监听 http://127.0.0.1:3000，AUTH_MODE=disabled，每步模拟延迟 1200ms
npm run dev

# 开启沙箱演示工具并自定义端口与并发上限
PORT=3099 DEMO_SANDBOX=1 SINGLE_MAX_CONCURRENCY=4 npm run dev
```

**模式 B：单机 PostgreSQL 16 持久恢复模式（`MODE=single` + `DATABASE_URL`）**

```bash
# 1. 启动本地 PostgreSQL 16 容器
docker compose up -d

# 2. 传入 DATABASE_URL 启动单机 16 表持久模式（自动建表 + 重启自动恢复未完成 Run）
DATABASE_URL=postgresql://agent_infra:agent_infra_dev@127.0.0.1:5432/agent_infra npm run dev
```

**模式 C：分布式无状态 API + 多 Worker 进程池模式（`MODE=api` + `MODE=worker`）**

```bash
# 1. 启动本地 PostgreSQL 16 容器
docker compose up -d

# 2. 终端 1 & 2：拉起多个对等无状态 API 实例（可跨节点提交 / SSE / 取消 / 治理）
DATABASE_URL=postgresql://agent_infra:agent_infra_dev@127.0.0.1:5432/agent_infra PORT=3001 npm run dev:api
DATABASE_URL=postgresql://agent_infra:agent_infra_dev@127.0.0.1:5432/agent_infra PORT=3002 npm run dev:api

# 3. 终端 3 & 4：拉起多个无状态 Worker 进程（公平抢单、围栏执行与自动故障转移）
DATABASE_URL=postgresql://agent_infra:agent_infra_dev@127.0.0.1:5432/agent_infra npm run dev:worker
DATABASE_URL=postgresql://agent_infra:agent_infra_dev@127.0.0.1:5432/agent_infra npm run dev:worker
```

**开启多租户强鉴权模式（`AUTH_MODE=required`）**

```bash
# single / api 模式下 AUTH_MODE=required 强制要求 >=16 字符的 AUTH_JWT_SECRET，同时启用租户准入配额与 FGA 策略引擎
AUTH_MODE=required \
AUTH_JWT_SECRET=replace-with-at-least-16-char-secret \
DATABASE_URL=postgresql://agent_infra:agent_infra_dev@127.0.0.1:5432/agent_infra \
npm run dev
```

**环境变量说明**

| 变量名 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `MODE` | `single` | 运行模式：`single`（单进程）、`api`（无状态 HTTP/SSE 网关）、`worker`（独立调度执行器）；`api`/`worker` 强制要求 `DATABASE_URL` |
| `HOST` / `PORT` | `127.0.0.1` / `3000` | HTTP 服务监听地址与端口（`single` / `api` 模式生效） |
| `DATABASE_URL` | 未设置（`single` 走内存模式） | PostgreSQL 16 连接串；`single` 下启用 16 表持久模式，`api` / `worker` 下必填 |
| `TEST_DATABASE_URL` | `postgresql://agent_infra:agent_infra_dev@127.0.0.1:5432/agent_infra` | 覆盖 `verify` 与 PG 集成测试使用的数据库连接串（优先 `TEST_DATABASE_URL` → `DATABASE_URL`） |
| `AUTH_MODE` | `disabled` | `disabled`（默认单租户 `default` + `platform_admin` 兼容基线）或 `required`（强制 API Key / HS256 JWT、RBAC、FGA 与准入配额） |
| `AUTH_JWT_SECRET` | 未设置 | HS256 JWT 验签密钥；`single`/`api` 在 `AUTH_MODE=required` 下必填且长度 `>= 16` |
| `DEMO_STEP_DELAY_MS` | `1200` | 演示模型与工具每步模拟耗时（毫秒） |
| `DEMO_SANDBOX` | 未启用（`1` 启用） | 设为 `1` 时演示工具 `read_logs` 运行在 `ProcessSandboxBackend` 隔离进程中 |
| `APPROVAL_TIMEOUT_MS` | 未设置 | 默认 HITL 人工审批超时时间（毫秒） |
| `SINGLE_MAX_CONCURRENCY` | 未限制 | `MODE=single` 下的全局并发槽位上限（启用单机公平调度队列） |
| `FAIR_SCHEDULING_AGING_INTERVAL_MS` | `5000` | 公平调度等待老化每 +1 分的间隔毫秒数 |
| `FAIR_SCHEDULING_MAX_AGING_BOOST` | `20` | 等待老化最大加分上限（正整数） |
| `FAIR_SCHEDULING_PENALTY` | `2` | 租户每单位 `activeInFlight / schedulingWeight` 的公平份额扣分权重（非负整数） |
| `WORKER_ID` | 自动生成 | `MODE=worker` 进程唯一标识 |
| `WORKER_MAX_CONCURRENCY` | `4` | 单个 Worker 进程最大并发执行槽位数 |
| `WORKER_LEASE_MS` | `15000` | Worker 任务租约时长（毫秒） |
| `WORKER_REAPER_INTERVAL_MS` | `5000` | Reaper 扫描过期租约与超时审批单的周期（毫秒） |
| `WORKER_GRACEFUL_SHUTDOWN_MS` | `10000` | `SIGTERM`/`SIGINT` 优雅停机等待在途任务收尾的最大时长（毫秒） |
| `SSE_FALLBACK_POLL_MS` | `2000` | `MODE=api` 分布式 SSE 游标排空泵兜底轮询周期（毫秒） |
| `EXTERNAL_TICKET_BASE_URL` | 未设置 | 可选：配置后为 Worker 挂载非事务外部工单幂等演示工具 |

### 3. HTTP / SSE 路由一览（共 27 条）与 `curl` 联调示例

#### Run、SSE、审批与审计路由（9 条）

| 路由 | 返回状态码 | 说明 |
| :--- | :---: | :--- |
| `POST /runs` | `202 Accepted` | 异步提交 Run（支持 `priority`、`budget`、`approvalTimeoutMs`），遇配额/停用返回 `403`/`429` |
| `GET /runs/:id` | `200 OK` | 查询 `RunRecord` 最新状态快照（按租户隔离，跨租户返回 `404`） |
| `GET /runs/:id/events` | `200 OK` (`text/event-stream`) | 订阅实时 SSE 进度流，支持 `Last-Event-ID` 请求头或 `?afterSeq=N` 断线续传 |
| `POST /runs/:id/cancel` | `200 OK` | 幂等取消任务（`queued`/`waiting_approval` 直达 `cancelled`，`running` 穿透 `AbortSignal`） |
| `GET /runs/:id/approvals` | `200 OK` | 查询指定 Run 的全部 HITL 人工审批记录 |
| `GET /runs/:id/sandbox-executions` | `200 OK` | 查询指定 Run 的脱敏沙箱执行审计记录 |
| `GET /runs/:id/authz-audits` | `200 OK` | 查询指定 Run 的脱敏 FGA/鉴权裁决审计记录 |
| `GET /approvals/:approvalId` | `200 OK` | 查询单个审批单详情（按租户隔离） |
| `POST /approvals/:approvalId/decision` | `200 OK` / `409 Conflict` | 提交 `approved` / `rejected` 人工审批决策（支持幂等键与防冒名 `decidedBy`） |

#### 多轮会话（Thread）与长期记忆（Memory）路由（9 条）

| 路由 | 返回状态码 | 说明 |
| :--- | :---: | :--- |
| `POST /threads` | `201 Created` | 在当前租户下创建多轮会话容器 `Thread` |
| `GET /threads/:threadId` | `200 OK` | 查询 `Thread` 状态、轮次数与滚动摘要状态 |
| `GET /threads/:threadId/runs` | `200 OK` | 按 `turnSeq` 列出该会话下所有历史轮次 |
| `POST /threads/:threadId/runs` | `202 Accepted` / `409 Conflict` | 在 `Thread` 上串行互斥提交新一轮 Run（活跃冲突或已归档返回 `409`） |
| `POST /threads/:threadId/archive` | `200 OK` / `409 Conflict` | 归档 `Thread`（无活跃 Run 时生效，自动自愈已终态残留引用） |
| `POST /memories` | `201 Created` | 写入长期记忆（支持 `(tenant_id, resource_id, idempotency_key)` 幂等去重与 `expiresAt`） |
| `POST /memories/search` | `200 OK` | 按当前租户 + `resourceId` 混合向量与全文检索长期记忆 |
| `GET /memories` | `200 OK` | 按 `resourceId` 列出长期记忆（支持 `threadId`、`includeExpired`、`limit<=200`） |
| `DELETE /memories/:memoryId` | `200 OK` | 删除当前租户下指定记忆条目 |

#### 多租户、API Key 与 FGA 工具策略治理路由（9 条）

| 路由 | 返回状态码 | 说明 |
| :--- | :---: | :--- |
| `POST /tenants` | `201 Created` / `409 Conflict` | 注册新租户及初始配额/权重配置（仅 `platform_admin`） |
| `GET /tenants/:tenantId` | `200 OK` | 查询租户状态与配额配置 |
| `PUT /tenants/:tenantId/quota` | `200 OK` | 热更新租户配额、调度权重或 `active`/`suspended` 状态（仅 `platform_admin`） |
| `POST /tenants/:tenantId/api-keys` | `201 Created` | 为租户签发 API Key（明文仅返回一次，库内只存 SHA-256 哈希） |
| `GET /tenants/:tenantId/api-keys` | `200 OK` | 列出租户 API Key 元数据（不含明文与哈希） |
| `POST /tenants/:tenantId/api-keys/:keyId/revoke` | `200 OK` | 实时吊销指定 API Key（跨节点立即生效） |
| `POST /tenants/:tenantId/policies` | `201 Created` | 为租户创建声明式 FGA/ABAC 工具策略（`allow` / `deny` / `require_approval`） |
| `GET /tenants/:tenantId/policies` | `200 OK` | 按 `priority DESC, policyId ASC` 列出租户工具策略 |
| `DELETE /tenants/:tenantId/policies/:policyId` | `200 OK` | 删除指定工具策略 |

```bash
# 1. 异步提交一个诊断 Run（AUTH_MODE=required 时携带 X-API-Key 或 Authorization: Bearer <jwt>）
curl -i -X POST http://127.0.0.1:3000/runs \
  -H 'Content-Type: application/json' \
  -d '{"userPrompt":"排查 checkout 超时根因","priority":5}'

# 2. 订阅实时 SSE 进度流（将 <runId> 替换为上一步返回的 runId）
curl -N http://127.0.0.1:3000/runs/<runId>/events

# 3. 模拟断线续传（仅补发 seq > 2 的事件并无缝衔接实时流）
curl -N -H 'Last-Event-ID: 2' http://127.0.0.1:3000/runs/<runId>/events

# 4. 查询 Run 快照与审计记录
curl -s http://127.0.0.1:3000/runs/<runId>
curl -s http://127.0.0.1:3000/runs/<runId>/sandbox-executions
curl -s http://127.0.0.1:3000/runs/<runId>/authz-audits
```

---

## 门禁验证与自动化验收测试

### 一键全量门禁（Windows / macOS / Linux 跨平台统一命令）

`node scripts/verify.mjs` 依次执行：
1. **源码行数机械规则检查**：全部手写源码文件严格 `<= 1000` 行（当前 100 个文件全部通过）。
2. **严格类型检查**：`tsc --noEmit`（含 `noUnusedLocals` 与 `noUnusedParameters`）。
3. **临时隔离数据库全量测试**：自动创建唯一临时 PostgreSQL 16 数据库运行全部 **45 个测试文件 / 322 项测试**（`vitest run --no-file-parallelism`），结束后自动 `DROP DATABASE ... WITH (FORCE)`，支持多 worktree 并行运行。
4. **真实冒烟运行**：执行 `scripts/smoke-run.mjs` 启动服务走通提交 → SSE → 终态闭环后干净关闭。

```bash
docker compose up -d
npm run verify
# 等价于：node scripts/verify.mjs
```

如果本地暂未启动 PostgreSQL，也可以仅运行 `@agent-infra/core` 全部 12 个纯本地单测与沙箱套件：

```bash
npx vitest run packages/core/src
```

### 测试套件覆盖一览（45 文件 / 322 项测试）

| 模块范围 | 代表测试文件 | 覆盖重点 |
| :--- | :--- | :--- |
| **模块 1：执行循环与工具契约** | `packages/core/src/loop.test.ts` | 数据/控制面隔离、Zod 参数自修、重复调用熔断、Token 预算硬停、日志行号防幻觉门禁、三态异常分流 |
| **模块 2：异步 Run API 与 SSE** | `apps/api/src/run-api.test.ts`, `loop-events.test.ts` | 7 态状态机、`202` 提交、`Last-Event-ID` 续传、`liveBuffer` 防漏去重、心跳、取消与脱敏事件穷尽映射 |
| **模块 3：持久执行与副作用幂等** | `packages/core/src/retry-idempotency.test.ts`, `apps/api/src/durable-execution.pg.test.ts` | 并发发号零冲突、Post-Commit Broadcast、Checkpoint 续跑、429 重试取消、真实 `SIGKILL` 草稿去重与外部工单对账 |
| **模块 4：分布式调度与故障转移** | `apps/api/src/distributed-scheduling.pg.test.ts`, `distributed-scheduling-sse-reaper.pg.test.ts` | 三模式 Fail-Fast、`SKIP LOCKED` 抢单、真实 `SIGKILL` 转移、僵尸围栏拦截、双 API 跨节点 SSE/取消、Reaper 与 `SIGTERM` |
| **模块 5：HITL 人工审批** | `packages/core/src/approval.test.ts`, `apps/api/src/approval-schema.test.ts`, `in-memory-approval-store.test.ts`, `db/pg-approval-store.test.ts`, `hitl-single.test.ts`, `hitl-distributed-flow.pg.test.ts`, `hitl-distributed-faults.pg.test.ts` | 挂起释放槽位、幂等审批决策、并发决策/取消竞态、审批超时 Reaper、跨 Worker 批准恢复与围栏防重 |
| **模块 6：工具沙箱与安全隔离** | `packages/core/src/sandbox-contract.test.ts`, `process-sandbox.test.ts`, `process-sandbox-security.test.ts`, `sandbox-loop.test.ts`, `apps/api/src/sandbox-audit.pg.test.ts`, `sandbox-single.test.ts`, `sandbox-distributed.pg.test.ts`, `sandbox-main.test.ts` | `--permission` 防绕过、env 剥离、路径穿越/symlink/junction 拦截、输出防爆、死循环/孙进程树强杀、围栏化审计与 HITL 联动 |
| **模块 7：Thread、压缩与长期记忆** | `packages/core/src/memory.test.ts`, `context-manager.test.ts`, `async-compaction.test.ts`, `context-loop.test.ts`, `apps/api/src/context-assembly.test.ts`, `thread-store.pg.test.ts`, `memory-store.pg.test.ts`, `thread-memory-routes.test.ts`, `thread-memory-single.test.ts`, `thread-memory-distributed.pg.test.ts`, `thread-memory-main.test.ts` | 原子分组、工具裁剪、同步/异步双轨水位压缩（Single-Flight）、混合检索去重、Thread 串行互斥与 `SIGKILL` 自愈、围栏沉淀 |
| **模块 8：多租户、AuthN/FGA 与公平调度** | `packages/core/src/authorization.test.ts`, `apps/api/src/auth.test.ts`, `fair-scheduling.test.ts`, `schema-migration.pg.test.ts`, `tenant-authz-store.pg.test.ts`, `tenant-isolation-stores.pg.test.ts`, `fair-scheduling.pg.test.ts`, `fair-scheduling-single.test.ts`, `worker-authz-fencing.pg.test.ts`, `multi-tenant-http-single.test.ts`, `multi-tenant-distributed.pg.test.ts`, `multi-tenant-main.test.ts` | 12→16 表幂等迁移、离线 API Key + HS256 JWT、5 角色 RBAC、FGA 策略与 HITL 恢复重检、12 类跨租户 404 隔离、跨双 API 原子配额零穿透、噪声租户隔离/老化防饿死与 `SIGKILL` 并发不自锁 |

---

## 文档与交互式可视化索引

本仓库的 `docs/` 与 `notes/` 沉淀了前期核心机制的白板原理图、Mastra 源码交互式 SVG 流程图与工程复盘笔记（HTML 文件可直接在浏览器中打开，支持节点点击与键盘 `← / →` 步进高亮），根目录沉淀了当前工程规范与任务账本：

| 主题 | Markdown 文档 | 交互式可视化 HTML |
| :--- | :--- | :--- |
| **工程规范、PRD 与任务账本** | [AGENTS.md](./AGENTS.md) · [REVIEW.md](./REVIEW.md) · [PRD.md](./PRD.md) · [TASKS.md](./TASKS.md) | [docs/overall-architecture.html](./docs/overall-architecture.html) · [overall-architecture.svg](./docs/assets/overall-architecture.svg) |
| **模块 1：执行循环与工具契约** | [docs/module-01-execution-loop.md](./docs/module-01-execution-loop.md) · [notes/module-01-execution-loop.md](./notes/module-01-execution-loop.md) | [docs/module-01-mastra-source-map.html](./docs/module-01-mastra-source-map.html) |
| **模块 2：异步 Run API 与进度流** | [docs/module-02-async-run-sse.md](./docs/module-02-async-run-sse.md) | [docs/module-02-principles.html](./docs/module-02-principles.html) · [docs/module-02-mastra-source-map.html](./docs/module-02-mastra-source-map.html) |
| **模块 3：持久执行与副作用幂等** | [docs/module-03-durable-execution-idempotency.md](./docs/module-03-durable-execution-idempotency.md) | [docs/module-03-principles.html](./docs/module-03-principles.html) · [docs/module-03-mastra-source-map.html](./docs/module-03-mastra-source-map.html) |
| **模块 4：分布式调度与故障转移** | [docs/module-04-distributed-scheduling-failover.md](./docs/module-04-distributed-scheduling-failover.md) | [docs/module-04-principles.html](./docs/module-04-principles.html) · [docs/module-04-mastra-whiteboard.html](./docs/module-04-mastra-whiteboard.html) · [docs/module-04-mastra-source-map.html](./docs/module-04-mastra-source-map.html) · [docs/module-04-routing-patterns.html](./docs/module-04-routing-patterns.html) |
| **模块 5：HITL 人工审批与跨节点恢复** | [docs/module-05-hitl-approval-resume.md](./docs/module-05-hitl-approval-resume.md) | [docs/module-05-principles.html](./docs/module-05-principles.html) |
| **模块 6：工具沙箱与安全隔离层** | [docs/module-06-tool-sandbox-isolation.md](./docs/module-06-tool-sandbox-isolation.md) | [docs/module-06-principles.html](./docs/module-06-principles.html) |
| **模块 7：Thread、上下文压缩与长期记忆** | [docs/module-07-thread-compaction-memory.md](./docs/module-07-thread-compaction-memory.md) | [docs/module-07-principles.html](./docs/module-07-principles.html) |
| **模块 8：多租户隔离、AuthN/RBAC（FGA）与公平调度** | [docs/module-08-multi-tenant-authz-fair-scheduling.md](./docs/module-08-multi-tenant-authz-fair-scheduling.md) | [docs/module-08-principles.html](./docs/module-08-principles.html) |
| **单机 OS / 进程 / 线程 / 协程总览** | [notes/modules-01-03-single-node-overview.md](./notes/modules-01-03-single-node-overview.md) | [docs/single-node-os-runtime-flow.html](./docs/single-node-os-runtime-flow.html) · [docs/os-process-thread-coroutine.html](./docs/os-process-thread-coroutine.html) |
| **单机到多机分布式演进指南** | [notes/single-node-to-multi-node-architecture-guide.md](./notes/single-node-to-multi-node-architecture-guide.md) | [docs/multi-node-architecture.html](./docs/multi-node-architecture.html) |
