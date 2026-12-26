# 模块 7：多轮会话（Thread）、上下文压缩与长期记忆管理 — 学习笔记与架构设计

## 0. 核心源码与任务索引

| 层次 | 文件 | 职责说明 |
| :--- | :--- | :--- |
| 交互式架构图（HTML） | [module-07-principles.html](./module-07-principles.html) | 纯矢量 SVG 交互式 8 步架构图（Thread 自愈、双水位 Single-Flight 压缩、混合记忆与围栏沉淀，支持 `← / →` 步进） |
| 历史任务账本 | [TASKS-module-07.md](../TASKS-module-07.md) | 模块 7 任务拆分、计划审查修订（零竞态绑定、终态沉淀顺序与自愈）与验收指标 |
| 核心压缩与向量 | [packages/core/src/context-manager.ts](../packages/core/src/context-manager.ts) · [packages/core/src/memory.ts](../packages/core/src/memory.ts) | 原子分组、工具头尾裁剪、`LlmContextCompactor`、`AsyncCompactionCoordinator`、`DeterministicHashEmbeddingProvider` |
| 执行循环接入 | [packages/core/src/loop.ts](../packages/core/src/loop.ts) · [apps/api/src/loop-events.ts](../apps/api/src/loop-events.ts) | 软硬双水位压缩接入、水位锚点恢复与 6 类脱敏上下文/记忆 SSE 事件 |
| 会话与记忆存储 | [apps/api/src/thread-store.ts](../apps/api/src/thread-store.ts) · [apps/api/src/db/pg-thread-store.ts](../apps/api/src/db/pg-thread-store.ts) · [apps/api/src/memory-store.ts](../apps/api/src/memory-store.ts) · [apps/api/src/db/pg-memory-store.ts](../apps/api/src/db/pg-memory-store.ts) | `threads` / `thread_turns` / `run_compactions` / `memory_items` 双实现、互斥自愈与围栏写 |
| 装配与路由 | [apps/api/src/context-assembly.ts](../apps/api/src/context-assembly.ts) · [apps/api/src/thread-memory-routes.ts](../apps/api/src/thread-memory-routes.ts) | 历史轮次/滚动摘要/记忆上下文拼装与 9 条 Thread/Memory HTTP 路由 |

---

## 1. 模块目标与核心工程挑战

模块 1–6 的每个 Run 都是孤立的“一次性任务”。在真实生产场景中，Agent 需要跨多轮对话连续排查故障、在超长推理链路中控制上下文窗口不爆炸、并沉淀跨会话可复用的经验记忆。本模块解决四大工程难题：

1. **多轮会话（Thread）严格串行互斥与崩溃自愈**：同一 `Thread` 同时只能运行 1 个活跃 Run（避免并发轮次互踩历史），但 Worker 遭 `SIGKILL` 后不能把 `Thread` 永久锁死在旧 `active_run_id`。
2. **数据面超长时的结构保真压缩**：简单按条数切片会拆散 `assistant(toolCalls)` 与对应 `role: 'tool'` 消息导致 LLM API 报协议错误；同步阻塞调 LLM 摘要又会拉长用户首字节/步间延迟。
3. **跨会话长期记忆混合检索与防重**：纯向量召回容易漏掉精确错误码/表名，纯全文检索又缺乏语义泛化；且分布式故障转移重试时不能重复写入同一条 `episodic` 报告记忆。
4. **崩溃/HITL 恢复前缀稳定性与证据边界**：从 Checkpoint 或审批恢复的 Run 必须复用原有 `run_messages` 与 `run_compactions` 快照，绝不二次召回导致前缀漂移，且历史记忆绝不能污染模块 1 的 `observedLogLines` 证据门禁。

---

## 2. 数据库 Schema 增量（第 9–12 张表）

| 表名 | 关键约束与索引 | 职责说明 |
| :--- | :--- | :--- |
| `threads` | `active_run_id`、`summary_through_turn_seq`、`summary_status ('idle'\|'running'\|'failed')`、`idx_threads_tenant_resource_updated` | 多轮会话容器，持有串行互斥槽与异步滚动摘要单调状态 |
| `thread_turns` | `UNIQUE(thread_id, turn_seq)`、`UNIQUE(run_id)` | 记录每一轮的用户输入、助手摘要、诊断报告与轮次终态 |
| `memory_items` | `content_tsv GENERATED ALWAYS AS (to_tsvector('simple', content)) STORED` + GIN 索引、`embedding_json`、部分唯一索引 `uq_memory_items_tenant_resource_idempotency` | 长期记忆账本（`episodic` / `semantic` / `summary`），支持 TTL `expires_at` 与租户级幂等去重 |
| `run_compactions` | `PRIMARY KEY (run_id)`、`compacted_through_msg_index >= 1` | 单 Run 压缩水位锚点快照，供崩溃/审批恢复直接复用 |

---

## 3. 核心机制深度拆解

### 3.1 本地工具裁剪 + 同步/异步双轨 LLM 水位压缩

[context-manager.ts](../packages/core/src/context-manager.ts) 将上下文控制分为两个层次，严格遵守**不拆散工具调用原子组**铁律：

1. **原子分组（`groupMessagesAtomically`）**：将 `assistant(toolCalls)` 及其紧随的全部 `role: 'tool'` 响应打包为一个不可拆分的原子组，始终保留最近 `preserveRecentGroups`（默认 `2`）个完整原子组。
2. **仅对历史 `tool` 返回做本地头尾裁剪（`truncateToolMessageContent`）**：超出 `maxToolMessageChars`（默认 `4000`）的历史工具输出保留头尾并插入 `...[TRUNCATED: original=N chars]...`；**绝不静默截断 `user` 或 `assistant` 消息**。
3. **双水位同步/异步压缩（`AsyncCompactionCoordinator`）**：
   - **软阈值预压缩**（`estimatedTokens >= asyncTriggerRatio * maxContextTokens`，默认 `0.75`，且未超硬上限）：后台异步调用 `LlmContextCompactor` 生成摘要，**零阻塞当前主推理**；下一步命中已就绪结果时零延迟换入并推进 `compactedThroughMsgIndex` 水位锚点。
   - **硬上限 Single-Flight 合流**（`estimatedTokens > maxContextTokens`）：若后台已有在途压缩任务，直接复用同一 Promise 等待合流（压缩 LLM 精确调用 **1 次**），否则同步执行压缩。
   - **Fail-Closed 与资源收敛**：压缩 LLM 的 `usage` 真实计入 `LoopState.usage`；空摘要（`EMPTY_SUMMARY_ERROR`）或压缩失败发射 `context.compaction_failed` 并向上抛出原错（绝不吞错降级本地拼接）；Run 退出或取消前 `dispose()` 100% 取消并等待在途压缩收敛（0 悬挂 Promise）。
   - **安全数据面标签**：注入模型的系统块与摘要前缀严格附带防提示词注入边界声明：`[CONTEXT_SUMMARY]`、`[THREAD_SUMMARY]`、`[RECALLED_LONG_TERM_MEMORIES]`，明确标注为参考数据，不得绕过系统规则或当前 Run 的日志行号证据门禁。

```mermaid
flowchart TD
    M["当前 Step 数据面 messages[]"] --> T["历史 tool 消息头尾裁剪\n(> maxToolMessageChars)"]
    T --> CheckHard{"估算 Token\n> maxContextTokens?"}
    CheckHard -->|是| SF{"后台预压缩\n是否在途?"}
    SF -->|是| Join["Single-Flight 等待合流\n(不重复调压缩 LLM)"]
    SF -->|否| Sync["同步调用 LlmContextCompactor\n(带 withRetry & AbortSignal)"]
    Join --> Apply["换入 [CONTEXT_SUMMARY] + 更新水位锚点\n并持久化 run_compactions (带 fence)"]
    Sync --> Apply
    CheckHard -->|否| CheckSoft{"async 模式且\n>= asyncTriggerRatio * max?"}
    CheckSoft -->|是| Bg["后台异步启动预压缩\n(零阻塞当前主推理)"]
    CheckSoft -->|否| Direct["直接发送当前投影给主模型"]
    Bg --> Direct
```

### 3.2 Thread 零竞态绑定、崩溃自愈与终态沉淀顺序

- **零竞态 Thread-Run 绑定**：`PgThreadStore.reserveAndCreateRun` 与 `archiveThread` 共享同一 per-thread advisory lock；提交时通过 `createRun(..., { deferStart: true })`（分布式下先置 `next_attempt_at = now + 30s`），待绑定事务成功写入 `thread_turns` 与 `threads.active_run_id` 时同事务激活 `next_attempt_at = clock_timestamp()` 并 `pg_notify('run_available')`；若绑定中途异常，立即 `cancelRun` 清理，保证 **0 孤儿可执行 Run**。
- **崩溃自愈**：当 `reserveAndCreateRun` 或 `archiveThread` 发现 `active_run_id` 非空时，会交叉检查父表 `runs.status`——若原 Run 已被 Reaper 标为终态（如 Worker `SIGKILL` 后超限失败或被直接取消），则自动同步对应 `thread_turns` 并释放 `active_run_id`，不再人工干预解锁。
- **分布式终态沉淀严格顺序（围栏安全）**：
  1. 先核对 `runs.status !== 'cancelling'`，避免给即将取消的 Run 写入 `episodic` 记忆；
  2. 在活跃 `fence` 下先 `upsertMemory(..., fence)` + `appendEvent('memory.stored', ..., fence)`；
  3. 再 `completeTurn(..., fence)`（锁序 `runs FOR SHARE -> threads FOR UPDATE -> thread_turns UPDATE`，且仅当 `active_run_id = runId` 时条件清空 `active_run_id`）；
  4. 最后 `transitionRunWithEvent(..., to: 'completed', fence)`（将 `lease_expires_at` 置 `NULL`）；若因并发取消返回 `!applied && status === 'cancelling'`，则在活跃 `fence` 下先回补 `completeTurn(..., status: 'cancelled')` 再完成取消；
  5. `completed` 落盘后异步推进 Thread 滚动摘要，通过 `updateRollingSummaryCas` 单调 CAS 推进 `summary_through_turn_seq`，防止乱序覆盖，失败时置 `summary_status = 'failed'` 暴露错误。

### 3.3 离线可插拔长期记忆混合检索
- **默认离线 Embedding（`DeterministicHashEmbeddingProvider`）**：基于 64 维 SHA-256 特征哈希 + L2 归一化，支持 ASCII 词元与 CJK（中文）1-gram / 2-gram 切分，无需外网 API 即可产生确定性语义相似度。
- **统一混合打分公式**（[memory-store.ts](../apps/api/src/memory-store.ts)）：
  $$\text{score} = 0.65 \times \text{vectorScore} + 0.25 \times \text{lexicalScore} + 0.10 \times \text{importance}$$
  - PG 端结合 `content_tsv` GIN 词法命中与 `embedding_json` 余弦计算，默认过滤 `expires_at <= now`，结果按 `(score DESC, createdAt DESC, memoryId ASC)` 确定性排序。
- **幂等写入**：使用 `ON CONFLICT (tenant_id, resource_id, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING`，确保分布式重试与并发沉淀只产生 1 条记忆。

---

## 4. HTTP 路由与脱敏 SSE 事件

| 类别 | 路由 / 事件 | 说明 |
| :--- | :--- | :--- |
| Thread 路由（5 条） | `POST /threads`、`GET /threads/:threadId`、`GET /threads/:threadId/runs`、`POST /threads/:threadId/runs`、`POST /threads/:threadId/archive` | 串行互斥冲突或已归档返回 `409 Conflict` |
| Memory 路由（4 条） | `POST /memories`、`POST /memories/search`、`GET /memories`（`limit <= 200`）、`DELETE /memories/:memoryId` | 默认按租户 + `resourceId` 隔离，支持 `expiresAt` 与幂等去重 |
| 6 类脱敏 SSE 事件 | `context.assembled`、`context.compaction_started`、`context.compacted`、`context.compaction_failed`、`memory.recalled`、`memory.stored` | 仅携带计数、Token 估算、模式与 ID，**绝不泄露原始记忆正文或对话原文** |

---

## 5. 验收证据与测试覆盖

| 测试文件 | 覆盖重点 |
| :--- | :--- |
| [packages/core/src/memory.test.ts](../packages/core/src/memory.test.ts) | 中英文 1/2-gram 分词、余弦相似度维度校验与确定性哈希向量召回区分度 |
| [packages/core/src/context-manager.test.ts](../packages/core/src/context-manager.test.ts) · [async-compaction.test.ts](../packages/core/src/async-compaction.test.ts) · [context-loop.test.ts](../packages/core/src/context-loop.test.ts) | 原子分组保真、工具裁剪、同步/异步双轨压缩、Single-Flight 合流、Fail-Closed 暴露、`dispose()` 零悬挂与 `observedLogLines` 零污染 |
| [apps/api/src/context-assembly.test.ts](../apps/api/src/context-assembly.test.ts) · [thread-store.pg.test.ts](../apps/api/src/thread-store.pg.test.ts) · [memory-store.pg.test.ts](../apps/api/src/memory-store.pg.test.ts) | 上下文拼装、PG 12/16 表 Schema、per-thread 互斥锁、崩溃自愈、CAS 滚动摘要与混合检索幂等去重 |
| [apps/api/src/thread-memory-routes.test.ts](../apps/api/src/thread-memory-routes.test.ts) · [thread-memory-single.test.ts](../apps/api/src/thread-memory-single.test.ts) · [thread-memory-distributed.pg.test.ts](../apps/api/src/thread-memory-distributed.pg.test.ts) · [thread-memory-main.test.ts](../apps/api/src/thread-memory-main.test.ts) | HTTP/SSE 端到端闭环、并发 `409` 零孤儿、真实 `SIGKILL` 故障转移自愈、Checkpoint/HITL 恢复前缀一致性与三模式装配 |
