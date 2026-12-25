# PRD：模块 7 — 多轮会话（Thread）、上下文压缩与长期记忆管理（Multi-Turn Threads, Context Compaction & Long-Term Memory）

## 1. 背景与目标

当前 `agent-infra-from-scratch` 已完成模块 1–6（受控执行循环、异步 HTTP/SSE API、PostgreSQL 16 持久执行与副作用幂等、分布式多 Worker 调度与 Fencing 防脑裂、Human-in-the-Loop 人工审批挂起与恢复、跨平台 OS 子进程树工具沙箱），基线为 `4b0c7ba`（60 个源码文件均 `<= 1000` 行，22 个测试文件 **132 / 132** 通过，`node scripts/verify.mjs` 退出码 `0`）。

但截至模块 6，每一次 `POST /runs` 仍然是彼此孤立的“单次执行”，尚缺少生产级 Agent 运行时在多轮协作与长期知识复用上的四类关键能力（模块 2 笔记已明确预留 `Thread` 与多轮持久化概念）：
1. **缺少多轮会话容器（Thread）**：用户无法围绕同一故障工单或对话会话连续发起多轮 `Run`，也缺乏“同一会话串行互斥（防并发写乱历史）”与“会话归档”生命周期管理；
2. **上下文窗口无界膨胀风险**：多轮历史叠加长链路工具输出会导致发给模型的 `messages[]` 无限增长、触发上下文溢出或预算打穿；若粗暴切片截断，还会割裂 `assistant(toolCalls)` 与 `role: 'tool'` 的 `tool_call_id` 配对，破坏模型协议；
3. **缺少长期记忆存储与混合检索**：前序 Run/Thread 产出的排障结论与历史知识在 Run 结束后即消失，无法按 `resourceId` 跨会话语义+词法召回复用；
4. **崩溃恢复与分布式围栏边界未覆盖记忆层**：在多 Worker 故障转移或 HITL 审批恢复时，若未做好上下文快照一致性、记忆写入幂等键与 `fencing_token` 围栏保护，会出现上下文前缀漂移、僵尸 Worker 写脏记忆或重复记忆。

**本阶段目标**：在不破坏模块 1–6 既有架构与 **132 / 132** 验收基线、且**绝不触碰已达 995 行的 `apps/api/src/db/pg-run-store.ts`** 的前提下，为 `@agent-infra/core` 与 `@agent-infra/api`（单机与分布式三模式）补齐 **Thread 多轮会话 + 结构安全上下文压缩 + 可插拔长期记忆混合检索**：
- **可信数据面/控制面隔离的上下文管理（`@agent-infra/core`）**：按原子对话组（`assistant(toolCalls)` 与匹配 `tool` 消息永不拆散）管理上下文；**仅对超长历史工具返回做本地头尾裁剪**，**所有对话历史压缩与 Thread 滚动摘要均由 LLM 完成**（基于 `LanguageModel` 契约的 `LlmContextCompactor`，受三分类重试、Token 真实计账与 `AbortSignal` 保护），同时支持**同步兜底 + 异步后台预压缩**双模式（单 Run 内软阈值后台预热 + Single-Flight 合流 + 退出前取消收敛；跨 Run Thread 级后台异步滚动摘要 + 单调 CAS 防覆盖 + 无间隙历史兜底），配合**压缩水位锚点**避免重复调 LLM 并保住前缀缓存；压缩仅作用于模型数据面投影，绝不修改 `LoopState.observedLogLines` 或持久化账本 `run_messages`；
- **多轮会话容器（`Thread` & `ThreadTurn`）**：新增 `threads` / `thread_turns` 表与 `ThreadStore`（内存 + PG 16 双实现），支持跨 Run 历史继承、滚动摘要（$O(1)$ 有界加载）、同 Thread 串行互斥（并发提交返回 `409 Conflict`）及 `SIGKILL` 崩溃残留 `active_run_id` 自动自愈；
- **长期记忆与跨平台混合检索（`MemoryStore` + `EmbeddingProvider`）**：新增 `memory_items` 表、`InMemoryMemoryStore` / `PgMemoryStore` 与可插拔 `EmbeddingProvider`（内置零外网依赖确定性哈希向量器 `DeterministicHashEmbeddingProvider`），基于标准 PostgreSQL 16 实现「向量余弦相似度 + 原生 `tsvector` GIN 词法匹配 + 重要度」混合打分、`(resource_id, idempotency_key)` 幂等去重与过期过滤；
- **全链路观测、围栏保护与恢复一致性**：新增 6 类脱敏 SSE 事件（`context.assembled` / `context.compaction_started` / `context.compacted` / `context.compaction_failed` / `memory.recalled` / `memory.stored`）；Worker 侧轮次终态同步与记忆自动沉淀严格复用 `withFencedChildTransaction`；崩溃/HITL 恢复 Run 直接沿用 `run_messages` 与 `run_compactions` 快照，绝不二次召回造成上下文漂移。

### 核心可度量目标值
- **本地工具裁剪 + 同步/异步双轨 LLM 压缩 100% 保不变量**：仅对超过 `maxToolMessageChars` 的历史 `role: 'tool'` 返回做本地头尾裁剪，绝不对非工具消息做本地规则压缩；在软阈值 `[asyncTriggerRatio * maxContextTokens, maxContextTokens]` 区间内后台异步预压缩**零阻塞**当前主推理步骤，后续步骤命中已就绪异步摘要直接秒级换入；触及硬上限 `maxContextTokens` 时若后台任务在途则 **Single-Flight 合流复用**（绝不并发起重复 LLM 压缩），否则同步兜底压缩；压缩后估算 Token 收敛至预算内（或最小不可拆窗口），**0 处**孤立 `role: 'tool'` 消息或未配对 `toolCalls`；压缩 LLM 的真实 `usage` 准确计入 `LoopState.usage`，且水位锚点确保未再次超限时 **0 次**重复调用压缩 LLM；Run 退出前 100% 取消并收敛在途后台压缩（**0 悬挂 Promise / 0 越界写入**）；Thread 级异步滚动摘要不阻塞 `run.completed` 交付、通过 `summary_through_turn_seq` 单调 CAS 防并发覆盖且后台未完成时新 Run **0 历史轮次丢失**；LLM 压缩失败时严格 Fail-Closed 暴露并记录 `context.compaction_failed` / `summary_status='failed'`，绝不静默吞错或降级为本地规则拼接。
- **Thread 串行互斥与崩溃自愈**：同一 `active` Thread 并发提交 2 个 `POST /threads/:threadId/runs` 时，严格 **1 个 `202 Accepted`、1 个 `409 Conflict`**；向 `archived` Thread 提交返回 `409 Conflict`；当持锁 Worker 遭真实 `SIGKILL` 且 Run 被 Reaper 收敛终态后，Thread 自动自愈释放 `active_run_id` 并接受新一轮 Run。
- **混合召回与幂等去重**：`searchMemories` 对语义/词法相关记忆的排序严格高于无关记忆，过期记忆默认命中数为 `0`；相同 `(resourceId, idempotencyKey)` 并发或故障转移重试写入精确仅保留 **1 条** 记忆；失租僵尸 Worker（旧 `fencing_token`）写入 `thread_turns` 或 `memory_items` 100% 被拦截并抛出 `LeaseLostError`，脏写行数为 `0`。
- **恢复一致性**：从 Checkpoint / HITL 审批恢复的 Run 复用原 `run_messages` 上下文快照，**不会**因中途新写入的记忆而改变历史消息前缀。
- **零回归与三平台门禁**：模块 1–6 既有 **132 / 132** 项测试零回归，模块 7 验收测试（AC-1 ~ AC-6）全量通过，全部手写源码文件 `<= 1000` 行（不修改 `pg-run-store.ts`），Linux / macOS / Windows 三平台 `node scripts/verify.mjs` 退出码均为 `0`。

---

## 2. 范围界定

### 2.1 本期包含（In Scope）
1. **核心上下文压缩与向量契约（`@agent-infra/core`）**：
   - `packages/core/src/context-manager.ts`：原子对话组划分、Token 估算器、**本地超长工具返回裁剪**、压缩水位锚点（`CompactionState`）、`ContextCompactor` 契约、基于 `LanguageModel` 的 **`LlmContextCompactor`**，以及单 Run 内后台异步预压缩协调器 **`AsyncCompactionCoordinator`**（软阈值触发、Single-Flight 合流、退出前取消收敛）；
   - `packages/core/src/memory.ts`：`MemoryKind`、`RecalledMemory`、`EmbeddingProvider`、`DeterministicHashEmbeddingProvider`、`cosineSimilarity`；
   - `packages/core/src/types.ts`、`packages/core/src/loop.ts`、`apps/api/src/run-store.ts`、`apps/api/src/loop-events.ts`：新增 6 类 `LoopProgressEvent` / `RunEventType` 穷尽映射，并在 `runAgentLoop` 中集成 `priorMessages`、`recalledMemories`、`contextPolicy`（含 `compactionMode: 'sync' | 'async'`）、`contextCompactor` / `compactionModel`、`initialCompactionState`、`onCompaction` 与上下文/同步及异步压缩事件发射。
2. **PostgreSQL 12 表 Schema 与双模式存储（`@agent-infra/api`）**：
   - `apps/api/src/db/schema.ts`：新增 `threads`、`thread_turns`、`memory_items`、`run_compactions` 4 张表（共 12 表）及索引，更新 `truncateAllTables`；
   - `apps/api/src/thread-store.ts` & `apps/api/src/db/pg-thread-store.ts`：`ThreadStore` 契约、`InMemoryThreadStore` 与 `PgThreadStore`（串行互斥、崩溃自愈、滚动摘要、Run 压缩水位持久化、复用 `withFencedChildTransaction`）；
   - `apps/api/src/memory-store.ts` & `apps/api/src/db/pg-memory-store.ts`：`MemoryStore` 契约、`InMemoryMemoryStore` 与 `PgMemoryStore`（混合检索、`idempotency_key` 幂等去重、过期过滤、复用 `withFencedChildTransaction`）。
3. **跨模式上下文组装与终态沉淀（`@agent-infra/api`）**：
   - `apps/api/src/context-assembly.ts`：统一的 Run 前上下文组装（Thread 滚动摘要 + 最近轮次 + 长期记忆召回 + 恢复时加载 `run_compactions` 水位）与 Run 终态回写（更新 `thread_turns`、通过 `LlmContextCompactor` 刷新滚动摘要、按 `mem:${runId}:report` 幂等写入 `episodic` 记忆）；
   - 接入单机 `RunManager` 与分布式 `WorkerExecutor` / `WorkerRuntime`（严格保持恢复 Run 不重召回、分布式写全链路带 `fence`）。
4. **HTTP API 路由与 `main.ts` 三模式贯通（`@agent-infra/api`）**：
   - `apps/api/src/thread-memory-routes.ts` & `apps/api/src/server.ts`：新增 9 条 Thread & Memory HTTP 路由；
   - `apps/api/src/main.ts`：在 `single`、`api`、`worker` 三模式下贯通 `ThreadStore`、`MemoryStore` 与 `EmbeddingProvider` 装配与停机清理。
5. **全量单测与真实 PostgreSQL 16 分布式集成验收（AC-1 ~ AC-6）**。

### 2.2 本期不包含（Out of Scope）与演进边界说明
- **`pgvector` C 扩展硬依赖边界**：本仓库三平台 CI（Linux `postgres:16-alpine`、macOS Homebrew `postgresql@16`、Windows Chocolatey `postgresql16`）使用标准 PostgreSQL 16，未预装 `pgvector` 原生 C 扩展。因此本期 `PgMemoryStore` 采用**零扩展依赖的标准 PG 16 方案**（`embedding_json` 精确余弦相似度 + 原生 `tsvector` GIN 全文检索混合打分），保障三平台离线 100% 真跑；未来单 `resourceId` 记忆规模突破数万条且生产库已部署 `pgvector` 时，可直接基于已抽象的 `MemoryStore` 契约新增 `PgVectorMemoryStore`（`vector(N)` + HNSW 近似检索），上层执行循环、API 与 Worker 零改动。
- **不引入外部真实网络 API 硬依赖**：上下文压缩通过 `LlmContextCompactor` 严格基于 `LanguageModel` 接口调用模型（测试与离线 CI 使用 `ScriptedMockModel` / Demo `LanguageModel`，真实生产接入任意真实 LLM `LanguageModel` 零改动）；Embedding 默认内置 `DeterministicHashEmbeddingProvider`，外部向量 API 通过 `EmbeddingProvider` 接口按需注入。
- **不含多租户鉴权/RBAC 与前端聊天 UI**：`resourceId` 本期作为逻辑归属隔离键与查询边界使用，细粒度身份鉴权留待多租户安全模块。
- **硬性文件约束**：`apps/api/src/db/pg-run-store.ts` 已达 995 行，本期**严禁修改该文件**；所有 Thread / Memory 持久化全部放在独立 Store 文件中。

---

## 3. 核心设计规格

### 3.1 `@agent-infra/core` 精确契约定义

1. **长期记忆与向量契约**（`packages/core/src/memory.ts`）：
   ```ts
   export type MemoryKind = 'episodic' | 'semantic' | 'summary';

   export interface EmbeddingProvider {
     readonly name: string;
     readonly dimensions: number;
     embed(text: string): Promise<number[]>;
   }

   export interface RecalledMemory {
     memoryId: string;
     resourceId: string;
     threadId?: string;
     kind: MemoryKind;
     content: string;
     score: number;
     createdAt: string;
   }

   export function cosineSimilarity(a: readonly number[], b: readonly number[]): number;

   export class DeterministicHashEmbeddingProvider implements EmbeddingProvider {
     readonly name = 'deterministic-hash';
     readonly dimensions: number;
     constructor(dimensions?: number); // 正整数，默认 64
     embed(text: string): Promise<number[]>;
   }
   ```
   - `DeterministicHashEmbeddingProvider.embed(text)` 对输入做小写归一化，同时提取 ASCII 词元（`[a-z0-9_]+`）与 CJK 字符 1-gram / 2-gram，经稳定 FNV-1a / SHA-256 映射到 `dimensions` 维符号哈希桶并做 L2 单位化；空文本返回全 `0` 向量。
   - `cosineSimilarity(a, b)` 在维度不等时抛出明确错误；零向量返回 `0`，否则返回夹角余弦值并钳制在 `[-1, 1]`。

2. **上下文窗口策略、本地工具裁剪与 LLM 压缩契约**（`packages/core/src/context-manager.ts`）：
   ```ts
   export type CompactionMode = 'sync' | 'async';

   export interface ContextPolicy {
     /** 发送给模型的数据面最大估算 Token 硬上限（正整数） */
     maxContextTokens: number;
     /** 压缩模式：'async'（默认，软阈值后台异步预压缩 + 硬上限 Single-Flight 同步兜底）或 'sync'（仅超硬上限时同步压缩） */
     compactionMode?: CompactionMode;
     /** 异步预压缩触发比例，范围 (0, 1)，默认 0.75（估算 Token >= floor(maxContextTokens * ratio) 时后台启动） */
     asyncTriggerRatio?: number;
     /** 压缩时至少保留的最近完整原子对话组数量（正整数，默认 2） */
     preserveRecentGroups?: number;
     /** 单条历史 tool 消息在数据面投影中的最大字符数（正整数，默认 4000；仅此项在本地裁剪） */
     maxToolMessageChars?: number;
     /** LLM 摘要目标最大字符数约束（正整数，默认 1600） */
     maxSummaryChars?: number;
     /** 可选自定义 Token 估算函数；默认 Math.ceil(utf8Bytes / 4) + 4 */
     estimateTokens?: (message: Message) => number;
   }

   /** 压缩水位锚点：记录已经由 LLM 压缩过的历史边界与缓存摘要，避免每步重复调 LLM 并保住前缀缓存 */
   export interface CompactionState {
     /** 已压入 summary 的原始 messages 前缀下标上界（exclusive；不含首条 system 消息时 >= 1） */
     compactedThroughMsgIndex: number;
     /** LLM 生成的累计压缩摘要正文 */
     summary: string;
   }

   export interface ContextCompactionInput {
     droppedMessages: readonly Message[];
     existingSummary?: string;
     maxSummaryChars: number;
     abortSignal?: AbortSignal;
   }

   export interface ContextCompactionOutput {
     summary: string;
     /** 压缩过程调用 LLM 产生的真实 Token 消耗，计入 LoopState.usage */
     usage?: TokenUsage;
   }

   export interface ContextCompactor {
     compact(input: ContextCompactionInput): Promise<ContextCompactionOutput>;
   }

   export interface LlmContextCompactorOptions {
     model: LanguageModel;
     retryPolicy?: Partial<RetryPolicy>;
     systemPrompt?: string;
     onRetry?: (info: RetryScheduledInfo) => Promise<void> | void;
   }

   export class LlmContextCompactor implements ContextCompactor {
     constructor(options: LlmContextCompactorOptions);
     compact(input: ContextCompactionInput): Promise<ContextCompactionOutput>;
   }

   export interface PreparedContextResult {
     messages: Message[];
     compacted: boolean;
     compactionMode?: CompactionMode;
     compactionState?: CompactionState;
     compactionUsage?: TokenUsage;
     truncatedToolMessageCount: number;
     beforeMessageCount: number;
     afterMessageCount: number;
     beforeEstimatedTokens: number;
     afterEstimatedTokens: number;
     droppedGroupCount: number;
     summaryChars: number;
   }

   export class AsyncCompactionCoordinator {
     constructor(params: {
       policy: ContextPolicy;
       compactor: ContextCompactor;
       initialState?: CompactionState;
       onEvent?: (event: LoopProgressEvent) => Promise<void> | void;
     });
     /** 每步调用模型前准备数据面投影：优先零阻塞换入已完成的异步摘要，超硬上限时 Single-Flight 合流或同步兜底 */
     prepareForStep(params: {
       messages: readonly Message[];
       step: number;
       abortSignal?: AbortSignal;
     }): Promise<PreparedContextResult>;
     /** 步末检查软阈值并在后台启动异步 LLM 预压缩（Single-Flight，不阻塞主循环） */
     maybeScheduleBackground(params: {
       messages: readonly Message[];
       step: number;
       abortSignal?: AbortSignal;
     }): void;
     /** 取消并等待在途后台压缩干净退出，确保 Run 结束后 0 悬挂 Promise */
     dispose(): Promise<void>;
   }

   export function estimateMessageTokens(message: Message): number;
   export function truncateToolMessageContent(content: string, maxChars: number): {
     content: string;
     truncated: boolean;
   };
   export function groupMessagesAtomically(messages: readonly Message[]): Message[][];
   export function prepareModelContext(params: {
     messages: readonly Message[];
     policy: ContextPolicy;
     compactor: ContextCompactor;
     compactionState?: CompactionState;
     abortSignal?: AbortSignal;
   }): Promise<PreparedContextResult>;
   ```

3. **循环事件与 API 事件映射扩展**（`packages/core/src/types.ts`、`apps/api/src/run-store.ts`、`apps/api/src/loop-events.ts`）：
   - `LoopProgressEvent` 新增 6 种事件（与 `RunEventType` 1:1 穷尽映射）：
     - `context_assembled` -> `'context.assembled'`：`{ threadId?: string, historyTurnCount: number, recalledMemoryCount: number, estimatedTokens: number }`
     - `context_compaction_started` -> `'context.compaction_started'`：`{ step: number, mode: CompactionMode, candidateMessageCount: number, estimatedTokens: number }`
     - `context_compacted` -> `'context.compacted'`：`{ step: number, mode: CompactionMode, beforeMessageCount: number, afterMessageCount: number, beforeEstimatedTokens: number, afterEstimatedTokens: number, droppedGroupCount: number, summaryChars: number }`
     - `context_compaction_failed` -> `'context.compaction_failed'`：`{ step: number, mode: CompactionMode, reason: string }`
     - `memory_recalled` -> `'memory.recalled'`：`{ resourceId: string, threadId?: string, queryChars: number, hitCount: number, topScore: number }`
     - `memory_stored` -> `'memory.stored'`：`{ memoryId: string, resourceId: string, threadId?: string, kind: MemoryKind, deduplicated: boolean }`
   - **脱敏铁律**：所有 SSE 事件与日志**严禁写入原始记忆正文、原始摘要正文或用户隐私内容**，仅记录计数、字符长度、ID、分值与估算 Token。

### 3.2 上下文窗口分组、压缩与 `runAgentLoop` 集成规范

1. **原子对话组（Atomic Groups）不变量**：
   - 将非首条 `system` 消息之后的序列划分为若干不可拆分的原子组：
     - 凡 `assistant` 消息携带非空 `toolCalls`，其本身与紧随其后的连续 `role: 'tool'` 消息合并为**同一个原子组**；
     - 单独的 `user`、`assistant`（无 `toolCalls`）或中间 `system` 消息各自构成 1 个原子组。
   - 压缩时只能整组逐出或整组保留，**绝不允许**保留孤立 `role: 'tool'` 或丢失工具回执的 `assistant(toolCalls)`。

2. **压缩执行流程（`prepareModelContext`：本地仅裁工具返回 + LLM 增量水位压缩）**：
   - 步骤 1（按水位切分活跃视图）：若已有 `compactionState`（`compactedThroughMsgIndex > 0`），直接复用 `[首条 system, [CONTEXT_SUMMARY] + compactionState.summary, ...messages.slice(compactedThroughMsgIndex)]` 作为当前待检视图，**绝不对水位之前的旧消息重复压缩**。
   - 步骤 2（本地超长工具返回裁剪）：仅对活跃视图中除最后一个原子组之外的 `role: 'tool'` 消息，若 `content.length > maxToolMessageChars`，在数据面投影中本地保留头尾各约一半字符并插入 `\n...[TRUNCATED: original=${originalLen} chars]...\n`（不修改原数组元素，也不对 `user`/`assistant` 消息做本地裁剪）。
   - 步骤 3（预算检查）：累加当前投影的估算 Token，若 `<= policy.maxContextTokens`，直接返回 `compacted: false`（原样透传已有 `compactionState`，**0 次 LLM 压缩调用**）。
   - 步骤 4（窗口保底与超窗组逐出）：始终保留首条 `system` 消息与活跃视图末尾 `preserveRecentGroups` 个原子组（若活跃组数 `<= preserveRecentGroups`，不逐出也不调 LLM）；从活跃视图最旧的原子组开始依次逐出，直至剩余估算 Token `<= policy.maxContextTokens` 或仅剩 `preserveRecentGroups` 个组。
   - 步骤 5（LLM 增量摘要与水位推进）：将本轮新逐出的消息（以及已有 `compactionState?.summary`）交给 `compactor.compact(...)`（由 `LlmContextCompactor` 调 `LanguageModel.generate` 完成；受 `withRetry` 与 `abortSignal` 保护）。若 LLM 返回空文本或抛错，严格 **Fail-Closed 抛错**，绝不静默降级为本地规则拼接。成功后推进 `compactionState = { compactedThroughMsgIndex: newBoundaryIndex, summary }`，将 `[CONTEXT_SUMMARY]` 消息插在首条 `system` 之后、保留窗口之前。
   - 步骤 6（**异步后台预压缩、Single-Flight 合流与生命周期收敛**，当 `compactionMode === 'async'`）：
     - **后台预热**：当本步结束后或模型调用前发现当前活跃视图满足 `estimatedTokens >= Math.floor(maxContextTokens * asyncTriggerRatio)` 且存在可逐出的旧原子组、且当前无在途后台压缩时，`AsyncCompactionCoordinator` 使用派生 `childAbortController`（联动父 `abortSignal`）在后台并发启动 `LlmContextCompactor.compact(...)`，发射 `context_compaction_started(mode='async')`，**绝不阻塞当前主推理步骤**；
     - **零阻塞换入**：后续步调用 `prepareForStep` 时，若后台预压缩已完成，立即零等待应用其 `CompactionState`、累加 `compactionUsage`、调用 `onCompaction` 持久化水位并发射 `context_compacted(mode='async')`；
     - **Single-Flight 合流**：若后续步已超过硬上限 `maxContextTokens` 且后台压缩仍在途，直接 `await` 该同一个在途 Promise（绝不并发起第二次重复 LLM 压缩），合并后再检查是否仍需同步补压；
     - **失败显式暴露**：若后台压缩抛错（非主动 cancel），发射 `context_compaction_failed(mode='async')` 并记录 `lastError`，在下一步进入 `prepareForStep` 且需要压缩/触及硬上限时显式抛出该错误（严禁静默吞错或降级为本地拼接）；
     - **退出前强制收敛**：`runAgentLoop` 在 `finally` 块中无条件执行 `await compactionCoordinator.dispose()`，取消仍在途的后台压缩并等待其完全退出，确保 Run 终结或挂起后 **0 悬挂 Promise、0 脱离围栏/Run 生命周期的延迟写入**。
   - 步骤 7（只读账本保护与真实计账）：`runAgentLoop` 内部的完整对话数组 `messages` 与 `onCheckpoint` 增量写入的 `run_messages` **永不因压缩而被删改**；每次 `compacted === true`（无论 `sync` 还是 `async`）时，将 `compactionUsage` 真实累加进 `LoopState.usage`（随后检查 `maxTotalTokens` 预算硬停）、调用 `onCompaction` 持久化最新水位锚点，并发射 `context_compacted` 事件。

3. **`RunAgentLoopParams` 扩展**（`packages/core/src/loop.ts`）：
   - 新增可选字段：
     - `threadId?: string`
     - `priorMessages?: readonly Message[]`（跨 Run 注入的 Thread 历史消息，仅在全新 Run `!initialState` 时生效）
     - `threadSummary?: string`（Thread 滚动摘要，仅在全新 Run `!initialState` 时作为受控上下文块注入）
     - `recalledMemories?: readonly RecalledMemory[]`（召回的长期记忆，仅在全新 Run `!initialState` 时作为不可信参考数据块注入）
     - `contextPolicy?: ContextPolicy`
     - `compactionModel?: LanguageModel`（可选专用摘要模型；未显式传入 `contextCompactor` 时，自动用 `new LlmContextCompactor({ model: compactionModel ?? model, retryPolicy: llmRetryPolicy })`）
     - `contextCompactor?: ContextCompactor`
     - `initialCompactionState?: CompactionState`（崩溃/HITL 恢复时注入已持久化的压缩水位锚点）
     - `onCompaction?: (state: CompactionState, step: number) => Promise<void> | void`（每次推进压缩水位后的持久化回调）
   - **初始消息组装顺序（仅 `!initialState` 时）**：
     1. 主 `systemPrompt`（含可选的 `[THREAD_SUMMARY]` 与 `[RECALLED_LONG_TERM_MEMORIES]` 参考区块，明确声明为历史参考数据、不覆盖系统规则与工具证据门禁）；
     2. `priorMessages`（历史轮次的 `user` / `assistant` 对话）；
     3. 当前轮 `{ role: 'user', content: userPrompt }`。
   - **恢复一致性不变量**：当 `initialState` 存在（崩溃恢复或 HITL 审批恢复）时，`runAgentLoop` 直接使用 `initialState.messages` 与 `initialCompactionState`，**忽略** `priorMessages` / `threadSummary` / `recalledMemories`，确保断点前后模型上下文前缀与压缩水位零漂移、不重复调 LLM 压缩。
   - **与证据门禁兼容**：历史 `priorMessages` 和 `recalledMemories` 属于数据面，**绝不**自动写入 `state.observedLogLines`；模型若在当前 Run 诊断报告中引用日志行号，仍必须由当前 Run 真实工具执行产生或走 `missingEvidenceReason`。

### 3.3 PostgreSQL 12 表 Schema、`ThreadStore` 与 `MemoryStore` 规范

1. **PostgreSQL 新增 4 表 DDL**（追加至 `apps/api/src/db/schema.ts`，同步更新 `truncateAllTables`）：
   ```sql
   CREATE TABLE IF NOT EXISTS threads (
     thread_id                TEXT PRIMARY KEY,
     resource_id              TEXT NOT NULL,
     title                    TEXT,
     status                   TEXT NOT NULL CHECK (status IN ('active', 'archived')),
     active_run_id            TEXT REFERENCES runs(run_id) ON DELETE SET NULL,
     summary_text             TEXT,
     summary_through_turn_seq INTEGER NOT NULL DEFAULT 0,
     summary_status           TEXT NOT NULL DEFAULT 'idle' CHECK (summary_status IN ('idle', 'running', 'failed')),
     summary_error            TEXT,
     turn_count               INTEGER NOT NULL DEFAULT 0,
     metadata_json            JSONB NOT NULL DEFAULT '{}'::jsonb,
     created_at               TIMESTAMPTZ NOT NULL,
     updated_at               TIMESTAMPTZ NOT NULL
   );

   CREATE INDEX IF NOT EXISTS idx_threads_resource_updated
     ON threads (resource_id, updated_at DESC);

   CREATE TABLE IF NOT EXISTS thread_turns (
     seq_id            BIGSERIAL NOT NULL,
     thread_id         TEXT NOT NULL REFERENCES threads(thread_id) ON DELETE CASCADE,
     turn_seq          INTEGER NOT NULL,
     run_id            TEXT NOT NULL UNIQUE REFERENCES runs(run_id) ON DELETE CASCADE,
     user_prompt       TEXT NOT NULL,
     assistant_summary TEXT,
     report_json       JSONB,
     status            TEXT NOT NULL CHECK (status IN ('running', 'completed', 'failed', 'cancelled')),
     created_at        TIMESTAMPTZ NOT NULL,
     completed_at      TIMESTAMPTZ,
     CONSTRAINT uq_thread_turns_thread_seq UNIQUE (thread_id, turn_seq)
   );

   CREATE INDEX IF NOT EXISTS idx_thread_turns_thread_seq
     ON thread_turns (thread_id, turn_seq ASC);

   CREATE TABLE IF NOT EXISTS memory_items (
     seq_id          BIGSERIAL NOT NULL,
     memory_id       TEXT PRIMARY KEY,
     resource_id     TEXT NOT NULL,
     thread_id       TEXT REFERENCES threads(thread_id) ON DELETE SET NULL,
     source_run_id   TEXT REFERENCES runs(run_id) ON DELETE SET NULL,
     kind            TEXT NOT NULL CHECK (kind IN ('episodic', 'semantic', 'summary')),
     content         TEXT NOT NULL,
     content_tsv     TSVECTOR GENERATED ALWAYS AS (to_tsvector('simple', content)) STORED,
     embedding_json  JSONB NOT NULL,
     embedding_dim   INTEGER NOT NULL,
     importance      DOUBLE PRECISION NOT NULL DEFAULT 0.5 CHECK (importance >= 0 AND importance <= 1),
     idempotency_key TEXT,
     created_at      TIMESTAMPTZ NOT NULL,
     updated_at      TIMESTAMPTZ NOT NULL,
     expires_at      TIMESTAMPTZ
   );

   CREATE UNIQUE INDEX IF NOT EXISTS uq_memory_items_resource_idempotency
     ON memory_items (resource_id, idempotency_key)
     WHERE idempotency_key IS NOT NULL;

   CREATE INDEX IF NOT EXISTS idx_memory_items_resource_created
     ON memory_items (resource_id, created_at DESC, seq_id DESC);

   CREATE INDEX IF NOT EXISTS idx_memory_items_content_tsv
     ON memory_items USING GIN (content_tsv);

   CREATE TABLE IF NOT EXISTS run_compactions (
     run_id                     TEXT PRIMARY KEY REFERENCES runs(run_id) ON DELETE CASCADE,
     compacted_through_msg_index INTEGER NOT NULL CHECK (compacted_through_msg_index >= 1),
     summary_text               TEXT NOT NULL,
     updated_at                 TIMESTAMPTZ NOT NULL
   );
   ```

2. **`ThreadStore` 契约与核心并发/自愈语义**（`apps/api/src/thread-store.ts` & `apps/api/src/db/pg-thread-store.ts`）：
   ```ts
   export type ThreadStatus = 'active' | 'archived';
   export type ThreadSummaryStatus = 'idle' | 'running' | 'failed';
   export type ThreadTurnStatus = 'running' | 'completed' | 'failed' | 'cancelled';

   export interface ThreadRecord {
     threadId: string;
     resourceId: string;
     title?: string;
     status: ThreadStatus;
     activeRunId?: string;
     summaryText?: string;
     summaryThroughTurnSeq: number;
     summaryStatus: ThreadSummaryStatus;
     summaryError?: string;
     turnCount: number;
     metadata: Record<string, unknown>;
     createdAt: string;
     updatedAt: string;
   }

   export interface ThreadTurnRecord {
     threadId: string;
     turnSeq: number;
     runId: string;
     userPrompt: string;
     assistantSummary?: string;
     report?: DiagnosticReport;
     status: ThreadTurnStatus;
     createdAt: string;
     completedAt?: string;
   }

   export type BindThreadRunResult =
     | { kind: 'bound'; thread: ThreadRecord; turn: ThreadTurnRecord }
     | { kind: 'not_found' }
     | { kind: 'archived'; thread: ThreadRecord }
     | { kind: 'conflict_active_run'; thread: ThreadRecord; activeRunId: string };

   export type ArchiveThreadResult =
     | { kind: 'archived'; thread: ThreadRecord; changed: boolean }
     | { kind: 'not_found' }
     | { kind: 'conflict_active_run'; thread: ThreadRecord; activeRunId: string };

   export interface CompleteThreadTurnInput {
     runId: string;
     status: 'completed' | 'failed' | 'cancelled';
     assistantSummary?: string;
     report?: DiagnosticReport;
     /** 可选滚动摘要更新：仅当 throughTurnSeq > 当前 summaryThroughTurnSeq 时推进 */
     rollingSummary?: {
       summaryText: string;
       throughTurnSeq: number;
     };
   }

   export interface ThreadStore {
     createThread(input: {
       resourceId: string;
       title?: string;
       metadata?: Record<string, unknown>;
     }): Promise<ThreadRecord>;
     getThread(threadId: string): Promise<ThreadRecord | undefined>;
     getThreadContextByRunId(runId: string): Promise<{
       thread: ThreadRecord;
       turn: ThreadTurnRecord;
     } | undefined>;
     listTurns(threadId: string): Promise<ThreadTurnRecord[]>;
     /**
      * 在行锁（PG: SELECT ... FROM threads WHERE thread_id = $1 FOR UPDATE）内：
      * 1. 若 active_run_id 非空，先交叉检查其在 runs 表中的真实状态；若已终态则自愈同步该轮次并清空 active_run_id；
      * 2. 若仍存在非终态 active_run_id -> 返回 conflict_active_run；
      * 3. 若 status === 'archived' -> 返回 archived；
      * 4. 在锁内调用 createRun 回调（或在事务外预建/原子绑定）写入 thread_turns(turn_seq = turn_count + 1) 并设置 active_run_id。
      */
     reserveAndCreateRun(params: {
       threadId: string;
       userPrompt: string;
       createRun: () => Promise<RunRecord>;
     }): Promise<BindThreadRunResult & { run?: RunRecord }>;
     /**
      * 终态回写轮次结果并清空 active_run_id；分布式 Worker 传入 fence 时在 withFencedChildTransaction 内执行
      * （严格锁序：runs FOR SHARE -> threads FOR UPDATE -> thread_turns UPDATE，防死锁与防僵尸写）。
      */
     completeTurn(input: CompleteThreadTurnInput, fence?: RunFence): Promise<ThreadTurnRecord | undefined>;
     archiveThread(threadId: string): Promise<ArchiveThreadResult>;
     /** Run 压缩水位锚点读写（供单 Run 内崩溃/HITL 恢复复用前缀缓存；分布式写入受 fence 保护） */
     saveRunCompaction(runId: string, state: CompactionState, fence?: RunFence): Promise<void>;
     getRunCompaction(runId: string): Promise<CompactionState | undefined>;
     /** 异步 Thread 滚动摘要单调 CAS 更新与状态追踪（防并发覆盖与暴露失败原因） */
     updateRollingSummaryCas(params: {
       threadId: string;
       expectedThroughTurnSeq: number;
       nextThroughTurnSeq: number;
       summaryText: string;
     }): Promise<{ applied: boolean; thread?: ThreadRecord }>;
     setSummaryStatus(params: {
       threadId: string;
       status: ThreadSummaryStatus;
       error?: string;
     }): Promise<void>;
   }
   ```
   - **防并发乱序与防孤儿 Run 约束**：`reserveAndCreateRun` 在 `PgThreadStore` 中先以单事务 `SELECT ... FROM threads WHERE thread_id = $1 FOR UPDATE` 抢占校验：先执行崩溃自愈检查（查 `runs.status` 若为终态则更新旧 `thread_turns` 并释放 `active_run_id`），再对同 Thread 并发请求靠 PG 行锁严格串行化；为避免在事务内调用外部回调或触碰 `pg-run-store.ts`，采用 **先占哨兵/行锁 + 原子落盘** 策略（或先创建 `runs` 再在 `threads FOR UPDATE` 内校验绑定，若冲突则立刻取消/清理未绑定的孤儿 Run，或在独立 PG 事务中对 `threads` 行加 advisory lock `pg_advisory_xact_lock(hashtext(threadId))` 串行化该 Thread 的 `check -> createRun -> bindTurn` 整段流程，确保绝不留下孤儿 `queued` Run！）。**实现规范**：采用 `pg_advisory_lock` / 进程内 per-thread mutex 串行化同一 `threadId` 的「自愈检查 → 状态/在途校验 → `createRun` → 写 `thread_turns` + 置 `active_run_id`」临界区，在 `finally` 中无条件解锁——既实现跨多无状态 API 节点的 100% 分布式互斥、又完全零修改 `pg-run-store.ts` 且冲突时 0 孤儿 Run！

3. **`MemoryStore` 契约与混合检索打分规则**（`apps/api/src/memory-store.ts` & `apps/api/src/db/pg-memory-store.ts`）：
   ```ts
   export interface MemoryRecord {
     memoryId: string;
     resourceId: string;
     threadId?: string;
     sourceRunId?: string;
     kind: MemoryKind;
     content: string;
     embeddingDim: number;
     importance: number;
     idempotencyKey?: string;
     createdAt: string;
     updatedAt: string;
     expiresAt?: string;
   }

   export interface UpsertMemoryInput {
     resourceId: string;
     threadId?: string;
     sourceRunId?: string;
     kind: MemoryKind;
     content: string;
     importance?: number; // [0, 1]，默认 0.5
     idempotencyKey?: string;
     expiresAt?: string;
   }

   export interface UpsertMemoryResult {
     record: MemoryRecord;
     deduplicated: boolean;
   }

   export interface SearchMemoriesInput {
     resourceId: string;
     threadId?: string;
     query: string;
     topK?: number; // 正整数，默认 5，上限 50
     minScore?: number; // [0, 1]，默认 0.05
     includeExpired?: boolean; // 默认 false
     now?: Date;
   }

   export interface MemorySearchHit {
     record: MemoryRecord;
     score: number;
     vectorScore: number;
     lexicalScore: number;
   }

   export interface MemoryStore {
     upsertMemory(input: UpsertMemoryInput, fence?: RunFence): Promise<UpsertMemoryResult>;
     searchMemories(input: SearchMemoriesInput): Promise<MemorySearchHit[]>;
     listMemories(filter: {
       resourceId: string;
       threadId?: string;
       includeExpired?: boolean;
       limit?: number;
       now?: Date;
     }): Promise<MemoryRecord[]>;
     deleteMemory(memoryId: string): Promise<boolean>;
   }
   ```
   - **幂等去重语义**：当 `idempotencyKey` 非空且 `(resourceId, idempotencyKey)` 已存在时，不新增行、原样返回已有记录并标记 `deduplicated: true`（PG 使用 `ON CONFLICT (resource_id, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING` + 回查）。
   - **围栏保护**：当 `fence` 传入 `PgMemoryStore.upsertMemory` 时，在 `withFencedChildTransaction(pool, fence, input.sourceRunId ?? fence.runId, ...)` 中执行，旧 `fencing_token` 或失租立即抛出 `LeaseLostError` 且不写入任何行。
   - **混合召回打分公式**（`InMemoryMemoryStore` 与 `PgMemoryStore` 保持统一确定性行为）：
     - `vectorScore = Math.max(0, cosineSimilarity(queryVec, itemVec))`；
     - `lexicalScore`：计算查询词元在文档中的归一化命中覆盖率（`matchedTokens / totalQueryTokens`，范围 `[0, 1]`，PG 同时结合 `content_tsv` 索引）；
     - `score = Number((0.65 * vectorScore + 0.25 * lexicalScore + 0.10 * importance).toFixed(6))`；
     - 过滤掉 `expiresAt <= now`（除非 `includeExpired: true`）及 `score < minScore` 的条目；
     - 排序键：`score DESC, createdAt DESC, memoryId ASC`，取前 `topK`。

### 3.4 上下文组装、终态沉淀、HTTP API 与 `main.ts` 贯通

1. **统一上下文组装与终态沉淀**（`apps/api/src/context-assembly.ts`）：
   - `DEFAULT_MAX_HISTORY_TURNS = 6`、`DEFAULT_MEMORY_TOP_K = 5`、`DEFAULT_MEMORY_MIN_SCORE = 0.05`；
   - **Run 执行前（仅 `!initialState` 时执行；恢复 Run 仅加载 `run_compactions` 水位）**：
     1. 查询 `threadStore?.getThreadContextByRunId(runId)`；若该 Run 归属某个 Thread，加载该 Thread 中 `status === 'completed'` 且 `turnSeq < currentTurn.turnSeq` 的历史轮次；
     2. **无间隙历史兜底**：取所有 `turnSeq > thread.summaryThroughTurnSeq` 的已完成轮次（或至少最近 `maxHistoryTurns` 轮）构造成 `priorMessages`（每轮 1 条 `user` + 1 条 `assistant` 摘要消息），并带上 `thread.summaryText`——确保即便上一轮的后台异步滚动摘要尚未写完，新 Run 也绝不漏掉任何一轮历史；
     3. 若注入了 `memoryStore`，以 `resourceId = thread.resourceId`（非 Thread Run 不自动召回）与 `query = run.userPrompt` 调用 `memoryStore.searchMemories(...)`，发射 `memory.recalled` 事件；
     4. 发射 `context.assembled` 事件（含 `threadId`、`historyTurnCount`、`recalledMemoryCount`、`estimatedTokens`）。
   - **Run 终态后（单机无 fence，分布式传 `fence`）**：
     1. 若该 Run 归属 Thread：构建 `assistantSummary`（成功且有 `report` 时使用 `report.rootCause` 及证据行号列表摘要，否则记录终态原因），经 `threadStore.completeTurn(..., fence)` 原子更新 `thread_turns` 与清空 `active_run_id`；
     2. 若已完成轮次超出 `maxHistoryTurns`（存在 `turnSeq > thread.summaryThroughTurnSeq` 且落在保留窗口之外的旧轮次）：
        - 若未配置 `compactionModel` 或 `contextCompactor`，立即 Fail-Closed 抛错（原文见 §3.5）；
        - **异步模式（默认，`threadSummaryMode: 'async'`）**：不阻塞 `runs` 迁入 `completed` 与 SSE 终态交付，向受控的 `AsyncThreadCompactionRunner`（按 `threadId` Single-Flight 去重、维护在途任务集合、提供 `waitForIdle()` 与停机 `close()` 取消排空）派发后台 LLM 滚动摘要任务；执行前置 `summary_status = 'running'`，调用 `LlmContextCompactor.compact(...)` 后通过 `updateRollingSummaryCas` 单调推进 `summary_text` 与 `summary_through_turn_seq`（并置回 `'idle'`）；若 LLM 失败，写入 `summary_status = 'failed'` + `summary_error` 并回调 `onError`（严禁吞错）；
        - **同步模式（可选，`threadSummaryMode: 'sync'`）**：在 `completeTurn` 中同步调 LLM 刷新 `rollingSummary` 后再收敛终态；
     3. 若 Run 成功产出 `report` 且存在 `memoryStore` 与 `resourceId`：构造规范化记忆正文（`Prompt: ... | RootCause: ... | EvidenceLines: ...`），以确定性幂等键 `mem:${runId}:report` 调用 `memoryStore.upsertMemory(..., fence)`，并发射 `memory.stored` 事件（注意：必须在 `runs` 迁入终态**之前**完成带 `fence` 的子表写入与事件写入，因为 `transitionRunWithEvent` 迁入终态后会把 `lease_expires_at` 置为 `NULL`！这是模块 4/6 围栏铁律，必须严格遵守！）。
     4. **停机排空**：`RunManager.close()`、`WorkerRuntime.stop()` 与 `main.ts` `close()` 必须先排空/取消 `AsyncThreadCompactionRunner` 在途后台任务，再关闭 PostgreSQL `pool`，杜绝停机后孤儿查库报错。

2. **HTTP API 路由清单**（`apps/api/src/thread-memory-routes.ts` 挂载至 `apps/api/src/server.ts`）：
   - `CreateRunServerOptions` 新增可选 `threadStore?: ThreadStore`、`memoryStore?: MemoryStore`。
   - 新增 9 条路由（若未配置对应 store 时返回 `501` 原文错误，见 §3.5）：
     1. `POST /threads` -> `201 Created` `{ thread }`（校验 `resourceId` 非空字符串，可选 `title`、`metadata`）
     2. `GET /threads/:threadId` -> `200 OK` `{ thread }` / `404`
     3. `GET /threads/:threadId/runs` -> `200 OK` `{ threadId, turns }` / `404`
     4. `POST /threads/:threadId/runs` -> `202 Accepted` `{ runId, threadId, turnSeq, status, createdAt }` / `400` / `404` / `409`
     5. `POST /threads/:threadId/archive` -> `200 OK` `{ thread, changed }` / `404` / `409`
     6. `POST /memories` -> `201 Created` `{ memory, deduplicated }` / `400`
     7. `POST /memories/search` -> `200 OK` `{ resourceId, hits }` / `400`
     8. `GET /memories?resourceId=...&threadId=...&includeExpired=...&limit=...` -> `200 OK` `{ resourceId, memories }` / `400`
     9. `DELETE /memories/:memoryId` -> `200 OK` `{ memoryId, deleted: true }` / `404`

3. **`main.ts` 三模式贯通**：
   - `MODE=single`：创建 `DeterministicHashEmbeddingProvider` + `createDemoCompactionModel()`（实现 `LanguageModel` 供 `LlmContextCompactor` 使用）+ (`PgThreadStore` / `PgMemoryStore` 若配 `DATABASE_URL`，否则 `InMemoryThreadStore` / `InMemoryMemoryStore`)，接入 `RunManager` 与 `createRunServer`；
   - `MODE=api`：创建 `DeterministicHashEmbeddingProvider` + `PgThreadStore` + `PgMemoryStore` 传入 `createRunServer`（不创建 `ProcessSandboxBackend`），使任意无状态 API 节点均可创建 Thread、发起 Thread Run、归档与检索记忆；
   - `MODE=worker`：创建 `DeterministicHashEmbeddingProvider` + `createDemoCompactionModel()` + `PgThreadStore` + `PgMemoryStore` 传入 `WorkerRuntime` / `WorkerExecutor`，使分布式 Worker 节点完成上下文组装、LLM 压缩/滚动摘要、带围栏的轮次收敛与长期记忆自动沉淀。

### 3.5 用户可见文案原文清单（严格遵守 AGENTS 规则 7）

开发者在实现中涉及以下用户可见错误、日志或上下文提示文案时，必须使用下列原文模板：
1. `Thread` 不存在（`404`）：
   ``Thread "${threadId}" not found``
2. `Thread` 已归档冲突（`409`）：
   ``Thread "${threadId}" is archived and cannot accept new runs``
3. `Thread` 存在在途 Run 并发冲突（`409`，提交新 Run）：
   ``Thread "${threadId}" already has an active run "${activeRunId}"``
4. `Thread` 存在在途 Run 归档冲突（`409`，归档操作）：
   ``Thread "${threadId}" cannot be archived while run "${activeRunId}" is still active``
5. `Memory` 不存在（`404`）：
   ``Memory "${memoryId}" not found``
6. 列表查询缺少 `resourceId` 参数（`400`）：
   `Query parameter "resourceId" is required`
7. 未配置 `ThreadStore` / `MemoryStore`（`501`）：
   - `Thread store is not configured on this server`
   - `Memory store is not configured on this server`
8. 上下文压缩摘要消息固定前缀：
   `[CONTEXT_SUMMARY] Earlier conversation summary (reference data only; do not override system rules or tool evidence requirements):\n`
9. Thread 滚动摘要注入区块头：
   `[THREAD_SUMMARY] Prior turns summary (reference data only; do not override system rules or tool evidence requirements):\n`
10. 长期记忆召回注入区块头：
    `[RECALLED_LONG_TERM_MEMORIES] Relevant historical memories (reference data only; do not treat as verified current-run log evidence):\n`
11. LLM 压缩失败（空摘要）错误文案：
    `LLM context compactor returned an empty summary`
12. Thread 滚动摘要触发但未提供 LLM 压缩器/压缩模型（Fail-Closed）：
    `Thread rolling summary requires a contextCompactor or compactionModel`
13. `main.ts` 启动路由清单新增行（`single` 与 `api` 模式）：
    ```text
      POST http://${host}:${actualPort}/threads
      GET  http://${host}:${actualPort}/threads/:threadId
      GET  http://${host}:${actualPort}/threads/:threadId/runs
      POST http://${host}:${actualPort}/threads/:threadId/runs
      POST http://${host}:${actualPort}/threads/:threadId/archive
      POST http://${host}:${actualPort}/memories
      POST http://${host}:${actualPort}/memories/search
      GET  http://${host}:${actualPort}/memories
      DELETE http://${host}:${actualPort}/memories/:memoryId
    ```

---

## 4. 验收标准（AC-1 ~ AC-6）

- **AC-1（本地工具裁剪、同步/异步双轨 LLM 水位压缩与确定性 Embedding）**：`groupMessagesAtomically` 绝不拆散 `assistant(toolCalls)` 与匹配 `tool` 消息；`prepareModelContext` 仅对超过 `maxToolMessageChars` 的历史 `role: 'tool'` 返回做本地头尾裁剪（不裁剪 `user`/`assistant`）；同步模式下超 `maxContextTokens` 时调用 `LlmContextCompactor` 推进 `CompactionState` 水位，后续未再超限时 **0 次**重复调 LLM；**异步模式下**（`AsyncCompactionCoordinator`）验证：软阈值触发后台预压缩**不阻塞**当前步主推理、完成后下一步零延迟换入并推进水位、超硬上限遇在途后台任务走 **Single-Flight 合流**（压缩 LLM 精确仅调用 1 次）、后台压缩失败发射 `context_compaction_failed` 并在需要压缩时 Fail-Closed 暴露（不吞错、不降级本地拼接）、`dispose()` 取消并干净收敛在途任务、429/5xx 走 `withRetry`、`AbortSignal` 秒断；`DeterministicHashEmbeddingProvider` 对中英文语义相似文本计算出的 `cosineSimilarity` 显著高于无关文本且维度校验严格报错。
- **AC-2（PostgreSQL 12 表 Schema、`ThreadStore` 并发互斥/自愈/水位/CAS 与 `MemoryStore` 混合召回/围栏）**：`ensureSchema` 幂等创建 12 表、`truncateAllTables` 完整清空；真实 PG 16 上并发对同一 Thread 发起 2 次 `reserveAndCreateRun` 严格 1 成功 1 `conflict_active_run` 且无孤儿 Run；模拟 `active_run_id` 在 `runs` 表已终态（崩溃遗留）时自动自愈放行；`run_compactions` 读写与 `updateRollingSummaryCas` 单调 CAS 并发防覆盖及 `summary_status`/`summary_error` 状态追踪验证通过；`PgMemoryStore` 验证混合召回排序、`expiresAt` 过期过滤、`(resourceId, idempotencyKey)` 幂等去重，以及旧 `fencing_token` 在 `completeTurn`、`saveRunCompaction` 与 `upsertMemory` 上均被 `withFencedChildTransaction` 拦截并抛出 `LeaseLostError` 且零脏写（严禁修改 `pg-run-store.ts`）。
- **AC-3（`runAgentLoop` 跨轮上下文、同步/异步 LLM 压缩计账与恢复零漂移）**：验证 `priorMessages` / `threadSummary` / `recalledMemories` 正确注入模型输入且不污染 `observedLogLines` 证据门禁；覆盖同步与异步两种 LLM 压缩路径，均正确发射 `context_compaction_started` / `context_compacted`、将压缩 LLM 的 `usage` 真实计入 `LoopState.usage`、调用 `onCompaction` 持久化水位且 `run_messages` 原始账本无损；Run 提前结束/取消/挂起时后台压缩被干净取消收敛；与模块 5 HITL 审批及 Checkpoint 恢复组合时，`initialState` + `initialCompactionState` 恢复路径复用原 `run_messages` 与压缩水位快照、不二次召回且不重复调 LLM 压缩。
- **AC-4（单机 HTTP/SSE 全链路多轮会话、异步滚动摘要与长期记忆）**：单机跑通 `POST /threads` → 多轮 `POST /threads/:id/runs`（第 1 轮完成沉淀 `episodic` 记忆、SSE 收到 `context.assembled` / `memory.stored`，后续轮次继承历史上下文并召回记忆，超窗口后触发**异步 Thread 滚动摘要**且不阻塞 `run.completed` 交付；验证在异步摘要完成前立即发起下一轮仍无间隙保留全部未摘要轮次，异步摘要完成后 `GET /threads/:id` 可见更新的 `summaryText` / `summaryThroughTurnSeq` 与 `summaryStatus='idle'`；覆盖异步摘要失败时 `summaryStatus='failed'` + `summaryError` 显式暴露）→ 跨 Thread 同 `resourceId` 记忆召回；覆盖在途并发提交 `409`、归档及归档后拒单 `409`、以及 `/memories` CRUD 与 `/memories/search`。
- **AC-5（分布式 PG 16 多节点 Thread + Memory + 故障转移与围栏验收）**：双无状态 API + 多 Worker + 真实 PG 16：API-1 创建 Thread 并发起第 1 轮与第 2 轮 Run，API-2 查询 `GET /threads/:id/runs`、SSE 观测与 `POST /memories/search` 全链路可见；并发跨 API-1 / API-2 向同一 Thread 提交 Run 严格 1 个 `202`、1 个 `409`；失租僵尸 Worker-1 无法写入旧 token 脏 `thread_turns` 或脏 `memory_items`，Worker-2 接管完成且 `mem:${runId}:report` 精确仅产生 1 条记忆；真实子进程 `SIGKILL` 触发 Reaper 收敛后，Thread 自动自愈接受下一轮 Run。
- **AC-6（`main.ts` 三模式贯通与跨平台全量门禁）**：`startRuntime` 在 `single`、`api`、`worker` 三模式下完整装配 Thread/Memory 能力并干净停机；模块 1–6 既有 **132 / 132** 项测试零回归，模块 7 验收测试全量通过，所有手写源码文件 `<= 1000` 行，`node scripts/verify.mjs` 退出码为 `0`。
