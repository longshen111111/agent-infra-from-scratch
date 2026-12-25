# TASKS — 模块 7：多轮会话（Thread）、上下文压缩与长期记忆管理

## 目标
先将模块 7 的 `PRD.md` 提交并推送到 `origin/main`（已完成，基线提交 `d5bf63a`），然后严格按根目录 `PRD.md`（模块 7）在 `@agent-infra/core` 与 `@agent-infra/api`（单机与分布式三模式）中实现多轮会话容器（Thread / ThreadTurn）、本地工具裁剪 + 同步/异步双轨 LLM 水位上下文压缩、可插拔长期记忆混合检索、全链路脱敏 SSE 事件与围栏保护，并保持模块 1–6 全部基线零回归且三平台 `verify` 全绿。

### 基线与可度量目标值
- **基线（`4b0c7ba` / `d5bf63a`）**：本地主分支 `node scripts/verify.mjs` 退出码 `0`（60 个源码文件均 `<= 1000` 行、`tsc --noEmit` 0 错误、22 个测试文件 **132 / 132 通过**、smoke run 通过）。（注：基线 CI run `51829166008` 中 `ubuntu-latest` 与 `windows-latest` 均成功，`macos-latest` 因 runner 未分配排队取消，代码零故障，将在后续提交 CI 中重新验证。）
- **目标值**：
  1. **本地工具裁剪 + 同步/异步双轨 LLM 水位压缩 100% 保不变量**：仅对超 `maxToolMessageChars` 的历史 `role: 'tool'` 返回做本地头尾裁剪；软阈值 `[asyncTriggerRatio * maxContextTokens, maxContextTokens]` 内后台异步预压缩零阻塞主推理，后续步命中已就绪异步摘要零延迟换入，硬上限遇在途后台走 Single-Flight 合流（压缩 LLM 精确调用 1 次）；0 处孤立 `role: 'tool'` 或未配对 `toolCalls`；压缩 LLM `usage` 真实计入 `LoopState.usage`；水位锚点保证未再超限时 0 次重复调 LLM；Run 退出前 100% 取消收敛后台压缩（0 悬挂 Promise）；Thread 级异步滚动摘要不阻塞 `run.completed`、单调 CAS 防覆盖、未完成前新 Run 0 历史轮次丢失；LLM 压缩失败严格 Fail-Closed 暴露并记录 `context.compaction_failed` / `summary_status='failed'`。
  2. **Thread 串行互斥与崩溃自愈**：同一 `active` Thread 并发提交 2 次 `POST /threads/:threadId/runs` 严格 1 个 `202 Accepted`、1 个 `409 Conflict` 且 0 孤儿 Run；`archived` Thread 拒单返回 `409 Conflict`；Worker 遭真实 `SIGKILL` 且 Run 被 Reaper 收敛终态后，Thread 自动自愈释放 `active_run_id` 接受新一轮 Run。
  3. **混合召回与幂等去重**：`searchMemories` 对语义/词法相关记忆排序显著高于无关记忆，过期记忆默认命中数为 `0`；相同 `(resourceId, idempotencyKey)` 并发或故障转移重试写入精确仅保留 1 条记忆；旧 `fencing_token` 在 `completeTurn`、`saveRunCompaction`、`upsertMemory` 上 100% 被 `withFencedChildTransaction` 拦截并抛出 `LeaseLostError`，脏写行数为 `0`。
  4. **恢复一致性**：从 Checkpoint / HITL 审批恢复的 Run 复用原 `run_messages` 与 `run_compactions` 快照，不二次召回、不重复调 LLM 压缩、不漂移历史前缀，且历史与记忆绝不污染 `observedLogLines` 证据门禁。
  5. **零回归与三平台门禁**：模块 1–6 既有 **132 / 132** 项测试零回归，模块 7 验收测试（AC-1 ~ AC-6）全量通过，全部手写源码文件 `<= 1000` 行（**严禁修改 `apps/api/src/db/pg-run-store.ts`**），Linux / macOS / Windows 三平台 `node scripts/verify.mjs` 退出码均为 `0`。

### 需人工提供的外部项
- 无（本地 PostgreSQL 16 服务已就绪，离线 npm 缓存可用，零外部网络 API 依赖）。

### 规则与决策记录
- **文件归档**：原模块 6 `TASKS.md` 已改名为 `TASKS-module-06.md`。
- **硬性文件约束**：`apps/api/src/db/pg-run-store.ts` 当前为 995 行，模块 7 全程**严禁修改该文件**；`packages/core/src/loop.ts` 当前为 796 行，将初始上下文系统提示块拼装辅助（含 §3.5 原文块头）放在 `packages/core/src/context-manager.ts`，确保 `loop.ts` 改动后远低于 1000 行。
- **零竞态 Thread-Run 绑定（不改 `pg-run-store.ts`）**：为消除 `createRun` 提交后、`thread_turns` 写入前 Worker 或 `setImmediate` 抢跑查不到 `thread_turns` 的竞态：
  - 单机 `RunManager.createRun` 支持可选内部选项 `{ deferStart?: boolean }` 与 `startDeferredRun(runId)`，待 `reserveAndCreateRun` 返回 `bound` 后立即触发 `setImmediate` 派发；
  - 分布式 `DistributedRunManager.createRun` 支持可选 `{ deferStart?: boolean }`（写入 `runs` 时设置未来 `nextAttemptAt`，使 `claimNextRun` 的 `next_attempt_at <= clock_timestamp()` 绝不提前抢占），`PgThreadStore.reserveAndCreateRun` 在写入 `thread_turns` 与 `threads.active_run_id` 的同一事务内执行 `UPDATE runs SET next_attempt_at = clock_timestamp() WHERE run_id = $1 AND status = 'queued' AND next_attempt_at > clock_timestamp()` 并对更新行发送 `pg_notify('run_available', $1)`，确保 0ms 延迟唤醒且 `thread_turns` 100% 先行可见（普通调用 `next_attempt_at <= clock_timestamp()` 时该 `UPDATE` 匹配 0 行，完全透明）。
- **分布式围栏与锁序铁律**：`PgThreadStore.completeTurn(..., fence)`、`PgThreadStore.saveRunCompaction(..., fence)`、`PgMemoryStore.upsertMemory(..., fence)` 全部复用 `withFencedChildTransaction`（`runs FOR SHARE` 校验活跃租约与 `fencing_token`），并在 `runs` 迁入终态（`transitionRunWithEvent` 将 `lease_expires_at` 置 `NULL`）**之前**完成全部带围栏子表与 `memory.stored` 事件写入；`completeTurn` 锁序固定为 `runs FOR SHARE -> threads FOR UPDATE -> thread_turns UPDATE` 防死锁；异步 Thread 滚动摘要在 `runs` 迁入 `completed` 后派发并用 `updateRollingSummaryCas` 单调推进。
- **旧 `TASKS.md` 与 `AGENTS.md` 检查**：`AGENTS.md` 与「门禁」「规则」无重复或冲突；`CLAUDE.md`（`@AGENTS.md`）、`.worktreeinclude`（`.env`）、`.gitattributes`（`* text=auto eol=lf`）均已提交在主分支。

---

## 任务清单

- [ ] **T1** 实现 `@agent-infra/core` 记忆向量契约、上下文/事件类型映射与 PG 12 表 Schema
  - 依赖：无
  - 预计改动文件：`packages/core/src/memory.ts`, `packages/core/src/types.ts`, `packages/core/src/index.ts`, `packages/core/src/memory.test.ts`, `apps/api/src/run-store.ts`, `apps/api/src/loop-events.ts`, `apps/api/src/loop-events.test.ts`, `apps/api/src/db/schema.ts`
  - 完成标准：`npx vitest run packages/core/src/memory.test.ts apps/api/src/loop-events.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；严格按 `PRD.md` §3.1 与 §3.3 实现 `MemoryKind`、`EmbeddingProvider`、`RecalledMemory`、`cosineSimilarity`（维度不等抛错、零向量返回 0）、`DeterministicHashEmbeddingProvider`（ASCII + CJK 1/2-gram，中英文相似文本余弦显著高于无关文本）、`CompactionMode`、`CompactionState`、6 类新 `LoopProgressEvent` 与 6 类新 `RunEventType` 穷尽映射（零敏感正文泄露），以及 `schema.ts` 新增 4 表（`threads`、`thread_turns`、`memory_items`、`run_compactions`）与索引并更新 `truncateAllTables`（`ensureSchema` 幂等，不触碰 `pg-run-store.ts`）。

- [ ] **T2a** 实现原子分组、本地超长工具返回裁剪、`LlmContextCompactor` 与同步水位压缩 `prepareModelContext`（AC-1 同步部分）
  - 依赖：T1
  - 预计改动文件：`packages/core/src/context-manager.ts`, `packages/core/src/index.ts`, `packages/core/src/context-manager.test.ts`
  - 完成标准：`npx vitest run packages/core/src/context-manager.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；严格按 `PRD.md` §3.1/§3.2/§3.5 实现 `estimateMessageTokens`、`truncateToolMessageContent`（仅裁历史 `role: 'tool'` 返回，不裁 `user`/`assistant`）、`groupMessagesAtomically`（绝不拆散 `assistant(toolCalls)` 与匹配 `tool`）、`LlmContextCompactor`（基于 `LanguageModel`、受 `withRetry` 与 `AbortSignal` 保护、返回真实 `usage`、空摘要按 §3.5 原文 Fail-Closed 抛错）、`prepareModelContext`（水位锚点复用、未再超限时 0 次重复调 LLM、§3.5 `[CONTEXT_SUMMARY]` 原文前缀）及初始系统上下文区块构建辅助函数（含 §3.5 `[THREAD_SUMMARY]` 与 `[RECALLED_LONG_TERM_MEMORIES]` 原文块头）。

- [ ] **T2b** 实现单 Run 后台异步预压缩协调器 `AsyncCompactionCoordinator`（AC-1 异步部分）
  - 依赖：T2a
  - 预计改动文件：`packages/core/src/context-manager.ts`, `packages/core/src/async-compaction.test.ts`
  - 完成标准：`npx vitest run packages/core/src/async-compaction.test.ts packages/core/src/context-manager.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；验证软阈值 `[asyncTriggerRatio * maxContextTokens, maxContextTokens]` 触发后台预压缩不阻塞主推理、完成后下一步零延迟换入并推进水位、超硬上限遇在途后台走 Single-Flight 合流（压缩 LLM 精确调用 1 次）、后台失败发射 `context_compaction_failed` 并在需要压缩时 Fail-Closed 抛出原错（不吞错、不降级本地拼接）、`AbortSignal` 秒断与 `dispose()` 取消并干净收敛在途任务（0 悬挂 Promise），`context-manager.ts` 行数 `<= 1000`。

- [ ] **T3a** 实现 `ThreadStore` 契约、`InMemoryThreadStore` 与 `PgThreadStore`（AC-2 Thread 部分）
  - 依赖：T1（与 T2a、T3b 并行，零文件重叠）
  - 预计改动文件：`apps/api/src/thread-store.ts`, `apps/api/src/db/pg-thread-store.ts`, `apps/api/src/thread-store.pg.test.ts`
  - 完成标准：`npx vitest run apps/api/src/thread-store.pg.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；在真实 PG 16 与内存双实现上验证 `ensureSchema` 12 表幂等、`truncateAllTables` 清空、同 Thread 并发 2 次 `reserveAndCreateRun` 经分布式 `pg_advisory_lock` / per-thread mutex 严格 1 成功 1 `conflict_active_run` 且 0 孤儿 Run（支持激活延迟 `next_attempt_at`）、崩溃遗留终态 `active_run_id` 自动自愈、`archiveThread` 活跃冲突保护、`run_compactions` 读写与 `updateRollingSummaryCas` 单调 CAS 并发防覆盖及 `summary_status`/`summary_error` 追踪，以及旧 `fencing_token` 在 `completeTurn`（锁序 `runs FOR SHARE -> threads FOR UPDATE -> thread_turns UPDATE`）与 `saveRunCompaction` 上均抛 `LeaseLostError` 且零脏写（不修改 `pg-run-store.ts`）。

- [ ] **T3b** 实现 `MemoryStore` 契约、`InMemoryMemoryStore` 与 `PgMemoryStore`（AC-2 Memory 部分）
  - 依赖：T1（与 T2a、T3a 并行，零文件重叠）
  - 预计改动文件：`apps/api/src/memory-store.ts`, `apps/api/src/db/pg-memory-store.ts`, `apps/api/src/memory-store.pg.test.ts`
  - 完成标准：`npx vitest run apps/api/src/memory-store.pg.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；在真实 PG 16 与内存双实现上验证 `0.65 * vectorScore + 0.25 * lexicalScore + 0.10 * importance` 混合打分排序（含 PG `content_tsv` 词法命中）、`expiresAt <= now` 默认过滤与 `includeExpired: true` 显式放行、`(resourceId, idempotencyKey)` 并发幂等去重返回 `deduplicated: true`、`listMemories` / `deleteMemory`，以及 `PgMemoryStore.upsertMemory` 在旧 `fencing_token` 下由 `withFencedChildTransaction` 拦截并抛出 `LeaseLostError` 且零脏写（不修改 `pg-run-store.ts`）。

- [ ] **T4** 在 `runAgentLoop` 中集成跨轮上下文注入、同步/异步双轨 LLM 压缩计账与恢复一致性（AC-3）
  - 依赖：T2b
  - 预计改动文件：`packages/core/src/loop.ts`, `packages/core/src/context-loop.test.ts`
  - 完成标准：`npx vitest run packages/core/src/context-loop.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；验证 `priorMessages` / `threadSummary` / `recalledMemories` 按序注入且不污染 `observedLogLines` 证据门禁；同步与异步压缩路径均发射 `context_compaction_started` / `context_compacted`、将压缩 LLM `usage` 真实计入 `LoopState.usage` 并受 `maxTotalTokens` 约束、调用 `onCompaction` 持久化水位且 `run_messages` 原始账本无损；Run 提前结束/取消/挂起时 `finally` 干净 `dispose()` 后台压缩；Checkpoint 与 HITL 恢复时复用 `initialState.messages` + `initialCompactionState`、忽略 `priorMessages`/`threadSummary`/`recalledMemories` 且不重复调 LLM 压缩；`packages/core/src/loop.ts` 行数 `<= 1000`。

- [ ] **T5a** 实现 9 条 Thread & Memory HTTP 路由并接入 `server.ts`（含 `RunController` 零竞态延迟派发支撑）
  - 依赖：T3a, T3b（与 T2b、T4、T5b 并行，零文件重叠）
  - 预计改动文件：`apps/api/src/thread-memory-routes.ts`, `apps/api/src/server.ts`, `apps/api/src/distributed/distributed-run-manager.ts`, `apps/api/src/thread-memory-routes.test.ts`
  - 完成标准：`npx vitest run apps/api/src/thread-memory-routes.test.ts apps/api/src/run-api.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；覆盖 `PRD.md` §3.4 全部 9 条路由（`/threads`、`/threads/:threadId`、`/threads/:threadId/runs` GET/POST、`/threads/:threadId/archive`、`/memories` POST/GET、`/memories/search`、`/memories/:memoryId` DELETE），全部 400/404/409/501 错误响应严格匹配 `PRD.md` §3.5 原文，`DistributedRunManager.createRun` 支持可选 `{ deferStart?: boolean }` 配合 `reserveAndCreateRun` 消除抢跑窗口。

- [ ] **T5b** 实现统一上下文组装、终态沉淀与 `AsyncThreadCompactionRunner` 后台滚动摘要（`context-assembly.ts`）
  - 依赖：T2a, T3a, T3b（与 T2b、T4、T5a 并行，零文件重叠）
  - 预计改动文件：`apps/api/src/context-assembly.ts`, `apps/api/src/context-assembly.test.ts`
  - 完成标准：`npx vitest run apps/api/src/context-assembly.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；验证 Run 前上下文组装（无间隙保留所有 `turnSeq > summaryThroughTurnSeq` 已完成轮次、按 `resourceId` 召回记忆并发射脱敏 `memory.recalled` / `context.assembled`、恢复 Run 仅加载 `run_compactions` 不重召回）、Run 终态轮次同步与 `mem:${runId}:report` 幂等 `episodic` 记忆写入（支持透传 `fence`）、超 `maxHistoryTurns` 时缺 `contextCompactor`/`compactionModel` 按 §3.5 原文 Fail-Closed 抛错、异步 `AsyncThreadCompactionRunner` 按 `threadId` Single-Flight 推进 `updateRollingSummaryCas`、失败写入 `summary_status='failed'` + `summary_error` 并回调 `onError`、以及 `waitForIdle()` / `close()` 干净取消排空。

- [ ] **T6** 单机 `RunManager` 接入 Thread / Memory / 上下文压缩与单机 HTTP/SSE 全链路验收（AC-4）
  - 依赖：T4, T5a, T5b
  - 预计改动文件：`apps/api/src/run-manager.ts`, `apps/api/src/thread-memory-single.test.ts`
  - 完成标准：`npx vitest run apps/api/src/thread-memory-single.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；覆盖 `RunManager` 零竞态延迟派发（`deferStart` + `startDeferredRun`）、上下文组装与恢复加载 `run_compactions`、`contextPolicy` / `compactionModel` / `contextCompactor` / `threadSummaryMode` 接入、全终态路径（含排队/等待审批取消与崩溃恢复取消）释放 `active_run_id`、`close()` 排空后台滚动摘要，以及完整 AC-4 端到端测试（多轮继承、异步滚动摘要不阻塞 `run.completed`、异步未完成前新 Run 无间隙保留历史、异步失败暴露 `summaryStatus='failed'` + `summaryError`、跨 Thread 同 `resourceId` 记忆召回、并发 `409`、归档 `409` 与 `/memories` CRUD/search）。

- [ ] **T7** 分布式 `WorkerRuntime` / `WorkerExecutor` 接入 Thread / Memory / 围栏终态沉淀与 PG 16 多节点验收（AC-5）
  - 依赖：T4, T5a, T5b（与 T6 并行，零文件重叠）
  - 预计改动文件：`apps/api/src/distributed/worker-executor.ts`, `apps/api/src/distributed/worker-runtime.ts`, `apps/api/src/thread-memory-distributed.pg.test.ts`
  - 完成标准：`npx vitest run apps/api/src/thread-memory-distributed.pg.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；验证分布式 Worker 在 `runs` 迁入终态**之前**完成带 `fence` 的 `saveRunCompaction` / `completeTurn` / `upsertMemory` / `memory.stored` 事件写入（并在并发 `cancelling` 竞争时回补轮次为 `cancelled`），终态后派发异步滚动摘要且 `WorkerRuntime.stop()` 排空取消后台任务；真实 PG 16 + 双无状态 API + 多 Worker 验收覆盖跨节点查询/SSE/搜索、跨 API 并发提交同 Thread 严格 1 `202` + 1 `409`、失租僵尸 Worker-1 零脏写 `thread_turns`/`memory_items`、Worker-2 接管精确沉淀 1 条 `mem:${runId}:report`，以及真实子进程 `SIGKILL` + Reaper 收敛后 Thread 自动自愈接受新一轮 Run。

- [ ] **T8** `main.ts` 三模式贯通 Thread / Memory 装配、导出汇总与全量门禁验收（AC-6）
  - 依赖：T6, T7
  - 预计改动文件：`apps/api/src/main.ts`, `apps/api/src/index.ts`, `apps/api/src/thread-memory-main.test.ts`
  - 完成标准：`npx vitest run apps/api/src/thread-memory-main.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；验证 `startRuntime` 在 `single`（内存与 PG）、`api`、`worker` 三模式下完整装配 `DeterministicHashEmbeddingProvider`、`ThreadStore`、`MemoryStore`、`createDemoCompactionModel()`、启动日志输出 §3.5 新增 9 行路由且 `close()` 先排空后台摘要与停机再释放数据库连接；`apps/api/src/index.ts` 导出新增模块；模块 1–6 既有 132 项与模块 7 全量测试全绿，全部手写源码文件 `<= 1000` 行，smoke run 通过。
