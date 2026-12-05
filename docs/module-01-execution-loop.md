# 模块 1：执行循环与工具契约 — 设计与验收笔记

## 1. 核心架构与数据边界

本模块在 `packages/core/src` 中实现了单机、确定性受控的最小执行循环，严格隔离两类数据：

- **不可信数据面（`messages[]`）**：仅追加模型可见对话与工具返回结果，受上下文与 Token 预算约束。
- **可信控制面（`LoopState`）**：1:1 绑定单次 `runId`，维护 `stepCount`、`usage`、`callSignatureCounts`（重复调用指纹计数）、`observedLogLines`（宿主机真实读过的日志行号 `Set<number>`）与结构化 `trace`。
- **权威终态（`LoopOutcome`）**：剥离模型厂商的 `finishReason`，返回可区分联合类型（`completed` / `stopped` + 明确 `stopReason`）。

## 2. 5 道护栏与执行顺序

1. **步数前置检查（`maxSteps`）**：发 LLM 请求前检查 `stepCount >= maxSteps`，防止超步调用。
2. **真实 Token 预算结算（`maxTotalTokens`）**：每次模型返回后累加真实 `usage.totalTokens`，超限立即硬停。
3. **重复调用熔断（`repeated_tool_call_limit`）**：使用 `stableStringify`（按键名排序）生成 `toolName:stableArgs` 指纹，**排在 Zod 参数校验之前**计数，同时拦截重复合法查询、重复非法参数与幻觉工具名死循环。
4. **工具契约防火墙（`executeToolSafely`）**：
   - 工具不存在 ──▶ 返回 `TOOL_NOT_FOUND`（不崩溃）；
   - `normalizeNullishInput` + `Zod.safeParse` ──▶ 非法参数绝不调用 `execute()`，回喂结构化 `INVALID_ARGUMENTS` 并在轨迹中仅记录脱敏 `issuePaths`；
   - 运行异常三态分流：`FGADeniedError` 直接 `re-throw` 硬中断；`abortSignal` 取消优先归类为 `aborted`（绝不记为 `error`）；普通错误返回 `TOOL_EXECUTION_ERROR` 回喂模型；返回值经 `ensureSerializable` 防循环引用/BigInt 炸毁序列化。
5. **证据门禁（Evidence Gate）**：
   - `DiagnosticReportSchema`（`superRefine`）强制 `evidence.length > 0` 或 `missingEvidenceReason` 非空至少满足其一；
   - 核验每条 `evidence.lineNumber ∈ LoopState.observedLogLines`，拦截幻觉编造行号并打回重写（由 `maxSteps` / `maxTotalTokens` 兜底防死循环）。

## 3. Mastra 源码对照结论

| 能力 | Mastra 源码位置 | 框架是否内置 | 本项目处理 |
| :--- | :--- | :--- | :--- |
| 数据面 vs 控制面隔离 | `loop/loop.ts` (`messageList` vs `RunScope`) | 内置 | `messages[]` vs `LoopState` |
| Nullish 归一化 + 脱敏路径 | `tools/validation.ts` | 内置 | `tool.ts` 实现同类机制 |
| Abort 优先 + FGA 硬中断 + 防爆 | `loop/shared/steps/execute-tool-core.ts` | 内置 | `tool.ts` 三态分流 + `re-throw` |
| 权威终止原因枚举 | `loop/shared/continuation-core.ts` | 内置 | `StopReason` 枚举 |
| 真实 Token 预算硬停 | — | 未内置 | `loop.ts` 护栏 2 自建 |
| 稳定签名重复调用熔断 | — | 未内置 | `stable-json.ts` + 护栏 3 自建 |
| 真实日志行号防幻觉门禁 | — | 未内置 | `observedLogLines` + 护栏 5 自建 |

## 4. 验收证据

运行 `npm run typecheck && npm test`（[loop.test.ts](../packages/core/src/loop.test.ts)）：
- `tsc --noEmit`：0 错误通过。
- `vitest run`：12 / 12 测试全部通过，覆盖正常闭环、无效参数拦截与自修、工具失败与缺失证据降级、换序重复调用熔断、Token 预算硬停（拦截本轮待调工具）、编造行号拦截修正、倔强模型 `max_steps` 兜底、`FGADeniedError` / `abortSignal` 硬中断、幻觉工具名（`TOOL_NOT_FOUND`）拦截与重复熔断、Nullish 归一化与循环引用/BigInt 序列化防爆、非 JSON 纯文本打回自修，以及数据面 vs 控制面隔离。

## 5. 向模块 2 演进的衔接点

模块 2（异步 Run API 与进度流）将直接复用本模块的 `runAgentLoop`，并在外层叠加：
1. `Run` 异步状态机（`pending → running → completed / failed / canceled`）；
2. 单调递增序号（`seq`）的事件日志与 SSE 断线游标续传、重复事件去重；
3. 客户端主动取消接口对接到本模块的 `abortSignal`。
