# 模块 1：执行循环与工具契约（学习笔记）

> **定位**：把无状态、不可控的大模型，封装成单机、确定性受控的最小执行循环。
> **关联可视化**：
> - 阶段二白板原理图：[module-01-execution-loop-whiteboard.jpg](./assets/module-01-execution-loop-whiteboard.jpg)
> - 阶段三源码流程图：[module-01-mastra-source-map.html](../docs/module-01-mastra-source-map.html)

---

## 一、目标、验收标准与边界

### 1.1 验收标准
1. **最小循环闭环**：完成多轮 `LLM ⇄ Tool` 交互，产出结构化诊断结论。
2. **无效参数覆盖**：Mock 模型传非法参数（类型错误或 `startLine > endLine`）时，工具 `execute()` 不被调用、循环不崩溃，结构化错误回喂模型后可自我修正。
3. **工具失败覆盖**：工具内部抛异常时被捕获并分类为结构化错误回喂，模型可据此诚实降级。
4. **重复调用与预算上限覆盖**：同一工具 + 相同语义参数（含 key 顺序不同）重复调用触发熔断，以及步数 / Token 预算超限时，循环带着明确的权威 `stopReason` 终止。
5. **证据门禁覆盖**：每份成功接受的诊断都必须包含**真实读过的日志行号**，或者**非空的缺失证据说明**（两者缺一不可，且不允许编造未读行号）。

### 1.2 本模块边界
- **只做**：单进程、内存内单次 Run 执行循环、工具契约、预算/熔断与证据校验。
- **暂不做**：HTTP/SSE 异步流（M2）、PostgreSQL 持久化与 Checkpoint（M3）、多 Worker 调度与租约（M4）、租户鉴权/审批/沙箱（M5–M6）。

---

## 二、前置基础知识要点（已扫盲）

- **A1 `tool_call_id` 配对**：由模型/API 服务端在 `assistant` 消息的 `tool_calls` 中生成；宿主机执行工具后，必须为**每一个** `tool_call_id` 回传一条 `role: "tool"` 消息（哪怕失败也要回传错误结果），紧跟在 `assistant` 消息后且不可缺漏，工程上建议按原 `tool_calls` 顺序回写。
- **A2 `finish_reason`**：`tool_calls` 表示本轮请求了工具调用、`stop` 表示模型自然结束、`length` 表示触达单次输出 Token 上限（可能截断 JSON）。
- **A3 `description` vs `JSON Schema`**：`description` 是给模型看的自然语言软约束；`JSON Schema`（即工具定义里的 `parameters`）是机器可读的硬契约。不同厂商 API 外层信封和 Schema 支持子集有细微差异，业务层只写一份标准定义，由底层兼容层（如 Mastra 的 `schema-compat`）做翻译。即使传了 JSON Schema，**宿主机仍必须做二次校验**（防非 strict 模型、防 `length` 截断、防跨字段不变量违背、守住不可信输入安全底线）。
- **B1 Zod**：运行时校验 + 静态类型（`z.infer`）单一事实来源。循环中优先用 `safeParse()`（不抛异常，返回 `{ success: true, data } | { success: false, error }`），用 `superRefine()` 校验跨字段不变量（如 `startLine <= endLine`、证据与缺失说明二选一）。
- **B2 泛型 `<T>` 与可区分联合类型**：泛型像“带空位的通用快递盒”（如 `ToolResult<T>`）；可区分联合类型靠字面量标签字段（如 `ok: true | false`）消灭自相矛盾的脏数据并触发 TypeScript 类型收窄。
- **B3 稳定 JSON 序列化（Stable Stringify）**：序列化对象前递归对 key 按字母排序，避免 `{ a: 1, b: 2 }` 与 `{ b: 2, a: 1 }` 绕过重复调用检测。
- **C1 依赖注入与脚本化 Mock 模型**：循环只依赖 `LanguageModel` 接口，测试时注入 `ScriptedMockModel` 按轮次脚本化返回，以 0 费用、毫秒级、100% 确定性地复现各类故障边界。

---

## 三、核心原理拆解

![Agent Execution Loop & Tool Contract](./assets/module-01-execution-loop-whiteboard.jpg)

### 3.1 四个职责严格隔离的核心对象

| 核心对象 | 所属层面 | 信任等级 | 运行期可变性 | 模型能否看见 | 核心职责与后续演进 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`ModelContext` (`messages[]`)** | 数据面 | 不可信 | 仅追加 | **能看见** | 存放 `system / user / assistant / tool` 对话历史；受 Prompt 注入风险和上下文裁剪影响，绝不承载控制面状态。 |
| **`ToolRegistry` (`Map<name, Tool>`)** | 契约层 | 可信 | 严格只读 | 仅看 Schema | 维护工具白名单、`description`、`inputSchema(Zod)` 与 `execute`；防止模型伪造工具或绕过契约。 |
| **`LoopState`** | 控制面 | 可信 | 引擎私有更新 | **不可见** | 维护 `stepCount`、`usage`、`callSignatureCounts`、`observedLogLines`（真实读过的日志行号 `Set<number>`）与 `trace`；是模块 3 Checkpoint 持久化的核心对象。 |
| **`LoopOutcome`** | 输出契约 | 可信 | 终态不可变 | **不可见** | 对外返回的权威结案报告：`status`（`completed` / `stopped`）、`stopReason`、`report?` 以及汇总的 `stepCount`、`usage`、`trace`。 |

### 3.2 执行主循环与 5 道护栏顺序

1. **护栏 1（步数前置检查）**：发起 LLM 调用前检查 `stepCount >= maxSteps`，超限直接以 `max_steps` 终止。
2. **护栏 2（Token 账单结算）**：`model.generate()` 返回后累加真实 `usage`，若 `usage.total > maxTotalTokens`，立即以 `token_budget_exceeded` 终止。
3. **护栏 3（重复调用熔断）**：在参数校验之前，先计算 `sig = "${name}:${stableStringify(rawArgs)}"` 并累计计数；超限立即以 `repeated_tool_call_limit` 终止。
4. **护栏 4（工具契约防火墙）**：查白名单 → Zod `safeParse(rawArgs)` → `try/catch execute(validArgs)`；失败不崩溃，转为结构化错误回喂模型；成功读取日志时由宿主机将真实行号写入 `LoopState.observedLogLines`。
5. **护栏 5（诊断证据门禁）**：模型无 `tool_calls` 输出最终 JSON 时，校验 Zod 结构（含 `superRefine` 二选一不变量）以及每条 `evidence.lineNumber ∈ LoopState.observedLogLines`；不通过则回喂错误要求修正（受步数与 Token 预算兜底）。

### 3.3 三个关键设计权衡（Trade-off）

1. **工具报错直接中止 vs 回喂模型**：推荐回喂结构化错误给模型自我修正或诚实降级，同时靠 `maxSteps` + `repeated_tool_call_limit` 兜底防死循环。
2. **重复调用按“连续”还是“单次 Run 累计”**：累计计数能同时拦住 `A→A→A` 和 `A→B→A→B` 两种震荡死循环，更适合只读排障工具；未来若引入轮询类工具再单独配置策略。
3. **Token 预算事前估算 vs 事后结算**：事后用真实 `usage` 结算精确不漂移，配合“单次工具输出最大字符截断”防止单轮把预算打穿。

### 3.4 四个高频工程坑点
1. 只校验 `lineNumber` 是正整数，却不用 `LoopState.observedLogLines` 核验行号真实性。
2. 把重复调用检测放在参数校验之后，导致模型反复传同一个非法参数无法熔断。
3. 同轮多 `tool_calls` 中途熔断时留下未配对消息又误触发下一次模型调用。
4. 最终诊断 JSON 不合法时静默放行，或无限打回重写却不计入 `stepCount`。

---

## 四、Mastra 核心源码对照（待阶段三补充）
- _待完成阶段三后沉淀核心结论与“框架保什么 / 不保什么”对照表。_

## 五、关键边界自检记录（待阶段四补充）
- _待完成阶段四逐题自检后沉淀易错点解析。_

## 六、从零实现与验收证据（待阶段五补充）
- _待完成阶段五编码与 Vitest 验收后沉淀测试结果与待演进点。_
