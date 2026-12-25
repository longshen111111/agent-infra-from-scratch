# TASKS — 模块 5：Human-in-the-Loop（人工审批挂起与恢复）

## 目标
先将仓库根目录已存在的 `PRD.md` 提交并推送到 `origin/main`（已完成：`93cd86a`），然后严格按 `PRD.md` 实现模块 5（Human-in-the-Loop 人工审批挂起与恢复），并补齐 `AGENTS.md` 门禁要求。

### 基线与可度量目标值
- **基线（`93cd86a`）**：`npm run typecheck` 通过；`npm test` 5 个测试文件 **41 / 41 通过**。
- **目标值**：
  1. 高风险工具未获人工批准前实际执行次数严格为 `0`；批准后精确执行 `1` 次；拒绝后严格为 `0` 次。
  2. 挂起进入 `waiting_approval` 后，Worker 并发槽位与 PG 租约（`lease_owner` / `lease_expires_at`）立即释放，`maxConcurrency=1` Worker 可立刻认领并完成其他排队任务。
  3. 审批恢复后复用挂起前 Checkpoint，不重跑挂起前 LLM 与同轮已成功的前置只读工具，`stepCount` 与 `usage` 零重复计费。
  4. 模块 1–4 既有 **41 / 41** 项测试保持全绿（0 回归），新增模块 5 验收测试（AC-1 ~ AC-6）全量通过。
  5. 跨平台 `verify` 门禁（类型检查、`noUnusedLocals`/`noUnusedParameters`、单文件 ≤ 1000 行、多 worktree 隔离测试、一次真实运行 smoke test）在 Windows/macOS/Linux 三平台 CI 绿灯，退出码为 `0`。

### 需人工提供的外部项
- 无（本地 PostgreSQL 16 服务已就绪，Git 远端推送可用）。

### 规则与决策记录
- `AGENTS.md` 与 `REVIEW.md` 已核对，无重复或冲突内容；未改动规则文件（待 T1 填入 `verify` 命令）。
- 主分支三处前置配置已核对：`CLAUDE.md`（`@AGENTS.md`）、`.worktreeinclude`（`.env`）、`.gitattributes`（`* text=auto eol=lf`）。
- 决策（取推荐选项）：正常审批挂起不消耗 `max_attempts` 失败重试额度，通过 `suspendRunForApproval` 中将本次合法执行的 `attempt_count` 回退 1（`GREATEST(attempt_count - 1, 0)`）实现，避免新增冗余列同时保留真实崩溃的毒丸保护与 `fencing_token` 单调递增。
- 决策（取推荐选项）：为满足多 worktree 并行跑 `verify` 时的 PG 隔离，`scripts/verify.mjs` 自动为每次运行创建独立临时 PostgreSQL 数据库并在 `finally` 中 `DROP DATABASE WITH (FORCE)` 清理。
- 决策（取推荐选项）：未使用代码机械检查采用 TypeScript 原生 `noUnusedLocals` + `noUnusedParameters`（离线跨平台、零新增依赖）；若后续需要跨文件未用导出扫描（如 `knip`），另行提案引入。
- 计划审查修订（吸收 `reviewer` 报告 `atbqa8tr6wplcdd0sbyfqfji` 全部 3 项阻断与 3 项待修）：
  - T2 纳入 `apps/api/src/run-manager.ts` 与 `apps/api/src/distributed/worker-runtime.ts` 对 `LoopOutcome` 新分支的最小类型收窄，解除跨包 `tsc` 阻塞；
  - 完整贯通 `approvalTimeoutMs`（PG `runs.approval_timeout_ms` 列 + Store + HTTP API + Worker）、`GET /approvals/:approvalId`、`pendingApprovalId` 以及 `claimNextRun` 审批恢复 `run.resumed` 判定（结合 `started_at IS NOT NULL`）；
  - 原 T4 拆分为 T4（契约 + `InMemoryRunStore`）与 T5（`PgRunStore` + `pg-approval-store.ts`）；原 T6 拆分为 T6（纯重构拆分 `worker-runtime.ts`）与 T8（分布式 HITL 接入 + 分拆测试文件 AC-3/4 与 AC-5/6）；
  - T9 显式纳入 `packages/core/src/stable-json.ts` 未使用导入清理；
  - T10 纳入既有 PG 测试与 `main.ts` 的 Windows/macOS/Linux 跨平台兼容改造及 `smoke-run.mjs`；
  - T11 明确三平台 PG 16 启动方案与可命令验证的结构校验。

---

## 任务清单

- [x] **T1** 建立最小版跨平台 `verify` 脚本并写入 `AGENTS.md` 门禁（`dev-1`，`d89ff73`）
  - 依赖：无
  - 预计改动文件：`scripts/verify.mjs`, `package.json`, `AGENTS.md`
  - 完成标准：`node scripts/verify.mjs` 退出码为 0，依次通过 `tsc --noEmit` 与既有 41 项测试（PG 使用自动创建并自动清理的临时隔离库，不扫描 `.cindy-worktrees/`），且 `AGENTS.md` 门禁命令已填入 `node scripts/verify.mjs`。

- [x] **T2** 实现 `@agent-infra/core` 工具审批契约与执行循环断点挂起/恢复（AC-1）（`dev-2`，`6256af5`）
  - 依赖：T1（先在独立分支开工并 commit，待 T1 合并后 merge 主分支跑 verify）
  - 预计改动文件：`packages/core/src/types.ts`, `packages/core/src/tool.ts`, `packages/core/src/loop.ts`, `packages/core/src/approval.test.ts`, `apps/api/src/run-manager.ts`, `apps/api/src/distributed/worker-runtime.ts`
  - 完成标准：`npx vitest run packages/core/src/approval.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；全仓 `tsc --noEmit` 无错误（对 `run-manager.ts` 与 `worker-runtime.ts` 做 `LoopOutcome` 最小类型收窄）；AC-1 覆盖同轮多工具 `[readLogs, createTicket, postNotice]` 挂起、批准后精确执行 1 次且不重跑 LLM/前置工具与零重复计费、拒绝后严格执行 0 次并回注确定性拒绝消息、非法参数不触发审批与恢复参数缺失显式抛错。

- [x] **T3** 扩展 7 态状态机、审批类型契约与 PostgreSQL Schema（`run_approvals` 与 `checkpoints` 演进）（`dev-3`，`c671cf5`）
  - 依赖：T1（与 T2 并行先开工并 commit，待 T1 合并后 merge 主分支跑 verify）
  - 预计改动文件：`apps/api/src/state-machine.ts`, `apps/api/src/approvals.ts`, `apps/api/src/db/schema.ts`, `apps/api/src/approval-schema.test.ts`
  - 完成标准：`npx vitest run apps/api/src/approval-schema.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；验证 7 态状态机全部合法/非法迁移、`ensureSchema` 幂等升级既有 `runs.status` 约束、`runs.approval_timeout_ms` 列、`checkpoints.pending_approval_json` 列、`run_approvals` 表与唯一约束/部分索引及 `truncateAllTables` 清理生效。

- [x] **T4** 扩展 `RunStore` 审批契约与 `InMemoryRunStore` 实现（`dev-2`，`056e774`）
  - 依赖：T1, T2, T3
  - 预计改动文件：`apps/api/src/run-store.ts`, `apps/api/src/index.ts`, `apps/api/src/db/pg-run-store.ts`（仅新增接口最小显式抛错占位，待 T5 实现）, `apps/api/src/in-memory-approval-store.test.ts`
  - 完成标准：`npx vitest run apps/api/src/in-memory-approval-store.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；覆盖新增事件类型（`approval.requested` / `run.suspended` / `approval.decided`）、`RunRecord`（`pendingApprovalId` / `approvalTimeoutMs`）、`InMemoryRunStore` 的 `suspendRunForApproval`（含 fence 校验与清租约）、`decideApproval`（幂等/冲突/回 `queued`）、`getApproval`、`listApprovalsByRun`、`loadRecoveryState`（含 `pendingApproval` 与 `approvalResolution`）、`waiting_approval -> cancelled` 联动取消及 `reapExpiredApprovals`。

- [x] **T5** 实现 `PgRunStore` 与 `pg-approval-store.ts` 审批原子事务与恢复判定（`dev-1`，`70fe525`）
  - 依赖：T1, T4
  - 预计改动文件：`apps/api/src/db/pg-run-store.ts`, `apps/api/src/db/pg-approval-store.ts`, `apps/api/src/db/pg-approval-store.test.ts`
  - 完成标准：`npx vitest run apps/api/src/db/pg-approval-store.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；PG 实现 `approval_timeout_ms` 持久化、`getRun` 返回 `pendingApprovalId`、`commitStepCheckpoint` 同 step `DO UPDATE`、`loadRecoveryState` 关联恢复 `approvalResolution`、`claimNextRun` 对已开始过的 `queued` 任务（`started_at IS NOT NULL`）置 `isRecovery=true` 并发出 `run.resumed`、`suspendRunForApproval` 校验 fence/清租约/回退 `attempt_count`、`decideApproval` 固定锁序（先 `runs` 后 `run_approvals`）并发送 `run_available`/`run_events`、`waiting_approval -> cancelled` 联动取消、`reapExpiredApprovals` 超时收敛，且改动文件均 ≤ 1000 行。

- [x] **T6** 纯重构拆分 `worker-runtime.ts`（零行为变更，满足 ≤ 1000 行）（`dev-1`，`7c8b6a7`）
  - 依赖：T1, T2
  - 预计改动文件：`apps/api/src/loop-events.ts`, `apps/api/src/distributed/worker-runtime.ts`, `apps/api/src/distributed/worker-executor.ts`, `apps/api/src/run-manager.ts`
  - 完成标准：`node scripts/verify.mjs` 退出码为 0；抽取共用 `mapLoopEvent` 到 `loop-events.ts` 并拆分单任务执行与收敛逻辑到 `worker-executor.ts`，既有全部测试零回归，且所有改动文件均 ≤ 1000 行。

- [x] **T7** 实现单机 `RunManager` / `DistributedRunManager` 审批流与 HTTP 审批 API（AC-2）（`dev-3`，`6c5cbc9`）
  - 依赖：T1, T4, T6
  - 预计改动文件：`apps/api/src/run-manager.ts`, `apps/api/src/distributed/distributed-run-manager.ts`, `apps/api/src/server.ts`, `apps/api/src/main.ts`, `apps/api/src/hitl-single.test.ts`
  - 完成标准：`npx vitest run apps/api/src/hitl-single.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；贯通 `POST /runs` 可选 `approvalTimeoutMs`、`GET /runs/:id` 返回 `pendingApprovalId`、`GET /runs/:id/approvals`、`GET /approvals/:approvalId`、`POST /approvals/:approvalId/decision` 与 `waiting_approval` 直接取消；完整通过 AC-2（单机 HTTP/SSE 闭环、并发 `approved`/`rejected` 严格 1 个 200 与 1 个 409、相同 `idempotencyKey` 幂等返回 `changed: false, alreadyDecided: true`、400/404 边界与挂起期取消）。

- [x] **T8** 分布式 `WorkerRuntime` 接入 HITL 挂起、跨 Worker 接管与 Reaper 超时收敛（AC-3 ~ AC-6）（`dev-2`，`df277e6`）
  - 依赖：T1, T5, T6, T7
  - 预计改动文件：`apps/api/src/distributed/worker-runtime.ts`, `apps/api/src/distributed/worker-executor.ts`, `apps/api/src/main.ts`, `apps/api/src/hitl-distributed-flow.pg.test.ts`, `apps/api/src/hitl-distributed-faults.pg.test.ts`
  - 完成标准：`npx vitest run apps/api/src/hitl-distributed-flow.pg.test.ts apps/api/src/hitl-distributed-faults.pg.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；在真实 PostgreSQL 16 上全量通过 AC-3、AC-4、AC-5、AC-6，且全部改动文件均 ≤ 1000 行。

- [x] **T9** 补齐单文件 ≤ 1000 行与未使用代码机械检查并接入 `verify`（`dev-1`，`7df6c8c`）
  - 依赖：T1, T8
  - 预计改动文件：`tsconfig.base.json`, `packages/core/src/stable-json.ts`, `scripts/verify.mjs`, `apps/api/src/distributed-scheduling.pg.test.ts`, `apps/api/src/distributed-scheduling-sse-reaper.pg.test.ts`
  - 完成标准：`node scripts/verify.mjs` 退出码为 0，输出包含 `noUnusedLocals`/`noUnusedParameters` 类型检查通过与手写源码单文件 ≤ 1000 行检查通过（排除 `node_modules/` 与 `.cindy-worktrees/`），模块 1–4 既有 41 项测试零回归。

- [x] **T10** 跨平台测试兼容改造与「一次真实运行（Smoke Run）」接入 `verify`（`dev-3`，`ecf71eb`）
  - 依赖：T1, T7, T9
  - 预计改动文件：`apps/api/src/main.ts`, `apps/api/src/test-helpers/distributed-worker-proc.ts`, `apps/api/src/durable-execution.pg.test.ts`, `apps/api/src/distributed-scheduling.pg.test.ts`, `apps/api/src/distributed-scheduling-sse-reaper.pg.test.ts`, `scripts/smoke-run.mjs`, `scripts/verify.mjs`
  - 完成标准：`node scripts/smoke-run.mjs` 与 `node scripts/verify.mjs` 退出码均为 0；移除测试与脚本中 Unix 专属 `vite-node` 路径和 `SIGKILL`/`SIGTERM` 平台假设，`main.ts` 支持 `PORT=0` 输出实际绑定地址与跨平台优雅关停，`smoke-run.mjs` 真实启动本地服务走通 `POST /runs` -> SSE `run.completed` 并干净退出。

- [x] **T11** 添加三平台 CI 工作流（`.github/workflows/verify.yml`）（`dev-1`，`abf9f8c`）
  - 依赖：T10
  - 预计改动文件：`.github/workflows/verify.yml`
  - 完成标准：运行 `node -e "const fs=require('fs');const s=fs.readFileSync('.github/workflows/verify.yml','utf8');for(const k of ['ubuntu-latest','macos-latest','windows-latest','node scripts/verify.mjs'])if(!s.includes(k))process.exit(1);console.log('workflow ok')"` 与 `node scripts/verify.mjs` 退出码均为 0；工作流为三平台均配置本地 PostgreSQL 16 服务并执行同一条 `node scripts/verify.mjs`。

- [x] **T12** 修复 Windows CI 中 `child.kill('SIGKILL')` 退出信号断言（CI run `51781766182` 失败修复）（`dev-3`，`fe8cda6`）
  - 依赖：T11
  - 预计改动文件：`apps/api/src/durable-execution.pg.test.ts`, `apps/api/src/distributed-scheduling.pg.test.ts`, `apps/api/src/distributed-scheduling-sse-reaper.pg.test.ts`
  - 完成标准：`node scripts/verify.mjs` 退出码为 0，三处子进程强杀退出均统一严格断言 `expect(killExit.signal).toBe('SIGKILL')`（与 Node 22 在 Linux/macOS/Windows 的实际 libuv 行为一致），合并推送后三平台 CI 全绿。
