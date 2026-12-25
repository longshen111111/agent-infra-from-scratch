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
  5. 跨平台 `verify` 门禁（类型检查、未使用代码检查、单文件 ≤ 1000 行、多 worktree 隔离测试、一次真实运行 smoke test）退出码为 `0`，三平台 CI 绿灯。

### 需人工提供的外部项
- 无（本地 PostgreSQL 16 服务已就绪，Git 远端推送可用）。

### 规则与决策记录
- `AGENTS.md` 与 `REVIEW.md` 已核对，无重复或冲突内容；未改动规则文件（待 T1 填入 `verify` 命令）。
- 主分支三处前置配置已核对：`CLAUDE.md`（`@AGENTS.md`）、`.worktreeinclude`（`.env`）、`.gitattributes`（`* text=auto eol=lf`）。
- 决策（取推荐选项）：正常审批挂起不消耗 `max_attempts` 失败重试额度，通过 `suspendRunForApproval` 中将本次合法执行的 `attempt_count` 回退 1（`GREATEST(attempt_count - 1, 0)`）实现，避免新增冗余列同时保留真实崩溃的毒丸保护与 `fencing_token` 单调递增。
- 决策（取推荐选项）：为满足多 worktree 并行跑 `verify` 时的 PG 隔离，`scripts/verify.mjs` 自动为每次运行创建独立临时 PostgreSQL 数据库并在 `finally` 中 `DROP DATABASE WITH (FORCE)` 清理。

---

## 任务清单

- [ ] **T1** 建立最小版跨平台 `verify` 脚本并写入 `AGENTS.md` 门禁
  - 依赖：无
  - 预计改动文件：`scripts/verify.mjs`, `package.json`, `AGENTS.md`
  - 完成标准：`node scripts/verify.mjs` 退出码为 0，依次通过 `tsc --noEmit` 与既有 41 项测试（PG 使用自动创建并自动清理的临时隔离库，不扫描 `.cindy-worktrees/`），且 `AGENTS.md` 门禁命令已填入 `node scripts/verify.mjs`。

- [ ] **T2** 实现 `@agent-infra/core` 工具审批契约与执行循环断点挂起/恢复（AC-1）
  - 依赖：T1（可提前在独立分支开工，待 T1 合并后 merge 主分支跑 verify）
  - 预计改动文件：`packages/core/src/types.ts`, `packages/core/src/tool.ts`, `packages/core/src/loop.ts`, `packages/core/src/approval.test.ts`
  - 完成标准：`npx vitest run packages/core/src/approval.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；AC-1 覆盖同轮多工具 `[readLogs, createTicket, postNotice]` 挂起、批准后精确执行 1 次且不重跑 LLM/前置工具与零重复计费、拒绝后严格执行 0 次并回注确定性拒绝消息、非法参数不触发审批与恢复参数缺失显式抛错。

- [ ] **T3** 扩展 7 态状态机、审批类型契约与 PostgreSQL Schema（`run_approvals` 与 `checkpoints` 演进）
  - 依赖：T1（可与 T2 并行提前开工，待 T1 合并后 merge 主分支跑 verify）
  - 预计改动文件：`apps/api/src/state-machine.ts`, `apps/api/src/approvals.ts`, `apps/api/src/db/schema.ts`, `apps/api/src/approval-schema.test.ts`
  - 完成标准：`npx vitest run apps/api/src/approval-schema.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；验证 7 态状态机全部合法/非法迁移、`ensureSchema` 幂等升级既有 `runs` 约束与 `checkpoints.pending_approval_json`、`run_approvals` 唯一约束与索引及 `truncateAllTables` 清理生效。

- [ ] **T4** 实现 `RunStore` 审批原子操作与持久化集成（`InMemoryRunStore` & `PgRunStore`）
  - 依赖：T1, T2, T3
  - 预计改动文件：`apps/api/src/run-store.ts`, `apps/api/src/db/pg-run-store.ts`, `apps/api/src/db/pg-approval-store.ts`, `apps/api/src/index.ts`, `apps/api/src/db/pg-approval-store.test.ts`
  - 完成标准：`npx vitest run apps/api/src/db/pg-approval-store.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；内存与 PG 均通过 `suspendRunForApproval`（含 fence 校验与清租约、不消耗 `attempt_count`）、`decideApproval`（先锁 `runs` 后锁 `run_approvals`、幂等重放与冲突、回 `queued` 触发 `run_available`/`run_events`）、`loadRecoveryState` 恢复 `pendingApproval + approvalResolution`、`waiting_approval -> cancelled` 联动取消与 `reapExpiredApprovals` 测试，且改动文件均 ≤ 1000 行。

- [ ] **T5** 实现单机 `RunManager` / `DistributedRunManager` 审批流与 HTTP 审批 API（AC-2）
  - 依赖：T1, T4
  - 预计改动文件：`apps/api/src/loop-events.ts`, `apps/api/src/run-manager.ts`, `apps/api/src/distributed/distributed-run-manager.ts`, `apps/api/src/server.ts`, `apps/api/src/main.ts`, `apps/api/src/hitl-single.test.ts`
  - 完成标准：`npx vitest run apps/api/src/hitl-single.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；完整通过 AC-2（单机 HTTP/SSE 审批闭环、`GET /runs/:id` 返回 `waiting_approval` 与 `pendingApprovalId`、并发 `approved`/`rejected` 严格 1 个 200 与 1 个 409、相同 `idempotencyKey` 幂等返回 `changed: false, alreadyDecided: true`、400/404 边界与挂起期取消）。

- [ ] **T6** 拆分 `worker-runtime.ts` 并集成分布式 HITL 挂起、跨 Worker 接管与 Reaper 超时收敛（AC-3 ~ AC-6）
  - 依赖：T1, T4, T5
  - 预计改动文件：`apps/api/src/distributed/worker-runtime.ts`, `apps/api/src/distributed/worker-executor.ts`, `apps/api/src/hitl-distributed.pg.test.ts`
  - 完成标准：`npx vitest run apps/api/src/hitl-distributed.pg.test.ts` 与 `node scripts/verify.mjs` 退出码均为 0；在真实 PostgreSQL 16 上全量通过 AC-3、AC-4、AC-5、AC-6，且 `worker-runtime.ts`、`worker-executor.ts` 与 `hitl-distributed.pg.test.ts` 均 ≤ 1000 行。

- [ ] **T7** 补齐单文件 ≤ 1000 行与未使用代码机械检查并接入 `verify`
  - 依赖：T1, T6
  - 预计改动文件：`tsconfig.base.json`, `scripts/verify.mjs`, `apps/api/src/distributed-scheduling.pg.test.ts`, `apps/api/src/distributed-scheduling-sse-reaper.pg.test.ts`
  - 完成标准：`node scripts/verify.mjs` 退出码为 0，输出包含 `noUnusedLocals`/`noUnusedParameters` 类型检查与手写源码单文件 ≤ 1000 行检查通过（排除 `node_modules/` 与 `.cindy-worktrees/`），且模块 1–4 既有 41 项测试零回归。

- [ ] **T8** 补齐「一次真实运行（Smoke Run）」检查并接入 `verify`
  - 依赖：T1, T5, T7
  - 预计改动文件：`scripts/smoke-run.mjs`, `scripts/verify.mjs`
  - 完成标准：`node scripts/smoke-run.mjs` 与 `node scripts/verify.mjs` 退出码均为 0；真实启动本地 `MODE=single` 服务（动态端口），走通 `POST /runs` -> SSE `GET /runs/:id/events` -> `completed` 诊断报告 -> 优雅关闭子进程。

- [ ] **T9** 添加三平台 CI 工作流（`.github/workflows/verify.yml`）
  - 依赖：T8
  - 预计改动文件：`.github/workflows/verify.yml`
  - 完成标准：`.github/workflows/verify.yml` 包含 `ubuntu-latest`、`macos-latest`、`windows-latest` 矩阵且均运行 `node scripts/verify.mjs`，YAML 语法合法且 `node scripts/verify.mjs` 退出码为 0。
