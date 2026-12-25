import crypto from 'node:crypto';
import {
  runAgentLoop,
  type BudgetConfig,
  type LanguageModel,
  type LoopInitialState,
  type LoopOutcome,
  type LoopProgressEvent,
  type RetryPolicy,
  type ToolDefinition,
} from '@agent-infra/core';
import type { PgRunStore } from '../db/pg-run-store.js';
import type { ClaimedRun, RunEventType, RunRecord } from '../run-store.js';
import type { ClusterEventBus } from './event-bus.js';
import { isLeaseLostError, LeaseLostError, type RunFence } from './fencing.js';

export interface WorkerRunContext {
  run: RunRecord;
  fence: RunFence;
  isRecovery: boolean;
}

export interface WorkerRuntimeOptions {
  workerId?: string;
  store: PgRunStore;
  eventBus: ClusterEventBus;
  model?: LanguageModel;
  modelFactory?: (ctx: WorkerRunContext) => LanguageModel;
  tools?: ToolDefinition[];
  toolsFactory?: (ctx: WorkerRunContext) => ToolDefinition[];
  maxConcurrency?: number;
  leaseMs?: number;
  heartbeatIntervalMs?: number;
  reaperIntervalMs?: number;
  minBackoffMs?: number;
  maxBackoffMs?: number;
  gracefulShutdownMs?: number;
  defaultSystemPrompt?: string;
  defaultBudget?: Partial<BudgetConfig>;
  llmRetryPolicy?: Partial<RetryPolicy>;
  onRunClaimed?: (claimed: ClaimedRun) => void;
  onLeaseLost?: (err: LeaseLostError) => void;
  onError?: (err: Error) => void;
}

interface ActiveRunState {
  runId: string;
  fence: RunFence;
  abortController: AbortController;
  deadlineTimer: ReturnType<typeof setTimeout> | null;
  promise: Promise<void>;
  abortKind: 'none' | 'cancel' | 'lease_lost' | 'shutdown';
  finalized: boolean;
  leaseLostNotified: boolean;
}

const DEFAULT_BUDGET: BudgetConfig = {
  maxSteps: 8,
  maxTotalTokens: 16_000,
  maxRepeatedToolCalls: 2,
};

function mapLoopEvent(event: LoopProgressEvent): {
  type: RunEventType;
  payload: Record<string, unknown>;
} {
  switch (event.type) {
    case 'step_started':
      return { type: 'step.started', payload: { step: event.step } };
    case 'llm_finished':
      return {
        type: 'llm.finished',
        payload: {
          step: event.step,
          finishReason: event.finishReason,
          toolCallCount: event.toolCallCount,
          totalTokens: event.totalTokens,
        },
      };
    case 'retry_scheduled':
      return {
        type: 'retry.scheduled',
        payload: {
          step: event.step,
          target: event.target,
          attempt: event.attempt,
          maxAttempts: event.maxAttempts,
          delayMs: event.delayMs,
          reason: event.reason,
        },
      };
    case 'tool_started':
      return {
        type: 'tool.started',
        payload: {
          step: event.step,
          toolCallId: event.toolCallId,
          toolName: event.toolName,
        },
      };
    case 'tool_finished':
      return {
        type: 'tool.finished',
        payload: {
          step: event.step,
          toolCallId: event.toolCallId,
          toolName: event.toolName,
          status: event.status,
          ...(event.errorCode ? { errorCode: event.errorCode } : {}),
        },
      };
    case 'evidence_gate':
      return {
        type: 'evidence.gate',
        payload: {
          step: event.step,
          passed: event.passed,
          detail: event.detail,
        },
      };
  }
}

/**
 * 模块 4：分布式 Worker 执行运行时
 *
 * 核心防线：
 * 1. Claiming Loop + Slot 并发控制 + wakeupPending 门铃防丢信号 + 抖动指数退避；
 * 2. 单 Worker 批量租约续期（renewLeases）+ 本地 TTL 截止定时器双保险（ExecutionOwnershipGuard）；
 * 3. 全链路 Fencing Token 护栏（appendEvent / commitStepCheckpoint / transitionRunWithEvent / 工具副作用写入），
 *    一旦遭遇 LeaseLostError 立即静默退出，绝不覆写 runs.status；
 * 4. 定期执行 Reaper 清理毒丸任务（超过 max_attempts）与孤儿 cancelling 任务；
 * 5. 优雅停机（stop）：立即停止抢新任务、保活心跳等待在途任务收尾、超时后中断并释放剩余租约。
 */
export class WorkerRuntime {
  private readonly _workerId: string;
  private readonly store: PgRunStore;
  private readonly eventBus: ClusterEventBus;
  private readonly model?: LanguageModel;
  private readonly modelFactory?: (ctx: WorkerRunContext) => LanguageModel;
  private readonly tools?: ToolDefinition[];
  private readonly toolsFactory?: (ctx: WorkerRunContext) => ToolDefinition[];
  private readonly maxConcurrency: number;
  private readonly leaseMs: number;
  private readonly heartbeatIntervalMs: number;
  private readonly reaperIntervalMs: number;
  private readonly minBackoffMs: number;
  private readonly maxBackoffMs: number;
  private readonly gracefulShutdownMs: number;
  private readonly defaultSystemPrompt?: string;
  private readonly defaultBudget: BudgetConfig;
  private readonly llmRetryPolicy?: Partial<RetryPolicy>;
  private readonly onRunClaimed?: (claimed: ClaimedRun) => void;
  private readonly onLeaseLost?: (err: LeaseLostError) => void;
  private readonly onError?: (err: Error) => void;

  private readonly activeRuns = new Map<string, ActiveRunState>();
  private running = false;
  private stopping = false;
  private stopPromise: Promise<void> | null = null;

  private unsubAvailable: (() => void) | null = null;
  private unsubCancel: (() => void) | null = null;
  private unsubReconnect: (() => void) | null = null;

  private heartbeatTimer: ReturnType<typeof setInterval> | null = null;
  private reaperTimer: ReturnType<typeof setInterval> | null = null;
  private heartbeatPromise: Promise<void> | null = null;
  private reaperPromise: Promise<void> | null = null;
  private reconcileCancelPromise: Promise<void> | null = null;
  private claimLoopPromise: Promise<void> | null = null;

  private wakeupPending = false;
  private wakeResolver: (() => void) | null = null;
  private sleepTimer: ReturnType<typeof setTimeout> | null = null;
  private slotResolver: (() => void) | null = null;
  private currentBackoffMs: number;

  constructor(options: WorkerRuntimeOptions) {
    if (!options.model && !options.modelFactory) {
      throw new Error('WorkerRuntime requires either `model` or `modelFactory`');
    }

    const maxConcurrency = options.maxConcurrency ?? 4;
    if (!Number.isInteger(maxConcurrency) || maxConcurrency < 1) {
      throw new Error('WorkerRuntime `maxConcurrency` must be an integer >= 1');
    }

    const leaseMs = options.leaseMs ?? 15_000;
    if (!Number.isFinite(leaseMs) || leaseMs < 100) {
      throw new Error('WorkerRuntime `leaseMs` must be >= 100ms');
    }

    const minBackoffMs = options.minBackoffMs ?? 100;
    const maxBackoffMs = Math.max(minBackoffMs, options.maxBackoffMs ?? 2_000);

    this._workerId = options.workerId ?? `worker-${process.pid}-${crypto.randomUUID().slice(0, 8)}`;
    this.store = options.store;
    this.eventBus = options.eventBus;
    this.model = options.model;
    this.modelFactory = options.modelFactory;
    this.tools = options.tools;
    this.toolsFactory = options.toolsFactory;
    this.maxConcurrency = maxConcurrency;
    this.leaseMs = leaseMs;
    this.heartbeatIntervalMs =
      options.heartbeatIntervalMs ??
      Math.min(Math.max(200, Math.floor(leaseMs / 3)), Math.max(50, Math.floor(leaseMs / 2)));
    this.reaperIntervalMs = options.reaperIntervalMs ?? 5_000;
    this.minBackoffMs = minBackoffMs;
    this.maxBackoffMs = maxBackoffMs;
    this.gracefulShutdownMs = options.gracefulShutdownMs ?? 10_000;
    this.defaultSystemPrompt = options.defaultSystemPrompt;
    this.defaultBudget = {
      maxSteps: options.defaultBudget?.maxSteps ?? DEFAULT_BUDGET.maxSteps,
      maxTotalTokens: options.defaultBudget?.maxTotalTokens ?? DEFAULT_BUDGET.maxTotalTokens,
      maxRepeatedToolCalls:
        options.defaultBudget?.maxRepeatedToolCalls ?? DEFAULT_BUDGET.maxRepeatedToolCalls,
    };
    this.llmRetryPolicy = options.llmRetryPolicy;
    this.onRunClaimed = options.onRunClaimed;
    this.onLeaseLost = options.onLeaseLost;
    this.onError = options.onError;
    this.currentBackoffMs = this.minBackoffMs;
  }

  get workerId(): string {
    return this._workerId;
  }

  get activeRunCount(): number {
    return this.activeRuns.size;
  }

  get isRunning(): boolean {
    return this.running && !this.stopping;
  }

  async start(): Promise<void> {
    if (this.running) {
      return;
    }

    this.running = true;
    this.stopping = false;
    this.stopPromise = null;
    this.currentBackoffMs = this.minBackoffMs;

    await this.eventBus.start();

    // 先挂接事件总线再启动拉取循环，确保不遗漏启动窗口内的门铃信号
    this.unsubAvailable = this.eventBus.subscribe('run_available', () => {
      this.resetBackoff();
      this.wakeClaimLoop();
    });

    this.unsubCancel = this.eventBus.subscribe('run_cancel', runId => {
      this.handleCancelSignal(runId);
    });

    this.unsubReconnect = this.eventBus.onReconnect(() => {
      this.resetBackoff();
      this.wakeClaimLoop();
      void this.runHeartbeatTick();
      void this.reconcileActiveCancels();
    });

    this.heartbeatTimer = setInterval(() => {
      void this.runHeartbeatTick();
    }, this.heartbeatIntervalMs);
    this.heartbeatTimer.unref?.();

    if (this.reaperIntervalMs > 0) {
      this.reaperTimer = setInterval(() => {
        void this.runReaperTick();
      }, this.reaperIntervalMs);
      this.reaperTimer.unref?.();
    }

    this.claimLoopPromise = this.claimLoop().catch(err => {
      this.reportError(err);
    });
  }

  async stop(): Promise<void> {
    if (this.stopPromise) {
      return this.stopPromise;
    }
    if (!this.running) {
      return;
    }

    this.stopPromise = this.performStop();
    return this.stopPromise;
  }

  private async performStop(): Promise<void> {
    this.stopping = true;

    // 1. 停止 Reaper 与事件订阅，唤醒并等待拉取循环退出（不再认领新任务）
    if (this.reaperTimer !== null) {
      clearInterval(this.reaperTimer);
      this.reaperTimer = null;
    }
    this.unsubscribeBus();
    this.wakeSlotWaiter();
    this.wakeClaimLoop();

    if (this.claimLoopPromise) {
      await this.claimLoopPromise;
      this.claimLoopPromise = null;
    }

    // 2. 在优雅停机宽限期内保持心跳运行，等待在途任务自然收尾
    if (this.activeRuns.size > 0) {
      const inFlight = [...this.activeRuns.values()].map(a => a.promise);
      await this.waitWithTimeout(Promise.allSettled(inFlight), this.gracefulShutdownMs);
    }

    // 3. 若宽限期结束后仍有未收尾任务，主动中断并显式释放仍持有的租约
    if (this.activeRuns.size > 0) {
      const remaining = [...this.activeRuns.values()];
      for (const active of remaining) {
        if (active.abortKind === 'none') {
          active.abortKind = 'shutdown';
          active.abortController.abort(new Error('Worker graceful shutdown timeout'));
        }
      }

      await Promise.allSettled(remaining.map(a => a.promise));

      for (const active of remaining) {
        if (!active.finalized && active.abortKind !== 'lease_lost') {
          try {
            await this.store.releaseLease(active.fence);
          } catch (err) {
            this.reportError(err);
          }
        }
      }
    }

    // 4. 停止心跳并等待任何已在途的心跳/Reaper 数据库调用结束，防关闭 pool 时竞态报错
    if (this.heartbeatTimer !== null) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
    if (this.sleepTimer !== null) {
      clearTimeout(this.sleepTimer);
      this.sleepTimer = null;
    }
    if (this.heartbeatPromise) {
      await this.heartbeatPromise.catch(() => undefined);
    }
    if (this.reaperPromise) {
      await this.reaperPromise.catch(() => undefined);
    }
    if (this.reconcileCancelPromise) {
      await this.reconcileCancelPromise.catch(() => undefined);
    }

    this.running = false;
  }

  private unsubscribeBus(): void {
    if (this.unsubAvailable) {
      this.unsubAvailable();
      this.unsubAvailable = null;
    }
    if (this.unsubCancel) {
      this.unsubCancel();
      this.unsubCancel = null;
    }
    if (this.unsubReconnect) {
      this.unsubReconnect();
      this.unsubReconnect = null;
    }
  }

  private async waitWithTimeout(promise: Promise<unknown>, timeoutMs: number): Promise<void> {
    if (timeoutMs <= 0) {
      return;
    }
    let timer: ReturnType<typeof setTimeout> | null = null;
    try {
      await Promise.race([
        promise,
        new Promise<void>(resolve => {
          timer = setTimeout(resolve, timeoutMs);
          timer.unref?.();
        }),
      ]);
    } finally {
      if (timer !== null) {
        clearTimeout(timer);
      }
    }
  }

  private handleCancelSignal(runId: string): void {
    const active = this.activeRuns.get(runId);
    if (!active || active.finalized) {
      return;
    }
    if (active.abortKind === 'none') {
      active.abortKind = 'cancel';
      active.abortController.abort(new Error('Run cancelled by cluster'));
    }
  }

  private reconcileActiveCancels(): Promise<void> {
    if (this.stopping || this.reconcileCancelPromise) {
      return this.reconcileCancelPromise ?? Promise.resolve();
    }

    const task = this.doReconcileActiveCancels().finally(() => {
      this.reconcileCancelPromise = null;
    });
    this.reconcileCancelPromise = task;
    return task;
  }

  private async doReconcileActiveCancels(): Promise<void> {
    const runIds: string[] = [];
    for (const active of this.activeRuns.values()) {
      if (!active.finalized && active.abortKind === 'none') {
        runIds.push(active.runId);
      }
    }
    if (runIds.length === 0) {
      return;
    }

    await Promise.all(
      runIds.map(async runId => {
        try {
          const latest = await this.store.getRun(runId);
          if (latest?.status === 'cancelling') {
            this.handleCancelSignal(runId);
          }
        } catch (err) {
          this.reportError(err);
        }
      }),
    );
  }

  private resetBackoff(): void {
    this.currentBackoffMs = this.minBackoffMs;
  }

  private nextBackoffMs(): number {
    const base = this.currentBackoffMs;
    this.currentBackoffMs = Math.min(this.maxBackoffMs, Math.max(this.minBackoffMs, base * 2));
    // ±20% 随机抖动，打散多 Worker 惊群
    const jitterFactor = 0.8 + Math.random() * 0.4;
    return Math.max(10, Math.round(base * jitterFactor));
  }

  private wakeClaimLoop(): void {
    this.wakeupPending = true;
    if (this.sleepTimer !== null) {
      clearTimeout(this.sleepTimer);
      this.sleepTimer = null;
    }
    if (this.wakeResolver !== null) {
      const resolve = this.wakeResolver;
      this.wakeResolver = null;
      this.wakeupPending = false;
      resolve();
    }
  }

  private sleepOrWake(ms: number): Promise<void> {
    if (this.stopping) {
      return Promise.resolve();
    }
    if (this.wakeupPending) {
      this.wakeupPending = false;
      return Promise.resolve();
    }
    return new Promise<void>(resolve => {
      this.wakeResolver = resolve;
      this.sleepTimer = setTimeout(() => {
        this.sleepTimer = null;
        this.wakeResolver = null;
        resolve();
      }, ms);
      this.sleepTimer.unref?.();
    });
  }

  private waitForSlotOrStop(): Promise<void> {
    if (this.stopping || this.activeRuns.size < this.maxConcurrency) {
      return Promise.resolve();
    }
    return new Promise<void>(resolve => {
      this.slotResolver = resolve;
    });
  }

  private wakeSlotWaiter(): void {
    if (this.slotResolver !== null) {
      const resolve = this.slotResolver;
      this.slotResolver = null;
      resolve();
    }
  }

  private async claimLoop(): Promise<void> {
    while (!this.stopping) {
      if (this.activeRuns.size >= this.maxConcurrency) {
        await this.waitForSlotOrStop();
        continue;
      }

      // 在发起 DB 抢占前清空 wakeupPending，确保抢占期间抵达的 run_available 门铃绝不丢失
      this.wakeupPending = false;

      let claimed: ClaimedRun | null = null;
      try {
        claimed = await this.store.claimNextRun({
          workerId: this.workerId,
          leaseMs: this.leaseMs,
        });
      } catch (err) {
        this.reportError(err);
        await this.sleepOrWake(this.nextBackoffMs());
        continue;
      }

      if (claimed) {
        if (this.stopping) {
          // 刚抢到任务但停机信号已生效：不启动新执行，直接释放租约
          try {
            await this.store.releaseLease(claimed.fence);
          } catch (err) {
            this.reportError(err);
          }
          break;
        }
        this.resetBackoff();
        this.startActiveRun(claimed);
        continue;
      }

      await this.sleepOrWake(this.nextBackoffMs());
    }
  }

  private startActiveRun(claimed: ClaimedRun): void {
    const abortController = new AbortController();
    const active: ActiveRunState = {
      runId: claimed.run.runId,
      fence: claimed.fence,
      abortController,
      deadlineTimer: null,
      promise: Promise.resolve(),
      abortKind: 'none',
      finalized: false,
      leaseLostNotified: false,
    };

    this.activeRuns.set(claimed.run.runId, active);
    this.armDeadline(active);

    active.promise = this.executeClaimedRun(claimed, active).finally(() => {
      if (active.deadlineTimer !== null) {
        clearTimeout(active.deadlineTimer);
        active.deadlineTimer = null;
      }
      if (this.activeRuns.get(claimed.run.runId) === active) {
        this.activeRuns.delete(claimed.run.runId);
      }
      this.wakeSlotWaiter();
      if (!this.stopping) {
        this.wakeClaimLoop();
      }
    });
  }

  private armDeadline(active: ActiveRunState): void {
    if (active.deadlineTimer !== null) {
      clearTimeout(active.deadlineTimer);
    }
    active.deadlineTimer = setTimeout(() => {
      active.deadlineTimer = null;
      const current = this.activeRuns.get(active.runId);
      if (!current || current !== active || current.finalized) {
        return;
      }
      this.triggerLeaseLost(
        active,
        `Local lease TTL (${this.leaseMs}ms) expired without renewal`,
      );
    }, this.leaseMs);
    active.deadlineTimer.unref?.();
  }

  private triggerLeaseLost(active: ActiveRunState, detail: string, existingErr?: LeaseLostError): void {
    if (active.finalized) {
      return;
    }
    const err =
      existingErr ??
      new LeaseLostError(active.fence.runId, active.fence.ownerId, active.fence.fencingToken, detail);
    active.abortKind = 'lease_lost';
    if (!active.abortController.signal.aborted) {
      active.abortController.abort(err);
    }
    this.notifyLeaseLostOnce(active, err);
  }

  private notifyLeaseLostOnce(active: ActiveRunState, err: LeaseLostError): void {
    if (active.leaseLostNotified) {
      return;
    }
    active.leaseLostNotified = true;
    try {
      this.onLeaseLost?.(err);
    } catch (hookErr) {
      this.reportError(hookErr);
    }
  }

  private runHeartbeatTick(): Promise<void> {
    if (this.heartbeatPromise) {
      return this.heartbeatPromise;
    }

    const tick = this.doHeartbeatTick().finally(() => {
      this.heartbeatPromise = null;
    });
    this.heartbeatPromise = tick;
    return tick;
  }

  private async doHeartbeatTick(): Promise<void> {
    const batch: Array<{ runId: string; fencingToken: number }> = [];
    for (const active of this.activeRuns.values()) {
      if (active.finalized || active.abortKind === 'lease_lost') {
        continue;
      }
      batch.push({
        runId: active.fence.runId,
        fencingToken: active.fence.fencingToken,
      });
    }
    if (batch.length === 0) {
      return;
    }

    let renewedIds: string[];
    try {
      renewedIds = await this.store.renewLeases({
        workerId: this.workerId,
        leases: batch,
        leaseMs: this.leaseMs,
      });
    } catch (err) {
      // PG 暂时不可达时绝不刷新本地 deadlineTimer；若持续超时，本地 TTL 定时器将自动触发自断
      this.reportError(err);
      return;
    }

    const renewedSet = new Set(renewedIds);
    for (const item of batch) {
      const active = this.activeRuns.get(item.runId);
      if (!active || active.fence.fencingToken !== item.fencingToken || active.finalized) {
        continue;
      }

      if (renewedSet.has(item.runId)) {
        this.armDeadline(active);
      } else {
        this.triggerLeaseLost(
          active,
          `Lease renewal rejected for run "${item.runId}" (fencingToken=${item.fencingToken})`,
        );
      }
    }
  }

  private runReaperTick(): Promise<void> {
    if (this.stopping || this.reaperPromise) {
      return this.reaperPromise ?? Promise.resolve();
    }

    const tick = this.store
      .reapExpiredRuns()
      .then(() => undefined)
      .catch(err => {
        this.reportError(err);
      })
      .finally(() => {
        this.reaperPromise = null;
      });
    this.reaperPromise = tick;
    return tick;
  }

  private wrapToolsWithFenceGuard(tools: ToolDefinition[], active: ActiveRunState): ToolDefinition[] {
    return tools.map(tool => ({
      ...tool,
      execute: async (args, ctx) => {
        try {
          return await tool.execute(args, ctx);
        } catch (err) {
          if (isLeaseLostError(err)) {
            this.triggerLeaseLost(active, err.message, err);
          }
          throw err;
        }
      },
    }));
  }

  private ensureLeaseAlive(active: ActiveRunState): void {
    if (active.abortKind === 'lease_lost' || isLeaseLostError(active.abortController.signal.reason)) {
      const reason = active.abortController.signal.reason;
      throw isLeaseLostError(reason)
        ? reason
        : new LeaseLostError(
            active.fence.runId,
            active.fence.ownerId,
            active.fence.fencingToken,
            'Lease lost during execution',
          );
    }
  }

  private async executeClaimedRun(claimed: ClaimedRun, active: ActiveRunState): Promise<void> {
    const { run, fence, isRecovery } = claimed;

    try {
      this.onRunClaimed?.(claimed);
    } catch (err) {
      this.reportError(err);
    }

    try {
      const initialState = await this.store.loadRecoveryState(run.runId);
      this.ensureLeaseAlive(active);

      // 补偿窗口校验：防止 API 在 claimNextRun COMMIT 与 activeRuns 注册之间发出 run_cancel 导致漏信号
      const latest = await this.store.getRun(run.runId);
      this.ensureLeaseAlive(active);
      if (latest?.status === 'cancelling') {
        this.handleCancelSignal(run.runId);
      }
      if (active.abortKind === 'cancel') {
        await this.finalizeCancelledBeforeLoop(active, initialState);
        return;
      }

      const ctx: WorkerRunContext = { run, fence, isRecovery };
      const model = this.modelFactory ? this.modelFactory(ctx) : this.model!;
      const rawTools = this.toolsFactory ? this.toolsFactory(ctx) : (this.tools ?? []);
      const tools = this.wrapToolsWithFenceGuard(rawTools, active);

      const budget: BudgetConfig = {
        maxSteps: run.budget?.maxSteps ?? this.defaultBudget.maxSteps,
        maxTotalTokens: run.budget?.maxTotalTokens ?? this.defaultBudget.maxTotalTokens,
        maxRepeatedToolCalls:
          run.budget?.maxRepeatedToolCalls ?? this.defaultBudget.maxRepeatedToolCalls,
      };

      const outcome = await runAgentLoop({
        runId: run.runId,
        model,
        tools,
        systemPrompt: run.systemPrompt ?? this.defaultSystemPrompt,
        userPrompt: run.userPrompt,
        budget,
        abortSignal: active.abortController.signal,
        initialState,
        llmRetryPolicy: this.llmRetryPolicy,
        onEvent: async loopEvent => {
          this.ensureLeaseAlive(active);
          const mapped = mapLoopEvent(loopEvent);
          await this.store.appendEvent(run.runId, mapped.type, mapped.payload, fence);
        },
        onCheckpoint: async data => {
          this.ensureLeaseAlive(active);
          await this.store.commitStepCheckpoint(data, fence);
        },
      });

      await this.finalizeFromOutcome(active, outcome);
    } catch (err) {
      await this.finalizeFromError(active, err);
    }
  }

  private async finalizeCancelledBeforeLoop(
    active: ActiveRunState,
    initialState?: LoopInitialState,
  ): Promise<void> {
    if (active.abortKind === 'lease_lost' || isLeaseLostError(active.abortController.signal.reason)) {
      const reason = active.abortController.signal.reason;
      const err = isLeaseLostError(reason)
        ? reason
        : new LeaseLostError(active.fence, 'Lease lost');
      this.notifyLeaseLostOnce(active, err);
      return;
    }
    if (active.abortKind === 'shutdown') {
      return;
    }

    try {
      await this.transitionToCancelled(
        active,
        {
          stopReason: 'cancelled',
          ...(initialState ? { stepCount: initialState.stepCount, usage: initialState.usage } : {}),
          finishedAt: new Date().toISOString(),
        },
        {
          status: 'cancelled',
          stopReason: 'cancelled',
          ...(initialState ? { stepCount: initialState.stepCount } : {}),
        },
      );
      active.finalized = true;
    } catch (err) {
      if (isLeaseLostError(err)) {
        this.notifyLeaseLostOnce(active, err);
        return;
      }
      this.reportError(err);
    }
  }

  private async finalizeFromOutcome(active: ActiveRunState, outcome: LoopOutcome): Promise<void> {
    const { runId, fence } = active;

    // 铁律 1：租约丢失 -> 绝对静默退出，绝不触碰 runs.status
    if (active.abortKind === 'lease_lost' || isLeaseLostError(active.abortController.signal.reason)) {
      const reason = active.abortController.signal.reason;
      const err = isLeaseLostError(reason)
        ? reason
        : new LeaseLostError(fence.runId, fence.ownerId, fence.fencingToken, 'Lease lost');
      this.notifyLeaseLostOnce(active, err);
      return;
    }

    // 铁律 2：Worker 优雅停机超时中断 -> 不写 cancelled/failed，由 stop() 统一释放租约
    if (active.abortKind === 'shutdown') {
      return;
    }

    if (outcome.status === 'suspended') {
      throw new Error('Tool approval suspension is not yet wired in this runtime');
    }

    const finishedAt = new Date().toISOString();

    try {
      if (
        active.abortKind === 'cancel' ||
        (outcome.status === 'stopped' && outcome.stopReason === 'aborted')
      ) {
        await this.transitionToCancelled(
          active,
          {
            stopReason: 'cancelled',
            stepCount: outcome.stepCount,
            usage: outcome.usage,
            finishedAt,
          },
          {
            status: 'cancelled',
            stopReason: 'cancelled',
            stepCount: outcome.stepCount,
          },
        );
        active.finalized = true;
        return;
      }

      if (outcome.status === 'completed') {
        const res = await this.store.transitionRunWithEvent({
          runId,
          expectedStatuses: ['running'],
          to: 'completed',
          fence,
          patch: {
            stopReason: outcome.stopReason,
            report: outcome.report,
            stepCount: outcome.stepCount,
            usage: outcome.usage,
            finishedAt,
          },
          eventType: 'run.completed',
          eventPayload: {
            status: 'completed',
            stopReason: outcome.stopReason,
            report: outcome.report,
            stepCount: outcome.stepCount,
            usage: outcome.usage,
          },
        });
        if (res && !res.applied && res.run.status === 'cancelling') {
          await this.transitionToCancelled(
            active,
            {
              stopReason: 'cancelled',
              stepCount: outcome.stepCount,
              usage: outcome.usage,
              finishedAt,
            },
            {
              status: 'cancelled',
              stopReason: 'cancelled',
              stepCount: outcome.stepCount,
            },
          );
        }
        active.finalized = true;
        return;
      }

      if (outcome.status === 'stopped') {
        await this.store.transitionRunWithEvent({
          runId,
          expectedStatuses: ['running', 'cancelling'],
          to: 'failed',
          fence,
          patch: {
            stopReason: outcome.stopReason,
            errorMessage: outcome.reasonDetail,
            stepCount: outcome.stepCount,
            usage: outcome.usage,
            finishedAt,
          },
          eventType: 'run.failed',
          eventPayload: {
            status: 'failed',
            stopReason: outcome.stopReason,
            errorMessage: outcome.reasonDetail,
            stepCount: outcome.stepCount,
            usage: outcome.usage,
          },
        });
        active.finalized = true;
      }
    } catch (err) {
      if (isLeaseLostError(err)) {
        this.notifyLeaseLostOnce(active, err);
        return;
      }
      this.reportError(err);
    }
  }

  private async finalizeFromError(active: ActiveRunState, err: unknown): Promise<void> {
    const { runId, fence } = active;

    // 铁律 1：任何 LeaseLostError 均静默退出，绝不触碰 runs.status
    if (isLeaseLostError(err)) {
      this.triggerLeaseLost(active, err.message, err);
      return;
    }
    if (active.abortKind === 'lease_lost' || isLeaseLostError(active.abortController.signal.reason)) {
      const reason = active.abortController.signal.reason;
      const leaseErr = isLeaseLostError(reason)
        ? reason
        : new LeaseLostError(fence.runId, fence.ownerId, fence.fencingToken, 'Lease lost');
      this.notifyLeaseLostOnce(active, leaseErr);
      return;
    }

    // 铁律 2：Worker 优雅停机超时中断 -> 不写终态，交由 stop() 释放租约
    if (active.abortKind === 'shutdown') {
      return;
    }

    const finishedAt = new Date().toISOString();
    const message = err instanceof Error ? err.message : String(err);

    try {
      if (active.abortKind === 'cancel') {
        await this.transitionToCancelled(
          active,
          {
            stopReason: 'cancelled',
            errorMessage: message,
            finishedAt,
          },
          {
            status: 'cancelled',
            stopReason: 'cancelled',
            reason: message,
          },
        );
        active.finalized = true;
        return;
      }

      await this.store.transitionRunWithEvent({
        runId,
        expectedStatuses: ['running', 'cancelling'],
        to: 'failed',
        fence,
        patch: {
          stopReason: 'error',
          errorMessage: message,
          finishedAt,
        },
        eventType: 'run.failed',
        eventPayload: {
          status: 'failed',
          stopReason: 'error',
          errorMessage: message,
        },
      });
      active.finalized = true;
    } catch (transitionErr) {
      if (isLeaseLostError(transitionErr)) {
        this.notifyLeaseLostOnce(active, transitionErr);
        return;
      }
      this.reportError(transitionErr);
    }
  }

  private async transitionToCancelled(
    active: ActiveRunState,
    patch: {
      stopReason: 'cancelled';
      stepCount?: number;
      usage?: LoopOutcome['usage'];
      errorMessage?: string;
      finishedAt: string;
    },
    eventPayload: Record<string, unknown>,
  ): Promise<void> {
    const res = await this.store.transitionRunWithEvent({
      runId: active.runId,
      expectedStatuses: ['cancelling'],
      to: 'cancelled',
      fence: active.fence,
      patch,
      eventType: 'run.cancelled',
      eventPayload,
    });
    if (res && !res.applied && res.run.status === 'running') {
      // 状态机要求 running -> cancelling -> cancelled 两段合法迁移
      const toCancelling = await this.store.transitionRunWithEvent({
        runId: active.runId,
        expectedStatuses: ['running'],
        to: 'cancelling',
        fence: active.fence,
        eventType: 'run.cancelling',
        eventPayload: { status: 'cancelling' },
      });
      if (toCancelling && (toCancelling.applied || toCancelling.run.status === 'cancelling')) {
        await this.store.transitionRunWithEvent({
          runId: active.runId,
          expectedStatuses: ['cancelling'],
          to: 'cancelled',
          fence: active.fence,
          patch,
          eventType: 'run.cancelled',
          eventPayload,
        });
      }
    }
  }

  private reportError(err: unknown): void {
    const normalized = err instanceof Error ? err : new Error(String(err));
    this.onError?.(normalized);
  }
}
