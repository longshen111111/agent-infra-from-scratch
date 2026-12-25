import crypto from 'node:crypto';
import {
  runAgentLoop,
  type BudgetConfig,
  type LanguageModel,
  type LoopInitialState,
  type LoopOutcome,
  type LoopProgressEvent,
  type RetryPolicy,
  type StepCommitData,
  type ToolDefinition,
} from '@agent-infra/core';
import { isTerminalStatus } from './state-machine.js';
import type { RunEventType, RunRecord, RunStore } from './run-store.js';

export interface CreateRunInput {
  userPrompt: string;
  systemPrompt?: string;
  budget?: Partial<BudgetConfig>;
}

export interface CancelRunResult {
  run: RunRecord;
  changed: boolean;
  alreadyTerminal: boolean;
}

export interface RunExecutionFactoryParams {
  runId: string;
  input: CreateRunInput;
  abortSignal: AbortSignal;
  initialState?: LoopInitialState;
  onEvent: (event: LoopProgressEvent) => Promise<void>;
  onCheckpoint: (data: StepCommitData) => Promise<void>;
}

export type RunExecutor = (params: RunExecutionFactoryParams) => Promise<LoopOutcome>;

export interface RunManagerOptions {
  store: RunStore;
  /** 可选自定义执行器；默认直接驱动模块 1/3 的 runAgentLoop */
  executor?: RunExecutor;
  /** 使用默认执行器时所需的模型与工具工厂 */
  createModel?: (input: CreateRunInput, context?: { runId: string; resumed: boolean }) => LanguageModel;
  createTools?: (input: CreateRunInput, context?: { runId: string; resumed: boolean }) => ToolDefinition[];
  defaultBudget?: BudgetConfig;
  llmRetryPolicy?: Partial<RetryPolicy>;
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
 * 模块 2 + 模块 3：持久异步 Run 生命周期管理器
 *
 * 职责：
 * 1. createRun：单事务落盘 queued 状态并写入 run.queued 事件，通过 setImmediate 异步派发后台执行。
 * 2. executeRun / resumeRun：原子迁移 running（或加载最新 Checkpoint 从 step+1 断点续跑），
 *    每步结束后通过 commitStepCheckpoint 增量落盘，终态单事务收敛并无条件释放 AbortController。
 * 3. recoverIncompleteRuns：进程重启后扫描 queued / running / cancelling 任务，自动收敛或断点续跑。
 * 4. cancelRun：单事务行锁保护下的状态迁移 + AbortSignal 注入 + 终态幂等保护。
 */
export class RunManager {
  private readonly store: RunStore;
  private readonly executor: RunExecutor;
  private readonly activeControllers = new Map<string, AbortController>();
  private readonly inFlightExecutions = new Map<string, Promise<void>>();

  constructor(options: RunManagerOptions) {
    this.store = options.store;
    const defaultBudget = options.defaultBudget ?? DEFAULT_BUDGET;
    const llmRetryPolicy = options.llmRetryPolicy;

    if (options.executor) {
      this.executor = options.executor;
    } else {
      if (!options.createModel || !options.createTools) {
        throw new Error('RunManager requires either `executor` or both `createModel` and `createTools`');
      }
      const createModel = options.createModel;
      const createTools = options.createTools;
      this.executor = async ({ runId, input, abortSignal, initialState, onEvent, onCheckpoint }) => {
        const budget: BudgetConfig = {
          maxSteps: input.budget?.maxSteps ?? defaultBudget.maxSteps,
          maxTotalTokens: input.budget?.maxTotalTokens ?? defaultBudget.maxTotalTokens,
          maxRepeatedToolCalls:
            input.budget?.maxRepeatedToolCalls ?? defaultBudget.maxRepeatedToolCalls,
        };
        const resumed = Boolean(initialState);
        return runAgentLoop({
          runId,
          model: createModel(input, { runId, resumed }),
          tools: createTools(input, { runId, resumed }),
          systemPrompt: input.systemPrompt,
          userPrompt: input.userPrompt,
          budget,
          abortSignal,
          initialState,
          llmRetryPolicy,
          onEvent,
          onCheckpoint,
        });
      };
    }
  }

  async getRun(runId: string): Promise<RunRecord | undefined> {
    return this.store.getRun(runId);
  }

  getActiveControllerCount(): number {
    return this.activeControllers.size;
  }

  /** 等待指定 Run 的后台执行 Promise 完成（便于测试与优雅停机） */
  async waitForRun(runId: string): Promise<void> {
    const p = this.inFlightExecutions.get(runId);
    if (p) {
      await p;
    }
  }

  async createRun(input: CreateRunInput): Promise<RunRecord> {
    const runId = `run_${crypto.randomUUID().replace(/-/g, '').slice(0, 12)}`;
    const now = new Date().toISOString();

    const { run } = await this.store.createRunWithEvent(
      {
        runId,
        status: 'queued',
        userPrompt: input.userPrompt,
        systemPrompt: input.systemPrompt,
        budget: input.budget,
        createdAt: now,
        updatedAt: now,
      },
      'run.queued',
      { status: 'queued' },
    );

    // Fire-and-forget 异步调度：HTTP 接口立即返回 202，不阻塞在循环上
    setImmediate(() => {
      void this.launchRun(runId, input, false);
    });

    return run;
  }

  /**
   * 模块 3：进程启动崩溃恢复入口
   * - cancelling -> 上次进程在取消途中崩溃，直接收敛为 cancelled 终态；
   * - queued     -> 尚未开始执行，按新任务启动；
   * - running    -> 读取最新 Checkpoint + run_messages，从 step + 1 断点续跑。
   */
  async recoverIncompleteRuns(): Promise<string[]> {
    const incomplete = await this.store.listIncompleteRuns();
    const recoveredIds: string[] = [];

    for (const run of incomplete) {
      if (this.activeControllers.has(run.runId)) {
        continue;
      }

      if (run.status === 'cancelling') {
        await this.store.transitionRunWithEvent({
          runId: run.runId,
          expectedStatuses: ['cancelling'],
          to: 'cancelled',
          patch: {
            stopReason: 'aborted',
            finishedAt: new Date().toISOString(),
          },
          eventType: 'run.cancelled',
          eventPayload: {
            status: 'cancelled',
            reason: 'Finalized cancelling run during crash recovery',
          },
        });
        recoveredIds.push(run.runId);
        continue;
      }

      const input: CreateRunInput = {
        userPrompt: run.userPrompt,
        systemPrompt: run.systemPrompt,
        budget: run.budget,
      };
      const isResume = run.status === 'running';
      recoveredIds.push(run.runId);
      void this.launchRun(run.runId, input, isResume);
    }

    return recoveredIds;
  }

  /** 直接恢复并等待单个未完成 Run 跑完（供独立 Worker 子进程重启脚本使用） */
  async resumeRunAndWait(runId: string): Promise<RunRecord | undefined> {
    const run = await this.store.getRun(runId);
    if (!run || isTerminalStatus(run.status)) {
      return run;
    }
    const input: CreateRunInput = {
      userPrompt: run.userPrompt,
      systemPrompt: run.systemPrompt,
      budget: run.budget,
    };
    await this.launchRun(runId, input, run.status === 'running');
    return this.store.getRun(runId);
  }

  async cancelRun(runId: string): Promise<CancelRunResult | null> {
    const current = await this.store.getRun(runId);
    if (!current) {
      return null;
    }

    // 终态幂等保护：绝不覆写已完成的终态
    if (isTerminalStatus(current.status)) {
      return { run: current, changed: false, alreadyTerminal: true };
    }

    // queued 阶段取消：单事务原子迁入 cancelled 终态
    if (current.status === 'queued') {
      const res = await this.store.transitionRunWithEvent({
        runId,
        expectedStatuses: ['queued'],
        to: 'cancelled',
        patch: {
          stopReason: 'aborted',
          finishedAt: new Date().toISOString(),
        },
        eventType: 'run.cancelled',
        eventPayload: {
          status: 'cancelled',
          reason: 'Cancelled while queued',
        },
      });
      if (!res) return null;
      if (res.applied) {
        return { run: res.run, changed: true, alreadyTerminal: false };
      }
      // 并发窗口：期间状态已变，按最新状态重新决策
      return this.cancelRun(runId);
    }

    // cancelling 阶段重复取消：幂等返回
    if (current.status === 'cancelling') {
      return { run: current, changed: false, alreadyTerminal: false };
    }

    // running 阶段取消：单事务迁入 cancelling + 写入 run.cancelling，再注入 AbortSignal
    const res = await this.store.transitionRunWithEvent({
      runId,
      expectedStatuses: ['running'],
      to: 'cancelling',
      eventType: 'run.cancelling',
      eventPayload: { status: 'cancelling' },
    });
    if (!res) return null;
    if (!res.applied) {
      return {
        run: res.run,
        changed: false,
        alreadyTerminal: isTerminalStatus(res.run.status),
      };
    }

    this.activeControllers.get(runId)?.abort();
    return { run: res.run, changed: true, alreadyTerminal: false };
  }

  private launchRun(runId: string, input: CreateRunInput, isResume: boolean): Promise<void> {
    const existing = this.inFlightExecutions.get(runId);
    if (existing) {
      return existing;
    }

    const execution = this.executeRun(runId, input, isResume).finally(() => {
      this.inFlightExecutions.delete(runId);
    });
    this.inFlightExecutions.set(runId, execution);
    return execution;
  }

  private async executeRun(runId: string, input: CreateRunInput, isResume: boolean): Promise<void> {
    let initialState: LoopInitialState | undefined;

    if (isResume) {
      const snapshot = await this.store.getRun(runId);
      if (!snapshot || snapshot.status !== 'running') {
        return;
      }
      initialState = await this.store.loadRecoveryState(runId);
      await this.store.appendEvent(runId, 'run.resumed', {
        status: 'running',
        resumedFromStep: initialState?.stepCount ?? 0,
        restoredMessages: initialState?.messages.length ?? 0,
      });
    } else {
      // 竞态守卫：单事务原子校验 queued -> running，若排队期间已被取消则绝不启动执行
      const started = await this.store.transitionRunWithEvent({
        runId,
        expectedStatuses: ['queued'],
        to: 'running',
        patch: {
          startedAt: new Date().toISOString(),
        },
        eventType: 'run.started',
        eventPayload: { status: 'running' },
      });
      if (!started || !started.applied) {
        return;
      }
    }

    const controller = new AbortController();
    this.activeControllers.set(runId, controller);

    try {
      const outcome = await this.executor({
        runId,
        input,
        abortSignal: controller.signal,
        initialState,
        onEvent: async loopEvent => {
          const current = await this.store.getRun(runId);
          if (!current || isTerminalStatus(current.status)) return;
          const mapped = mapLoopEvent(loopEvent);
          await this.store.appendEvent(runId, mapped.type, mapped.payload);
        },
        onCheckpoint: async data => {
          await this.store.commitStepCheckpoint(data);
        },
      });

      await this.finalizeFromOutcome(runId, outcome, controller.signal.aborted);
    } catch (err) {
      await this.finalizeFromError(runId, err, controller.signal.aborted);
    } finally {
      // 无条件清理 AbortController，防止内存泄漏
      this.activeControllers.delete(runId);
    }
  }

  private async finalizeFromOutcome(
    runId: string,
    outcome: LoopOutcome,
    wasAborted: boolean,
  ): Promise<void> {
    const current = await this.store.getRun(runId);
    if (!current || isTerminalStatus(current.status)) {
      return;
    }

    const finishedAt = new Date().toISOString();

    if (
      wasAborted ||
      current.status === 'cancelling' ||
      (outcome.status === 'stopped' && outcome.stopReason === 'aborted')
    ) {
      await this.store.transitionRunWithEvent({
        runId,
        expectedStatuses: ['running', 'cancelling'],
        to: 'cancelled',
        patch: {
          stopReason: 'aborted',
          stepCount: outcome.stepCount,
          usage: outcome.usage,
          finishedAt,
        },
        eventType: 'run.cancelled',
        eventPayload: {
          status: 'cancelled',
          stopReason: 'aborted',
          stepCount: outcome.stepCount,
        },
      });
      return;
    }

    if (outcome.status === 'completed') {
      await this.store.transitionRunWithEvent({
        runId,
        expectedStatuses: ['running'],
        to: 'completed',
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
      return;
    }

    if (outcome.status === 'suspended') {
      throw new Error('Tool approval suspension is not yet wired in this runtime');
    }

    if (outcome.status === 'stopped') {
      await this.store.transitionRunWithEvent({
        runId,
        expectedStatuses: ['running', 'cancelling'],
        to: 'failed',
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
    }
  }

  private async finalizeFromError(
    runId: string,
    err: unknown,
    wasAborted: boolean,
  ): Promise<void> {
    const current = await this.store.getRun(runId);
    if (!current || isTerminalStatus(current.status)) {
      return;
    }

    const finishedAt = new Date().toISOString();
    const message = err instanceof Error ? err.message : String(err);

    if (wasAborted || current.status === 'cancelling') {
      await this.store.transitionRunWithEvent({
        runId,
        expectedStatuses: ['running', 'cancelling'],
        to: 'cancelled',
        patch: {
          stopReason: 'aborted',
          errorMessage: message,
          finishedAt,
        },
        eventType: 'run.cancelled',
        eventPayload: {
          status: 'cancelled',
          stopReason: 'aborted',
          reason: message,
        },
      });
      return;
    }

    await this.store.transitionRunWithEvent({
      runId,
      expectedStatuses: ['running', 'cancelling'],
      to: 'failed',
      patch: {
        errorMessage: message,
        finishedAt,
      },
      eventType: 'run.failed',
      eventPayload: {
        status: 'failed',
        errorMessage: message,
      },
    });
  }
}
