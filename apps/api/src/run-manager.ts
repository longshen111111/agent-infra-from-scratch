import crypto from 'node:crypto';
import {
  runAgentLoop,
  type BudgetConfig,
  type LanguageModel,
  type LoopOutcome,
  type LoopProgressEvent,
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
  onEvent: (event: LoopProgressEvent) => void;
}

export type RunExecutor = (params: RunExecutionFactoryParams) => Promise<LoopOutcome>;

export interface RunManagerOptions {
  store: RunStore;
  /** 可选自定义执行器；默认直接驱动模块 1 的 runAgentLoop */
  executor?: RunExecutor;
  /** 使用默认执行器时所需的模型与工具工厂 */
  createModel?: (input: CreateRunInput) => LanguageModel;
  createTools?: (input: CreateRunInput) => ToolDefinition[];
  defaultBudget?: BudgetConfig;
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
 * 模块 2：异步 Run 生命周期管理器
 *
 * 职责：
 * 1. createRun：同步落盘 queued 状态并追加 run.queued 事件，通过 setImmediate 异步派发后台执行，立即返回。
 * 2. executeRun：检查 queued 竞态守卫 -> 迁移 running -> 绑定 AbortController -> 驱动模块 1 runAgentLoop -> 结算权威终态 -> finally 清理控制器。
 * 3. cancelRun：按状态机处理 queued 直达 cancelled、running 触发 abort()、终态幂等保护不覆写。
 */
export class RunManager {
  private readonly store: RunStore;
  private readonly executor: RunExecutor;
  private readonly activeControllers = new Map<string, AbortController>();

  constructor(options: RunManagerOptions) {
    this.store = options.store;
    const defaultBudget = options.defaultBudget ?? DEFAULT_BUDGET;

    if (options.executor) {
      this.executor = options.executor;
    } else {
      if (!options.createModel || !options.createTools) {
        throw new Error('RunManager requires either `executor` or both `createModel` and `createTools`');
      }
      const createModel = options.createModel;
      const createTools = options.createTools;
      this.executor = async ({ runId, input, abortSignal, onEvent }) => {
        const budget: BudgetConfig = {
          maxSteps: input.budget?.maxSteps ?? defaultBudget.maxSteps,
          maxTotalTokens: input.budget?.maxTotalTokens ?? defaultBudget.maxTotalTokens,
          maxRepeatedToolCalls:
            input.budget?.maxRepeatedToolCalls ?? defaultBudget.maxRepeatedToolCalls,
        };
        return runAgentLoop({
          runId,
          model: createModel(input),
          tools: createTools(input),
          systemPrompt: input.systemPrompt,
          userPrompt: input.userPrompt,
          budget,
          abortSignal,
          onEvent,
        });
      };
    }
  }

  getRun(runId: string): RunRecord | undefined {
    return this.store.getRun(runId);
  }

  getActiveControllerCount(): number {
    return this.activeControllers.size;
  }

  createRun(input: CreateRunInput): RunRecord {
    const runId = `run_${crypto.randomUUID().replace(/-/g, '').slice(0, 12)}`;
    const now = new Date().toISOString();

    const record = this.store.createRun({
      runId,
      status: 'queued',
      userPrompt: input.userPrompt,
      createdAt: now,
      updatedAt: now,
    });

    this.store.appendEvent(runId, 'run.queued', { status: 'queued' });

    // Fire-and-forget 异步调度：HTTP 接口立即返回 202，不阻塞在循环上
    setImmediate(() => {
      void this.executeRun(runId, input);
    });

    return record;
  }

  cancelRun(runId: string): CancelRunResult | null {
    const current = this.store.getRun(runId);
    if (!current) {
      return null;
    }

    // 终态幂等保护：绝不覆写已完成的终态
    if (isTerminalStatus(current.status)) {
      return { run: current, changed: false, alreadyTerminal: true };
    }

    // queued 阶段取消：尚未启动执行循环，直接迁入 cancelled 终态
    if (current.status === 'queued') {
      const updated = this.store.transitionRun(runId, 'cancelled', {
        stopReason: 'aborted',
        finishedAt: new Date().toISOString(),
      });
      this.store.appendEvent(runId, 'run.cancelled', {
        status: 'cancelled',
        reason: 'Cancelled while queued',
      });
      return { run: updated, changed: true, alreadyTerminal: false };
    }

    // cancelling 阶段重复取消：幂等返回
    if (current.status === 'cancelling') {
      return { run: current, changed: false, alreadyTerminal: false };
    }

    // running 阶段取消：先进入 cancelling，再通过 AbortController 向模块 1 注入中断信号
    const updated = this.store.transitionRun(runId, 'cancelling');
    this.store.appendEvent(runId, 'run.cancelling', { status: 'cancelling' });
    this.activeControllers.get(runId)?.abort();
    return { run: updated, changed: true, alreadyTerminal: false };
  }

  private async executeRun(runId: string, input: CreateRunInput): Promise<void> {
    // 竞态守卫：若在 setImmediate 排队期间已被取消，绝不再启动执行
    const snapshot = this.store.getRun(runId);
    if (!snapshot || snapshot.status !== 'queued') {
      return;
    }

    const controller = new AbortController();
    this.activeControllers.set(runId, controller);

    this.store.transitionRun(runId, 'running', {
      startedAt: new Date().toISOString(),
    });
    this.store.appendEvent(runId, 'run.started', { status: 'running' });

    try {
      const outcome = await this.executor({
        runId,
        input,
        abortSignal: controller.signal,
        onEvent: loopEvent => {
          const current = this.store.getRun(runId);
          if (!current || isTerminalStatus(current.status)) return;
          const mapped = mapLoopEvent(loopEvent);
          this.store.appendEvent(runId, mapped.type, mapped.payload);
        },
      });

      this.finalizeFromOutcome(runId, outcome, controller.signal.aborted);
    } catch (err) {
      this.finalizeFromError(runId, err, controller.signal.aborted);
    } finally {
      // 无条件清理 AbortController，防止内存泄漏
      this.activeControllers.delete(runId);
    }
  }

  private finalizeFromOutcome(
    runId: string,
    outcome: LoopOutcome,
    wasAborted: boolean,
  ): void {
    const current = this.store.getRun(runId);
    if (!current || isTerminalStatus(current.status)) {
      return;
    }

    const finishedAt = new Date().toISOString();

    if (
      wasAborted ||
      current.status === 'cancelling' ||
      (outcome.status === 'stopped' && outcome.stopReason === 'aborted')
    ) {
      this.store.transitionRun(runId, 'cancelled', {
        stopReason: 'aborted',
        stepCount: outcome.stepCount,
        usage: outcome.usage,
        finishedAt,
      });
      this.store.appendEvent(runId, 'run.cancelled', {
        status: 'cancelled',
        stopReason: 'aborted',
        stepCount: outcome.stepCount,
      });
      return;
    }

    if (outcome.status === 'completed') {
      this.store.transitionRun(runId, 'completed', {
        stopReason: outcome.stopReason,
        report: outcome.report,
        stepCount: outcome.stepCount,
        usage: outcome.usage,
        finishedAt,
      });
      this.store.appendEvent(runId, 'run.completed', {
        status: 'completed',
        stopReason: outcome.stopReason,
        report: outcome.report,
        stepCount: outcome.stepCount,
        usage: outcome.usage,
      });
      return;
    }

    this.store.transitionRun(runId, 'failed', {
      stopReason: outcome.stopReason,
      errorMessage: outcome.reasonDetail,
      stepCount: outcome.stepCount,
      usage: outcome.usage,
      finishedAt,
    });
    this.store.appendEvent(runId, 'run.failed', {
      status: 'failed',
      stopReason: outcome.stopReason,
      errorMessage: outcome.reasonDetail,
      stepCount: outcome.stepCount,
      usage: outcome.usage,
    });
  }

  private finalizeFromError(runId: string, err: unknown, wasAborted: boolean): void {
    const current = this.store.getRun(runId);
    if (!current || isTerminalStatus(current.status)) {
      return;
    }

    const finishedAt = new Date().toISOString();
    const message = err instanceof Error ? err.message : String(err);

    if (wasAborted || current.status === 'cancelling') {
      this.store.transitionRun(runId, 'cancelled', {
        stopReason: 'aborted',
        errorMessage: message,
        finishedAt,
      });
      this.store.appendEvent(runId, 'run.cancelled', {
        status: 'cancelled',
        stopReason: 'aborted',
        reason: message,
      });
      return;
    }

    this.store.transitionRun(runId, 'failed', {
      errorMessage: message,
      finishedAt,
    });
    this.store.appendEvent(runId, 'run.failed', {
      status: 'failed',
      errorMessage: message,
    });
  }
}
