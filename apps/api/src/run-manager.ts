import crypto from 'node:crypto';
import {
  runAgentLoop,
  type BudgetConfig,
  type CompactionState,
  type ContextCompactor,
  type ContextPolicy,
  type LanguageModel,
  type LoopInitialState,
  type LoopOutcome,
  type LoopProgressEvent,
  type Message,
  type RecalledMemory,
  type RetryPolicy,
  type SandboxExecutionAuditInput,
  type StepCommitData,
  type ToolDefinition,
  type ToolSandboxBackend,
} from '@agent-infra/core';
import {
  AsyncThreadCompactionRunner,
  assembleRunContext,
  buildTurnAssistantSummary,
  finalizeRunThreadAndMemory,
  type AssembledRunContext,
  type ContextEventEmitter,
  type ThreadSummaryMode,
} from './context-assembly.js';
import type { CreateRunOptions, RunController } from './distributed/distributed-run-manager.js';
import { mapLoopEvent } from './loop-events.js';
import type { DecideApprovalParams, DecideApprovalResult } from './approvals.js';
import type { MemoryStore } from './memory-store.js';
import { isTerminalStatus } from './state-machine.js';
import type { RunRecord, RunStore } from './run-store.js';
import type { SandboxAuditStore } from './sandbox-audit.js';
import type { ThreadStore } from './thread-store.js';

export interface CreateRunInput {
  userPrompt: string;
  systemPrompt?: string;
  budget?: Partial<BudgetConfig>;
  approvalTimeoutMs?: number;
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
  sandboxBackend?: ToolSandboxBackend;
  onSandboxExecution?: (input: SandboxExecutionAuditInput) => Promise<void>;
  threadId?: string;
  priorMessages?: readonly Message[];
  threadSummary?: string;
  recalledMemories?: readonly RecalledMemory[];
  contextPolicy?: ContextPolicy;
  compactionModel?: LanguageModel;
  contextCompactor?: ContextCompactor;
  initialCompactionState?: CompactionState;
  onCompaction?: (state: CompactionState, step: number) => Promise<void> | void;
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
  defaultApprovalTimeoutMs?: number;
  sandboxBackend?: ToolSandboxBackend;
  sandboxAuditStore?: SandboxAuditStore;
  threadStore?: ThreadStore;
  memoryStore?: MemoryStore;
  contextPolicy?: ContextPolicy;
  compactionModel?: LanguageModel;
  contextCompactor?: ContextCompactor;
  threadSummaryMode?: ThreadSummaryMode;
  maxHistoryTurns?: number;
  memoryTopK?: number;
  memoryMinScore?: number;
  onThreadCompactionError?: (err: Error, threadId: string) => void;
}

const DEFAULT_BUDGET: BudgetConfig = {
  maxSteps: 8,
  maxTotalTokens: 16_000,
  maxRepeatedToolCalls: 2,
};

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
export class RunManager implements RunController {
  private readonly store: RunStore;
  private readonly executor: RunExecutor;
  private readonly defaultApprovalTimeoutMs?: number;
  private readonly sandboxBackend?: ToolSandboxBackend;
  private readonly sandboxAuditStore?: SandboxAuditStore;
  private readonly threadStore?: ThreadStore;
  private readonly memoryStore?: MemoryStore;
  private readonly contextPolicy?: ContextPolicy;
  private readonly compactionModel?: LanguageModel;
  private readonly contextCompactor?: ContextCompactor;
  private readonly threadSummaryMode: ThreadSummaryMode;
  private readonly maxHistoryTurns?: number;
  private readonly memoryTopK?: number;
  private readonly memoryMinScore?: number;
  private readonly llmRetryPolicy?: Partial<RetryPolicy>;
  private readonly threadCompactionRunner?: AsyncThreadCompactionRunner;
  private readonly activeControllers = new Map<string, AbortController>();
  private readonly inFlightExecutions = new Map<string, Promise<void>>();
  private readonly deferredRuns = new Map<string, CreateRunInput>();

  constructor(options: RunManagerOptions) {
    this.store = options.store;
    this.defaultApprovalTimeoutMs = options.defaultApprovalTimeoutMs;
    this.sandboxBackend = options.sandboxBackend;
    this.sandboxAuditStore = options.sandboxAuditStore;
    this.threadStore = options.threadStore;
    this.memoryStore = options.memoryStore;
    this.contextPolicy = options.contextPolicy;
    this.compactionModel = options.compactionModel;
    this.contextCompactor = options.contextCompactor;
    this.threadSummaryMode = options.threadSummaryMode ?? 'async';
    this.maxHistoryTurns = options.maxHistoryTurns;
    this.memoryTopK = options.memoryTopK;
    this.memoryMinScore = options.memoryMinScore;
    this.llmRetryPolicy = options.llmRetryPolicy;
    const defaultBudget = options.defaultBudget ?? DEFAULT_BUDGET;
    const llmRetryPolicy = options.llmRetryPolicy;

    if (this.threadStore) {
      this.threadCompactionRunner = new AsyncThreadCompactionRunner({
        threadStore: this.threadStore,
        contextCompactor: this.contextCompactor,
        compactionModel: this.compactionModel,
        llmRetryPolicy: this.llmRetryPolicy,
        maxHistoryTurns: this.maxHistoryTurns,
        onError: options.onThreadCompactionError,
      });
    }

    if (options.executor) {
      this.executor = options.executor;
    } else {
      if (!options.createModel || !options.createTools) {
        throw new Error('RunManager requires either `executor` or both `createModel` and `createTools`');
      }
      const createModel = options.createModel;
      const createTools = options.createTools;
      this.executor = async ({
        runId,
        input,
        abortSignal,
        initialState,
        onEvent,
        onCheckpoint,
        sandboxBackend,
        onSandboxExecution,
        threadId,
        priorMessages,
        threadSummary,
        recalledMemories,
        contextPolicy,
        compactionModel,
        contextCompactor,
        initialCompactionState,
        onCompaction,
      }) => {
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
          sandboxBackend,
          onSandboxExecution,
          threadId,
          priorMessages,
          threadSummary,
          recalledMemories,
          contextPolicy,
          compactionModel,
          contextCompactor,
          initialCompactionState,
          onCompaction,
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

  async waitForBackgroundCompactions(): Promise<void> {
    await this.threadCompactionRunner?.waitForIdle();
  }

  async close(): Promise<void> {
    await this.threadCompactionRunner?.close();
  }

  async createRun(input: CreateRunInput, options?: CreateRunOptions): Promise<RunRecord> {
    const runId = `run_${crypto.randomUUID().replace(/-/g, '').slice(0, 12)}`;
    const now = new Date().toISOString();
    const approvalTimeoutMs = input.approvalTimeoutMs ?? this.defaultApprovalTimeoutMs;
    const normalizedInput: CreateRunInput = {
      ...input,
      ...(approvalTimeoutMs !== undefined ? { approvalTimeoutMs } : {}),
    };

    const { run } = await this.store.createRunWithEvent(
      {
        runId,
        status: 'queued',
        userPrompt: input.userPrompt,
        systemPrompt: input.systemPrompt,
        budget: input.budget,
        ...(approvalTimeoutMs !== undefined ? { approvalTimeoutMs } : {}),
        createdAt: now,
        updatedAt: now,
      },
      'run.queued',
      { status: 'queued' },
    );

    if (options?.deferStart) {
      this.deferredRuns.set(runId, normalizedInput);
      return run;
    }

    setImmediate(() => {
      void this.launchRun(runId, normalizedInput, false);
    });

    return run;
  }

  startDeferredRun(runId: string): void {
    const input = this.deferredRuns.get(runId);
    if (!input) {
      return;
    }
    this.deferredRuns.delete(runId);
    setImmediate(() => {
      void this.launchRun(runId, input, false);
    });
  }

  async decideApproval(params: DecideApprovalParams): Promise<DecideApprovalResult> {
    const result = await this.store.decideApproval(params);
    if (result.kind === 'applied') {
      const { run } = result;
      setImmediate(() => {
        void this.launchRun(
          run.runId,
          {
            userPrompt: run.userPrompt,
            systemPrompt: run.systemPrompt,
            budget: run.budget,
            approvalTimeoutMs: run.approvalTimeoutMs,
          },
          false,
        );
      });
    }
    return result;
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
        const res = await this.store.transitionRunWithEvent({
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
        if (res?.applied && this.threadStore) {
          await this.threadStore.completeTurn({
            runId: run.runId,
            status: 'cancelled',
            assistantSummary: buildTurnAssistantSummary({
              status: 'cancelled',
              stopReason: 'aborted',
              errorMessage: 'Finalized cancelling run during crash recovery',
            }),
          });
        }
        recoveredIds.push(run.runId);
        continue;
      }

      const input: CreateRunInput = {
        userPrompt: run.userPrompt,
        systemPrompt: run.systemPrompt,
        budget: run.budget,
        approvalTimeoutMs: run.approvalTimeoutMs,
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
      approvalTimeoutMs: run.approvalTimeoutMs,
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
        this.deferredRuns.delete(runId);
        if (this.threadStore) {
          await this.threadStore.completeTurn({
            runId,
            status: 'cancelled',
            assistantSummary: buildTurnAssistantSummary({
              status: 'cancelled',
              stopReason: 'aborted',
              errorMessage: 'Cancelled while queued',
            }),
          });
        }
        return { run: res.run, changed: true, alreadyTerminal: false };
      }
      // 并发窗口：期间状态已变，按最新状态重新决策
      return this.cancelRun(runId);
    }

    // waiting_approval 阶段取消：无占用槽位，直接原子迁入 cancelled（事务内同步取消 pending 审批单）
    if (current.status === 'waiting_approval') {
      const res = await this.store.transitionRunWithEvent({
        runId,
        expectedStatuses: ['waiting_approval'],
        to: 'cancelled',
        patch: {
          stopReason: 'aborted',
          finishedAt: new Date().toISOString(),
        },
        eventType: 'run.cancelled',
        eventPayload: {
          status: 'cancelled',
          reason: 'Cancelled while waiting for approval',
        },
      });
      if (!res) return null;
      if (res.applied) {
        this.deferredRuns.delete(runId);
        if (this.threadStore) {
          await this.threadStore.completeTurn({
            runId,
            status: 'cancelled',
            assistantSummary: buildTurnAssistantSummary({
              status: 'cancelled',
              stopReason: 'aborted',
              errorMessage: 'Cancelled while waiting for approval',
            }),
          });
        }
        return { run: res.run, changed: true, alreadyTerminal: false };
      }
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
      initialState = await this.store.loadRecoveryState(runId);
      const isApprovalResume = initialState !== undefined;
      // 竞态守卫：单事务原子校验 queued -> running，若排队期间已被取消则绝不启动执行
      const started = await this.store.transitionRunWithEvent({
        runId,
        expectedStatuses: ['queued'],
        to: 'running',
        patch: {
          startedAt: new Date().toISOString(),
        },
        eventType: isApprovalResume ? 'run.resumed' : 'run.started',
        eventPayload: isApprovalResume
          ? {
              status: 'running',
              resumedFromStep: initialState!.stepCount,
              restoredMessages: initialState!.messages.length,
            }
          : { status: 'running' },
      });
      if (!started || !started.applied) {
        return;
      }
    }

    const controller = new AbortController();
    this.activeControllers.set(runId, controller);
    let assembled: AssembledRunContext | undefined;

    const emitEvent: ContextEventEmitter = async (type, payload) => {
      const current = await this.store.getRun(runId);
      if (!current || isTerminalStatus(current.status)) return;
      await this.store.appendEvent(runId, type, payload);
    };

    try {
      assembled = await assembleRunContext({
        runId,
        userPrompt: input.userPrompt,
        isRecovery: Boolean(initialState),
        threadStore: this.threadStore,
        memoryStore: this.memoryStore,
        maxHistoryTurns: this.maxHistoryTurns,
        memoryTopK: this.memoryTopK,
        memoryMinScore: this.memoryMinScore,
        emitEvent,
      });

      const outcome = await this.executor({
        runId,
        input,
        abortSignal: controller.signal,
        initialState,
        onEvent: async loopEvent => {
          const mapped = mapLoopEvent(loopEvent);
          await emitEvent(mapped.type, mapped.payload);
        },
        onCheckpoint: async data => {
          await this.store.commitStepCheckpoint(data);
        },
        ...(this.sandboxBackend ? { sandboxBackend: this.sandboxBackend } : {}),
        ...(this.sandboxAuditStore
          ? {
              onSandboxExecution: async auditInput => {
                await this.sandboxAuditStore!.recordSandboxExecution(auditInput);
              },
            }
          : {}),
        ...(assembled.thread ? { threadId: assembled.thread.threadId } : {}),
        ...(assembled.priorMessages ? { priorMessages: assembled.priorMessages } : {}),
        ...(assembled.threadSummary !== undefined
          ? { threadSummary: assembled.threadSummary }
          : {}),
        ...(assembled.recalledMemories ? { recalledMemories: assembled.recalledMemories } : {}),
        ...(this.contextPolicy ? { contextPolicy: this.contextPolicy } : {}),
        ...(this.compactionModel ? { compactionModel: this.compactionModel } : {}),
        ...(this.contextCompactor ? { contextCompactor: this.contextCompactor } : {}),
        ...(assembled.initialCompactionState
          ? { initialCompactionState: assembled.initialCompactionState }
          : {}),
        ...(this.threadStore
          ? {
              onCompaction: async state => {
                await this.threadStore!.saveRunCompaction(runId, state);
              },
            }
          : {}),
      });

      await this.finalizeFromOutcome(
        runId,
        outcome,
        controller.signal.aborted,
        assembled,
        emitEvent,
      );
    } catch (err) {
      await this.finalizeFromError(runId, err, controller.signal.aborted, assembled, emitEvent);
    } finally {
      // 无条件清理 AbortController，防止内存泄漏
      this.activeControllers.delete(runId);
    }
  }

  private async finalizeFromOutcome(
    runId: string,
    outcome: LoopOutcome,
    wasAborted: boolean,
    assembled?: AssembledRunContext,
    emitEvent?: ContextEventEmitter,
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
      await finalizeRunThreadAndMemory({
        runId,
        userPrompt: current.userPrompt,
        status: 'cancelled',
        stopReason: 'aborted',
        assistantSummary: buildTurnAssistantSummary({
          status: 'cancelled',
          stopReason: 'aborted',
        }),
        thread: assembled?.thread,
        threadStore: this.threadStore,
        emitEvent,
      });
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
      const finalized = await finalizeRunThreadAndMemory({
        runId,
        userPrompt: current.userPrompt,
        status: 'completed',
        report: outcome.report,
        stopReason: outcome.stopReason,
        assistantSummary: buildTurnAssistantSummary({
          status: 'completed',
          report: outcome.report,
          stopReason: outcome.stopReason,
        }),
        thread: assembled?.thread,
        threadStore: this.threadStore,
        memoryStore: this.memoryStore,
        emitEvent,
        threadSummaryMode: this.threadSummaryMode,
        maxHistoryTurns: this.maxHistoryTurns,
        contextCompactor: this.contextCompactor,
        compactionModel: this.compactionModel,
        llmRetryPolicy: this.llmRetryPolicy,
      });
      const transitioned = await this.store.transitionRunWithEvent({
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
      if (transitioned && !transitioned.applied && transitioned.run.status === 'cancelling') {
        if (this.threadStore) {
          await this.threadStore.completeTurn({
            runId,
            status: 'cancelled',
            assistantSummary: buildTurnAssistantSummary({
              status: 'cancelled',
              stopReason: 'aborted',
              errorMessage: 'Cancelled during completion finalization',
            }),
          });
        }
        await this.store.transitionRunWithEvent({
          runId,
          expectedStatuses: ['cancelling'],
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
      if (transitioned?.applied && finalized.needsAsyncRollingSummary && finalized.threadId) {
        this.threadCompactionRunner?.schedule(finalized.threadId);
      }
      return;
    }

    if (outcome.status === 'suspended') {
      const expiresAt =
        current.approvalTimeoutMs !== undefined
          ? new Date(Date.now() + current.approvalTimeoutMs).toISOString()
          : undefined;
      await this.store.suspendRunForApproval({
        runId,
        approvalId: outcome.pendingApproval.approvalId,
        step: outcome.pendingApproval.step,
        toolCallId: outcome.pendingApproval.toolCall.id,
        toolName: outcome.pendingApproval.toolCall.name,
        arguments: outcome.pendingApproval.toolCall.arguments,
        ...(expiresAt !== undefined ? { expiresAt } : {}),
      });
      return;
    }

    if (outcome.status === 'stopped') {
      await finalizeRunThreadAndMemory({
        runId,
        userPrompt: current.userPrompt,
        status: 'failed',
        stopReason: outcome.stopReason,
        errorMessage: outcome.reasonDetail,
        assistantSummary: buildTurnAssistantSummary({
          status: 'failed',
          stopReason: outcome.stopReason,
          errorMessage: outcome.reasonDetail,
        }),
        thread: assembled?.thread,
        threadStore: this.threadStore,
        emitEvent,
      });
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
    assembled?: AssembledRunContext,
    emitEvent?: ContextEventEmitter,
  ): Promise<void> {
    const current = await this.store.getRun(runId);
    if (!current || isTerminalStatus(current.status)) {
      return;
    }

    const finishedAt = new Date().toISOString();
    const message = err instanceof Error ? err.message : String(err);

    if (wasAborted || current.status === 'cancelling') {
      await finalizeRunThreadAndMemory({
        runId,
        userPrompt: current.userPrompt,
        status: 'cancelled',
        stopReason: 'aborted',
        errorMessage: message,
        assistantSummary: buildTurnAssistantSummary({
          status: 'cancelled',
          stopReason: 'aborted',
          errorMessage: message,
        }),
        thread: assembled?.thread,
        threadStore: this.threadStore,
        emitEvent,
      });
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

    await finalizeRunThreadAndMemory({
      runId,
      userPrompt: current.userPrompt,
      status: 'failed',
      errorMessage: message,
      assistantSummary: buildTurnAssistantSummary({
        status: 'failed',
        errorMessage: message,
      }),
      thread: assembled?.thread,
      threadStore: this.threadStore,
      emitEvent,
    });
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
