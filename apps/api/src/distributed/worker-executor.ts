import {
  DEFAULT_TENANT_ID,
  runAgentLoop,
  type BudgetConfig,
  type ContextCompactor,
  type ContextPolicy,
  type LanguageModel,
  type LoopInitialState,
  type LoopOutcome,
  type RetryPolicy,
  type ToolDefinition,
  type ToolPolicyEngine,
  type ToolSandboxBackend,
} from '@agent-infra/core';
import type { AuthzAuditStore } from '../authz-audit.js';
import {
  assembleRunContext,
  buildTurnAssistantSummary,
  finalizeRunThreadAndMemory,
  type FinalizeRunThreadAndMemoryResult,
  type ThreadSummaryMode,
} from '../context-assembly.js';
import type { PgRunStore } from '../db/pg-run-store.js';
import { mapLoopEvent } from '../loop-events.js';
import type { MemoryStore } from '../memory-store.js';
import type { ClaimedRun, RunRecord } from '../run-store.js';
import type { SandboxAuditStore } from '../sandbox-audit.js';
import { InvalidRunTransitionError } from '../state-machine.js';
import type { ThreadRecord, ThreadStore } from '../thread-store.js';
import { isLeaseLostError, LeaseLostError, type RunFence } from './fencing.js';

export interface WorkerRunContext {
  run: RunRecord;
  fence: RunFence;
  isRecovery: boolean;
}

export interface ActiveRunState {
  runId: string;
  fence: RunFence;
  abortController: AbortController;
  deadlineTimer: ReturnType<typeof setTimeout> | null;
  promise: Promise<void>;
  abortKind: 'none' | 'cancel' | 'lease_lost' | 'shutdown';
  finalized: boolean;
  leaseLostNotified: boolean;
}

export interface WorkerExecutionDeps {
  store: PgRunStore;
  model?: LanguageModel;
  modelFactory?: (ctx: WorkerRunContext) => LanguageModel;
  tools?: ToolDefinition[];
  toolsFactory?: (ctx: WorkerRunContext) => ToolDefinition[];
  sandboxBackend?: ToolSandboxBackend;
  sandboxAuditStore?: SandboxAuditStore;
  toolPolicyEngine?: ToolPolicyEngine;
  authzAuditStore?: AuthzAuditStore;
  threadStore?: ThreadStore;
  memoryStore?: MemoryStore;
  contextPolicy?: ContextPolicy;
  compactionModel?: LanguageModel;
  contextCompactor?: ContextCompactor;
  threadSummaryMode?: ThreadSummaryMode;
  maxHistoryTurns?: number;
  memoryTopK?: number;
  memoryMinScore?: number;
  scheduleThreadCompaction?: (threadId: string) => void;
  defaultSystemPrompt?: string;
  defaultApprovalTimeoutMs?: number;
  defaultBudget: BudgetConfig;
  llmRetryPolicy?: Partial<RetryPolicy>;
  onRunClaimed?: (claimed: ClaimedRun) => void;
  onLeaseLost?: (err: LeaseLostError) => void;
  onCancelSignal: (runId: string) => void;
  reportError: (err: unknown) => void;
}

export function triggerLeaseLost(
  active: ActiveRunState,
  detail: string,
  onLeaseLost: ((err: LeaseLostError) => void) | undefined,
  reportError: (err: unknown) => void,
  existingErr?: LeaseLostError,
): void {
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
  notifyLeaseLostOnce(active, err, onLeaseLost, reportError);
}

function notifyLeaseLostOnce(
  active: ActiveRunState,
  err: LeaseLostError,
  onLeaseLost: ((err: LeaseLostError) => void) | undefined,
  reportError: (err: unknown) => void,
): void {
  if (active.leaseLostNotified) {
    return;
  }
  active.leaseLostNotified = true;
  try {
    onLeaseLost?.(err);
  } catch (hookErr) {
    reportError(hookErr);
  }
}

function wrapToolsWithFenceGuard(
  deps: WorkerExecutionDeps,
  tools: ToolDefinition[],
  active: ActiveRunState,
): ToolDefinition[] {
  return tools.map(tool => ({
    ...tool,
    execute: async (args, ctx) => {
      try {
        return await tool.execute(args, ctx);
      } catch (err) {
        if (isLeaseLostError(err)) {
          triggerLeaseLost(active, err.message, deps.onLeaseLost, deps.reportError, err);
        }
        throw err;
      }
    },
  }));
}

function ensureLeaseAlive(active: ActiveRunState): void {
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

export async function executeClaimedRun(
  deps: WorkerExecutionDeps,
  claimed: ClaimedRun,
  active: ActiveRunState,
): Promise<void> {
  const { run, fence, isRecovery } = claimed;
  const tenantId = run.tenantId ?? DEFAULT_TENANT_ID;

  try {
    deps.onRunClaimed?.(claimed);
  } catch (err) {
    deps.reportError(err);
  }

  let thread: ThreadRecord | undefined;
  try {
    const initialState = await deps.store.loadRecoveryState(run.runId);
    ensureLeaseAlive(active);

    // 补偿窗口校验：防止 API 在 claimNextRun COMMIT 与 activeRuns 注册之间发出 run_cancel 导致漏信号
    const latest = await deps.store.getRun(run.runId);
    ensureLeaseAlive(active);
    if (latest?.status === 'cancelling') {
      deps.onCancelSignal(run.runId);
    }
    if (active.abortKind === 'cancel') {
      await finalizeCancelledBeforeLoop(deps, active, run, initialState);
      return;
    }

    const emitFencedEvent = async (
      type: Parameters<typeof deps.store.appendEvent>[1],
      payload: Record<string, unknown>,
    ): Promise<void> => {
      ensureLeaseAlive(active);
      await deps.store.appendEvent(run.runId, type, payload, fence);
    };

    const assembled = await assembleRunContext({
      runId: run.runId,
      tenantId,
      userPrompt: run.userPrompt,
      isRecovery: Boolean(initialState),
      threadStore: deps.threadStore,
      memoryStore: deps.memoryStore,
      maxHistoryTurns: deps.maxHistoryTurns,
      memoryTopK: deps.memoryTopK,
      memoryMinScore: deps.memoryMinScore,
      emitEvent: emitFencedEvent,
    });
    ensureLeaseAlive(active);
    thread = assembled.thread;

    const ctx: WorkerRunContext = { run, fence, isRecovery };
    const model = deps.modelFactory ? deps.modelFactory(ctx) : deps.model!;
    const rawTools = deps.toolsFactory ? deps.toolsFactory(ctx) : (deps.tools ?? []);
    const tools = wrapToolsWithFenceGuard(deps, rawTools, active);

    const budget: BudgetConfig = {
      maxSteps: run.budget?.maxSteps ?? deps.defaultBudget.maxSteps,
      maxTotalTokens: run.budget?.maxTotalTokens ?? deps.defaultBudget.maxTotalTokens,
      maxRepeatedToolCalls:
        run.budget?.maxRepeatedToolCalls ?? deps.defaultBudget.maxRepeatedToolCalls,
    };

    const outcome = await runAgentLoop({
      runId: run.runId,
      model,
      tools,
      systemPrompt: run.systemPrompt ?? deps.defaultSystemPrompt,
      userPrompt: run.userPrompt,
      budget,
      abortSignal: active.abortController.signal,
      initialState,
      llmRetryPolicy: deps.llmRetryPolicy,
      ...(run.principal ? { principal: run.principal } : {}),
      ...(deps.toolPolicyEngine ? { toolPolicyEngine: deps.toolPolicyEngine } : {}),
      ...(deps.authzAuditStore
        ? {
            onAuthzAudit: async audit => {
              ensureLeaseAlive(active);
              try {
                await deps.authzAuditStore!.recordAuthzAudit(
                  {
                    tenantId: audit.tenantId,
                    runId: audit.runId,
                    step: audit.step,
                    toolCallId: audit.toolCallId,
                    subjectId: audit.subjectId,
                    roles: audit.roles,
                    action: 'tool:execute',
                    resource: audit.toolName,
                    decision: audit.decision,
                    ...(audit.matchedPolicyId !== undefined
                      ? { matchedPolicyId: audit.matchedPolicyId }
                      : {}),
                    reason: audit.reason,
                  },
                  fence,
                );
              } catch (err) {
                if (isLeaseLostError(err)) {
                  triggerLeaseLost(active, err.message, deps.onLeaseLost, deps.reportError, err);
                }
                throw err;
              }
            },
          }
        : {}),
      ...(assembled.thread ? { threadId: assembled.thread.threadId } : {}),
      ...(assembled.priorMessages ? { priorMessages: assembled.priorMessages } : {}),
      ...(assembled.threadSummary !== undefined ? { threadSummary: assembled.threadSummary } : {}),
      ...(assembled.recalledMemories ? { recalledMemories: assembled.recalledMemories } : {}),
      ...(assembled.initialCompactionState
        ? { initialCompactionState: assembled.initialCompactionState }
        : {}),
      ...(deps.contextPolicy ? { contextPolicy: deps.contextPolicy } : {}),
      ...(deps.compactionModel ? { compactionModel: deps.compactionModel } : {}),
      ...(deps.contextCompactor ? { contextCompactor: deps.contextCompactor } : {}),
      ...(deps.threadStore
        ? {
            onCompaction: async state => {
              ensureLeaseAlive(active);
              await deps.threadStore!.saveRunCompaction(run.runId, state, fence);
            },
          }
        : {}),
      ...(deps.sandboxBackend ? { sandboxBackend: deps.sandboxBackend } : {}),
      ...(deps.sandboxAuditStore
        ? {
            onSandboxExecution: async input => {
              ensureLeaseAlive(active);
              try {
                await deps.sandboxAuditStore!.recordSandboxExecution({ ...input, tenantId }, fence);
              } catch (err) {
                if (isLeaseLostError(err)) {
                  triggerLeaseLost(active, err.message, deps.onLeaseLost, deps.reportError, err);
                }
                throw err;
              }
            },
          }
        : {}),
      onEvent: async loopEvent => {
        ensureLeaseAlive(active);
        const mapped = mapLoopEvent(loopEvent);
        await deps.store.appendEvent(run.runId, mapped.type, mapped.payload, fence);
      },
      onCheckpoint: async data => {
        ensureLeaseAlive(active);
        await deps.store.commitStepCheckpoint(data, fence);
      },
    });

    await finalizeFromOutcome(deps, active, outcome, run, thread);
  } catch (err) {
    await finalizeFromError(deps, active, run, err, thread);
  }
}

async function finalizeNonCompletedThread(
  deps: WorkerExecutionDeps,
  active: ActiveRunState,
  run: RunRecord,
  params: {
    status: 'failed' | 'cancelled';
    stopReason?: string;
    errorMessage?: string;
    thread?: ThreadRecord;
  },
): Promise<void> {
  if (!deps.threadStore) {
    return;
  }
  await finalizeRunThreadAndMemory({
    runId: active.runId,
    tenantId: run.tenantId ?? DEFAULT_TENANT_ID,
    userPrompt: run.userPrompt,
    status: params.status,
    stopReason: params.stopReason,
    errorMessage: params.errorMessage,
    thread: params.thread,
    threadStore: deps.threadStore,
    fence: active.fence,
    threadSummaryMode: deps.threadSummaryMode ?? 'async',
    maxHistoryTurns: deps.maxHistoryTurns,
    contextCompactor: deps.contextCompactor,
    compactionModel: deps.compactionModel,
    llmRetryPolicy: deps.llmRetryPolicy,
  });
}

async function finalizeCancelledBeforeLoop(
  deps: WorkerExecutionDeps,
  active: ActiveRunState,
  run: RunRecord,
  initialState?: LoopInitialState,
): Promise<void> {
  if (active.abortKind === 'lease_lost' || isLeaseLostError(active.abortController.signal.reason)) {
    const reason = active.abortController.signal.reason;
    const err = isLeaseLostError(reason)
      ? reason
      : new LeaseLostError(active.fence, 'Lease lost');
    notifyLeaseLostOnce(active, err, deps.onLeaseLost, deps.reportError);
    return;
  }
  if (active.abortKind === 'shutdown') {
    return;
  }

  try {
    await finalizeNonCompletedThread(deps, active, run, {
      status: 'cancelled',
      stopReason: 'cancelled',
    });
    await transitionToCancelled(
      deps,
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
      notifyLeaseLostOnce(active, err, deps.onLeaseLost, deps.reportError);
      return;
    }
    deps.reportError(err);
  }
}

async function finalizeFromOutcome(
  deps: WorkerExecutionDeps,
  active: ActiveRunState,
  outcome: LoopOutcome,
  run: RunRecord,
  thread?: ThreadRecord,
): Promise<void> {
  const { runId, fence } = active;

  // 铁律 1：租约丢失 -> 绝对静默退出，绝不触碰 runs.status
  if (active.abortKind === 'lease_lost' || isLeaseLostError(active.abortController.signal.reason)) {
    const reason = active.abortController.signal.reason;
    const err = isLeaseLostError(reason)
      ? reason
      : new LeaseLostError(fence.runId, fence.ownerId, fence.fencingToken, 'Lease lost');
    notifyLeaseLostOnce(active, err, deps.onLeaseLost, deps.reportError);
    return;
  }

  // 铁律 2：Worker 优雅停机超时中断 -> 不写 cancelled/failed，由 stop() 统一释放租约
  if (active.abortKind === 'shutdown') {
    return;
  }

  const finishedAt = new Date().toISOString();

  try {
    if (
      active.abortKind === 'cancel' ||
      (outcome.status === 'suspended' && active.abortController.signal.aborted) ||
      (outcome.status === 'stopped' && outcome.stopReason === 'aborted')
    ) {
      await finalizeNonCompletedThread(deps, active, run, {
        status: 'cancelled',
        stopReason: 'cancelled',
        thread,
      });
      await transitionToCancelled(
        deps,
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

    if (outcome.status === 'suspended') {
      const timeoutMs = run.approvalTimeoutMs ?? deps.defaultApprovalTimeoutMs;
      const expiresAt =
        timeoutMs !== undefined && Number.isFinite(timeoutMs) && timeoutMs > 0
          ? new Date(Date.now() + timeoutMs).toISOString()
          : undefined;
      try {
        await deps.store.suspendRunForApproval({
          runId,
          approvalId: outcome.pendingApproval.approvalId,
          step: outcome.pendingApproval.step,
          toolCallId: outcome.pendingApproval.toolCall.id,
          toolName: outcome.pendingApproval.toolCall.name,
          arguments: outcome.pendingApproval.toolCall.arguments,
          ...(expiresAt !== undefined ? { expiresAt } : {}),
          fence,
        });
      } catch (err) {
        if (err instanceof InvalidRunTransitionError && err.from === 'cancelling') {
          await finalizeNonCompletedThread(deps, active, run, {
            status: 'cancelled',
            stopReason: 'cancelled',
            thread,
          });
          await transitionToCancelled(
            deps,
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
        throw err;
      }
      active.finalized = true;
      return;
    }

    if (outcome.status === 'completed') {
      const latestBeforeFinalize = await deps.store.getRun(runId);
      ensureLeaseAlive(active);
      if (latestBeforeFinalize?.status === 'cancelling') {
        await finalizeNonCompletedThread(deps, active, run, {
          status: 'cancelled',
          stopReason: 'cancelled',
          thread,
        });
        await transitionToCancelled(
          deps,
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

      let finalizeResult: FinalizeRunThreadAndMemoryResult | undefined;
      if (deps.threadStore || deps.memoryStore) {
        try {
          finalizeResult = await finalizeRunThreadAndMemory({
            runId,
            tenantId: run.tenantId ?? DEFAULT_TENANT_ID,
            userPrompt: run.userPrompt,
            status: 'completed',
            report: outcome.report,
            stopReason: outcome.stopReason,
            thread,
            threadStore: deps.threadStore,
            memoryStore: deps.memoryStore,
            fence,
            emitEvent: async (type, payload) => {
              ensureLeaseAlive(active);
              await deps.store.appendEvent(runId, type, payload, fence);
            },
            threadSummaryMode: deps.threadSummaryMode ?? 'async',
            maxHistoryTurns: deps.maxHistoryTurns,
            contextCompactor: deps.contextCompactor,
            compactionModel: deps.compactionModel,
            llmRetryPolicy: deps.llmRetryPolicy,
          });
        } catch (err) {
          if (isLeaseLostError(err)) {
            throw err;
          }
          deps.reportError(err);
          await finalizeFromError(deps, active, run, err, thread);
          return;
        }
      }

      const res = await deps.store.transitionRunWithEvent({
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
        if (deps.threadStore) {
          await deps.threadStore.completeTurn(
            {
              runId,
              status: 'cancelled',
              assistantSummary: buildTurnAssistantSummary({
                status: 'cancelled',
                stopReason: 'cancelled',
              }),
            },
            fence,
          );
        }
        await transitionToCancelled(
          deps,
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
      if (res?.applied && finalizeResult?.needsAsyncRollingSummary && finalizeResult.threadId) {
        deps.scheduleThreadCompaction?.(finalizeResult.threadId);
      }
      active.finalized = true;
      return;
    }

    if (outcome.status === 'stopped') {
      await finalizeNonCompletedThread(deps, active, run, {
        status: 'failed',
        stopReason: outcome.stopReason,
        errorMessage: outcome.reasonDetail,
        thread,
      });
      await deps.store.transitionRunWithEvent({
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
      if (outcome.status === 'suspended') {
        triggerLeaseLost(active, err.message, deps.onLeaseLost, deps.reportError, err);
        return;
      }
      notifyLeaseLostOnce(active, err, deps.onLeaseLost, deps.reportError);
      return;
    }
    deps.reportError(err);
  }
}

async function finalizeFromError(
  deps: WorkerExecutionDeps,
  active: ActiveRunState,
  run: RunRecord,
  err: unknown,
  thread?: ThreadRecord,
): Promise<void> {
  const { runId, fence } = active;

  // 铁律 1：任何 LeaseLostError 均静默退出，绝不触碰 runs.status
  if (isLeaseLostError(err)) {
    triggerLeaseLost(active, err.message, deps.onLeaseLost, deps.reportError, err);
    return;
  }
  if (active.abortKind === 'lease_lost' || isLeaseLostError(active.abortController.signal.reason)) {
    const reason = active.abortController.signal.reason;
    const leaseErr = isLeaseLostError(reason)
      ? reason
      : new LeaseLostError(fence.runId, fence.ownerId, fence.fencingToken, 'Lease lost');
    notifyLeaseLostOnce(active, leaseErr, deps.onLeaseLost, deps.reportError);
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
      await finalizeNonCompletedThread(deps, active, run, {
        status: 'cancelled',
        stopReason: 'cancelled',
        errorMessage: message,
        thread,
      });
      await transitionToCancelled(
        deps,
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

    await finalizeNonCompletedThread(deps, active, run, {
      status: 'failed',
      stopReason: 'error',
      errorMessage: message,
      thread,
    });
    await deps.store.transitionRunWithEvent({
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
      notifyLeaseLostOnce(active, transitionErr, deps.onLeaseLost, deps.reportError);
      return;
    }
    deps.reportError(transitionErr);
  }
}

async function transitionToCancelled(
  deps: WorkerExecutionDeps,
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
  const res = await deps.store.transitionRunWithEvent({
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
    const toCancelling = await deps.store.transitionRunWithEvent({
      runId: active.runId,
      expectedStatuses: ['running'],
      to: 'cancelling',
      fence: active.fence,
      eventType: 'run.cancelling',
      eventPayload: { status: 'cancelling' },
    });
    if (toCancelling && (toCancelling.applied || toCancelling.run.status === 'cancelling')) {
      await deps.store.transitionRunWithEvent({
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
