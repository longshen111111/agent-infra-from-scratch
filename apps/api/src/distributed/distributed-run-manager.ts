import crypto from 'node:crypto';
import { DEFAULT_TENANT_ID } from '@agent-infra/core';
import type { DecideApprovalParams, DecideApprovalResult } from '../approvals.js';
import { isTerminalStatus } from '../state-machine.js';
import type { RunRecord, RunStore } from '../run-store.js';
import type { CancelRunResult, CreateRunInput } from '../run-manager.js';
import type { TenantStore } from '../tenant-store.js';

/**
 * 统一的 Run 生命周期控制接口：
 * 同时由单机版 RunManager 与分布式版 DistributedRunManager 实现，
 * 供 HTTP API 层（createRunServer）解耦调用。
 */
export interface CreateRunOptions {
  deferStart?: boolean;
}

export interface RunController {
  createRun(input: CreateRunInput, options?: CreateRunOptions): Promise<RunRecord>;
  startDeferredRun?(runId: string): void;
  cancelRun(runId: string, tenantId?: string): Promise<CancelRunResult | null>;
  decideApproval(params: DecideApprovalParams): Promise<DecideApprovalResult>;
}

export interface DistributedCreateRunInput extends CreateRunInput {
  maxAttempts?: number;
}

export interface DistributedRunManagerOptions {
  store: RunStore;
  defaultMaxAttempts?: number;
  defaultApprovalTimeoutMs?: number;
  enforceTenantQuota?: boolean;
  tenantStore?: TenantStore;
}

const MAX_CANCEL_CAS_RETRIES = 5;

/**
 * 模块 4：分布式无状态 API 节点 Run 控制器
 *
 * 核心铁律：
 * 1. createRun 只负责在 PostgreSQL 原子写入 queued 状态 + run.queued 事件
 *    （同时事务内 pg_notify('run_available') 与 pg_notify('run_events')），
 *    绝不在 API 进程内启动 Agent 循环执行。
 * 2. cancelRun 只通过 PG 原子 CAS 状态迁移发出取消指令：
 *    - 终态（completed / failed / cancelled）：幂等返回 alreadyTerminal=true，绝不覆写终态；
 *    - queued：单事务原子迁入 cancelled 终态（若并发窗口刚被 Worker 认领为 running，自动重读并转入 running -> cancelling）；
 *    - running：单事务原子迁入 cancelling + run.cancelling 事件 + pg_notify('run_cancel') 门铃唤醒持锁 Worker；
 *    - cancelling：幂等返回 changed=false。
 */
export class DistributedRunManager implements RunController {
  private readonly store: RunStore;
  private readonly defaultMaxAttempts?: number;
  private readonly defaultApprovalTimeoutMs?: number;
  private readonly enforceTenantQuota: boolean;

  constructor(options: DistributedRunManagerOptions) {
    this.store = options.store;
    this.defaultMaxAttempts = options.defaultMaxAttempts;
    this.defaultApprovalTimeoutMs = options.defaultApprovalTimeoutMs;
    this.enforceTenantQuota = Boolean(options.enforceTenantQuota || options.tenantStore);
  }

  async getRun(runId: string, tenantId?: string): Promise<RunRecord | undefined> {
    return this.store.getRun(runId, tenantId);
  }

  async createRun(input: DistributedCreateRunInput, options?: CreateRunOptions): Promise<RunRecord> {
    const runId = `run_${crypto.randomUUID().replace(/-/g, '').slice(0, 12)}`;
    const nowMs = Date.now();
    const now = new Date(nowMs).toISOString();
    const maxAttempts = input.maxAttempts ?? this.defaultMaxAttempts;
    const approvalTimeoutMs = input.approvalTimeoutMs ?? this.defaultApprovalTimeoutMs;
    const nextAttemptAt = options?.deferStart
      ? new Date(nowMs + 30_000).toISOString()
      : undefined;
    const tenantId = input.tenantId ?? DEFAULT_TENANT_ID;

    const { run } = await this.store.createRunWithEvent({
      record: {
        runId,
        tenantId,
        ...(input.priority !== undefined ? { priority: input.priority } : {}),
        ...(input.principal ? { principal: input.principal } : {}),
        status: 'queued',
        userPrompt: input.userPrompt,
        systemPrompt: input.systemPrompt,
        budget: input.budget,
        ...(maxAttempts !== undefined ? { maxAttempts } : {}),
        ...(approvalTimeoutMs !== undefined ? { approvalTimeoutMs } : {}),
        ...(nextAttemptAt !== undefined ? { nextAttemptAt } : {}),
        createdAt: now,
        updatedAt: now,
      },
      eventType: 'run.queued',
      eventPayload: { status: 'queued' },
      ...(this.enforceTenantQuota ? { enforceTenantQuota: true } : {}),
    });

    return run;
  }

  async decideApproval(params: DecideApprovalParams): Promise<DecideApprovalResult> {
    return this.store.decideApproval(params);
  }

  async cancelRun(runId: string, tenantId?: string): Promise<CancelRunResult | null> {
    for (let attempt = 0; attempt < MAX_CANCEL_CAS_RETRIES; attempt += 1) {
      const current = await this.store.getRun(runId, tenantId);
      if (!current) {
        return null;
      }

      if (isTerminalStatus(current.status)) {
        return { run: current, changed: false, alreadyTerminal: true };
      }

      if (current.status === 'cancelling') {
        return { run: current, changed: false, alreadyTerminal: false };
      }

      if (current.status === 'queued') {
        const res = await this.store.transitionRunWithEvent({
          runId,
          expectedStatuses: ['queued'],
          to: 'cancelled',
          patch: {
            stopReason: 'cancelled',
            finishedAt: new Date().toISOString(),
          },
          eventType: 'run.cancelled',
          eventPayload: {
            status: 'cancelled',
            reason: 'Cancelled while queued',
          },
        });
        if (!res) {
          return null;
        }
        if (res.applied) {
          return { run: res.run, changed: true, alreadyTerminal: false };
        }
        // CAS 未命中（例如 Worker 刚刚将该任务从 queued 抢占为 running）：重新读取最新状态再处理
        continue;
      }

      if (current.status === 'waiting_approval') {
        const res = await this.store.transitionRunWithEvent({
          runId,
          expectedStatuses: ['waiting_approval'],
          to: 'cancelled',
          patch: {
            stopReason: 'cancelled',
            finishedAt: new Date().toISOString(),
          },
          eventType: 'run.cancelled',
          eventPayload: {
            status: 'cancelled',
            reason: 'Cancelled while waiting for approval',
          },
        });
        if (!res) {
          return null;
        }
        if (res.applied) {
          return { run: res.run, changed: true, alreadyTerminal: false };
        }
        continue;
      }

      // current.status === 'running'
      const res = await this.store.transitionRunWithEvent({
        runId,
        expectedStatuses: ['running'],
        to: 'cancelling',
        eventType: 'run.cancelling',
        eventPayload: { status: 'cancelling' },
      });
      if (!res) {
        return null;
      }
      if (res.applied) {
        return { run: res.run, changed: true, alreadyTerminal: false };
      }
      if (isTerminalStatus(res.run.status)) {
        return { run: res.run, changed: false, alreadyTerminal: true };
      }
      if (res.run.status === 'cancelling') {
        return { run: res.run, changed: false, alreadyTerminal: false };
      }
    }

    const latest = await this.store.getRun(runId, tenantId);
    if (!latest) {
      return null;
    }
    return {
      run: latest,
      changed: false,
      alreadyTerminal: isTerminalStatus(latest.status),
    };
  }
}
