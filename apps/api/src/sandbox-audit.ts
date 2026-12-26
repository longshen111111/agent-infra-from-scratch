import crypto from 'node:crypto';
import {
  DEFAULT_TENANT_ID,
  type ResolvedToolSandboxPolicy,
  type SandboxExecutionAuditInput,
  type SandboxExecutionStatus,
  type ToolErrorCode,
} from '@agent-infra/core';
import type { RunFence } from './distributed/fencing.js';

export interface SandboxExecutionRecord {
  executionId: string;
  tenantId: string;
  runId: string;
  step: number;
  toolCallId: string;
  toolName: string;
  backend: string;
  status: SandboxExecutionStatus;
  durationMs: number;
  exitCode: number | null;
  signal: string | null;
  killedProcessTree: boolean;
  outputBytes: number;
  policy: ResolvedToolSandboxPolicy;
  errorCode?: ToolErrorCode;
  violationDetail?: string;
  startedAt: string;
  finishedAt: string;
}

export interface SandboxAuditStore {
  recordSandboxExecution(
    input: SandboxExecutionAuditInput & { tenantId?: string },
    fence?: RunFence,
  ): Promise<SandboxExecutionRecord>;
  listSandboxExecutionsByRun(runId: string, tenantId?: string): Promise<SandboxExecutionRecord[]>;
}

interface StoredEntry {
  seqId: number;
  startedAtMs: number;
  record: SandboxExecutionRecord;
}

function toIsoString(value: string): string {
  return new Date(value).toISOString();
}

function sanitizePolicy(policy: ResolvedToolSandboxPolicy): ResolvedToolSandboxPolicy {
  return {
    timeoutMs: policy.timeoutMs,
    maxMemoryMb: policy.maxMemoryMb,
    maxOutputBytes: policy.maxOutputBytes,
    envAllowlistCount: policy.envAllowlistCount,
    fsMode: policy.fsMode,
    allowChildProcess: policy.allowChildProcess,
  };
}

function cloneRecord(record: SandboxExecutionRecord): SandboxExecutionRecord {
  const cloned: SandboxExecutionRecord = {
    executionId: record.executionId,
    tenantId: record.tenantId,
    runId: record.runId,
    step: record.step,
    toolCallId: record.toolCallId,
    toolName: record.toolName,
    backend: record.backend,
    status: record.status,
    durationMs: record.durationMs,
    exitCode: record.exitCode,
    signal: record.signal,
    killedProcessTree: record.killedProcessTree,
    outputBytes: record.outputBytes,
    policy: sanitizePolicy(record.policy),
    startedAt: record.startedAt,
    finishedAt: record.finishedAt,
  };
  if (record.errorCode !== undefined) {
    cloned.errorCode = record.errorCode;
  }
  if (record.violationDetail !== undefined) {
    cloned.violationDetail = record.violationDetail;
  }
  return cloned;
}

/**
 * 内存版沙箱执行审计存储（用于单机与无数据库测试），按 (startedAt ASC, insertionOrder ASC) 有序返回副本。
 */
export class InMemorySandboxAuditStore implements SandboxAuditStore {
  private readonly entriesByRun = new Map<string, StoredEntry[]>();
  private nextSeqId = 1;

  async recordSandboxExecution(
    input: SandboxExecutionAuditInput & { tenantId?: string },
    _fence?: RunFence,
  ): Promise<SandboxExecutionRecord> {
    const { telemetry } = input;
    const startedAt = toIsoString(telemetry.startedAt);
    const finishedAt = toIsoString(telemetry.finishedAt);
    const executionId = `sbx_${crypto.randomUUID().replace(/-/g, '').slice(0, 16)}`;

    const record: SandboxExecutionRecord = {
      executionId,
      tenantId: input.tenantId ?? DEFAULT_TENANT_ID,
      runId: input.runId,
      step: input.step,
      toolCallId: input.toolCallId,
      toolName: input.toolName,
      backend: telemetry.backend,
      status: telemetry.status,
      durationMs: Math.round(telemetry.durationMs),
      exitCode: telemetry.exitCode,
      signal: telemetry.signal,
      killedProcessTree: Boolean(telemetry.killedProcessTree),
      outputBytes: Math.round(telemetry.outputBytes),
      policy: sanitizePolicy(telemetry.policy),
      startedAt,
      finishedAt,
      ...(telemetry.errorCode !== undefined ? { errorCode: telemetry.errorCode } : {}),
      ...(telemetry.violationDetail !== undefined
        ? { violationDetail: telemetry.violationDetail }
        : {}),
    };

    const entry: StoredEntry = {
      seqId: this.nextSeqId++,
      startedAtMs: Date.parse(startedAt),
      record,
    };

    const list = this.entriesByRun.get(input.runId);
    if (list) {
      list.push(entry);
    } else {
      this.entriesByRun.set(input.runId, [entry]);
    }

    return cloneRecord(record);
  }

  async listSandboxExecutionsByRun(
    runId: string,
    tenantId?: string,
  ): Promise<SandboxExecutionRecord[]> {
    const entries = this.entriesByRun.get(runId);
    if (!entries || entries.length === 0) {
      return [];
    }

    const filtered =
      tenantId !== undefined ? entries.filter(entry => entry.record.tenantId === tenantId) : entries;

    return [...filtered]
      .sort((a, b) => {
        if (a.startedAtMs !== b.startedAtMs) {
          return a.startedAtMs - b.startedAtMs;
        }
        return a.seqId - b.seqId;
      })
      .map(entry => cloneRecord(entry.record));
  }
}
