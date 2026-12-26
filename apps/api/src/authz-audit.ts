import crypto from 'node:crypto';
import type { PolicyEffect, RbacRole } from '@agent-infra/core';
import type { RunFence } from './distributed/fencing.js';

export interface AuthzAuditRecord {
  auditId: string;
  tenantId: string;
  runId?: string;
  step?: number;
  toolCallId?: string;
  subjectId: string;
  roles: readonly RbacRole[];
  action: string;
  resource: string;
  decision: PolicyEffect;
  matchedPolicyId?: string;
  reason: string;
  createdAt: string;
}

export interface AuthzAuditStore {
  recordAuthzAudit(
    input: Omit<AuthzAuditRecord, 'auditId' | 'createdAt'>,
    fence?: RunFence,
  ): Promise<AuthzAuditRecord>;
  listAuthzAuditsByRun(runId: string, tenantId?: string): Promise<AuthzAuditRecord[]>;
}

interface StoredAuditEntry {
  seqId: number;
  createdAtMs: number;
  record: AuthzAuditRecord;
}

function cloneAuditRecord(record: AuthzAuditRecord): AuthzAuditRecord {
  return {
    ...record,
    roles: [...record.roles],
  };
}

/** 内存版鉴权审计存储，按 (createdAt ASC, insertionOrder ASC) 有序返回副本。 */
export class InMemoryAuthzAuditStore implements AuthzAuditStore {
  private readonly entries: StoredAuditEntry[] = [];
  private nextSeqId = 1;

  async recordAuthzAudit(
    input: Omit<AuthzAuditRecord, 'auditId' | 'createdAt'>,
    _fence?: RunFence,
  ): Promise<AuthzAuditRecord> {
    const createdAt = new Date().toISOString();
    const record: AuthzAuditRecord = {
      auditId: `auz_${crypto.randomBytes(8).toString('hex')}`,
      tenantId: input.tenantId,
      ...(input.runId !== undefined ? { runId: input.runId } : {}),
      ...(input.step !== undefined ? { step: input.step } : {}),
      ...(input.toolCallId !== undefined ? { toolCallId: input.toolCallId } : {}),
      subjectId: input.subjectId,
      roles: [...input.roles],
      action: input.action,
      resource: input.resource,
      decision: input.decision,
      ...(input.matchedPolicyId !== undefined ? { matchedPolicyId: input.matchedPolicyId } : {}),
      reason: input.reason,
      createdAt,
    };

    this.entries.push({
      seqId: this.nextSeqId++,
      createdAtMs: Date.parse(createdAt),
      record,
    });
    return cloneAuditRecord(record);
  }

  async listAuthzAuditsByRun(runId: string, tenantId?: string): Promise<AuthzAuditRecord[]> {
    return this.entries
      .filter(entry => {
        if (entry.record.runId !== runId) return false;
        if (tenantId !== undefined && entry.record.tenantId !== tenantId) return false;
        return true;
      })
      .sort((a, b) => {
        if (a.createdAtMs !== b.createdAtMs) {
          return a.createdAtMs - b.createdAtMs;
        }
        return a.seqId - b.seqId;
      })
      .map(entry => cloneAuditRecord(entry.record));
  }
}
