import type { RunFence } from './distributed/fencing.js';
import type { RunRecord } from './run-store.js';

export type ApprovalStatus = 'pending' | 'approved' | 'rejected' | 'cancelled' | 'expired';

export type ApprovalDecision = 'approved' | 'rejected';

export interface ApprovalRecord {
  approvalId: string;
  tenantId?: string;
  runId: string;
  step: number;
  toolCallId: string;
  toolName: string;
  arguments: unknown;
  status: ApprovalStatus;
  decisionIdempotencyKey?: string;
  decidedBy?: string;
  decisionComment?: string;
  expiresAt?: string;
  createdAt: string;
  decidedAt?: string;
}

export interface SuspendRunForApprovalParams {
  runId: string;
  approvalId?: string;
  step: number;
  toolCallId: string;
  toolName: string;
  arguments: unknown;
  expiresAt?: string;
  fence?: RunFence;
}

export interface SuspendRunForApprovalResult {
  approval: ApprovalRecord;
  run: RunRecord;
}

export interface DecideApprovalParams {
  approvalId: string;
  tenantId?: string;
  decision: ApprovalDecision;
  decidedBy?: string;
  comment?: string;
  idempotencyKey?: string;
}

export type DecideApprovalResult =
  | { kind: 'not_found' }
  | { kind: 'applied'; approval: ApprovalRecord; run: RunRecord }
  | { kind: 'idempotent'; approval: ApprovalRecord; run: RunRecord }
  | { kind: 'conflict'; approval: ApprovalRecord; run: RunRecord };

export interface ReapExpiredApprovalsResult {
  expiredApprovalIds: string[];
  failedRunIds: string[];
}
