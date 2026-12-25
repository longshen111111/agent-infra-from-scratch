/**
 * 模块 2 / 模块 5：Run 生命周期 7 态状态机
 *
 * 合法状态迁移图：
 *   queued           -> running | cancelled
 *   running          -> completed | failed | cancelling | waiting_approval
 *   waiting_approval -> queued | cancelled | failed
 *   cancelling       -> cancelled | failed
 *   completed        -> (终态，不可变)
 *   failed           -> (终态，不可变)
 *   cancelled        -> (终态，不可变)
 */

export type RunStatus =
  | 'queued'
  | 'running'
  | 'waiting_approval'
  | 'cancelling'
  | 'cancelled'
  | 'completed'
  | 'failed';

export type TerminalRunStatus = 'completed' | 'failed' | 'cancelled';

export const TERMINAL_RUN_STATUSES: ReadonlySet<RunStatus> = new Set<RunStatus>([
  'completed',
  'failed',
  'cancelled',
]);

export const ALLOWED_TRANSITIONS: Readonly<Record<RunStatus, ReadonlySet<RunStatus>>> = {
  queued: new Set<RunStatus>(['running', 'cancelled']),
  running: new Set<RunStatus>(['completed', 'failed', 'cancelling', 'waiting_approval']),
  waiting_approval: new Set<RunStatus>(['queued', 'cancelled', 'failed']),
  cancelling: new Set<RunStatus>(['cancelled', 'failed']),
  completed: new Set<RunStatus>(),
  failed: new Set<RunStatus>(),
  cancelled: new Set<RunStatus>(),
};

export function isTerminalStatus(status: RunStatus): status is TerminalRunStatus {
  return TERMINAL_RUN_STATUSES.has(status);
}

export function canTransition(from: RunStatus, to: RunStatus): boolean {
  return ALLOWED_TRANSITIONS[from].has(to);
}

export class InvalidRunTransitionError extends Error {
  readonly from: RunStatus;
  readonly to: RunStatus;

  constructor(runId: string, from: RunStatus, to: RunStatus) {
    super(`Illegal run state transition for "${runId}": ${from} -> ${to}`);
    this.name = 'InvalidRunTransitionError';
    this.from = from;
    this.to = to;
  }
}

export function assertValidTransition(runId: string, from: RunStatus, to: RunStatus): void {
  if (!canTransition(from, to)) {
    throw new InvalidRunTransitionError(runId, from, to);
  }
}
