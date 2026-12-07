/**
 * 模块 4：分布式租约围栏（Fencing Token）与失租错误契约
 *
 * 围栏令牌严格单调递增（每次 claimNextRun 原子执行 fencing_token = fencing_token + 1）：
 * - 任何携带旧令牌（fencingToken）或非当前租约持有者（ownerId）的写操作，
 *   在数据库层均会被行锁校验直接拒绝并抛出 LeaseLostError；
 * - LeaseLostError 显式声明 `errorCategory = 'non_retryable'`，
 *   因此 `packages/core/src/retry.ts` 中的 `classifyError` 会将其归类为不可重试错误（0 次重试），
 *   Worker 捕获后立即静默退出，绝不篡改新持有者正在执行的任务状态。
 */

export interface RunFence {
  runId: string;
  ownerId: string;
  fencingToken: number;
}

export class LeaseLostError extends Error {
  readonly errorCategory = 'non_retryable' as const;
  readonly runId: string;
  readonly ownerId: string;
  readonly fencingToken: number;

  constructor(fence: RunFence, detail?: string);
  constructor(runId: string, ownerId: string, fencingToken: number, detail?: string);
  constructor(
    fenceOrRunId: RunFence | string,
    detailOrOwnerId?: string,
    fencingTokenArg?: number,
    detailArg?: string,
  ) {
    let runId: string;
    let ownerId: string;
    let fencingToken: number;
    let detail: string | undefined;

    if (typeof fenceOrRunId === 'string') {
      runId = fenceOrRunId;
      ownerId = detailOrOwnerId ?? '';
      fencingToken = fencingTokenArg ?? 0;
      detail = detailArg;
    } else {
      runId = fenceOrRunId.runId;
      ownerId = fenceOrRunId.ownerId;
      fencingToken = fenceOrRunId.fencingToken;
      detail = detailOrOwnerId;
    }

    const message =
      detail ??
      `Lease lost for run "${runId}" (owner="${ownerId}", fencingToken=${fencingToken})`;

    super(message);
    this.name = 'LeaseLostError';
    this.runId = runId;
    this.ownerId = ownerId;
    this.fencingToken = fencingToken;
    Object.setPrototypeOf(this, new.target.prototype);
  }
}

export function isLeaseLostError(err: unknown): err is LeaseLostError {
  if (err instanceof LeaseLostError) {
    return true;
  }
  if (err && typeof err === 'object') {
    const candidate = err as {
      name?: unknown;
      runId?: unknown;
      ownerId?: unknown;
      fencingToken?: unknown;
    };
    return (
      candidate.name === 'LeaseLostError' &&
      typeof candidate.runId === 'string' &&
      typeof candidate.ownerId === 'string' &&
      typeof candidate.fencingToken === 'number'
    );
  }
  return false;
}
