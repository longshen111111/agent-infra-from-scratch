import { FGADeniedError } from './types.js';

/**
 * 模块 3：三分类错误模型
 *
 * - retryable: 明确尚未产生副作用或可安全重试的瞬时故障（如 429 / 502 / 503 / 504、连接拒绝、DNS 抖动、PG 死锁/序列化冲突）
 * - non_retryable: 确定性业务/参数/鉴权/取消错误（如 400 / 401 / 403 / 404 / 422、Zod 校验失败、FGA 拒权、Abort）
 * - unknown_outcome: 写操作请求发出后发生超时或断链（如 ETIMEDOUT / ECONNRESET / 写操作 500/504），远端可能已提交，严禁盲目重试
 */
export type ErrorCategory = 'retryable' | 'non_retryable' | 'unknown_outcome';

export interface ErrorClassificationContext {
  /** 是否为会产生副作用的写操作；写操作发生超时/断链时必须归类为 unknown_outcome */
  isWriteOperation?: boolean;
}

export interface ClassifiableError extends Error {
  statusCode?: number;
  status?: number;
  code?: string;
  errorCategory?: ErrorCategory;
}

export class CategorizedError extends Error implements ClassifiableError {
  readonly errorCategory: ErrorCategory;
  readonly statusCode?: number;
  readonly code?: string;
  readonly cause?: unknown;

  constructor(
    message: string,
    options: {
      category: ErrorCategory;
      statusCode?: number;
      code?: string;
      cause?: unknown;
    },
  ) {
    super(message);
    this.name = 'CategorizedError';
    this.errorCategory = options.category;
    this.statusCode = options.statusCode;
    this.code = options.code;
    this.cause = options.cause;
  }
}

export class UnknownOutcomeError extends CategorizedError {
  constructor(message: string, options?: { statusCode?: number; code?: string; cause?: unknown }) {
    super(message, {
      category: 'unknown_outcome',
      statusCode: options?.statusCode,
      code: options?.code,
      cause: options?.cause,
    });
    this.name = 'UnknownOutcomeError';
  }
}

const PRE_FLIGHT_RETRYABLE_CODES = new Set([
  'ECONNREFUSED',
  'ENOTFOUND',
  'EAI_AGAIN',
  'EHOSTUNREACH',
  'ENETUNREACH',
  // PostgreSQL 瞬态/并发可重试错误码
  '40001', // serialization_failure
  '40P01', // deadlock_detected
  '57P01', // admin_shutdown
  '08003', // connection_does_not_exist
  '08006', // connection_failure
]);

const POST_SEND_AMBIGUOUS_CODES = new Set([
  'ETIMEDOUT',
  'ESOCKETTIMEDOUT',
  'ECONNRESET',
  'EPIPE',
  'UND_ERR_SOCKET',
  'UND_ERR_HEADERS_TIMEOUT',
  'UND_ERR_BODY_TIMEOUT',
]);

const RETRYABLE_HTTP_STATUS = new Set([408, 429, 502, 503, 504]);
const NON_RETRYABLE_HTTP_STATUS = new Set([400, 401, 403, 404, 405, 409, 410, 422]);

function extractStatusCode(err: unknown): number | undefined {
  if (!err || typeof err !== 'object') return undefined;
  const candidate = err as ClassifiableError;
  if (typeof candidate.statusCode === 'number') return candidate.statusCode;
  if (typeof candidate.status === 'number') return candidate.status;
  return undefined;
}

function extractErrorCode(err: unknown): string | undefined {
  if (!err || typeof err !== 'object') return undefined;
  const candidate = err as ClassifiableError & { cause?: unknown };
  if (typeof candidate.code === 'string') return candidate.code;
  if (candidate.cause && typeof candidate.cause === 'object') {
    const causeCode = (candidate.cause as { code?: unknown }).code;
    if (typeof causeCode === 'string') return causeCode;
  }
  return undefined;
}

export function isAbortError(err: unknown): boolean {
  if (!err || typeof err !== 'object') return false;
  const e = err as { name?: string; code?: string };
  return e.name === 'AbortError' || e.code === 'ABORT_ERR';
}

export function classifyError(
  err: unknown,
  ctx: ErrorClassificationContext = {},
): ErrorCategory {
  if (err instanceof FGADeniedError || (err instanceof Error && err.name === 'FGADeniedError')) {
    return 'non_retryable';
  }
  if (isAbortError(err)) {
    return 'non_retryable';
  }
  if (err && typeof err === 'object') {
    const explicit = (err as ClassifiableError).errorCategory;
    if (explicit === 'retryable' || explicit === 'non_retryable' || explicit === 'unknown_outcome') {
      return explicit;
    }
    if ((err as { name?: string }).name === 'ZodError') {
      return 'non_retryable';
    }
  }

  const code = extractErrorCode(err);
  const status = extractStatusCode(err);
  const isWrite = Boolean(ctx.isWriteOperation);

  if (code && POST_SEND_AMBIGUOUS_CODES.has(code)) {
    return isWrite ? 'unknown_outcome' : 'retryable';
  }

  if (code && PRE_FLIGHT_RETRYABLE_CODES.has(code)) {
    return 'retryable';
  }

  if (status !== undefined) {
    if (NON_RETRYABLE_HTTP_STATUS.has(status)) {
      return 'non_retryable';
    }
    if (status === 500) {
      return isWrite ? 'unknown_outcome' : 'retryable';
    }
    if (RETRYABLE_HTTP_STATUS.has(status)) {
      // 写操作遇 504 网关超时也可能是后端已提交但响应超时
      if (isWrite && (status === 504 || status === 408)) {
        return 'unknown_outcome';
      }
      return 'retryable';
    }
  }

  return 'non_retryable';
}

export interface RetryPolicy {
  maxAttempts: number;
  baseDelayMs: number;
  maxDelayMs: number;
  backoffMultiplier: number;
  /** 抖动比例（0 表示无抖动，便于测试确定性断言；默认 0.2） */
  jitterRatio: number;
}

export const DEFAULT_RETRY_POLICY: RetryPolicy = {
  maxAttempts: 3,
  baseDelayMs: 50,
  maxDelayMs: 2_000,
  backoffMultiplier: 2,
  jitterRatio: 0.2,
};

export interface RetryScheduledInfo {
  attempt: number;
  maxAttempts: number;
  delayMs: number;
  category: ErrorCategory;
  error: unknown;
}

export interface WithRetryOptions {
  policy?: Partial<RetryPolicy>;
  isWriteOperation?: boolean;
  abortSignal?: AbortSignal;
  onRetry?: (info: RetryScheduledInfo) => Promise<void> | void;
}

function createAbortError(): Error {
  const err = new Error('Operation aborted during retry backoff');
  err.name = 'AbortError';
  return err;
}

/**
 * 可感知 AbortSignal 的睡眠函数（补齐 Mastra executeStepWithRetry 中裸 setTimeout 的缺陷）：
 * 取消信号触发时立即清除定时器并抛出 AbortError，绝不死等退避窗口结束。
 */
export function sleepWithAbort(ms: number, abortSignal?: AbortSignal): Promise<void> {
  if (abortSignal?.aborted) {
    return Promise.reject(createAbortError());
  }
  if (ms <= 0) {
    return Promise.resolve();
  }

  return new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => {
      abortSignal?.removeEventListener('abort', onAbort);
      resolve();
    }, ms);

    const onAbort = () => {
      clearTimeout(timer);
      reject(createAbortError());
    };

    abortSignal?.addEventListener('abort', onAbort, { once: true });
  });
}

function computeDelayMs(attempt: number, policy: RetryPolicy): number {
  const raw = Math.min(
    policy.maxDelayMs,
    policy.baseDelayMs * Math.pow(policy.backoffMultiplier, Math.max(0, attempt - 1)),
  );
  if (policy.jitterRatio <= 0) {
    return Math.round(raw);
  }
  const jitterSpan = raw * policy.jitterRatio;
  const jitter = (Math.random() * 2 - 1) * jitterSpan;
  return Math.max(0, Math.round(raw + jitter));
}

/**
 * 有界退避重试执行器：
 * - 仅对 `retryable` 错误执行退避重试，且次数严格受 `maxAttempts` 约束；
 * - 遇 `non_retryable` 或 `unknown_outcome` 立即停止并抛出，绝不对结果不明的写操作盲目重试；
 * - 每次重试前后及等待期间全程响应 `abortSignal`。
 */
export async function withRetry<T>(
  operation: (attempt: number) => Promise<T>,
  options: WithRetryOptions = {},
): Promise<T> {
  const policy: RetryPolicy = {
    ...DEFAULT_RETRY_POLICY,
    ...options.policy,
  };

  if (policy.maxAttempts < 1) {
    throw new Error('RetryPolicy.maxAttempts must be >= 1');
  }

  let attempt = 0;
  while (true) {
    if (options.abortSignal?.aborted) {
      throw createAbortError();
    }

    attempt += 1;
    try {
      return await operation(attempt);
    } catch (err) {
      if (options.abortSignal?.aborted || isAbortError(err)) {
        throw err;
      }

      const category = classifyError(err, { isWriteOperation: options.isWriteOperation });
      if (category !== 'retryable' || attempt >= policy.maxAttempts) {
        throw err;
      }

      const delayMs = computeDelayMs(attempt, policy);
      await options.onRetry?.({
        attempt,
        maxAttempts: policy.maxAttempts,
        delayMs,
        category,
        error: err,
      });

      await sleepWithAbort(delayMs, options.abortSignal);
    }
  }
}
