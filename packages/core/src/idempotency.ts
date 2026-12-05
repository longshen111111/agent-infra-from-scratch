import crypto from 'node:crypto';
import { stableStringify } from './stable-json.js';
import { UnknownOutcomeError, classifyError } from './retry.js';

/**
 * 构建确定性副作用幂等键（LLM-Safe Deterministic Idempotency Key）：
 * - 禁止使用 randomUUID()（崩溃重启后会变化，彻底失去去重能力）；
 * - 禁止把 LLM 自由发挥文本（如 summary/description）塞进 identityArgs；
 * - 仅接收结构化业务身份字段，通过 stableStringify 规范化键顺序后做 SHA-256 哈希。
 */
export function buildIdempotencyKey(params: {
  runId: string;
  toolName: string;
  identityArgs: unknown;
}): string {
  const canonical = stableStringify(params.identityArgs);
  const hash = crypto.createHash('sha256').update(canonical).digest('hex').slice(0, 32);
  return `${params.runId}:${params.toolName}:${hash}`;
}

export type SideEffectStatus = 'in_progress' | 'succeeded' | 'failed';

export interface SideEffectRecord<TResult = unknown> {
  idempotencyKey: string;
  runId: string;
  toolName: string;
  status: SideEffectStatus;
  requestPayload: unknown;
  result?: TResult;
  errorMessage?: string;
  createdAt: string;
  updatedAt: string;
}

export type ClaimSideEffectResult<TResult = unknown> =
  | { claimed: true; record: SideEffectRecord<TResult> }
  | { claimed: false; existing: SideEffectRecord<TResult> };

export interface SideEffectStore {
  /**
   * Write-Ahead 原子占位（对应 PG INSERT ... ON CONFLICT (idempotency_key) DO NOTHING）：
   * - 首次执行：插入 status='in_progress' 并返回 claimed=true；
   * - 冲突重入：返回已有记录（可能是 in_progress / succeeded / failed）且 claimed=false。
   */
  claim<TResult = unknown>(params: {
    idempotencyKey: string;
    runId: string;
    toolName: string;
    requestPayload: unknown;
  }): Promise<ClaimSideEffectResult<TResult>>;

  /** 将占位记录推进为 succeeded 并持久化返回结果 */
  markSucceeded<TResult = unknown>(idempotencyKey: string, result: TResult): Promise<void>;

  /** 仅在明确确认远端未产生副作用（non_retryable）时标记 failed */
  markFailed(idempotencyKey: string, errorMessage: string): Promise<void>;

  /** 按幂等键查询当前账本状态 */
  get<TResult = unknown>(idempotencyKey: string): Promise<SideEffectRecord<TResult> | undefined>;
}

export type IdempotentWriteSource = 'executed' | 'cached_ledger' | 'reconciled';

export interface IdempotentExternalWriteResult<TResult> {
  idempotencyKey: string;
  result: TResult;
  source: IdempotentWriteSource;
}

export interface ExecuteIdempotentExternalWriteParams<TResult> {
  store: SideEffectStore;
  runId: string;
  toolName: string;
  /** 用于生成确定性幂等键的稳定结构化业务身份字段 */
  identityArgs: unknown;
  /** 完整请求体（仅用于审计留档，不参与幂等键哈希） */
  requestPayload: unknown;
  /**
   * 目标外部 API 是否原生支持 HTTP Idempotency-Key 透传去重：
   * - true（情况 A）：遇 in_progress 可携带同一 idempotencyKey 安全重放 POST
   * - false（情况 B）：严禁直接重发 POST，必须先通过 reconcile 做只读 GET 对账
   */
  supportsProviderIdempotencyKey: boolean;
  /** 实际发起外部写入（如 POST /tickets，携带 Idempotency-Key 或 clientRef） */
  execute: (idempotencyKey: string) => Promise<TResult>;
  /** 只读对账查询（如 GET /tickets?clientRef=...）：若远端已落库则返回原结果，否则返回 null */
  reconcile?: (idempotencyKey: string) => Promise<TResult | null>;
}

/**
 * 模块 3：非事务外部工具副作用幂等执行器
 *
 * 完整覆盖两类真实外部系统场景：
 * - 情况 A（支持 Idempotency-Key）：本地 Write-Ahead 占位 + 透传 Idempotency-Key；重入时若已 succeeded 直接返回缓存，若 in_progress 则携带同键重放。
 * - 情况 B（不支持 Idempotency-Key）：本地 Write-Ahead 占位；遇 in_progress 或写超时（unknown_outcome）时，必须先调用只读 GET reconcile 对账：
 *   - 远端已存在 -> 回填本地 succeeded 并返回原结果（0 重复单）；
 *   - 远端不存在 -> 确认安全后再执行 POST。
 */
export async function executeIdempotentExternalWrite<TResult>(
  params: ExecuteIdempotentExternalWriteParams<TResult>,
): Promise<IdempotentExternalWriteResult<TResult>> {
  const {
    store,
    runId,
    toolName,
    identityArgs,
    requestPayload,
    supportsProviderIdempotencyKey,
    execute,
    reconcile,
  } = params;

  const idempotencyKey = buildIdempotencyKey({ runId, toolName, identityArgs });

  // 1. Write-Ahead 占位
  const claimResult = await store.claim<TResult>({
    idempotencyKey,
    runId,
    toolName,
    requestPayload,
  });

  if (!claimResult.claimed) {
    const existing = claimResult.existing;

    // 1a. 本地账本已确认成功 -> 直接零成本重放原结果
    if (existing.status === 'succeeded') {
      return {
        idempotencyKey,
        result: existing.result as TResult,
        source: 'cached_ledger',
      };
    }

    // 1b. 上次执行在写后未确认（Crash-Before-Ack / 写超时），处于 in_progress
    if (existing.status === 'in_progress') {
      if (reconcile) {
        const remote = await reconcile(idempotencyKey);
        if (remote !== null) {
          await store.markSucceeded(idempotencyKey, remote);
          return {
            idempotencyKey,
            result: remote,
            source: 'reconciled',
          };
        }
        // 只读对账确认远端无记录 -> 安全继续执行 POST
      } else if (!supportsProviderIdempotencyKey) {
        throw new UnknownOutcomeError(
          `External side effect "${idempotencyKey}" is stuck in_progress without provider Idempotency-Key support or reconcile callback; refusing blind retry.`,
          { code: 'SIDE_EFFECT_IN_PROGRESS' },
        );
      }
      // 若 supportsProviderIdempotencyKey === true，继续携带同一 idempotencyKey 安全重放 execute()
    }
  }

  // 2. 执行外部写操作
  try {
    const result = await execute(idempotencyKey);
    await store.markSucceeded(idempotencyKey, result);
    return {
      idempotencyKey,
      result,
      source: 'executed',
    };
  } catch (err) {
    const category = classifyError(err, { isWriteOperation: true });

    if (category === 'non_retryable') {
      const msg = err instanceof Error ? err.message : String(err);
      await store.markFailed(idempotencyKey, msg);
      throw err;
    }

    // 写超时或断链（unknown_outcome）：绝不能标记 failed，保持 in_progress，必要时立刻只读对账
    if (category === 'unknown_outcome') {
      if (reconcile) {
        const remote = await reconcile(idempotencyKey);
        if (remote !== null) {
          await store.markSucceeded(idempotencyKey, remote);
          return {
            idempotencyKey,
            result: remote,
            source: 'reconciled',
          };
        }
      }
      throw new UnknownOutcomeError(
        `External write "${toolName}" outcome is unknown (${err instanceof Error ? err.message : String(err)}); ledger kept in_progress for safe reconciliation.`,
        { cause: err },
      );
    }

    // retryable（如连接尚未建立的 ECONNREFUSED / 429）：保持 in_progress 交由上层或恢复流程决定
    throw err;
  }
}
