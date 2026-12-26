import crypto from 'node:crypto';
import {
  DEFAULT_TENANT_ID,
  DeterministicHashEmbeddingProvider,
  cosineSimilarity,
  extractMemoryTokens,
  type EmbeddingProvider,
  type MemoryKind,
} from '@agent-infra/core';
import type { RunFence } from './distributed/fencing.js';

export interface MemoryRecord {
  memoryId: string;
  tenantId: string;
  resourceId: string;
  threadId?: string;
  sourceRunId?: string;
  kind: MemoryKind;
  content: string;
  embeddingDim: number;
  importance: number;
  idempotencyKey?: string;
  createdAt: string;
  updatedAt: string;
  expiresAt?: string;
}

export interface UpsertMemoryInput {
  tenantId?: string;
  resourceId: string;
  threadId?: string;
  sourceRunId?: string;
  kind: MemoryKind;
  content: string;
  importance?: number;
  idempotencyKey?: string;
  expiresAt?: string;
}

export interface UpsertMemoryResult {
  record: MemoryRecord;
  deduplicated: boolean;
}

export interface SearchMemoriesInput {
  tenantId?: string;
  resourceId: string;
  threadId?: string;
  query: string;
  topK?: number;
  minScore?: number;
  includeExpired?: boolean;
  now?: Date;
}

export interface MemorySearchHit {
  record: MemoryRecord;
  score: number;
  vectorScore: number;
  lexicalScore: number;
}

export interface ListMemoriesFilter {
  tenantId?: string;
  resourceId: string;
  threadId?: string;
  includeExpired?: boolean;
  limit?: number;
  now?: Date;
}

export interface MemoryStore {
  upsertMemory(input: UpsertMemoryInput, fence?: RunFence): Promise<UpsertMemoryResult>;
  searchMemories(input: SearchMemoriesInput): Promise<MemorySearchHit[]>;
  listMemories(filter: ListMemoriesFilter): Promise<MemoryRecord[]>;
  deleteMemory(memoryId: string, tenantId?: string): Promise<boolean>;
}

export interface InMemoryMemoryStoreOptions {
  embeddingProvider?: EmbeddingProvider;
}

export interface ValidatedUpsertMemoryInput {
  tenantId: string;
  resourceId: string;
  threadId?: string;
  sourceRunId?: string;
  kind: MemoryKind;
  content: string;
  importance: number;
  idempotencyKey?: string;
  expiresAt?: string;
}

export interface ValidatedSearchMemoriesInput {
  tenantId: string;
  resourceId: string;
  threadId?: string;
  query: string;
  topK: number;
  minScore: number;
  includeExpired: boolean;
  nowMs: number;
  nowIso: string;
}

export interface ValidatedListMemoriesFilter {
  tenantId: string;
  resourceId: string;
  threadId?: string;
  includeExpired: boolean;
  limit: number;
  nowMs: number;
  nowIso: string;
}

const VALID_MEMORY_KINDS = new Set<MemoryKind>(['episodic', 'semantic', 'summary']);
const DEFAULT_IMPORTANCE = 0.5;
const DEFAULT_TOP_K = 5;
const MAX_TOP_K = 50;
const DEFAULT_MIN_SCORE = 0.05;
const DEFAULT_LIST_LIMIT = 50;
export const MAX_LIST_LIMIT = 200;

/** 计算查询词元在文档中的归一化覆盖率（小写 ASCII + CJK 1/2-gram 去重集合）。 */
export function computeLexicalScore(query: string, content: string): number {
  const queryTokens = new Set(extractMemoryTokens(query));
  if (queryTokens.size === 0) {
    return 0;
  }
  const contentTokens = new Set(extractMemoryTokens(content));
  let matched = 0;
  for (const token of queryTokens) {
    if (contentTokens.has(token)) {
      matched += 1;
    }
  }
  return matched / queryTokens.size;
}

/** 统一混合检索得分公式：0.65 * vector + 0.25 * lexical + 0.10 * importance。 */
export function computeHybridScore(
  vectorScore: number,
  lexicalScore: number,
  importance: number,
): number {
  return Number((0.65 * vectorScore + 0.25 * lexicalScore + 0.1 * importance).toFixed(6));
}

export function compareMemoryHits(a: MemorySearchHit, b: MemorySearchHit): number {
  if (a.score !== b.score) {
    return b.score - a.score;
  }
  const aCreated = Date.parse(a.record.createdAt);
  const bCreated = Date.parse(b.record.createdAt);
  if (aCreated !== bCreated) {
    return bCreated - aCreated;
  }
  if (a.record.memoryId < b.record.memoryId) {
    return -1;
  }
  if (a.record.memoryId > b.record.memoryId) {
    return 1;
  }
  return 0;
}

function assertNonEmpty(value: string, field: string): string {
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new Error(`${field} must be a non-empty string`);
  }
  return value;
}

function normalizeOptionalDateIso(value: string | undefined, field: string): string | undefined {
  if (value === undefined) {
    return undefined;
  }
  const ms = Date.parse(value);
  if (Number.isNaN(ms)) {
    throw new Error(`${field} must be a valid ISO date string, got: ${String(value)}`);
  }
  return new Date(ms).toISOString();
}

function resolveTenantId(tenantId?: string): string {
  return tenantId === undefined ? DEFAULT_TENANT_ID : assertNonEmpty(tenantId, 'tenantId');
}

export function validateUpsertMemoryInput(input: UpsertMemoryInput): ValidatedUpsertMemoryInput {
  const tenantId = resolveTenantId(input.tenantId);
  const resourceId = assertNonEmpty(input.resourceId, 'resourceId');
  const content = assertNonEmpty(input.content, 'content');
  if (!VALID_MEMORY_KINDS.has(input.kind)) {
    throw new Error(`Invalid memory kind: ${String(input.kind)}`);
  }

  const importance = input.importance ?? DEFAULT_IMPORTANCE;
  if (!Number.isFinite(importance) || importance < 0 || importance > 1) {
    throw new Error(`importance must be a finite number in [0, 1], got: ${String(importance)}`);
  }

  const idempotencyKey =
    input.idempotencyKey !== undefined && input.idempotencyKey.trim().length > 0
      ? input.idempotencyKey
      : undefined;
  const expiresAt = normalizeOptionalDateIso(input.expiresAt, 'expiresAt');

  const validated: ValidatedUpsertMemoryInput = {
    tenantId,
    resourceId,
    kind: input.kind,
    content,
    importance,
  };
  if (input.threadId !== undefined) {
    validated.threadId = input.threadId;
  }
  if (input.sourceRunId !== undefined) {
    validated.sourceRunId = input.sourceRunId;
  }
  if (idempotencyKey !== undefined) {
    validated.idempotencyKey = idempotencyKey;
  }
  if (expiresAt !== undefined) {
    validated.expiresAt = expiresAt;
  }
  return validated;
}

export function validateSearchMemoriesInput(
  input: SearchMemoriesInput,
): ValidatedSearchMemoriesInput {
  const tenantId = resolveTenantId(input.tenantId);
  const resourceId = assertNonEmpty(input.resourceId, 'resourceId');
  if (typeof input.query !== 'string') {
    throw new Error('query must be a string');
  }

  const topK = input.topK ?? DEFAULT_TOP_K;
  if (!Number.isInteger(topK) || topK < 1 || topK > MAX_TOP_K) {
    throw new Error(`topK must be an integer between 1 and ${MAX_TOP_K}, got: ${String(topK)}`);
  }

  const minScore = input.minScore ?? DEFAULT_MIN_SCORE;
  if (!Number.isFinite(minScore) || minScore < 0 || minScore > 1) {
    throw new Error(`minScore must be a finite number in [0, 1], got: ${String(minScore)}`);
  }

  const now = input.now ?? new Date();
  const nowMs = now.getTime();
  if (Number.isNaN(nowMs)) {
    throw new Error('now must be a valid Date');
  }

  const validated: ValidatedSearchMemoriesInput = {
    tenantId,
    resourceId,
    query: input.query,
    topK,
    minScore,
    includeExpired: input.includeExpired ?? false,
    nowMs,
    nowIso: new Date(nowMs).toISOString(),
  };
  if (input.threadId !== undefined) {
    validated.threadId = input.threadId;
  }
  return validated;
}

export function validateListMemoriesFilter(
  filter: ListMemoriesFilter,
): ValidatedListMemoriesFilter {
  const tenantId = resolveTenantId(filter.tenantId);
  const resourceId = assertNonEmpty(filter.resourceId, 'resourceId');

  const limit = filter.limit ?? DEFAULT_LIST_LIMIT;
  if (!Number.isInteger(limit) || limit < 1 || limit > MAX_LIST_LIMIT) {
    throw new Error(
      `limit must be an integer between 1 and ${MAX_LIST_LIMIT}, got: ${String(limit)}`,
    );
  }

  const now = filter.now ?? new Date();
  const nowMs = now.getTime();
  if (Number.isNaN(nowMs)) {
    throw new Error('now must be a valid Date');
  }

  const validated: ValidatedListMemoriesFilter = {
    tenantId,
    resourceId,
    includeExpired: filter.includeExpired ?? false,
    limit,
    nowMs,
    nowIso: new Date(nowMs).toISOString(),
  };
  if (filter.threadId !== undefined) {
    validated.threadId = filter.threadId;
  }
  return validated;
}

export async function embedAndValidate(
  provider: EmbeddingProvider,
  text: string,
): Promise<number[]> {
  const vector = await provider.embed(text);
  if (!Array.isArray(vector) || vector.length !== provider.dimensions) {
    throw new Error(
      `Embedding dimension mismatch from "${provider.name}": expected ${provider.dimensions}, got ${Array.isArray(vector) ? vector.length : typeof vector}`,
    );
  }
  return vector;
}

export function generateMemoryId(): string {
  return `mem_${crypto.randomUUID().replace(/-/g, '').slice(0, 16)}`;
}

interface StoredMemoryEntry {
  seqId: number;
  createdAtMs: number;
  expiresAtMs: number | null;
  embedding: number[];
  record: MemoryRecord;
}

function buildIdempotencyTupleKey(
  tenantId: string,
  resourceId: string,
  idempotencyKey: string,
): string {
  return JSON.stringify([tenantId, resourceId, idempotencyKey]);
}

function cloneMemoryRecord(record: MemoryRecord): MemoryRecord {
  const cloned: MemoryRecord = {
    memoryId: record.memoryId,
    tenantId: record.tenantId,
    resourceId: record.resourceId,
    kind: record.kind,
    content: record.content,
    embeddingDim: record.embeddingDim,
    importance: record.importance,
    createdAt: record.createdAt,
    updatedAt: record.updatedAt,
  };
  if (record.threadId !== undefined) {
    cloned.threadId = record.threadId;
  }
  if (record.sourceRunId !== undefined) {
    cloned.sourceRunId = record.sourceRunId;
  }
  if (record.idempotencyKey !== undefined) {
    cloned.idempotencyKey = record.idempotencyKey;
  }
  if (record.expiresAt !== undefined) {
    cloned.expiresAt = record.expiresAt;
  }
  return cloned;
}

/** 内存版长期记忆存储（单机与无数据库测试用），与 PgMemoryStore 共享混合打分与校验逻辑。 */
export class InMemoryMemoryStore implements MemoryStore {
  private readonly embeddingProvider: EmbeddingProvider;
  private readonly entries = new Map<string, StoredMemoryEntry>();
  private readonly idempotencyIndex = new Map<string, string>();
  private nextSeqId = 1;

  constructor(options: InMemoryMemoryStoreOptions = {}) {
    this.embeddingProvider = options.embeddingProvider ?? new DeterministicHashEmbeddingProvider();
  }

  async upsertMemory(input: UpsertMemoryInput, _fence?: RunFence): Promise<UpsertMemoryResult> {
    const valid = validateUpsertMemoryInput(input);
    const idempKey =
      valid.idempotencyKey !== undefined
        ? buildIdempotencyTupleKey(valid.tenantId, valid.resourceId, valid.idempotencyKey)
        : undefined;

    if (idempKey !== undefined) {
      const existingId = this.idempotencyIndex.get(idempKey);
      const existing = existingId !== undefined ? this.entries.get(existingId) : undefined;
      if (existing) {
        return { record: cloneMemoryRecord(existing.record), deduplicated: true };
      }
    }

    const embedding = await embedAndValidate(this.embeddingProvider, valid.content);

    // 异步 embed 返回后再次同步检查幂等索引，确保并发写入仅落 1 条。
    if (idempKey !== undefined) {
      const existingId = this.idempotencyIndex.get(idempKey);
      const existing = existingId !== undefined ? this.entries.get(existingId) : undefined;
      if (existing) {
        return { record: cloneMemoryRecord(existing.record), deduplicated: true };
      }
    }

    const memoryId = generateMemoryId();
    const nowIso = new Date().toISOString();
    const record: MemoryRecord = {
      memoryId,
      tenantId: valid.tenantId,
      resourceId: valid.resourceId,
      kind: valid.kind,
      content: valid.content,
      embeddingDim: embedding.length,
      importance: valid.importance,
      createdAt: nowIso,
      updatedAt: nowIso,
    };
    if (valid.threadId !== undefined) {
      record.threadId = valid.threadId;
    }
    if (valid.sourceRunId !== undefined) {
      record.sourceRunId = valid.sourceRunId;
    }
    if (valid.idempotencyKey !== undefined) {
      record.idempotencyKey = valid.idempotencyKey;
    }
    if (valid.expiresAt !== undefined) {
      record.expiresAt = valid.expiresAt;
    }

    const entry: StoredMemoryEntry = {
      seqId: this.nextSeqId++,
      createdAtMs: Date.parse(nowIso),
      expiresAtMs: valid.expiresAt !== undefined ? Date.parse(valid.expiresAt) : null,
      embedding: [...embedding],
      record,
    };

    this.entries.set(memoryId, entry);
    if (idempKey !== undefined) {
      this.idempotencyIndex.set(idempKey, memoryId);
    }
    return { record: cloneMemoryRecord(record), deduplicated: false };
  }

  async searchMemories(input: SearchMemoriesInput): Promise<MemorySearchHit[]> {
    const valid = validateSearchMemoriesInput(input);
    const queryVec = await embedAndValidate(this.embeddingProvider, valid.query);
    const hits: MemorySearchHit[] = [];

    for (const entry of this.entries.values()) {
      if (entry.record.tenantId !== valid.tenantId || entry.record.resourceId !== valid.resourceId) {
        continue;
      }
      if (valid.threadId !== undefined && entry.record.threadId !== valid.threadId) {
        continue;
      }
      if (!valid.includeExpired && entry.expiresAtMs !== null && entry.expiresAtMs <= valid.nowMs) {
        continue;
      }

      const vectorScore = Math.max(0, cosineSimilarity(queryVec, entry.embedding));
      const lexicalScore = computeLexicalScore(valid.query, entry.record.content);
      const score = computeHybridScore(vectorScore, lexicalScore, entry.record.importance);
      if (score < valid.minScore) {
        continue;
      }

      hits.push({
        record: cloneMemoryRecord(entry.record),
        score,
        vectorScore,
        lexicalScore,
      });
    }

    hits.sort(compareMemoryHits);
    return hits.slice(0, valid.topK);
  }

  async listMemories(filter: ListMemoriesFilter): Promise<MemoryRecord[]> {
    const valid = validateListMemoriesFilter(filter);
    const matched: StoredMemoryEntry[] = [];

    for (const entry of this.entries.values()) {
      if (entry.record.tenantId !== valid.tenantId || entry.record.resourceId !== valid.resourceId) {
        continue;
      }
      if (valid.threadId !== undefined && entry.record.threadId !== valid.threadId) {
        continue;
      }
      if (!valid.includeExpired && entry.expiresAtMs !== null && entry.expiresAtMs <= valid.nowMs) {
        continue;
      }
      matched.push(entry);
    }

    matched.sort((a, b) => {
      if (a.createdAtMs !== b.createdAtMs) {
        return b.createdAtMs - a.createdAtMs;
      }
      return b.seqId - a.seqId;
    });

    return matched.slice(0, valid.limit).map(entry => cloneMemoryRecord(entry.record));
  }

  async deleteMemory(memoryId: string, tenantId?: string): Promise<boolean> {
    const existing = this.entries.get(memoryId);
    if (!existing || (tenantId !== undefined && existing.record.tenantId !== tenantId)) {
      return false;
    }
    if (existing.record.idempotencyKey !== undefined) {
      this.idempotencyIndex.delete(
        buildIdempotencyTupleKey(
          existing.record.tenantId,
          existing.record.resourceId,
          existing.record.idempotencyKey,
        ),
      );
    }
    return this.entries.delete(memoryId);
  }
}
