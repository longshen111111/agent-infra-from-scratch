import type { Pool, PoolClient } from 'pg';
import {
  DeterministicHashEmbeddingProvider,
  cosineSimilarity,
  type EmbeddingProvider,
  type MemoryKind,
} from '@agent-infra/core';
import type { RunFence } from '../distributed/fencing.js';
import {
  compareMemoryHits,
  computeHybridScore,
  computeLexicalScore,
  embedAndValidate,
  generateMemoryId,
  validateListMemoriesFilter,
  validateSearchMemoriesInput,
  validateUpsertMemoryInput,
  type ListMemoriesFilter,
  type MemoryRecord,
  type MemorySearchHit,
  type MemoryStore,
  type SearchMemoriesInput,
  type UpsertMemoryInput,
  type UpsertMemoryResult,
} from '../memory-store.js';
import { withFencedChildTransaction } from './pg-side-effects.js';

export interface PgMemoryStoreOptions {
  pool: Pool;
  embeddingProvider?: EmbeddingProvider;
  defaultFence?: RunFence;
}

interface MemoryRow {
  memory_id: string;
  tenant_id: string;
  resource_id: string;
  thread_id: string | null;
  source_run_id: string | null;
  kind: MemoryKind;
  content: string;
  embedding_dim: number | string;
  importance: number | string;
  idempotency_key: string | null;
  created_at: Date | string;
  updated_at: Date | string;
  expires_at: Date | string | null;
}

interface MemorySearchRow extends MemoryRow {
  embedding_json: unknown;
  tsv_matched: boolean;
}

function toIso(value: Date | string): string {
  return value instanceof Date ? value.toISOString() : new Date(value).toISOString();
}

function rowToMemoryRecord(row: MemoryRow): MemoryRecord {
  const record: MemoryRecord = {
    memoryId: row.memory_id,
    tenantId: row.tenant_id,
    resourceId: row.resource_id,
    kind: row.kind,
    content: row.content,
    embeddingDim: Number(row.embedding_dim),
    importance: Number(row.importance),
    createdAt: toIso(row.created_at),
    updatedAt: toIso(row.updated_at),
  };
  if (row.thread_id !== null) {
    record.threadId = row.thread_id;
  }
  if (row.source_run_id !== null) {
    record.sourceRunId = row.source_run_id;
  }
  if (row.idempotency_key !== null) {
    record.idempotencyKey = row.idempotency_key;
  }
  if (row.expires_at !== null) {
    record.expiresAt = toIso(row.expires_at);
  }
  return record;
}

function parseEmbeddingVector(raw: unknown, memoryId: string): number[] {
  if (!Array.isArray(raw)) {
    throw new Error(`Invalid embedding_json for memory "${memoryId}": expected array`);
  }
  return raw as number[];
}

const MEMORY_COLUMNS = `
  memory_id, tenant_id, resource_id, thread_id, source_run_id, kind, content,
  embedding_dim, importance, idempotency_key, created_at, updated_at, expires_at
`;

/** PostgreSQL 版长期记忆存储（memory_items 表），支持部分唯一幂等去重与分布式围栏写事务。 */
export class PgMemoryStore implements MemoryStore {
  private readonly pool: Pool;
  private readonly embeddingProvider: EmbeddingProvider;
  private readonly defaultFence?: RunFence;

  constructor(options: PgMemoryStoreOptions) {
    this.pool = options.pool;
    this.embeddingProvider = options.embeddingProvider ?? new DeterministicHashEmbeddingProvider();
    this.defaultFence = options.defaultFence;
  }

  /** 返回绑定默认分布式围栏的轻量包装实例。 */
  withFence(fence: RunFence): PgMemoryStore {
    return new PgMemoryStore({
      pool: this.pool,
      embeddingProvider: this.embeddingProvider,
      defaultFence: fence,
    });
  }

  async upsertMemory(input: UpsertMemoryInput, fence?: RunFence): Promise<UpsertMemoryResult> {
    const valid = validateUpsertMemoryInput(input);
    const embedding = await embedAndValidate(this.embeddingProvider, valid.content);
    const memoryId = generateMemoryId();
    const nowIso = new Date().toISOString();
    const embeddingJson = JSON.stringify(embedding);

    const runInsert = async (
      queryable: Pick<Pool, 'query'> | Pick<PoolClient, 'query'>,
    ): Promise<UpsertMemoryResult> => {
      if (valid.idempotencyKey !== undefined) {
        const insertRes = await queryable.query<MemoryRow>(
          `
          INSERT INTO memory_items (
            memory_id, tenant_id, resource_id, thread_id, source_run_id, kind, content,
            embedding_json, embedding_dim, importance, idempotency_key,
            created_at, updated_at, expires_at
          )
          VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, $9, $10, $11, $12, $13, $14)
          ON CONFLICT (tenant_id, resource_id, idempotency_key) WHERE idempotency_key IS NOT NULL
          DO NOTHING
          RETURNING ${MEMORY_COLUMNS}
          `,
          [
            memoryId,
            valid.tenantId,
            valid.resourceId,
            valid.threadId ?? null,
            valid.sourceRunId ?? null,
            valid.kind,
            valid.content,
            embeddingJson,
            embedding.length,
            valid.importance,
            valid.idempotencyKey,
            nowIso,
            nowIso,
            valid.expiresAt ?? null,
          ],
        );
        if (insertRes.rows[0]) {
          return { record: rowToMemoryRecord(insertRes.rows[0]), deduplicated: false };
        }

        const existingRes = await queryable.query<MemoryRow>(
          `
          SELECT ${MEMORY_COLUMNS}
          FROM memory_items
          WHERE tenant_id = $1 AND resource_id = $2 AND idempotency_key = $3
          `,
          [valid.tenantId, valid.resourceId, valid.idempotencyKey],
        );
        const existingRow = existingRes.rows[0];
        if (!existingRow) {
          throw new Error(
            `Memory idempotency conflict for (${valid.tenantId}, ${valid.resourceId}, ${valid.idempotencyKey}) but existing row was not found`,
          );
        }
        return { record: rowToMemoryRecord(existingRow), deduplicated: true };
      }

      const insertRes = await queryable.query<MemoryRow>(
        `
        INSERT INTO memory_items (
          memory_id, tenant_id, resource_id, thread_id, source_run_id, kind, content,
          embedding_json, embedding_dim, importance, idempotency_key,
          created_at, updated_at, expires_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, $9, $10, NULL, $11, $12, $13)
        RETURNING ${MEMORY_COLUMNS}
        `,
        [
          memoryId,
          valid.tenantId,
          valid.resourceId,
          valid.threadId ?? null,
          valid.sourceRunId ?? null,
          valid.kind,
          valid.content,
          embeddingJson,
          embedding.length,
          valid.importance,
          nowIso,
          nowIso,
          valid.expiresAt ?? null,
        ],
      );
      return { record: rowToMemoryRecord(insertRes.rows[0]!), deduplicated: false };
    };

    const activeFence = fence ?? this.defaultFence;
    if (activeFence) {
      return withFencedChildTransaction(
        this.pool,
        activeFence,
        valid.sourceRunId ?? activeFence.runId,
        client => runInsert(client),
      );
    }

    return runInsert(this.pool);
  }

  async searchMemories(input: SearchMemoriesInput): Promise<MemorySearchHit[]> {
    const valid = validateSearchMemoriesInput(input);
    const queryVec = await embedAndValidate(this.embeddingProvider, valid.query);

    const conditions: string[] = ['tenant_id = $1', 'resource_id = $2'];
    const params: unknown[] = [valid.tenantId, valid.resourceId, valid.query];

    if (valid.threadId !== undefined) {
      params.push(valid.threadId);
      conditions.push(`thread_id = $${params.length}`);
    }
    if (!valid.includeExpired) {
      params.push(valid.nowIso);
      conditions.push(`(expires_at IS NULL OR expires_at > $${params.length})`);
    }

    const res = await this.pool.query<MemorySearchRow>(
      `
      SELECT
        ${MEMORY_COLUMNS},
        embedding_json,
        CASE
          WHEN $3::text = '' THEN FALSE
          ELSE content_tsv @@ plainto_tsquery('simple', $3::text)
        END AS tsv_matched
      FROM memory_items
      WHERE ${conditions.join(' AND ')}
      `,
      params,
    );

    const hits: MemorySearchHit[] = [];
    for (const row of res.rows) {
      const itemVec = parseEmbeddingVector(row.embedding_json, row.memory_id);
      const vectorScore = Math.max(0, cosineSimilarity(queryVec, itemVec));
      const tokenScore = computeLexicalScore(valid.query, row.content);
      const lexicalScore = row.tsv_matched ? Math.max(tokenScore, 1) : tokenScore;
      const importance = Number(row.importance);
      const score = computeHybridScore(vectorScore, lexicalScore, importance);
      if (score < valid.minScore) {
        continue;
      }

      hits.push({
        record: rowToMemoryRecord(row),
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

    const conditions: string[] = ['tenant_id = $1', 'resource_id = $2'];
    const params: unknown[] = [valid.tenantId, valid.resourceId];

    if (valid.threadId !== undefined) {
      params.push(valid.threadId);
      conditions.push(`thread_id = $${params.length}`);
    }
    if (!valid.includeExpired) {
      params.push(valid.nowIso);
      conditions.push(`(expires_at IS NULL OR expires_at > $${params.length})`);
    }
    params.push(valid.limit);

    const res = await this.pool.query<MemoryRow>(
      `
      SELECT ${MEMORY_COLUMNS}
      FROM memory_items
      WHERE ${conditions.join(' AND ')}
      ORDER BY created_at DESC, seq_id DESC
      LIMIT $${params.length}
      `,
      params,
    );

    return res.rows.map(rowToMemoryRecord);
  }

  async deleteMemory(memoryId: string, tenantId?: string): Promise<boolean> {
    const res =
      tenantId !== undefined
        ? await this.pool.query(
            `DELETE FROM memory_items WHERE memory_id = $1 AND tenant_id = $2`,
            [memoryId, tenantId],
          )
        : await this.pool.query(`DELETE FROM memory_items WHERE memory_id = $1`, [memoryId]);
    return (res.rowCount ?? 0) > 0;
  }
}
