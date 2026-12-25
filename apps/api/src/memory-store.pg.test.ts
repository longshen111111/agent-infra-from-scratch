import { Pool } from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import {
  DeterministicHashEmbeddingProvider,
  type EmbeddingProvider,
} from '@agent-infra/core';
import { LeaseLostError } from './distributed/fencing.js';
import { PgMemoryStore } from './db/pg-memory-store.js';
import { PgRunStore } from './db/pg-run-store.js';
import { ensureSchema, truncateAllTables } from './db/schema.js';
import {
  InMemoryMemoryStore,
  computeHybridScore,
  computeLexicalScore,
  type MemoryStore,
} from './memory-store.js';

const DATABASE_URL =
  process.env.TEST_DATABASE_URL ??
  process.env.DATABASE_URL ??
  'postgresql://agent_infra:agent_infra_dev@127.0.0.1:5432/agent_infra';

class DelayedEmbeddingProvider implements EmbeddingProvider {
  readonly name = 'delayed-hash';
  readonly dimensions = 64;
  private readonly inner = new DeterministicHashEmbeddingProvider(64);
  private readonly delayMs: number;

  constructor(delayMs = 15) {
    this.delayMs = delayMs;
  }

  async embed(text: string): Promise<number[]> {
    await new Promise(resolve => setTimeout(resolve, this.delayMs));
    return this.inner.embed(text);
  }
}

class BadDimensionEmbeddingProvider implements EmbeddingProvider {
  readonly name = 'bad-dim';
  readonly dimensions = 16;

  async embed(_text: string): Promise<number[]> {
    return [1, 2, 3];
  }
}

async function seedRun(runStore: PgRunStore, runId: string): Promise<void> {
  const now = new Date().toISOString();
  await runStore.createRunWithEvent({
    record: {
      runId,
      status: 'queued',
      userPrompt: `Prompt for ${runId}`,
      createdAt: now,
      updatedAt: now,
    },
    maxAttempts: 3,
  });
}

async function seedThread(pool: Pool, threadId: string, resourceId: string): Promise<void> {
  const now = new Date().toISOString();
  await pool.query(
    `
    INSERT INTO threads (thread_id, resource_id, status, created_at, updated_at)
    VALUES ($1, $2, 'active', $3, $3)
    `,
    [threadId, resourceId, now],
  );
}

function registerValidationTests(name: string, createStore: (provider?: EmbeddingProvider) => MemoryStore) {
  it(`${name} rejects invalid inputs and embedding dimension mismatch`, async () => {
    const store = createStore();
    await expect(
      store.upsertMemory({ resourceId: '   ', kind: 'semantic', content: 'valid' }),
    ).rejects.toThrow(/resourceId/);
    await expect(
      store.upsertMemory({ resourceId: 'res_1', kind: 'semantic', content: '' }),
    ).rejects.toThrow(/content/);
    await expect(
      store.upsertMemory({ resourceId: 'res_1', kind: 'semantic', content: 'x', importance: 1.5 }),
    ).rejects.toThrow(/importance/);
    await expect(
      store.upsertMemory({ resourceId: 'res_1', kind: 'semantic', content: 'x', importance: -0.1 }),
    ).rejects.toThrow(/importance/);
    await expect(
      store.upsertMemory({ resourceId: 'res_1', kind: 'semantic', content: 'x', expiresAt: 'not-a-date' }),
    ).rejects.toThrow(/expiresAt/);
    await expect(
      store.searchMemories({ resourceId: 'res_1', query: 'abc', topK: 0 }),
    ).rejects.toThrow(/topK/);
    await expect(
      store.searchMemories({ resourceId: 'res_1', query: 'abc', topK: 51 }),
    ).rejects.toThrow(/topK/);
    await expect(
      store.searchMemories({ resourceId: 'res_1', query: 'abc', minScore: 1.2 }),
    ).rejects.toThrow(/minScore/);
    await expect(store.listMemories({ resourceId: 'res_1', limit: 0 })).rejects.toThrow(/limit/);
    await expect(store.listMemories({ resourceId: 'res_1', limit: 201 })).rejects.toThrow(/limit/);

    const badStore = createStore(new BadDimensionEmbeddingProvider());
    await expect(
      badStore.upsertMemory({ resourceId: 'res_1', kind: 'semantic', content: 'hello' }),
    ).rejects.toThrow(/dimension mismatch/i);
    await expect(
      badStore.searchMemories({ resourceId: 'res_1', query: 'hello' }),
    ).rejects.toThrow(/dimension mismatch/i);
  });
}

describe('memory scoring helpers', () => {
  it('computes lexical overlap for ASCII and CJK 1/2-grams and hybrid score formula', () => {
    expect(computeLexicalScore('', 'some content')).toBe(0);
    expect(computeLexicalScore('!!!', 'some content')).toBe(0);
    expect(computeLexicalScore('Redis Timeout', 'redis connection timeout in prod')).toBe(1);
    expect(computeLexicalScore('redis postgres', 'redis cache miss')).toBe(0.5);

    const zhFull = computeLexicalScore('数据库连接超时', '排查数据库连接超时故障');
    const zhUnrelated = computeLexicalScore('数据库连接超时', '前端按钮颜色调整');
    expect(zhFull).toBe(1);
    expect(zhUnrelated).toBeLessThan(0.2);

    expect(computeHybridScore(0.8, 0.5, 0.6)).toBe(0.705);
    expect(computeHybridScore(0, 0, 0.5)).toBe(0.05);
  });
});

describe('InMemoryMemoryStore', () => {
  registerValidationTests('InMemoryMemoryStore', provider => new InMemoryMemoryStore({ embeddingProvider: provider }));

  it('supports hybrid ranking for Chinese & English, expiration filter, idempotency, list, delete, and clone isolation', async () => {
    const store = new InMemoryMemoryStore({ embeddingProvider: new DelayedEmbeddingProvider(10) });

    const relevantEn = await store.upsertMemory({
      resourceId: 'res_a',
      threadId: 'thr_1',
      kind: 'semantic',
      content: 'PostgreSQL connection pool exhaustion caused checkout API 504 timeout',
      importance: 0.7,
    });
    await store.upsertMemory({
      resourceId: 'res_a',
      threadId: 'thr_1',
      kind: 'episodic',
      content: '数据库连接池耗尽导致支付网关超时告警，扩容 max_connections 后恢复',
      importance: 0.6,
    });
    await store.upsertMemory({
      resourceId: 'res_a',
      threadId: 'thr_2',
      kind: 'summary',
      content: 'Updated dark mode palette and footer copyright text for marketing site',
      importance: 0.5,
    });
    await store.upsertMemory({
      resourceId: 'res_a',
      kind: 'semantic',
      content: 'Expired PostgreSQL timeout note',
      importance: 0.9,
      expiresAt: '2026-01-01T00:00:00.000Z',
    });

    // Mutating returned record must not affect internal state
    relevantEn.record.content = 'mutated';

    const now = new Date('2026-06-01T00:00:00.000Z');
    const enHits = await store.searchMemories({
      resourceId: 'res_a',
      query: 'PostgreSQL connection pool timeout',
      now,
      topK: 5,
    });
    expect(enHits[0]?.record.content).toContain('PostgreSQL connection pool exhaustion');
    expect(enHits[0]?.record.content).not.toBe('mutated');
    expect(enHits.some(h => h.record.content.includes('Expired PostgreSQL'))).toBe(false);
    expect(enHits[0]!.score).toBeGreaterThan(
      enHits.find(h => h.record.content.includes('dark mode'))?.score ?? 0,
    );

    const zhHits = await store.searchMemories({
      resourceId: 'res_a',
      query: '数据库连接池超时',
      now,
      topK: 3,
    });
    expect(zhHits[0]?.record.content).toContain('数据库连接池耗尽');

    const withExpired = await store.searchMemories({
      resourceId: 'res_a',
      query: 'Expired PostgreSQL timeout note',
      now,
      includeExpired: true,
    });
    expect(withExpired[0]?.record.content).toBe('Expired PostgreSQL timeout note');

    // Concurrent idempotent upsert yields exactly 1 inserted and 1 deduplicated
    const [c1, c2] = await Promise.all([
      store.upsertMemory({
        resourceId: 'res_idemp',
        kind: 'summary',
        content: 'original content',
        idempotencyKey: 'mem:run_1:report',
      }),
      store.upsertMemory({
        resourceId: 'res_idemp',
        kind: 'summary',
        content: 'duplicate attempt should not overwrite',
        idempotencyKey: 'mem:run_1:report',
      }),
    ]);
    expect([c1.deduplicated, c2.deduplicated].sort()).toEqual([false, true]);
    expect(c1.record.memoryId).toBe(c2.record.memoryId);
    expect(c2.record.content).toBe('original content');

    const otherResource = await store.upsertMemory({
      resourceId: 'res_other',
      kind: 'summary',
      content: 'other resource same key',
      idempotencyKey: 'mem:run_1:report',
    });
    expect(otherResource.deduplicated).toBe(false);
    expect(otherResource.record.memoryId).not.toBe(c1.record.memoryId);

    const thr1List = await store.listMemories({ resourceId: 'res_a', threadId: 'thr_1', now, limit: 1 });
    expect(thr1List).toHaveLength(1);
    expect(thr1List[0]?.content).toContain('数据库连接池耗尽');

    const allActive = await store.listMemories({ resourceId: 'res_a', now });
    expect(allActive).toHaveLength(3);
    const allIncludingExpired = await store.listMemories({
      resourceId: 'res_a',
      now,
      includeExpired: true,
    });
    expect(allIncludingExpired).toHaveLength(4);

    expect(await store.deleteMemory(c1.record.memoryId)).toBe(true);
    expect(await store.deleteMemory(c1.record.memoryId)).toBe(false);

    // Deleting frees the idempotency key for a fresh insert
    const recreated = await store.upsertMemory({
      resourceId: 'res_idemp',
      kind: 'summary',
      content: 'fresh content after delete',
      idempotencyKey: 'mem:run_1:report',
    });
    expect(recreated.deduplicated).toBe(false);
    expect(recreated.record.content).toBe('fresh content after delete');
  });

  it('orders ties deterministically by (score DESC, createdAt DESC, memoryId ASC)', async () => {
    const store = new InMemoryMemoryStore();
    const r1 = await store.upsertMemory({ resourceId: 'res_t', kind: 'semantic', content: 'alpha beta', importance: 0.5 });
    const r2 = await store.upsertMemory({ resourceId: 'res_t', kind: 'semantic', content: 'alpha beta', importance: 0.5 });
    const hits = await store.searchMemories({ resourceId: 'res_t', query: 'alpha beta', topK: 2 });
    expect(hits).toHaveLength(2);
    expect(hits[0]!.score).toBe(hits[1]!.score);
    const expectedOrder = [r1.record, r2.record].sort((a, b) => {
      const dt = Date.parse(b.createdAt) - Date.parse(a.createdAt);
      if (dt !== 0) return dt;
      return a.memoryId < b.memoryId ? -1 : a.memoryId > b.memoryId ? 1 : 0;
    });
    expect(hits.map(h => h.record.memoryId)).toEqual(expectedOrder.map(r => r.memoryId));
  });
});

describe('PgMemoryStore (real PostgreSQL 16)', () => {
  let pool: Pool;
  let runStore: PgRunStore;
  let pgStore: PgMemoryStore;

  beforeAll(async () => {
    pool = new Pool({ connectionString: DATABASE_URL });
    await ensureSchema(pool);
    runStore = new PgRunStore({ pool });
    pgStore = new PgMemoryStore({ pool });
  });

  beforeEach(async () => {
    await truncateAllTables(pool);
  });

  afterAll(async () => {
    await pool.end();
  });

  registerValidationTests('PgMemoryStore', provider => new PgMemoryStore({ pool, embeddingProvider: provider }));

  it('matches InMemoryMemoryStore ranking and exact hybrid scores across Chinese & English queries', async () => {
    const memStore = new InMemoryMemoryStore();
    const fixtures = [
      {
        resourceId: 'res_parity',
        kind: 'semantic' as const,
        content: 'Redis cluster failover caused session token invalidation and login spike',
        importance: 0.8,
      },
      {
        resourceId: 'res_parity',
        kind: 'episodic' as const,
        content: '订单服务出现数据库连接池耗尽导致请求超时，调整连接上限后恢复正常',
        importance: 0.7,
      },
      {
        resourceId: 'res_parity',
        kind: 'summary' as const,
        content: 'Adjusted button padding and hero banner typography on the pricing page',
        importance: 0.4,
      },
    ];

    for (const item of fixtures) {
      await memStore.upsertMemory(item);
      await pgStore.upsertMemory(item);
    }

    const now = new Date('2026-06-01T00:00:00.000Z');
    for (const query of [
      'Redis session token failover',
      '数据库连接池耗尽 请求超时',
      'pricing page typography',
    ]) {
      const memHits = await memStore.searchMemories({ resourceId: 'res_parity', query, now, minScore: 0 });
      const pgHits = await pgStore.searchMemories({ resourceId: 'res_parity', query, now, minScore: 0 });

      expect(pgHits.map(h => h.record.content)).toEqual(memHits.map(h => h.record.content));
      expect(pgHits.map(h => h.vectorScore)).toEqual(memHits.map(h => h.vectorScore));
      expect(pgHits.map(h => h.lexicalScore)).toEqual(memHits.map(h => h.lexicalScore));
      expect(pgHits.map(h => h.score)).toEqual(memHits.map(h => h.score));
    }

    const enHits = await pgStore.searchMemories({
      resourceId: 'res_parity',
      query: 'Redis failover session',
      now,
    });
    expect(enHits[0]?.record.content).toContain('Redis cluster failover');
    expect(enHits[0]!.score).toBeGreaterThan(
      enHits.find(h => h.record.content.includes('pricing page'))?.score ?? 0,
    );

    const zhHits = await pgStore.searchMemories({
      resourceId: 'res_parity',
      query: '数据库连接池耗尽',
      now,
    });
    expect(zhHits[0]?.record.content).toContain('数据库连接池耗尽');
    expect(zhHits[0]!.lexicalScore).toBe(1);
    expect(zhHits[0]!.score).toBeGreaterThan(
      zhHits.find(h => h.record.content.includes('pricing page'))?.score ?? 0,
    );
  });

  it('uses PostgreSQL content_tsv GIN column to match non-ASCII non-Han lexical tokens', async () => {
    const idxRes = await pool.query<{ indexdef: string }>(
      `
      SELECT indexdef
      FROM pg_indexes
      WHERE schemaname = current_schema()
        AND tablename = 'memory_items'
        AND indexname = 'idx_memory_items_content_tsv'
      `,
    );
    expect(idxRes.rows).toHaveLength(1);
    expect(idxRes.rows[0]!.indexdef.toLowerCase()).toContain('using gin (content_tsv)');

    await pgStore.upsertMemory({
      resourceId: 'res_tsv',
      kind: 'semantic',
      content: 'сбой авторизации шлюза платежей',
      importance: 0.4,
    });
    await pgStore.upsertMemory({
      resourceId: 'res_tsv',
      kind: 'semantic',
      content: 'обновление цвета кнопки главной страницы',
      importance: 0.4,
    });

    const hits = await pgStore.searchMemories({
      resourceId: 'res_tsv',
      query: 'сбой авторизации',
      minScore: 0.05,
    });
    expect(hits).toHaveLength(1);
    expect(hits[0]!.record.content).toBe('сбой авторизации шлюза платежей');
    expect(hits[0]!.vectorScore).toBe(0);
    expect(hits[0]!.lexicalScore).toBe(1);
    expect(hits[0]!.score).toBe(computeHybridScore(0, 1, 0.4));
  });

  it('excludes expired memories by default and returns them when includeExpired is true', async () => {
    const expiredAt = '2026-05-01T00:00:00.000Z';
    const now = new Date('2026-05-01T00:00:00.000Z');
    const later = new Date('2026-06-01T00:00:00.000Z');

    await pgStore.upsertMemory({
      resourceId: 'res_exp',
      kind: 'semantic',
      content: 'Kubernetes pod OOMKilled root cause memory limit too low',
      importance: 0.9,
      expiresAt: expiredAt,
    });

    expect(
      await pgStore.searchMemories({
        resourceId: 'res_exp',
        query: 'Kubernetes OOMKilled',
        now,
      }),
    ).toHaveLength(0);

    const included = await pgStore.searchMemories({
      resourceId: 'res_exp',
      query: 'Kubernetes OOMKilled',
      now: later,
      includeExpired: true,
    });
    expect(included).toHaveLength(1);
    expect(included[0]?.record.expiresAt).toBe(expiredAt);
  });

  it('deduplicates serial and concurrent writes per (resourceId, idempotencyKey) without overwriting', async () => {
    const first = await pgStore.upsertMemory({
      resourceId: 'res_idemp_pg',
      kind: 'summary',
      content: 'initial durable memory',
      idempotencyKey: 'mem:run_serial:report',
    });
    const second = await pgStore.upsertMemory({
      resourceId: 'res_idemp_pg',
      kind: 'summary',
      content: 'second write ignored',
      idempotencyKey: 'mem:run_serial:report',
    });
    expect(first.deduplicated).toBe(false);
    expect(second.deduplicated).toBe(true);
    expect(second.record.memoryId).toBe(first.record.memoryId);
    expect(second.record.content).toBe('initial durable memory');

    const [c1, c2] = await Promise.all([
      pgStore.upsertMemory({
        resourceId: 'res_idemp_pg',
        kind: 'summary',
        content: 'concurrent payload A',
        idempotencyKey: 'mem:run_conc:report',
      }),
      pgStore.upsertMemory({
        resourceId: 'res_idemp_pg',
        kind: 'summary',
        content: 'concurrent payload B',
        idempotencyKey: 'mem:run_conc:report',
      }),
    ]);
    expect([c1.deduplicated, c2.deduplicated].sort()).toEqual([false, true]);
    expect(c1.record.memoryId).toBe(c2.record.memoryId);

    const concCountRes = await pool.query<{ cnt: string }>(
      `
      SELECT COUNT(*)::text AS cnt
      FROM memory_items
      WHERE resource_id = $1 AND idempotency_key = $2
      `,
      ['res_idemp_pg', 'mem:run_conc:report'],
    );
    expect(Number(concCountRes.rows[0]!.cnt)).toBe(1);

    const otherRes = await pgStore.upsertMemory({
      resourceId: 'res_idemp_other',
      kind: 'summary',
      content: 'same key different resource',
      idempotencyKey: 'mem:run_conc:report',
    });
    expect(otherRes.deduplicated).toBe(false);
    expect(otherRes.record.memoryId).not.toBe(c1.record.memoryId);
  });

  it('lists memories scoped by resourceId/threadId/expiration/limit and deletes accurately', async () => {
    await seedThread(pool, 'thr_p1', 'res_list');
    await seedThread(pool, 'thr_p2', 'res_list');
    const now = new Date('2026-06-01T00:00:00.000Z');

    const m1 = await pgStore.upsertMemory({
      resourceId: 'res_list',
      threadId: 'thr_p1',
      kind: 'episodic',
      content: 'first memory',
    });
    const m2 = await pgStore.upsertMemory({
      resourceId: 'res_list',
      threadId: 'thr_p1',
      kind: 'semantic',
      content: 'second memory',
    });
    await pgStore.upsertMemory({
      resourceId: 'res_list',
      threadId: 'thr_p2',
      kind: 'summary',
      content: 'other thread memory',
    });
    await pgStore.upsertMemory({
      resourceId: 'res_list',
      threadId: 'thr_p1',
      kind: 'semantic',
      content: 'expired memory',
      expiresAt: '2026-01-01T00:00:00.000Z',
    });

    const thr1Active = await pgStore.listMemories({ resourceId: 'res_list', threadId: 'thr_p1', now });
    expect(thr1Active.map(r => r.memoryId)).toEqual([m2.record.memoryId, m1.record.memoryId]);

    const limited = await pgStore.listMemories({
      resourceId: 'res_list',
      threadId: 'thr_p1',
      now,
      limit: 1,
    });
    expect(limited.map(r => r.memoryId)).toEqual([m2.record.memoryId]);

    const thr1All = await pgStore.listMemories({
      resourceId: 'res_list',
      threadId: 'thr_p1',
      now,
      includeExpired: true,
    });
    expect(thr1All).toHaveLength(3);

    expect(await pgStore.deleteMemory(m1.record.memoryId)).toBe(true);
    expect(await pgStore.deleteMemory(m1.record.memoryId)).toBe(false);
    expect(await pgStore.deleteMemory('mem_does_not_exist')).toBe(false);
  });

  it('enforces fencing via withFencedChildTransaction and rejects stale token, wrong owner, mismatched runId, or null lease_expires_at with zero dirty writes', async () => {
    await seedRun(runStore, 'run_mem_fence');
    await seedRun(runStore, 'run_mem_other');
    const claimed = await runStore.claimNextRun({ workerId: 'worker-1', leaseMs: 10_000 });
    expect(claimed).not.toBeNull();
    const activeFence = claimed!.fence;

    const r1 = await pgStore.upsertMemory(
      {
        resourceId: 'res_fence',
        sourceRunId: 'run_mem_fence',
        kind: 'summary',
        content: 'valid direct fence memory',
        idempotencyKey: 'mem:fence:1',
      },
      activeFence,
    );
    expect(r1.deduplicated).toBe(false);

    const fencedStore = pgStore.withFence(activeFence);
    const r2 = await fencedStore.upsertMemory({
      resourceId: 'res_fence',
      kind: 'summary',
      content: 'valid bound fence memory',
      idempotencyKey: 'mem:fence:2',
    });
    expect(r2.deduplicated).toBe(false);

    await expect(
      pgStore.upsertMemory(
        {
          resourceId: 'res_fence',
          sourceRunId: 'run_mem_fence',
          kind: 'summary',
          content: 'stale token dirty write',
          idempotencyKey: 'mem:fence:stale',
        },
        { ...activeFence, fencingToken: activeFence.fencingToken - 1 },
      ),
    ).rejects.toBeInstanceOf(LeaseLostError);

    await expect(
      pgStore
        .withFence({ ...activeFence, ownerId: 'worker-impostor' })
        .upsertMemory({
          resourceId: 'res_fence',
          sourceRunId: 'run_mem_fence',
          kind: 'summary',
          content: 'wrong owner dirty write',
          idempotencyKey: 'mem:fence:owner',
        }),
    ).rejects.toBeInstanceOf(LeaseLostError);

    await expect(
      fencedStore.upsertMemory({
        resourceId: 'res_fence',
        sourceRunId: 'run_mem_other',
        kind: 'summary',
        content: 'mismatched sourceRunId dirty write',
        idempotencyKey: 'mem:fence:run',
      }),
    ).rejects.toBeInstanceOf(LeaseLostError);

    await pool.query(`UPDATE runs SET lease_expires_at = NULL WHERE run_id = $1`, ['run_mem_fence']);
    await expect(
      pgStore.upsertMemory(
        {
          resourceId: 'res_fence',
          sourceRunId: 'run_mem_fence',
          kind: 'summary',
          content: 'lost lease dirty write',
          idempotencyKey: 'mem:fence:null_lease',
        },
        activeFence,
      ),
    ).rejects.toBeInstanceOf(LeaseLostError);

    const rows = await pgStore.listMemories({ resourceId: 'res_fence' });
    expect(rows.map(r => r.idempotencyKey).sort()).toEqual(['mem:fence:1', 'mem:fence:2']);
  });
});
