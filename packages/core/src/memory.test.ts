import { describe, expect, it } from 'vitest';
import {
  DeterministicHashEmbeddingProvider,
  cosineSimilarity,
  extractMemoryTokens,
} from './memory.js';

function l2Norm(vec: readonly number[]): number {
  let sumSq = 0;
  for (const v of vec) {
    sumSq += v * v;
  }
  return Math.sqrt(sumSq);
}

describe('DeterministicHashEmbeddingProvider', () => {
  it('uses default dimensions=64 and stable name', () => {
    const provider = new DeterministicHashEmbeddingProvider();
    expect(provider.name).toBe('deterministic-hash');
    expect(provider.dimensions).toBe(64);
  });

  it('rejects non-positive or non-integer dimensions', () => {
    for (const invalid of [0, -1, -64, 1.5, Number.NaN, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY]) {
      expect(() => new DeterministicHashEmbeddingProvider(invalid)).toThrow();
    }
  });

  it('produces deterministic vectors and normalizes case', async () => {
    const provider = new DeterministicHashEmbeddingProvider(64);
    const a = await provider.embed('PostgreSQL Connection Timeout Error');
    const b = await provider.embed('postgresql connection timeout error');
    expect(a).toHaveLength(64);
    expect(a).toEqual(b);
  });

  it('returns all-zero vector for empty or punctuation-only text', async () => {
    const provider = new DeterministicHashEmbeddingProvider(32);
    for (const input of ['', '   \n\t  ', '!!!...---']) {
      const vec = await provider.embed(input);
      expect(vec).toHaveLength(32);
      expect(vec.every(v => v === 0)).toBe(true);
    }
  });

  it('L2-normalizes non-empty embeddings to unit length', async () => {
    const provider = new DeterministicHashEmbeddingProvider(128);
    const enVec = await provider.embed('redis cache eviction spike in checkout service');
    const zhVec = await provider.embed('数据库连接池耗尽导致请求超时');
    expect(l2Norm(enVec)).toBeCloseTo(1, 6);
    expect(l2Norm(zhVec)).toBeCloseTo(1, 6);
  });

  it('scores semantically related English texts significantly higher than unrelated ones', async () => {
    const provider = new DeterministicHashEmbeddingProvider(128);
    const query = await provider.embed('postgres connection pool timeout error');
    const related = await provider.embed('database postgres connection timeout in pool');
    const unrelated = await provider.embed('frontend css button color theme animation');

    const relatedScore = cosineSimilarity(query, related);
    const unrelatedScore = cosineSimilarity(query, unrelated);
    expect(relatedScore).toBeGreaterThan(0.5);
    expect(relatedScore).toBeGreaterThan(unrelatedScore + 0.3);
  });

  it('scores related Chinese texts significantly higher than unrelated ones via CJK 1/2-grams', async () => {
    const provider = new DeterministicHashEmbeddingProvider(128);
    const query = await provider.embed('数据库连接池超时告警');
    const related = await provider.embed('排查数据库连接超时与连接池耗尽问题');
    const unrelated = await provider.embed('前端页面按钮样式与动画配色调整');

    const relatedScore = cosineSimilarity(query, related);
    const unrelatedScore = cosineSimilarity(query, unrelated);
    expect(relatedScore).toBeGreaterThan(0.35);
    expect(relatedScore).toBeGreaterThan(unrelatedScore + 0.25);
  });
});

describe('cosineSimilarity', () => {
  it('throws on dimension mismatch', () => {
    expect(() => cosineSimilarity([1, 0], [1, 0, 0])).toThrow(/dimension/i);
  });

  it('returns 0 for zero vectors', () => {
    expect(cosineSimilarity([0, 0, 0], [1, 2, 3])).toBe(0);
    expect(cosineSimilarity([1, 2, 3], [0, 0, 0])).toBe(0);
    expect(cosineSimilarity([0, 0], [0, 0])).toBe(0);
  });

  it('returns clamped cosine values in [-1, 1]', () => {
    expect(cosineSimilarity([3, 4], [6, 8])).toBeCloseTo(1, 6);
    expect(cosineSimilarity([1, 0], [-1, 0])).toBeCloseTo(-1, 6);
    expect(cosineSimilarity([1, 0], [0, 1])).toBeCloseTo(0, 6);
    expect(cosineSimilarity([1, 1], [1, 1])).toBeLessThanOrEqual(1);
    expect(cosineSimilarity([1, 1], [-1, -1])).toBeGreaterThanOrEqual(-1);
  });
});

describe('extractMemoryTokens', () => {
  it('lowercases and extracts ASCII tokens with digits and underscores', () => {
    expect(extractMemoryTokens('PostgreSQL_16 Connection TIMEOUT error!')).toEqual([
      'postgresql_16',
      'connection',
      'timeout',
      'error',
    ]);
  });

  it('extracts CJK 1-grams and 2-grams alongside ASCII tokens', () => {
    expect(extractMemoryTokens('数据库DB超时')).toEqual([
      '数',
      '数据',
      '据',
      '据库',
      '库',
      'db',
      '超',
      '超时',
      '时',
    ]);
    expect(extractMemoryTokens('错')).toEqual(['错']);
  });

  it('returns empty array for empty, whitespace, or punctuation-only input', () => {
    expect(extractMemoryTokens('')).toEqual([]);
    expect(extractMemoryTokens('   \t\n  ')).toEqual([]);
    expect(extractMemoryTokens('!!!...---,.;:()')).toEqual([]);
  });
});
