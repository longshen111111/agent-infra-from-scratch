import crypto from 'node:crypto';

export type MemoryKind = 'episodic' | 'semantic' | 'summary';

export interface EmbeddingProvider {
  readonly name: string;
  readonly dimensions: number;
  embed(text: string): Promise<number[]>;
}

export interface RecalledMemory {
  memoryId: string;
  resourceId: string;
  threadId?: string;
  kind: MemoryKind;
  content: string;
  score: number;
  createdAt: string;
}

const TOKEN_PATTERN = /[a-z0-9_]+|\p{Script=Han}+/gu;
const HAN_RUN_PATTERN = /^\p{Script=Han}+$/u;

export function extractMemoryTokens(text: string): string[] {
  const normalized = text.toLowerCase();
  const tokens: string[] = [];
  for (const match of normalized.matchAll(TOKEN_PATTERN)) {
    const part = match[0];
    if (HAN_RUN_PATTERN.test(part)) {
      const chars = Array.from(part);
      for (let i = 0; i < chars.length; i++) {
        tokens.push(chars[i]!);
        if (i + 1 < chars.length) {
          tokens.push(`${chars[i]!}${chars[i + 1]!}`);
        }
      }
    } else {
      tokens.push(part);
    }
  }
  return tokens;
}

export function cosineSimilarity(a: readonly number[], b: readonly number[]): number {
  if (a.length !== b.length) {
    throw new Error(`Vector dimension mismatch: ${a.length} !== ${b.length}`);
  }
  let dot = 0;
  let normA = 0;
  let normB = 0;
  for (let i = 0; i < a.length; i++) {
    const x = a[i]!;
    const y = b[i]!;
    dot += x * y;
    normA += x * x;
    normB += y * y;
  }
  if (normA === 0 || normB === 0) {
    return 0;
  }
  const value = dot / (Math.sqrt(normA) * Math.sqrt(normB));
  if (value > 1) return 1;
  if (value < -1) return -1;
  return value;
}

export class DeterministicHashEmbeddingProvider implements EmbeddingProvider {
  readonly name = 'deterministic-hash';
  readonly dimensions: number;

  constructor(dimensions = 64) {
    if (!Number.isInteger(dimensions) || dimensions < 1) {
      throw new Error(
        `Embedding dimensions must be a positive integer, got: ${String(dimensions)}`,
      );
    }
    this.dimensions = dimensions;
  }

  async embed(text: string): Promise<number[]> {
    const vector = new Array<number>(this.dimensions).fill(0);
    const tokens = extractMemoryTokens(text);
    if (tokens.length === 0) {
      return vector;
    }

    for (const token of tokens) {
      const digest = crypto.createHash('sha256').update(token).digest();
      const bucket = digest.readUInt32BE(0) % this.dimensions;
      const sign = (digest[4]! & 1) === 0 ? 1 : -1;
      vector[bucket] = vector[bucket]! + sign;
    }

    let sumSq = 0;
    for (let i = 0; i < vector.length; i++) {
      sumSq += vector[i]! * vector[i]!;
    }
    if (sumSq === 0) {
      return vector;
    }

    const norm = Math.sqrt(sumSq);
    for (let i = 0; i < vector.length; i++) {
      vector[i] = vector[i]! / norm;
    }
    return vector;
  }
}
