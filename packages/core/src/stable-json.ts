import { z } from 'zod';

/**
 * 稳定序列化：递归对对象键按字典序排序，数组保持原顺序。
 * 用于生成与字段顺序无关的“工具调用参数指纹”，防止重复调用熔断被换序绕过。
 */
export function stableStringify(value: unknown): string {
  if (value === null || typeof value !== 'object') {
    return JSON.stringify(value);
  }
  if (Array.isArray(value)) {
    return `[${value.map(item => stableStringify(item)).join(',')}]`;
  }
  const obj = value as Record<string, unknown>;
  const keys = Object.keys(obj).sort();
  const entries = keys
    .filter(k => obj[k] !== undefined)
    .map(k => `${JSON.stringify(k)}:${stableStringify(obj[k])}`);
  return `{${entries.join(',')}}`;
}

/**
 * 防止工具返回值包含循环引用或 BigInt 导致后续 JSON.stringify 炸毁循环。
 */
export function ensureSerializable(value: unknown): unknown {
  const seen = new WeakSet<object>();
  const sanitize = (v: unknown): unknown => {
    if (typeof v === 'bigint') return v.toString();
    if (v === null || typeof v !== 'object') return v;
    if (seen.has(v)) return '[Circular]';
    seen.add(v);
    if (Array.isArray(v)) return v.map(sanitize);
    const out: Record<string, unknown> = {};
    for (const [k, val] of Object.entries(v as Record<string, unknown>)) {
      if (typeof val === 'function' || typeof val === 'symbol') continue;
      out[k] = sanitize(val);
    }
    return out;
  };
  return sanitize(value);
}
