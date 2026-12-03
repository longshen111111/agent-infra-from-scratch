import { z } from 'zod';
import { ensureSerializable } from './stable-json.js';
import {
  FGADeniedError,
  type ExecuteToolOutcome,
  type ToolDefinition,
  type ToolExecutionContext,
} from './types.js';

/** 辅助工厂：保留 Zod 输入类型推导 */
export function defineTool<TSchema extends z.ZodTypeAny, TOutput>(config: {
  name: string;
  description: string;
  inputSchema: TSchema;
  execute: (args: z.infer<TSchema>, ctx: ToolExecutionContext) => Promise<TOutput> | TOutput;
}): ToolDefinition<z.infer<TSchema>, TOutput> {
  return config;
}

/**
 * 对齐 Mastra tools/validation.ts 的 normalizeNullishInput：
 * 当模型在全可选参数时误传 null / undefined，且 schema 顶层是对象或数组时自动归一化。
 */
function normalizeNullishInput(schema: z.ZodTypeAny, rawArgs: unknown): unknown {
  if (rawArgs !== null && rawArgs !== undefined) return rawArgs;
  const typeName = (schema._def as { typeName?: string })?.typeName;
  if (typeName === z.ZodFirstPartyTypeKind.ZodObject || typeName === z.ZodFirstPartyTypeKind.ZodEffects) {
    return {};
  }
  if (typeName === z.ZodFirstPartyTypeKind.ZodArray) {
    return [];
  }
  return rawArgs;
}

/**
 * 工具契约防火墙 + 安全执行器（融合 Mastra validation.ts 与 execute-tool-core.ts 的核心铁律）：
 * 1. 工具不存在 -> 返回 TOOL_NOT_FOUND（不崩溃）
 * 2. Nullish 归一化 + Zod safeParse -> 失败返回 INVALID_ARGUMENTS + 脱敏 issuePaths（绝不调用 execute）
 * 3. execute() 异常分类：
 *    - FGADeniedError -> 直接 re-throw 硬中断，绝不回喂模型
 *    - abortSignal.aborted -> 返回 status: 'aborted'，绝不伪装成 error
 *    - 其他普通错误 -> 返回 TOOL_EXECUTION_ERROR 回喂模型
 */
export async function executeToolSafely(params: {
  tool: ToolDefinition | undefined;
  toolName: string;
  rawArgs: unknown;
  ctx: ToolExecutionContext;
}): Promise<ExecuteToolOutcome> {
  const { tool, toolName, rawArgs, ctx } = params;

  // 1. 工具存在性检查
  if (!tool) {
    return {
      status: 'error',
      code: 'TOOL_NOT_FOUND',
      retryable: true,
      message: `Tool "${toolName}" does not exist.`,
    };
  }

  // 2. Nullish 归一化 + 同步 Zod 参数校验
  const normalized = normalizeNullishInput(tool.inputSchema, rawArgs);
  const parsed = tool.inputSchema.safeParse(normalized);
  if (!parsed.success) {
    const issuePaths = [...new Set(parsed.error.issues.map(i => i.path.join('.') || 'root'))];
    const details = parsed.error.issues
      .map(i => `- ${i.path.join('.') || 'root'}: ${i.message}`)
      .join('\n');
    return {
      status: 'error',
      code: 'INVALID_ARGUMENTS',
      retryable: true,
      issuePaths,
      message: `Invalid arguments for tool "${toolName}":\n${details}`,
    };
  }

  // 3. 安全执行（含 abortSignal 竞速、FGA 硬中断与序列化防爆）
  if (ctx.abortSignal?.aborted) {
    return { status: 'aborted' };
  }

  const abortedSentinel = Symbol('tool_aborted');
  let onAbort: (() => void) | undefined;

  try {
    const rawResult = ctx.abortSignal
      ? await new Promise<unknown>((resolve, reject) => {
          onAbort = () => reject(abortedSentinel);
          ctx.abortSignal!.addEventListener('abort', onAbort, { once: true });
          Promise.resolve(tool.execute(parsed.data, ctx)).then(resolve, reject);
        })
      : await Promise.resolve(tool.execute(parsed.data, ctx));

    const safeData = ensureSerializable(rawResult);
    return { status: 'success', data: safeData === undefined ? null : safeData };
  } catch (error) {
    // 铁律 1：权限拒绝直接 re-throw 硬中断，绝不序列化回喂模型
    if (error instanceof FGADeniedError || (error instanceof Error && error.name === 'FGADeniedError')) {
      throw error;
    }
    // 铁律 2：取消期间抛错一律归为 aborted，绝不记为 error
    if (error === abortedSentinel || ctx.abortSignal?.aborted) {
      return { status: 'aborted' };
    }
    // 普通可恢复工具异常 -> 包装为结构化错误回喂模型
    const message = error instanceof Error ? error.message : String(error);
    return {
      status: 'error',
      code: 'TOOL_EXECUTION_ERROR',
      retryable: false,
      message: `Tool "${toolName}" failed: ${message}`,
    };
  } finally {
    if (onAbort && ctx.abortSignal) {
      ctx.abortSignal.removeEventListener('abort', onAbort);
    }
  }
}
