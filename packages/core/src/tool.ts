import { z } from 'zod';
import type { ToolSandboxSpec } from './sandbox.js';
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
  requiresApproval?:
    | boolean
    | ((args: z.infer<TSchema>, ctx: ToolExecutionContext) => boolean | Promise<boolean>);
  sandbox?: ToolSandboxSpec;
  execute: (args: z.infer<TSchema>, ctx: ToolExecutionContext) => Promise<TOutput> | TOutput;
}): ToolDefinition<z.infer<TSchema>, TOutput> {
  return config;
}

/** 辅助工厂：定义必须在沙箱子进程内执行的工具（禁止进程内直接调用 execute） */
export function defineSandboxedTool<TSchema extends z.ZodTypeAny, TOutput = unknown>(config: {
  name: string;
  description: string;
  inputSchema: TSchema;
  requiresApproval?:
    | boolean
    | ((args: z.infer<TSchema>, ctx: ToolExecutionContext) => boolean | Promise<boolean>);
  sandbox: ToolSandboxSpec;
}): ToolDefinition<z.infer<TSchema>, TOutput> {
  return {
    name: config.name,
    description: config.description,
    inputSchema: config.inputSchema,
    ...(config.requiresApproval !== undefined ? { requiresApproval: config.requiresApproval } : {}),
    sandbox: config.sandbox,
    execute: () => {
      throw new Error(
        `Sandboxed tool "${config.name}" cannot be executed directly in-process; provide a ToolSandboxBackend`,
      );
    },
  };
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

export type ValidateToolArgumentsResult<T = unknown> =
  | { ok: true; data: T }
  | {
      ok: false;
      code: 'TOOL_NOT_FOUND' | 'INVALID_ARGUMENTS';
      retryable: true;
      message: string;
      issuePaths?: string[];
    };

/** 校验工具存在性并执行 Nullish 归一化与 Zod 参数校验（绝不触发 execute） */
export function validateToolArguments<TInput = unknown>(params: {
  tool: ToolDefinition<TInput> | undefined;
  toolName: string;
  rawArgs: unknown;
}): ValidateToolArgumentsResult<TInput> {
  const { tool, toolName, rawArgs } = params;

  if (!tool) {
    return {
      ok: false,
      code: 'TOOL_NOT_FOUND',
      retryable: true,
      message: `Tool "${toolName}" does not exist.`,
    };
  }

  const normalized = normalizeNullishInput(tool.inputSchema, rawArgs);
  const parsed = tool.inputSchema.safeParse(normalized);
  if (!parsed.success) {
    const issuePaths = [...new Set(parsed.error.issues.map(i => i.path.join('.') || 'root'))];
    const details = parsed.error.issues
      .map(i => `- ${i.path.join('.') || 'root'}: ${i.message}`)
      .join('\n');
    return {
      ok: false,
      code: 'INVALID_ARGUMENTS',
      retryable: true,
      issuePaths,
      message: `Invalid arguments for tool "${toolName}":\n${details}`,
    };
  }

  return { ok: true, data: parsed.data };
}

/** 对已通过参数校验的工具执行安全调用（含 abortSignal 竞速、FGA 硬中断与序列化防爆） */
export async function executeValidatedTool<TInput = unknown>(params: {
  tool: ToolDefinition<TInput>;
  toolName: string;
  args: TInput;
  ctx: ToolExecutionContext;
}): Promise<ExecuteToolOutcome> {
  const { tool, toolName, args, ctx } = params;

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
          Promise.resolve(tool.execute(args, ctx)).then(resolve, reject);
        })
      : await Promise.resolve(tool.execute(args, ctx));

    const safeData = ensureSerializable(rawResult);
    return { status: 'success', data: safeData === undefined ? null : safeData };
  } catch (error) {
    if (error instanceof FGADeniedError || (error instanceof Error && error.name === 'FGADeniedError')) {
      throw error;
    }
    if (error === abortedSentinel || ctx.abortSignal?.aborted) {
      return { status: 'aborted' };
    }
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

  const validated = validateToolArguments({ tool, toolName, rawArgs });
  if (!validated.ok) {
    return {
      status: 'error',
      code: validated.code,
      retryable: validated.retryable,
      message: validated.message,
      ...(validated.issuePaths ? { issuePaths: validated.issuePaths } : {}),
    };
  }

  return executeValidatedTool({
    tool: tool!,
    toolName,
    args: validated.data,
    ctx,
  });
}
