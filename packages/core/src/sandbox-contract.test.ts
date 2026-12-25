import { describe, expect, it } from 'vitest';
import { z } from 'zod';
import {
  defineSandboxedTool,
  defineTool,
  type ToolExecutionContext,
  type ToolSandboxSpec,
} from './index.js';

function makeContext(): ToolExecutionContext {
  return {
    runId: 'run_contract_test',
    step: 1,
    recordObservedLogLines: () => {},
  };
}

describe('Module 6 Core: Sandbox Tool Contract', () => {
  it('defineSandboxedTool preserves metadata and throws fail-closed error when executed in-process', () => {
    const inputSchema = z.object({ query: z.string() });
    const sandbox: ToolSandboxSpec = {
      policy: {
        timeoutMs: 3000,
        maxMemoryMb: 128,
        maxOutputBytes: 65_536,
        envAllowlist: ['NODE_ENV'],
        fsMode: 'readonly_workspace',
        allowChildProcess: false,
      },
      entrypoint: { kind: 'script', code: 'return { ok: true };' },
      workspaceFiles: { 'input.txt': 'hello' },
    };

    const tool = defineSandboxedTool({
      name: 'read_logs_sandboxed',
      description: 'Read diagnostic log lines in an isolated sandbox process',
      inputSchema,
      requiresApproval: true,
      sandbox,
    });

    expect(tool.name).toBe('read_logs_sandboxed');
    expect(tool.description).toBe('Read diagnostic log lines in an isolated sandbox process');
    expect(tool.inputSchema).toBe(inputSchema);
    expect(tool.requiresApproval).toBe(true);
    expect(tool.sandbox).toEqual(sandbox);

    expect(() => tool.execute({ query: 'err' }, makeContext())).toThrowError(
      'Sandboxed tool "read_logs_sandboxed" cannot be executed directly in-process; provide a ToolSandboxBackend',
    );
  });

  it('defineSandboxedTool omits requiresApproval when not provided and preserves function predicate', () => {
    const inputSchema = z.object({ action: z.string() });
    const sandbox: ToolSandboxSpec = {
      policy: { timeoutMs: 1000 },
      entrypoint: { kind: 'module', modulePath: './tool.mjs', exportName: 'run' },
    };

    const withoutApproval = defineSandboxedTool({
      name: 'plain_sandboxed',
      description: 'No approval needed',
      inputSchema,
      sandbox,
    });
    expect('requiresApproval' in withoutApproval).toBe(false);
    expect(() => withoutApproval.execute({ action: 'ping' }, makeContext())).toThrowError(
      'Sandboxed tool "plain_sandboxed" cannot be executed directly in-process; provide a ToolSandboxBackend',
    );

    const predicate = (args: { action: string }) => args.action === 'delete';
    const withDynamicApproval = defineSandboxedTool({
      name: 'dynamic_sandboxed',
      description: 'Dynamic approval',
      inputSchema,
      requiresApproval: predicate,
      sandbox,
    });
    expect(withDynamicApproval.requiresApproval).toBe(predicate);
  });

  it('defineTool forwards optional sandbox spec while keeping in-process execute intact', async () => {
    const sandbox: ToolSandboxSpec = {
      policy: { timeoutMs: 2000, fsMode: 'none' },
      entrypoint: { kind: 'script', code: 'return args;' },
    };

    const tool = defineTool({
      name: 'hybrid_tool',
      description: 'Tool with optional sandbox spec',
      inputSchema: z.object({ value: z.number() }),
      sandbox,
      execute: args => ({ doubled: args.value * 2 }),
    });

    expect(tool.sandbox).toEqual(sandbox);
    await expect(tool.execute({ value: 21 }, makeContext())).toEqual({ doubled: 42 });
  });
});
