import fs from 'node:fs';
import path from 'node:path';
import { afterEach, describe, expect, it } from 'vitest';
import { ProcessSandboxBackend, type SandboxExecutionRequest } from './index.js';

function isProcessAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    const code = (error as NodeJS.ErrnoException)?.code;
    if (code === 'ESRCH') return false;
    return true;
  }
}

async function waitForProcessExit(pid: number, timeoutMs = 3000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (!isProcessAlive(pid)) return;
    await new Promise(resolve => setTimeout(resolve, 25));
  }
  throw new Error(`Process ${pid} is still alive after ${timeoutMs}ms`);
}

async function waitForWorkspaceReady(
  workspaceBaseDir: string,
  readyFileName: string,
  timeoutMs = 5000,
): Promise<string> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    for (const entry of fs.readdirSync(workspaceBaseDir)) {
      if (!entry.startsWith('sbx-')) continue;
      const wsDir = path.join(workspaceBaseDir, entry);
      if (fs.existsSync(path.join(wsDir, readyFileName))) {
        return wsDir;
      }
    }
    await new Promise(resolve => setTimeout(resolve, 15));
  }
  throw new Error(`Timed out waiting for "${readyFileName}" in ${workspaceBaseDir}`);
}

function makeRequest(
  overrides: Partial<SandboxExecutionRequest> & Pick<SandboxExecutionRequest, 'spec'>,
): SandboxExecutionRequest {
  return {
    runId: 'run_security_test',
    step: 1,
    toolCallId: 'call_sec_1',
    toolName: 'security_tool',
    args: {},
    ...overrides,
  };
}

describe('Module 6 Core (T2b): --permission, Env Stripping, Path/Symlink Escape, Sticky Violation & Output Limit', () => {
  const backendsToDispose: ProcessSandboxBackend[] = [];
  const dirsToRemove: string[] = [];

  function createSuiteDir(): {
    suiteDir: string;
    workspaceBaseDir: string;
    outsideDir: string;
    outsideFile: string;
  } {
    const suiteDir = path.join(
      process.cwd(),
      '.sandbox-tmp',
      `t2b-${process.pid}-${Math.random().toString(36).slice(2, 8)}`,
    );
    const workspaceBaseDir = path.join(suiteDir, 'workspaces');
    const outsideDir = path.join(suiteDir, 'outside');
    const outsideFile = path.join(outsideDir, 'secret.txt');
    fs.mkdirSync(workspaceBaseDir, { recursive: true });
    fs.mkdirSync(outsideDir, { recursive: true });
    fs.writeFileSync(outsideFile, 'HOST_OUTSIDE_SECRET', 'utf8');
    dirsToRemove.push(suiteDir);
    return { suiteDir, workspaceBaseDir, outsideDir, outsideFile };
  }

  function createBackend(
    workspaceBaseDir: string,
    hostEnv?: NodeJS.ProcessEnv,
  ): ProcessSandboxBackend {
    const backend = new ProcessSandboxBackend({
      workspaceBaseDir,
      ...(hostEnv ? { hostEnv } : {}),
    });
    backendsToDispose.push(backend);
    return backend;
  }

  afterEach(async () => {
    while (backendsToDispose.length > 0) {
      await backendsToDispose.pop()!.dispose();
    }
    while (dirsToRemove.length > 0) {
      await fs.promises.rm(dirsToRemove.pop()!, { recursive: true, force: true });
    }
  });

  it('strips host secrets from child process.env by default and forwards only envAllowlist keys', async () => {
    const { workspaceBaseDir } = createSuiteDir();
    const fakeHostEnv: NodeJS.ProcessEnv = {
      ...process.env,
      DATABASE_URL: 'postgresql://secret:pw@127.0.0.1:5432/prod',
      SECRET_API_KEY: 'sk-super-secret-value',
      SAFE_FLAG: 'ok',
    };
    const backend = createBackend(workspaceBaseDir, fakeHostEnv);

    const noneArgs = backend.buildNodeArgs(
      backend.resolvePolicy({ timeoutMs: 5000, fsMode: 'none', allowChildProcess: false }),
      { workspaceDir: workspaceBaseDir },
    );
    expect(noneArgs).toContain('--permission');
    expect(noneArgs).not.toContain(`--allow-fs-read=${workspaceBaseDir}`);
    expect(noneArgs).not.toContain(`--allow-fs-write=${workspaceBaseDir}`);
    expect(noneArgs).not.toContain('--allow-child-process');

    const roArgs = backend.buildNodeArgs(
      backend.resolvePolicy({ timeoutMs: 5000, fsMode: 'readonly_workspace', allowChildProcess: false }),
      { workspaceDir: workspaceBaseDir },
    );
    expect(roArgs).toContain(`--allow-fs-read=${workspaceBaseDir}`);
    expect(roArgs).not.toContain(`--allow-fs-write=${workspaceBaseDir}`);

    const rwArgs = backend.buildNodeArgs(
      backend.resolvePolicy({ timeoutMs: 5000, fsMode: 'readwrite_workspace', allowChildProcess: true }),
      { workspaceDir: workspaceBaseDir },
    );
    expect(rwArgs).toContain(`--allow-fs-read=${workspaceBaseDir}`);
    expect(rwArgs).toContain(`--allow-fs-write=${workspaceBaseDir}`);
    expect(rwArgs).toContain('--allow-child-process');

    const defaultRes = await backend.execute(
      makeRequest({
        toolName: 'env_default',
        spec: {
          policy: { timeoutMs: 5000 },
          entrypoint: {
            kind: 'script',
            code: `
              return {
                hasDatabaseUrl: process.env.DATABASE_URL !== undefined,
                hasSecretApiKey: process.env.SECRET_API_KEY !== undefined,
                hasSafeFlag: process.env.SAFE_FLAG !== undefined,
                sandboxMode: process.env.SANDBOX_MODE,
                nodeEnv: process.env.NODE_ENV,
                workspaceDir: process.env.SANDBOX_WORKSPACE_DIR,
                execArgv: [...process.execArgv],
              };
            `,
          },
        },
      }),
    );

    expect(defaultRes.outcome.status).toBe('success');
    if (defaultRes.outcome.status === 'success') {
      const data = defaultRes.outcome.data as {
        hasDatabaseUrl: boolean;
        hasSecretApiKey: boolean;
        hasSafeFlag: boolean;
        sandboxMode: string;
        nodeEnv: string;
        workspaceDir: string;
        execArgv: string[];
      };
      expect(data.hasDatabaseUrl).toBe(false);
      expect(data.hasSecretApiKey).toBe(false);
      expect(data.hasSafeFlag).toBe(false);
      expect(data.sandboxMode).toBe('process');
      expect(data.nodeEnv).toBe('sandbox');
      expect(data.workspaceDir.length).toBeGreaterThan(0);
      expect(data.execArgv).toContain('--permission');
      expect(fs.existsSync(data.workspaceDir)).toBe(false);
    }

    const allowlistedRes = await backend.execute(
      makeRequest({
        toolName: 'env_allowlist',
        spec: {
          policy: { timeoutMs: 5000, envAllowlist: ['SAFE_FLAG'] },
          entrypoint: {
            kind: 'script',
            code: `
              return {
                databaseUrl: process.env.DATABASE_URL ?? null,
                secretApiKey: process.env.SECRET_API_KEY ?? null,
                safeFlag: process.env.SAFE_FLAG ?? null,
              };
            `,
          },
        },
      }),
    );

    expect(allowlistedRes.outcome.status).toBe('success');
    if (allowlistedRes.outcome.status === 'success') {
      expect(allowlistedRes.outcome.data).toEqual({
        databaseUrl: null,
        secretApiKey: null,
        safeFlag: 'ok',
      });
    }
    expect(allowlistedRes.telemetry.policy.envAllowlistCount).toBe(1);
    expect(fs.readdirSync(workspaceBaseDir)).toEqual([]);
  });

  it('enforces fsMode (none / readonly_workspace / readwrite_workspace) and blocks ../ path traversal', async () => {
    const { workspaceBaseDir } = createSuiteDir();
    const backend = createBackend(workspaceBaseDir);

    const noneRes = await backend.execute(
      makeRequest({
        toolName: 'fs_none_tool',
        spec: {
          policy: { timeoutMs: 5000, fsMode: 'none' },
          workspaceFiles: { 'data.txt': 'hello' },
          entrypoint: { kind: 'script', code: 'return ctx.sandbox.readFile("data.txt");' },
        },
      }),
    );
    expect(noneRes.outcome.status).toBe('error');
    if (noneRes.outcome.status === 'error') {
      expect(noneRes.outcome.code).toBe('SANDBOX_POLICY_VIOLATION');
      expect(noneRes.outcome.message).toMatch(
        /^Tool "fs_none_tool" violated sandbox policy \(FS_DISABLED\): /,
      );
    }
    expect(noneRes.telemetry.status).toBe('policy_violation');
    expect(noneRes.telemetry.violation).toBe('FS_DISABLED');

    const roReadRes = await backend.execute(
      makeRequest({
        toolName: 'fs_ro_read',
        spec: {
          policy: { timeoutMs: 5000, fsMode: 'readonly_workspace' },
          workspaceFiles: { 'data.txt': 'readonly-ok' },
          entrypoint: { kind: 'script', code: 'return ctx.sandbox.readFile("data.txt");' },
        },
      }),
    );
    expect(roReadRes.outcome).toEqual({ status: 'success', data: 'readonly-ok' });

    const roWriteRes = await backend.execute(
      makeRequest({
        toolName: 'fs_ro_write',
        spec: {
          policy: { timeoutMs: 5000, fsMode: 'readonly_workspace' },
          entrypoint: {
            kind: 'script',
            code: 'ctx.sandbox.writeFile("blocked.txt", "x"); return "ok";',
          },
        },
      }),
    );
    expect(roWriteRes.outcome.status).toBe('error');
    if (roWriteRes.outcome.status === 'error') {
      expect(roWriteRes.outcome.code).toBe('SANDBOX_POLICY_VIOLATION');
      expect(roWriteRes.outcome.message).toMatch(
        /^Tool "fs_ro_write" violated sandbox policy \(FS_READONLY\): /,
      );
    }
    expect(roWriteRes.telemetry.violation).toBe('FS_READONLY');

    const rwRes = await backend.execute(
      makeRequest({
        toolName: 'fs_rw_ok',
        spec: {
          policy: { timeoutMs: 5000, fsMode: 'readwrite_workspace' },
          entrypoint: {
            kind: 'script',
            code: `
              ctx.sandbox.writeFile('a/b.txt', 'written');
              return { content: ctx.sandbox.readFile('a/b.txt'), root: ctx.sandbox.listFiles() };
            `,
          },
        },
      }),
    );
    expect(rwRes.outcome).toEqual({
      status: 'success',
      data: { content: 'written', root: ['a'] },
    });

    const traversalRes = await backend.execute(
      makeRequest({
        toolName: 'path_traversal_tool',
        spec: {
          policy: { timeoutMs: 5000, fsMode: 'readwrite_workspace' },
          entrypoint: { kind: 'script', code: 'return ctx.sandbox.readFile("../outside/secret.txt");' },
        },
      }),
    );
    expect(traversalRes.outcome.status).toBe('error');
    if (traversalRes.outcome.status === 'error') {
      expect(traversalRes.outcome.code).toBe('SANDBOX_POLICY_VIOLATION');
      expect(traversalRes.outcome.message).toMatch(
        /^Tool "path_traversal_tool" violated sandbox policy \(PATH_TRAVERSAL\): /,
      );
    }
    expect(traversalRes.telemetry.violation).toBe('PATH_TRAVERSAL');
    expect(fs.readdirSync(workspaceBaseDir)).toEqual([]);
  });

  it('blocks cross-platform symlink / junction escape on readFile, writeFile, and listFiles', async () => {
    const { workspaceBaseDir, outsideDir } = createSuiteDir();
    const backend = createBackend(workspaceBaseDir);
    const linkType = process.platform === 'win32' ? 'junction' : 'dir';

    const runWithPlantedEscapeLink = async (toolName: string, actionCode: string) => {
      const execPromise = backend.execute(
        makeRequest({
          toolName,
          spec: {
            policy: { timeoutMs: 5000, fsMode: 'readwrite_workspace' },
            entrypoint: {
              kind: 'script',
              code: `
                ctx.sandbox.writeFile('ready.flag', '1');
                while (!ctx.sandbox.listFiles().includes('go.flag')) {
                  await new Promise(resolve => setTimeout(resolve, 15));
                }
                ${actionCode}
              `,
            },
          },
        }),
      );

      const wsDir = await waitForWorkspaceReady(workspaceBaseDir, 'ready.flag');
      await fs.promises.symlink(outsideDir, path.join(wsDir, 'escape_dir'), linkType);
      await fs.promises.writeFile(path.join(wsDir, 'go.flag'), '1', 'utf8');
      return await execPromise;
    };

    const readEscape = await runWithPlantedEscapeLink(
      'symlink_read_escape',
      'return ctx.sandbox.readFile("escape_dir/secret.txt");',
    );
    expect(readEscape.outcome.status).toBe('error');
    if (readEscape.outcome.status === 'error') {
      expect(readEscape.outcome.code).toBe('SANDBOX_POLICY_VIOLATION');
      expect(readEscape.outcome.message).toMatch(
        /^Tool "symlink_read_escape" violated sandbox policy \(SYMLINK_ESCAPE\): /,
      );
    }
    expect(readEscape.telemetry.violation).toBe('SYMLINK_ESCAPE');

    const writeEscape = await runWithPlantedEscapeLink(
      'symlink_write_escape',
      'ctx.sandbox.writeFile("escape_dir/nested/pwned.txt", "bad"); return "ok";',
    );
    expect(writeEscape.outcome.status).toBe('error');
    if (writeEscape.outcome.status === 'error') {
      expect(writeEscape.outcome.code).toBe('SANDBOX_POLICY_VIOLATION');
    }
    expect(writeEscape.telemetry.violation).toBe('SYMLINK_ESCAPE');
    expect(fs.existsSync(path.join(outsideDir, 'nested', 'pwned.txt'))).toBe(false);

    const listEscape = await runWithPlantedEscapeLink(
      'symlink_list_escape',
      'return ctx.sandbox.listFiles("escape_dir");',
    );
    expect(listEscape.outcome.status).toBe('error');
    if (listEscape.outcome.status === 'error') {
      expect(listEscape.outcome.code).toBe('SANDBOX_POLICY_VIOLATION');
    }
    expect(listEscape.telemetry.violation).toBe('SYMLINK_ESCAPE');
    expect(fs.readdirSync(workspaceBaseDir)).toEqual([]);
  });

  it('enforces sticky violation even when tool code catches and swallows controlled API errors', async () => {
    const { workspaceBaseDir } = createSuiteDir();
    const backend = createBackend(workspaceBaseDir);

    const res = await backend.execute(
      makeRequest({
        toolName: 'swallow_violation_tool',
        spec: {
          policy: { timeoutMs: 5000, fsMode: 'readwrite_workspace' },
          entrypoint: {
            kind: 'script',
            code: `
              try {
                ctx.sandbox.readFile('../secret.txt');
              } catch {
                // 试图吞掉违规异常并伪造正常返回值
              }
              return { fooled: true };
            `,
          },
        },
      }),
    );

    expect(res.outcome.status).toBe('error');
    if (res.outcome.status === 'error') {
      expect(res.outcome.code).toBe('SANDBOX_POLICY_VIOLATION');
      expect(res.outcome.message).toMatch(
        /^Tool "swallow_violation_tool" violated sandbox policy \(PATH_TRAVERSAL\): /,
      );
    }
    expect(res.telemetry.status).toBe('policy_violation');
    expect(res.telemetry.violation).toBe('PATH_TRAVERSAL');
    expect(fs.readdirSync(workspaceBaseDir)).toEqual([]);
  });

  it('blocks direct node:fs outside read/write and direct child_process.spawn via Node --permission', async () => {
    const { workspaceBaseDir, outsideDir, outsideFile } = createSuiteDir();
    const backend = createBackend(workspaceBaseDir);
    const repoPackageJson = path.join(process.cwd(), 'package.json');

    const directReadRes = await backend.execute(
      makeRequest({
        toolName: 'bypass_direct_read',
        args: { target: repoPackageJson },
        spec: {
          policy: { timeoutMs: 5000, fsMode: 'readwrite_workspace' },
          entrypoint: {
            kind: 'script',
            code: `
              const fs = await import('node:fs');
              return fs.readFileSync(args.target, 'utf8');
            `,
          },
        },
      }),
    );
    expect(directReadRes.outcome.status).toBe('error');
    if (directReadRes.outcome.status === 'error') {
      expect(directReadRes.outcome.code).toBe('SANDBOX_POLICY_VIOLATION');
      expect(directReadRes.outcome.message).toMatch(
        /^Tool "bypass_direct_read" violated sandbox policy \(PERMISSION_DENIED\): /,
      );
    }
    expect(directReadRes.telemetry.violation).toBe('PERMISSION_DENIED');

    const outsideWriteTarget = path.join(outsideDir, 'direct-write.txt');
    const directWriteRes = await backend.execute(
      makeRequest({
        toolName: 'bypass_direct_write',
        args: { target: outsideWriteTarget },
        spec: {
          policy: { timeoutMs: 5000, fsMode: 'readwrite_workspace' },
          entrypoint: {
            kind: 'script',
            code: `
              const fs = await import('node:fs');
              fs.writeFileSync(args.target, 'owned', 'utf8');
              return 'written';
            `,
          },
        },
      }),
    );
    expect(directWriteRes.outcome.status).toBe('error');
    if (directWriteRes.outcome.status === 'error') {
      expect(directWriteRes.outcome.code).toBe('SANDBOX_POLICY_VIOLATION');
      expect(directWriteRes.outcome.message).toMatch(
        /^Tool "bypass_direct_write" violated sandbox policy \(PERMISSION_DENIED\): /,
      );
    }
    expect(directWriteRes.telemetry.violation).toBe('PERMISSION_DENIED');
    expect(fs.existsSync(outsideWriteTarget)).toBe(false);

    const directReadOutsideSecret = await backend.execute(
      makeRequest({
        toolName: 'bypass_fs_none_direct_read',
        args: { target: outsideFile },
        spec: {
          policy: { timeoutMs: 5000, fsMode: 'none' },
          workspaceFiles: { 'ws-file.txt': 'hidden' },
          entrypoint: {
            kind: 'script',
            code: `
              const fs = await import('node:fs');
              const path = await import('node:path');
              return fs.readFileSync(path.join(ctx.sandbox.workspaceDir, 'ws-file.txt'), 'utf8');
            `,
          },
        },
      }),
    );
    expect(directReadOutsideSecret.outcome.status).toBe('error');
    if (directReadOutsideSecret.outcome.status === 'error') {
      expect(directReadOutsideSecret.outcome.code).toBe('SANDBOX_POLICY_VIOLATION');
    }
    expect(directReadOutsideSecret.telemetry.violation).toBe('PERMISSION_DENIED');

    const directRoWorkspaceWrite = await backend.execute(
      makeRequest({
        toolName: 'bypass_ro_workspace_direct_write',
        spec: {
          policy: { timeoutMs: 5000, fsMode: 'readonly_workspace' },
          entrypoint: {
            kind: 'script',
            code: `
              const fs = await import('node:fs');
              const path = await import('node:path');
              fs.writeFileSync(path.join(ctx.sandbox.workspaceDir, 'bypass.txt'), 'nope', 'utf8');
              return 'written';
            `,
          },
        },
      }),
    );
    expect(directRoWorkspaceWrite.outcome.status).toBe('error');
    if (directRoWorkspaceWrite.outcome.status === 'error') {
      expect(directRoWorkspaceWrite.outcome.code).toBe('SANDBOX_POLICY_VIOLATION');
    }
    expect(directRoWorkspaceWrite.telemetry.violation).toBe('PERMISSION_DENIED');

    const directReadOutsideFile = await backend.execute(
      makeRequest({
        toolName: 'bypass_fs_none_outside_file',
        args: { target: outsideFile },
        spec: {
          policy: { timeoutMs: 5000, fsMode: 'none' },
          entrypoint: {
            kind: 'script',
            code: `
              const fs = await import('node:fs');
              return fs.readFileSync(args.target, 'utf8');
            `,
          },
        },
      }),
    );
    expect(directReadOutsideFile.outcome.status).toBe('error');
    if (directReadOutsideFile.outcome.status === 'error') {
      expect(directReadOutsideFile.outcome.code).toBe('SANDBOX_POLICY_VIOLATION');
    }
    expect(directReadOutsideFile.telemetry.violation).toBe('PERMISSION_DENIED');

    const directSpawnRes = await backend.execute(
      makeRequest({
        toolName: 'bypass_direct_spawn',
        spec: {
          policy: { timeoutMs: 5000, allowChildProcess: false },
          entrypoint: {
            kind: 'script',
            code: `
              const cp = await import('node:child_process');
              const child = cp.spawn(process.execPath, ['-e', 'console.log(1)']);
              return { pid: child.pid };
            `,
          },
        },
      }),
    );
    expect(directSpawnRes.outcome.status).toBe('error');
    if (directSpawnRes.outcome.status === 'error') {
      expect(directSpawnRes.outcome.code).toBe('SANDBOX_POLICY_VIOLATION');
      expect(directSpawnRes.outcome.message).toMatch(
        /^Tool "bypass_direct_spawn" violated sandbox policy \(PERMISSION_DENIED\): /,
      );
    }
    expect(directSpawnRes.telemetry.violation).toBe('PERMISSION_DENIED');
    expect(fs.readdirSync(workspaceBaseDir)).toEqual([]);
  });

  it('kills process tree on stdout/stderr flood or oversized IPC payload and cleans workspaces across all failure modes', async () => {
    const { workspaceBaseDir } = createSuiteDir();
    const backend = createBackend(workspaceBaseDir);

    const streamFloodRes = await backend.execute(
      makeRequest({
        toolName: 'stdout_flood_tool',
        spec: {
          policy: { timeoutMs: 5000, maxOutputBytes: 1024 },
          entrypoint: {
            kind: 'script',
            code: `
              const chunk = 'A'.repeat(2048);
              process.stdout.write(chunk);
              process.stderr.write(chunk);
              await new Promise(() => {});
            `,
          },
        },
      }),
    );
    expect(streamFloodRes.outcome).toEqual({
      status: 'error',
      code: 'SANDBOX_OUTPUT_LIMIT',
      retryable: false,
      message: 'Tool "stdout_flood_tool" exceeded sandbox output limit (1024 bytes) and was killed',
    });
    expect(streamFloodRes.telemetry.status).toBe('output_limit');
    expect(streamFloodRes.telemetry.killedProcessTree).toBe(true);
    expect(streamFloodRes.telemetry.killReason).toBe('output_limit');
    expect(streamFloodRes.telemetry.errorCode).toBe('SANDBOX_OUTPUT_LIMIT');
    expect(streamFloodRes.telemetry.outputBytes).toBeGreaterThan(1024);
    expect(streamFloodRes.telemetry.pid).toBeDefined();
    await waitForProcessExit(streamFloodRes.telemetry.pid!);

    const ipcOversizeRes = await backend.execute(
      makeRequest({
        toolName: 'ipc_oversize_tool',
        spec: {
          policy: { timeoutMs: 5000, maxOutputBytes: 512 },
          entrypoint: {
            kind: 'script',
            code: 'return { blob: "X".repeat(2048) };',
          },
        },
      }),
    );
    expect(ipcOversizeRes.outcome).toEqual({
      status: 'error',
      code: 'SANDBOX_OUTPUT_LIMIT',
      retryable: false,
      message: 'Tool "ipc_oversize_tool" exceeded sandbox output limit (512 bytes) and was killed',
    });
    expect(ipcOversizeRes.telemetry.status).toBe('output_limit');
    expect(ipcOversizeRes.telemetry.killedProcessTree).toBe(true);
    expect(ipcOversizeRes.telemetry.killReason).toBe('output_limit');
    expect(ipcOversizeRes.telemetry.errorCode).toBe('SANDBOX_OUTPUT_LIMIT');
    expect(ipcOversizeRes.telemetry.outputBytes).toBeGreaterThan(512);
    expect(ipcOversizeRes.telemetry.pid).toBeDefined();
    await waitForProcessExit(ipcOversizeRes.telemetry.pid!);

    const oversizedErrorRes = await backend.execute(
      makeRequest({
        toolName: 'oversized_error_tool',
        spec: {
          policy: { timeoutMs: 5000, maxOutputBytes: 512 },
          entrypoint: {
            kind: 'script',
            code: 'throw new Error("A".repeat(50_000));',
          },
        },
      }),
    );
    expect(oversizedErrorRes.outcome).toEqual({
      status: 'error',
      code: 'SANDBOX_OUTPUT_LIMIT',
      retryable: false,
      message: 'Tool "oversized_error_tool" exceeded sandbox output limit (512 bytes) and was killed',
    });
    expect(oversizedErrorRes.telemetry.status).toBe('output_limit');
    expect(oversizedErrorRes.telemetry.killReason).toBe('output_limit');
    expect(oversizedErrorRes.telemetry.errorCode).toBe('SANDBOX_OUTPUT_LIMIT');
    expect(oversizedErrorRes.telemetry.outputBytes).toBeGreaterThan(50_000);
    if (oversizedErrorRes.telemetry.pid !== undefined) {
      await waitForProcessExit(oversizedErrorRes.telemetry.pid);
    }

    const oversizedLogLinesRes = await backend.execute(
      makeRequest({
        toolName: 'oversized_log_lines_tool',
        spec: {
          policy: { timeoutMs: 5000, maxOutputBytes: 512 },
          entrypoint: {
            kind: 'script',
            code: `
              const lines = [];
              for (let i = 1; i <= 5000; i += 1) lines.push(i);
              ctx.sandbox.recordObservedLogLines(lines);
              return null;
            `,
          },
        },
      }),
    );
    expect(oversizedLogLinesRes.outcome).toEqual({
      status: 'error',
      code: 'SANDBOX_OUTPUT_LIMIT',
      retryable: false,
      message: 'Tool "oversized_log_lines_tool" exceeded sandbox output limit (512 bytes) and was killed',
    });
    expect(oversizedLogLinesRes.observedLogLines).toBeUndefined();
    expect(oversizedLogLinesRes.telemetry.status).toBe('output_limit');
    expect(oversizedLogLinesRes.telemetry.killReason).toBe('output_limit');
    expect(oversizedLogLinesRes.telemetry.errorCode).toBe('SANDBOX_OUTPUT_LIMIT');
    expect(oversizedLogLinesRes.telemetry.outputBytes).toBeGreaterThan(512);
    if (oversizedLogLinesRes.telemetry.pid !== undefined) {
      await waitForProcessExit(oversizedLogLinesRes.telemetry.pid);
    }

    const crashRes = await backend.execute(
      makeRequest({
        toolName: 'crash_cleanup_tool',
        spec: {
          policy: { timeoutMs: 5000 },
          workspaceFiles: { 'temp.txt': 'cleanup-me' },
          entrypoint: { kind: 'script', code: 'process.exit(7);' },
        },
      }),
    );
    expect(crashRes.telemetry.status).toBe('killed');
    expect(fs.readdirSync(workspaceBaseDir)).toEqual([]);
  });
});
