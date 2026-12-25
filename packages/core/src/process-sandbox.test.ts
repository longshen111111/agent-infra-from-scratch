import fs from 'node:fs';
import net from 'node:net';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { ProcessSandboxBackend, type SandboxExecutionRequest } from './index.js';

const SAMPLE_TOOL_PATH = fileURLToPath(
  new URL('./test-fixtures/sample-sandbox-tool.mjs', import.meta.url),
);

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

interface ReportChannel {
  port: number;
  waitForMessages(count: number, timeoutMs?: number): Promise<string[]>;
  close(): Promise<void>;
}

async function createReportChannel(): Promise<ReportChannel> {
  const messages: string[] = [];
  const waiters: Array<() => void> = [];

  const server = net.createServer(socket => {
    let buf = '';
    socket.setEncoding('utf8');
    socket.on('data', chunk => {
      buf += chunk;
    });
    socket.on('end', () => {
      messages.push(buf.trim());
      while (waiters.length > 0) {
        waiters.shift()?.();
      }
    });
  });

  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => resolve());
  });

  const address = server.address();
  if (!address || typeof address === 'string') {
    throw new Error('Failed to bind ephemeral TCP port');
  }

  return {
    port: address.port,
    async waitForMessages(count: number, timeoutMs = 5000): Promise<string[]> {
      const deadline = Date.now() + timeoutMs;
      while (messages.length < count) {
        const remaining = deadline - Date.now();
        if (remaining <= 0) {
          throw new Error(`Timed out waiting for ${count} report messages (got ${messages.length})`);
        }
        await new Promise<void>(resolve => {
          const timer = setTimeout(resolve, Math.min(remaining, 100));
          waiters.push(() => {
            clearTimeout(timer);
            resolve();
          });
        });
      }
      return messages.slice(0, count);
    },
    async close(): Promise<void> {
      await new Promise<void>(resolve => {
        server.close(() => resolve());
      });
    },
  };
}

function makeRequest(
  overrides: Partial<SandboxExecutionRequest> & Pick<SandboxExecutionRequest, 'spec'>,
): SandboxExecutionRequest {
  return {
    runId: 'run_sandbox_test',
    step: 1,
    toolCallId: 'call_1',
    toolName: 'test_tool',
    args: {},
    ...overrides,
  };
}

describe('Module 6 Core (T2a): ProcessSandboxBackend Execution & Process Tree Kill', () => {
  const backendsToDispose: ProcessSandboxBackend[] = [];
  const dirsToRemove: string[] = [];

  function createIsolatedBackend(): { backend: ProcessSandboxBackend; baseDir: string } {
    const baseDir = path.join(
      process.cwd(),
      '.sandbox-tmp',
      `t2a-${process.pid}-${Math.random().toString(36).slice(2, 8)}`,
    );
    const backend = new ProcessSandboxBackend({ workspaceBaseDir: baseDir });
    backendsToDispose.push(backend);
    dirsToRemove.push(baseDir);
    return { backend, baseDir };
  }

  afterEach(async () => {
    while (backendsToDispose.length > 0) {
      await backendsToDispose.pop()!.dispose();
    }
    while (dirsToRemove.length > 0) {
      await fs.promises.rm(dirsToRemove.pop()!, { recursive: true, force: true });
    }
  });

  it('defaults workspaceBaseDir inside project .sandbox-tmp and validates policy parameters', async () => {
    const defaultBackend = new ProcessSandboxBackend();
    backendsToDispose.push(defaultBackend);
    expect(defaultBackend.workspaceBaseDir).toBe(path.join(process.cwd(), '.sandbox-tmp'));

    const resolved = defaultBackend.resolvePolicy({ timeoutMs: 2000 });
    expect(resolved).toEqual({
      timeoutMs: 2000,
      maxMemoryMb: 128,
      maxOutputBytes: 262_144,
      envAllowlistCount: 0,
      fsMode: 'readwrite_workspace',
      allowChildProcess: false,
    });
    expect(defaultBackend.buildNodeArgs(resolved)).toEqual(['--max-old-space-size=128']);

    expect(() => defaultBackend.resolvePolicy({ timeoutMs: 0 })).toThrow();
    expect(() => defaultBackend.resolvePolicy({ timeoutMs: -10 })).toThrow();
    expect(() => defaultBackend.resolvePolicy({ timeoutMs: 1.5 })).toThrow();
    expect(() => defaultBackend.resolvePolicy({ timeoutMs: 1000, maxMemoryMb: 0 })).toThrow();
    expect(() => defaultBackend.resolvePolicy({ timeoutMs: 1000, maxMemoryMb: 32.5 })).toThrow();
    expect(() => defaultBackend.resolvePolicy({ timeoutMs: 1000, maxOutputBytes: -1 })).toThrow();
    expect(() => new ProcessSandboxBackend({ defaultMaxMemoryMb: 0 })).toThrow();
    expect(() => new ProcessSandboxBackend({ defaultMaxOutputBytes: -5 })).toThrow();

    const { backend, baseDir } = createIsolatedBackend();
    await expect(
      backend.execute(
        makeRequest({
          spec: {
            policy: { timeoutMs: 3000 },
            entrypoint: { kind: 'script', code: 'return 1;' },
            workspaceFiles: { '../escape.txt': 'nope' },
          },
        }),
      ),
    ).rejects.toThrow(/workspace|\.\./i);
    expect(fs.readdirSync(baseDir)).toEqual([]);
  });

  it('executes module entrypoint (default + named export), collects observedLogLines, passes --max-old-space-size, and cleans workspace', async () => {
    const { backend, baseDir } = createIsolatedBackend();

    const defaultRes = await backend.execute(
      makeRequest({
        toolName: 'read_logs',
        args: { file: 'pay.log', startLine: 2, endLine: 3 },
        spec: {
          policy: { timeoutMs: 5000, maxMemoryMb: 96 },
          entrypoint: { kind: 'module', modulePath: SAMPLE_TOOL_PATH },
          workspaceFiles: {
            'pay.log': 'line-1\nline-2 warn\nline-3 error\nline-4',
          },
        },
      }),
    );

    expect(defaultRes.outcome.status).toBe('success');
    if (defaultRes.outcome.status === 'success') {
      const data = defaultRes.outcome.data as {
        file: string;
        lines: Array<{ lineNumber: number; content: string }>;
        pid: number;
      };
      expect(data.file).toBe('pay.log');
      expect(data.lines).toEqual([
        { lineNumber: 2, content: 'line-2 warn' },
        { lineNumber: 3, content: 'line-3 error' },
      ]);
      expect(data.pid).not.toBe(process.pid);
    }
    expect(defaultRes.observedLogLines).toEqual([2, 3]);
    expect(defaultRes.telemetry.status).toBe('success');
    expect(defaultRes.telemetry.killedProcessTree).toBe(false);
    expect(defaultRes.telemetry.policy.maxMemoryMb).toBe(96);
    expect(defaultRes.telemetry.outputBytes).toBeGreaterThan(0);

    const namedRes = await backend.execute(
      makeRequest({
        toolName: 'inspect_runtime',
        args: { probe: true },
        spec: {
          policy: { timeoutMs: 5000, maxMemoryMb: 192 },
          entrypoint: {
            kind: 'module',
            modulePath: SAMPLE_TOOL_PATH,
            exportName: 'inspectRuntime',
          },
          workspaceFiles: { 'notes.txt': 'hello' },
        },
      }),
    );

    expect(namedRes.outcome.status).toBe('success');
    if (namedRes.outcome.status === 'success') {
      const info = namedRes.outcome.data as {
        runId: string;
        step: number;
        toolCallId: string;
        toolName: string;
        execArgv: string[];
        workspaceDir: string;
        files: string[];
      };
      expect(info.runId).toBe('run_sandbox_test');
      expect(info.step).toBe(1);
      expect(info.toolCallId).toBe('call_1');
      expect(info.toolName).toBe('inspect_runtime');
      expect(info.execArgv).toContain('--max-old-space-size=192');
      expect(info.files).toEqual(['notes.txt']);
      expect(fs.existsSync(info.workspaceDir)).toBe(false);
    }
    expect(fs.readdirSync(baseDir)).toEqual([]);
  });

  it('executes script entrypoint with workspace read/write, serializability sanitization, tool errors, and crash detection', async () => {
    const { backend, baseDir } = createIsolatedBackend();

    const okRes = await backend.execute(
      makeRequest({
        toolName: 'script_tool',
        args: { msg: 'sandbox-ok' },
        spec: {
          policy: { timeoutMs: 5000 },
          entrypoint: {
            kind: 'script',
            code: `
              ctx.sandbox.writeFile('sub/out.txt', args.msg);
              const readBack = ctx.sandbox.readFile('sub/out.txt');
              console.log('stdout-payload');
              console.error('stderr-payload');
              ctx.sandbox.recordObservedLogLines([5, 5, -1, 1.5, 10]);
              const circular = { readBack, big: 42n };
              circular.self = circular;
              return circular;
            `,
          },
        },
      }),
    );

    expect(okRes.outcome.status).toBe('success');
    if (okRes.outcome.status === 'success') {
      expect(okRes.outcome.data).toEqual({
        readBack: 'sandbox-ok',
        big: '42',
        self: '[Circular]',
      });
    }
    expect(okRes.observedLogLines).toEqual([5, 10]);
    expect(okRes.telemetry.outputBytes).toBeGreaterThan(
      Buffer.byteLength('stdout-payload\nstderr-payload\n', 'utf8'),
    );

    const errRes = await backend.execute(
      makeRequest({
        toolName: 'failing_tool',
        spec: {
          policy: { timeoutMs: 5000 },
          entrypoint: { kind: 'script', code: 'throw new Error("bad input");' },
        },
      }),
    );
    expect(errRes.outcome).toEqual({
      status: 'error',
      code: 'TOOL_EXECUTION_ERROR',
      retryable: false,
      message: 'Tool "failing_tool" failed: bad input',
    });
    expect(errRes.telemetry.status).toBe('error');
    expect(errRes.telemetry.errorCode).toBe('TOOL_EXECUTION_ERROR');

    const crashRes = await backend.execute(
      makeRequest({
        toolName: 'crashing_tool',
        spec: {
          policy: { timeoutMs: 5000 },
          entrypoint: { kind: 'script', code: 'process.exit(42);' },
        },
      }),
    );
    expect(crashRes.outcome).toEqual({
      status: 'error',
      code: 'SANDBOX_KILLED',
      retryable: false,
      message: 'Tool "crashing_tool" sandbox process terminated abnormally (exitCode=42, signal=null)',
    });
    expect(crashRes.telemetry.status).toBe('killed');
    expect(crashRes.telemetry.killReason).toBe('oom_or_signal');
    expect(crashRes.telemetry.errorCode).toBe('SANDBOX_KILLED');
    expect(fs.readdirSync(baseDir)).toEqual([]);
  });

  it('physically kills synchronous CPU infinite loop on timeoutMs without blocking host event loop', async () => {
    const { backend, baseDir } = createIsolatedBackend();

    let hostTicks = 0;
    const ticker = setInterval(() => {
      hostTicks += 1;
    }, 25);

    try {
      const result = await backend.execute(
        makeRequest({
          toolName: 'cpu_spin',
          spec: {
            policy: { timeoutMs: 250 },
            entrypoint: {
              kind: 'module',
              modulePath: SAMPLE_TOOL_PATH,
              exportName: 'spinForever',
            },
          },
        }),
      );

      expect(hostTicks).toBeGreaterThanOrEqual(4);
      expect(result.outcome).toEqual({
        status: 'error',
        code: 'TOOL_TIMEOUT',
        retryable: false,
        message: 'Tool "cpu_spin" timed out after 250ms and its sandbox process tree was killed',
      });
      expect(result.telemetry.status).toBe('timeout');
      expect(result.telemetry.killedProcessTree).toBe(true);
      expect(result.telemetry.killReason).toBe('timeout');
      expect(result.telemetry.errorCode).toBe('TOOL_TIMEOUT');
      expect(result.telemetry.pid).toBeDefined();
      await waitForProcessExit(result.telemetry.pid!);
      expect(fs.readdirSync(baseDir)).toEqual([]);
    } finally {
      clearInterval(ticker);
    }
  });

  it('kills both child and spawned grandchild process tree when allowChildProcess=true times out', async () => {
    const { backend, baseDir } = createIsolatedBackend();
    const channel = await createReportChannel();

    try {
      const execPromise = backend.execute(
        makeRequest({
          toolName: 'spawn_grandchild_timeout',
          args: { reportPort: channel.port },
          spec: {
            policy: { timeoutMs: 800, allowChildProcess: true },
            entrypoint: {
              kind: 'script',
              code: `
                const { spawn } = await import('node:child_process');
                const net = await import('node:net');
                const grandchild = spawn(process.execPath, ['-e', 'setInterval(() => {}, 10000)'], {
                  stdio: 'ignore',
                });
                await new Promise((resolve, reject) => {
                  const sock = net.connect(args.reportPort, '127.0.0.1', () => {
                    sock.end(String(grandchild.pid), resolve);
                  });
                  sock.on('error', reject);
                });
                await new Promise(() => {});
              `,
            },
          },
        }),
      );

      const [pidText] = await channel.waitForMessages(1);
      const grandchildPid = Number(pidText);
      expect(Number.isInteger(grandchildPid) && grandchildPid > 0).toBe(true);
      expect(isProcessAlive(grandchildPid)).toBe(true);

      const result = await execPromise;
      expect(result.outcome.status).toBe('error');
      if (result.outcome.status === 'error') {
        expect(result.outcome.code).toBe('TOOL_TIMEOUT');
      }
      expect(result.telemetry.killedProcessTree).toBe(true);
      expect(result.telemetry.killReason).toBe('timeout');
      expect(result.telemetry.pid).toBeDefined();

      await waitForProcessExit(result.telemetry.pid!);
      await waitForProcessExit(grandchildPid);
      expect(isProcessAlive(result.telemetry.pid!)).toBe(false);
      expect(isProcessAlive(grandchildPid)).toBe(false);
      expect(fs.readdirSync(baseDir)).toEqual([]);
    } finally {
      await channel.close();
    }
  });

  it('cleans up lingering same-group grandchild process on POSIX normal exit when allowChildProcess=true', async () => {
    const { backend, baseDir } = createIsolatedBackend();

    const result = await backend.execute(
      makeRequest({
        toolName: 'spawn_grandchild_normal_exit',
        spec: {
          policy: { timeoutMs: 5000, allowChildProcess: true },
          entrypoint: {
            kind: 'script',
            code: `
              const { spawn } = await import('node:child_process');
              const grandchild = spawn(process.execPath, ['-e', 'setInterval(() => {}, 10000)'], {
                stdio: 'ignore',
              });
              grandchild.unref();
              return { grandchildPid: grandchild.pid };
            `,
          },
        },
      }),
    );

    expect(result.outcome.status).toBe('success');
    const grandchildPid =
      result.outcome.status === 'success'
        ? (result.outcome.data as { grandchildPid: number }).grandchildPid
        : -1;
    expect(Number.isInteger(grandchildPid) && grandchildPid > 0).toBe(true);

    if (process.platform !== 'win32') {
      await waitForProcessExit(grandchildPid);
      expect(isProcessAlive(grandchildPid)).toBe(false);
    } else {
      try {
        process.kill(grandchildPid, 'SIGKILL');
      } catch {
        // Windows 下手动回收测试孙进程
      }
    }
    expect(fs.readdirSync(baseDir)).toEqual([]);
  });

  it('kills running sandbox process immediately when AbortSignal aborts', async () => {
    const { backend, baseDir } = createIsolatedBackend();
    const channel = await createReportChannel();
    const controller = new AbortController();

    try {
      const execPromise = backend.execute(
        makeRequest({
          toolName: 'abortable_tool',
          args: { reportPort: channel.port },
          abortSignal: controller.signal,
          spec: {
            policy: { timeoutMs: 10_000 },
            entrypoint: {
              kind: 'script',
              code: `
                const net = await import('node:net');
                await new Promise((resolve, reject) => {
                  const sock = net.connect(args.reportPort, '127.0.0.1', () => {
                    sock.end(String(process.pid), resolve);
                  });
                  sock.on('error', reject);
                });
                while (true) {}
              `,
            },
          },
        }),
      );

      const [pidText] = await channel.waitForMessages(1);
      const childPid = Number(pidText);
      expect(isProcessAlive(childPid)).toBe(true);

      const abortStartedAt = Date.now();
      controller.abort();
      const result = await execPromise;
      const abortElapsedMs = Date.now() - abortStartedAt;

      expect(result.outcome).toEqual({ status: 'aborted' });
      expect(result.telemetry.status).toBe('aborted');
      expect(result.telemetry.killedProcessTree).toBe(true);
      expect(result.telemetry.killReason).toBe('aborted');
      expect(abortElapsedMs).toBeLessThan(3000);
      await waitForProcessExit(childPid);
      expect(fs.readdirSync(baseDir)).toEqual([]);

      const preAborted = new AbortController();
      preAborted.abort();
      const preAbortedRes = await backend.execute(
        makeRequest({
          toolName: 'pre_aborted_tool',
          abortSignal: preAborted.signal,
          spec: {
            policy: { timeoutMs: 5000 },
            entrypoint: { kind: 'script', code: 'return "should-not-run";' },
          },
        }),
      );
      expect(preAbortedRes.outcome).toEqual({ status: 'aborted' });
      expect(preAbortedRes.telemetry.status).toBe('aborted');
      expect(preAbortedRes.telemetry.pid).toBeUndefined();
      expect(preAbortedRes.telemetry.killedProcessTree).toBe(false);
    } finally {
      await channel.close();
    }
  });

  it('dispose() is strictly idempotent and kills all in-flight processes while cleaning workspaces', async () => {
    const { backend, baseDir } = createIsolatedBackend();
    const channel = await createReportChannel();

    try {
      const runOne = backend.execute(
        makeRequest({
          toolCallId: 'call_dispose_1',
          toolName: 'in_flight_1',
          args: { reportPort: channel.port },
          spec: {
            policy: { timeoutMs: 10_000 },
            entrypoint: {
              kind: 'script',
              code: `
                const net = await import('node:net');
                await new Promise((resolve, reject) => {
                  const sock = net.connect(args.reportPort, '127.0.0.1', () => {
                    sock.end(JSON.stringify({ pid: process.pid, dir: ctx.sandbox.workspaceDir }), resolve);
                  });
                  sock.on('error', reject);
                });
                while (true) {}
              `,
            },
          },
        }),
      );

      const runTwo = backend.execute(
        makeRequest({
          toolCallId: 'call_dispose_2',
          toolName: 'in_flight_2',
          args: { reportPort: channel.port },
          spec: {
            policy: { timeoutMs: 10_000 },
            entrypoint: {
              kind: 'script',
              code: `
                const net = await import('node:net');
                await new Promise((resolve, reject) => {
                  const sock = net.connect(args.reportPort, '127.0.0.1', () => {
                    sock.end(JSON.stringify({ pid: process.pid, dir: ctx.sandbox.workspaceDir }), resolve);
                  });
                  sock.on('error', reject);
                });
                while (true) {}
              `,
            },
          },
        }),
      );

      const rawReports = await channel.waitForMessages(2);
      const reports = rawReports.map(raw => JSON.parse(raw) as { pid: number; dir: string });
      for (const report of reports) {
        expect(isProcessAlive(report.pid)).toBe(true);
        expect(fs.existsSync(report.dir)).toBe(true);
      }

      await Promise.all([backend.dispose(), backend.dispose()]);
      await backend.dispose();

      const [resOne, resTwo] = await Promise.all([runOne, runTwo]);
      expect(resOne.outcome).toEqual({ status: 'aborted' });
      expect(resTwo.outcome).toEqual({ status: 'aborted' });
      expect(resOne.telemetry.killedProcessTree).toBe(true);
      expect(resTwo.telemetry.killedProcessTree).toBe(true);

      for (const report of reports) {
        await waitForProcessExit(report.pid);
        expect(fs.existsSync(report.dir)).toBe(false);
      }
      expect(fs.readdirSync(baseDir)).toEqual([]);
    } finally {
      await channel.close();
    }
  });

  it('exposes non-serializable args IPC send errors immediately, kills child, and cleans workspace', async () => {
    const { backend, baseDir } = createIsolatedBackend();

    const circularArgs: Record<string, unknown> = { label: 'loop' };
    circularArgs.self = circularArgs;

    const startedAt = Date.now();
    await expect(
      backend.execute(
        makeRequest({
          toolName: 'circular_args_tool',
          args: circularArgs,
          spec: {
            policy: { timeoutMs: 10_000 },
            entrypoint: { kind: 'script', code: 'return { ok: true };' },
          },
        }),
      ),
    ).rejects.toThrow(TypeError);
    expect(Date.now() - startedAt).toBeLessThan(3000);
    expect(fs.readdirSync(baseDir)).toEqual([]);

    const bigIntStartedAt = Date.now();
    await expect(
      backend.execute(
        makeRequest({
          toolName: 'bigint_args_tool',
          args: { count: 99n },
          spec: {
            policy: { timeoutMs: 10_000 },
            entrypoint: { kind: 'script', code: 'return { ok: true };' },
          },
        }),
      ),
    ).rejects.toThrow(TypeError);
    expect(Date.now() - bigIntStartedAt).toBeLessThan(3000);
    expect(fs.readdirSync(baseDir)).toEqual([]);
    await backend.dispose();
  });

  it('does not deadlock dispose() and still exposes error when workspace fs.rm fails', async () => {
    const { backend, baseDir } = createIsolatedBackend();
    const realRm = fs.promises.rm.bind(fs.promises);
    let injectedFailure = false;
    let capturedOptions: unknown;

    const rmSpy = vi.spyOn(fs.promises, 'rm').mockImplementation(async (targetPath, options) => {
      if (!injectedFailure && String(targetPath).includes(`${path.sep}sbx-`)) {
        injectedFailure = true;
        capturedOptions = options;
        const err = Object.assign(new Error('EBUSY: simulated workspace lock'), { code: 'EBUSY' });
        throw err;
      }
      return realRm(targetPath, options);
    });

    try {
      await expect(
        backend.execute(
          makeRequest({
            toolName: 'rm_failure_tool',
            spec: {
              policy: { timeoutMs: 5000 },
              entrypoint: { kind: 'script', code: 'return { ok: true };' },
            },
          }),
        ),
      ).rejects.toThrow('EBUSY: simulated workspace lock');

      expect(capturedOptions).toEqual({
        recursive: true,
        force: true,
        maxRetries: 5,
        retryDelay: 50,
      });

      const disposeOutcome = await Promise.race([
        backend.dispose().then(() => 'disposed'),
        new Promise<string>(resolve => setTimeout(() => resolve('deadlocked'), 1000)),
      ]);
      expect(disposeOutcome).toBe('disposed');
    } finally {
      rmSpy.mockRestore();
    }
    expect(fs.existsSync(baseDir)).toBe(true);
  });
});
