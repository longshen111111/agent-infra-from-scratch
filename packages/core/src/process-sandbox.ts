import { execFile, spawn, type ChildProcess } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import type {
  ResolvedToolSandboxPolicy,
  SandboxExecutionRequest,
  SandboxExecutionResult,
  SandboxFsMode,
  ToolSandboxBackend,
  ToolSandboxEntrypoint,
  ToolSandboxPolicy,
} from './sandbox.js';
import { ensureSerializable } from './stable-json.js';

const DEFAULT_MAX_MEMORY_MB = 128;
const DEFAULT_MAX_OUTPUT_BYTES = 262_144;
const VALID_FS_MODES = new Set<SandboxFsMode>(['none', 'readonly_workspace', 'readwrite_workspace']);
const WINDOWS_SYSTEM_ENV_KEYS = ['SYSTEMROOT', 'COMSPEC', 'WINDIR'] as const;
const CHILD_RUNNER_PATH = fileURLToPath(new URL('./sandbox-child-runner.mjs', import.meta.url));
const CHILD_RUNNER_REAL_PATH = fs.realpathSync(CHILD_RUNNER_PATH);

export interface ProcessSandboxBackendOptions {
  workspaceBaseDir?: string;
  defaultMaxMemoryMb?: number;
  defaultMaxOutputBytes?: number;
  hostEnv?: NodeJS.ProcessEnv;
}

export interface SandboxNodeArgsContext {
  workspaceDir?: string;
  modulePath?: string;
}

interface ChildResultMessage {
  type: 'result';
  ok: boolean;
  data?: unknown;
  observedLogLines?: unknown;
  policyViolation?: { violation?: unknown; detail?: unknown };
  error?: { message?: unknown };
}

interface ActiveExecution {
  abort: () => void;
  done: Promise<void>;
}

function assertPositiveInteger(name: string, value: unknown): number {
  if (typeof value !== 'number' || !Number.isInteger(value) || value <= 0) {
    throw new Error(`Invalid sandbox policy "${name}": expected a positive integer, received ${String(value)}`);
  }
  return value;
}

function isErrnoException(error: unknown, code: string): boolean {
  return (
    typeof error === 'object' &&
    error !== null &&
    'code' in error &&
    (error as NodeJS.ErrnoException).code === code
  );
}

function cleanupPosixProcessGroup(pid: number): void {
  try {
    process.kill(-pid, 'SIGKILL');
  } catch (error) {
    if (!isErrnoException(error, 'ESRCH')) {
      throw error;
    }
  }
}

/** 跨平台非阻塞整树强杀：POSIX 杀进程组 (-pid)，Windows 异步执行 taskkill /T /F */
export async function killProcessTree(child: ChildProcess): Promise<void> {
  const pid = child.pid;
  if (!pid) return;

  if (process.platform === 'win32') {
    await new Promise<void>(resolve => {
      execFile('taskkill', ['/PID', String(pid), '/T', '/F'], { windowsHide: true }, err => {
        if (err) {
          try {
            child.kill('SIGKILL');
          } catch {
            // 进程已退出时忽略
          }
        }
        resolve();
      });
    });
    return;
  }

  try {
    process.kill(-pid, 'SIGKILL');
  } catch (error) {
    if (!isErrnoException(error, 'ESRCH')) {
      throw error;
    }
    try {
      child.kill('SIGKILL');
    } catch {
      // 进程已退出时忽略
    }
  }
}

function validateAndResolveEntrypoint(entrypoint: ToolSandboxEntrypoint): ToolSandboxEntrypoint {
  if (entrypoint.kind === 'module') {
    if (typeof entrypoint.modulePath !== 'string' || entrypoint.modulePath.trim().length === 0) {
      throw new Error('Invalid sandbox entrypoint: "modulePath" must be a non-empty string');
    }
    return {
      kind: 'module',
      modulePath: path.resolve(entrypoint.modulePath),
      ...(entrypoint.exportName !== undefined ? { exportName: entrypoint.exportName } : {}),
    };
  }
  if (entrypoint.kind === 'script') {
    if (typeof entrypoint.code !== 'string') {
      throw new Error('Invalid sandbox entrypoint: "code" must be a string');
    }
    return entrypoint;
  }
  throw new Error('Invalid sandbox entrypoint kind');
}

function resolveWorkspaceFileTarget(workspaceDir: string, relPath: string): string {
  if (
    typeof relPath !== 'string' ||
    relPath.length === 0 ||
    relPath.includes('\0') ||
    relPath.startsWith('/') ||
    relPath.startsWith('\\') ||
    path.isAbsolute(relPath) ||
    /^[a-zA-Z]:/.test(relPath)
  ) {
    throw new Error(`Invalid workspace file path: "${relPath}"`);
  }
  const segments = relPath.split(/[/\\]/);
  if (segments.some(seg => seg === '..')) {
    throw new Error(`Workspace file path must not contain "..": "${relPath}"`);
  }
  const target = path.resolve(workspaceDir, relPath);
  const relative = path.relative(workspaceDir, target);
  if (relative === '' || relative === '..' || relative.startsWith(`..${path.sep}`) || path.isAbsolute(relative)) {
    throw new Error(`Workspace file path escapes workspace: "${relPath}"`);
  }
  return target;
}

async function populateWorkspaceFiles(
  workspaceDir: string,
  workspaceFiles: Record<string, string>,
): Promise<void> {
  for (const [relPath, content] of Object.entries(workspaceFiles)) {
    const target = resolveWorkspaceFileTarget(workspaceDir, relPath);
    await fs.promises.mkdir(path.dirname(target), { recursive: true });
    await fs.promises.writeFile(target, content, 'utf8');
  }
}

function normalizeObservedLogLines(raw: unknown): number[] {
  if (!Array.isArray(raw)) return [];
  const unique = new Set<number>();
  for (const item of raw) {
    if (typeof item === 'number' && Number.isInteger(item) && item >= 1) {
      unique.add(item);
    }
  }
  return Array.from(unique);
}

function findEnvValue(
  env: NodeJS.ProcessEnv,
  targetKey: string,
  caseInsensitive: boolean,
): string | undefined {
  const direct = env[targetKey];
  if (direct !== undefined) return direct;
  if (!caseInsensitive) return undefined;
  const upper = targetKey.toUpperCase();
  for (const [k, v] of Object.entries(env)) {
    if (v !== undefined && k.toUpperCase() === upper) {
      return v;
    }
  }
  return undefined;
}

function buildChildEnv(
  hostEnv: NodeJS.ProcessEnv,
  workspaceDir: string,
  envAllowlist: readonly string[],
): NodeJS.ProcessEnv {
  const env: NodeJS.ProcessEnv = {
    NODE_ENV: 'sandbox',
  };
  if (process.platform === 'win32') {
    for (const sysKey of WINDOWS_SYSTEM_ENV_KEYS) {
      const val = findEnvValue(hostEnv, sysKey, true);
      if (val !== undefined) {
        env[sysKey] = val;
      }
    }
  }
  for (const allowedKey of envAllowlist) {
    const val = hostEnv[allowedKey];
    if (val !== undefined) {
      env[allowedKey] = val;
    }
  }
  env.SANDBOX_MODE = 'process';
  env.SANDBOX_WORKSPACE_DIR = workspaceDir;
  return env;
}

/** 跨平台 OS 子进程树沙箱后端 */
export class ProcessSandboxBackend implements ToolSandboxBackend {
  readonly name = 'process';
  readonly workspaceBaseDir: string;
  private readonly defaultMaxMemoryMb: number;
  private readonly defaultMaxOutputBytes: number;
  private readonly hostEnv: NodeJS.ProcessEnv;
  private readonly activeExecutions = new Set<ActiveExecution>();

  constructor(options: ProcessSandboxBackendOptions = {}) {
    this.workspaceBaseDir = path.resolve(
      options.workspaceBaseDir ?? path.join(process.cwd(), '.sandbox-tmp'),
    );
    this.defaultMaxMemoryMb = assertPositiveInteger(
      'defaultMaxMemoryMb',
      options.defaultMaxMemoryMb ?? DEFAULT_MAX_MEMORY_MB,
    );
    this.defaultMaxOutputBytes = assertPositiveInteger(
      'defaultMaxOutputBytes',
      options.defaultMaxOutputBytes ?? DEFAULT_MAX_OUTPUT_BYTES,
    );
    this.hostEnv = options.hostEnv ?? process.env;
  }

  /** 校验并补齐沙箱策略默认值 */
  resolvePolicy(policy: ToolSandboxPolicy): ResolvedToolSandboxPolicy {
    const timeoutMs = assertPositiveInteger('timeoutMs', policy.timeoutMs);
    const maxMemoryMb = assertPositiveInteger(
      'maxMemoryMb',
      policy.maxMemoryMb ?? this.defaultMaxMemoryMb,
    );
    const maxOutputBytes = assertPositiveInteger(
      'maxOutputBytes',
      policy.maxOutputBytes ?? this.defaultMaxOutputBytes,
    );
    const fsMode = policy.fsMode ?? 'readwrite_workspace';
    if (!VALID_FS_MODES.has(fsMode)) {
      throw new Error(`Invalid sandbox policy "fsMode": ${String(fsMode)}`);
    }
    const allowChildProcess = policy.allowChildProcess ?? false;
    if (typeof allowChildProcess !== 'boolean') {
      throw new Error(`Invalid sandbox policy "allowChildProcess": ${String(allowChildProcess)}`);
    }
    const envAllowlist = policy.envAllowlist ?? [];
    if (!Array.isArray(envAllowlist) || !envAllowlist.every(item => typeof item === 'string')) {
      throw new Error('Invalid sandbox policy "envAllowlist": expected string[]');
    }

    return {
      timeoutMs,
      maxMemoryMb,
      maxOutputBytes,
      envAllowlistCount: envAllowlist.length,
      fsMode,
      allowChildProcess,
    };
  }

  /** 构造传递给沙箱子进程的 Node V8 与 --permission 权限参数 */
  buildNodeArgs(
    policy: ResolvedToolSandboxPolicy,
    context: SandboxNodeArgsContext = {},
  ): string[] {
    const args = [
      `--max-old-space-size=${policy.maxMemoryMb}`,
      '--permission',
    ];

    const readPaths = new Set<string>([CHILD_RUNNER_REAL_PATH]);
    if (context.modulePath) {
      readPaths.add(context.modulePath);
    }
    if (
      context.workspaceDir &&
      (policy.fsMode === 'readonly_workspace' || policy.fsMode === 'readwrite_workspace')
    ) {
      readPaths.add(context.workspaceDir);
    }
    for (const readPath of readPaths) {
      args.push(`--allow-fs-read=${readPath}`);
    }

    if (context.workspaceDir && policy.fsMode === 'readwrite_workspace') {
      args.push(`--allow-fs-write=${context.workspaceDir}`);
    }

    if (policy.allowChildProcess) {
      args.push('--allow-child-process');
    }

    return args;
  }

  async execute(request: SandboxExecutionRequest): Promise<SandboxExecutionResult> {
    const policy = this.resolvePolicy(request.spec.policy);
    const entrypoint = validateAndResolveEntrypoint(request.spec.entrypoint);

    const startedAtMs = Date.now();
    const startedAt = new Date(startedAtMs).toISOString();

    if (request.abortSignal?.aborted) {
      return {
        outcome: { status: 'aborted' },
        telemetry: {
          backend: this.name,
          status: 'aborted',
          startedAt,
          finishedAt: startedAt,
          durationMs: 0,
          exitCode: null,
          signal: null,
          killedProcessTree: false,
          killReason: 'aborted',
          outputBytes: 0,
          policy,
        },
      };
    }

    let abortForDispose: (() => void) | null = null;
    let abortedByDispose = false;
    let resolveDone!: () => void;
    const done = new Promise<void>(resolve => {
      resolveDone = resolve;
    });
    const activeEntry: ActiveExecution = {
      abort: () => {
        abortedByDispose = true;
        abortForDispose?.();
      },
      done,
    };
    this.activeExecutions.add(activeEntry);

    let workspaceDir: string | null = null;

    try {
      try {
        await fs.promises.mkdir(this.workspaceBaseDir, { recursive: true });
        const rawWorkspaceDir = await fs.promises.mkdtemp(path.join(this.workspaceBaseDir, 'sbx-'));
        workspaceDir = await fs.promises.realpath(rawWorkspaceDir);

        if (request.spec.workspaceFiles) {
          await populateWorkspaceFiles(workspaceDir, request.spec.workspaceFiles);
        }

        if (abortedByDispose || request.abortSignal?.aborted) {
          const finishedAtMs = Date.now();
          return {
            outcome: { status: 'aborted' },
            telemetry: {
              backend: this.name,
              status: 'aborted',
              startedAt,
              finishedAt: new Date(finishedAtMs).toISOString(),
              durationMs: Math.max(0, finishedAtMs - startedAtMs),
              exitCode: null,
              signal: null,
              killedProcessTree: false,
              killReason: 'aborted',
              outputBytes: 0,
              policy,
            },
          };
        }

        let resolvedEntrypoint = entrypoint;
        let moduleRealPath: string | undefined;
        if (entrypoint.kind === 'module') {
          moduleRealPath = await fs.promises
            .realpath(entrypoint.modulePath)
            .catch(() => entrypoint.modulePath);
          resolvedEntrypoint = {
            ...entrypoint,
            modulePath: moduleRealPath,
          };
        }

        const nodeArgs = this.buildNodeArgs(policy, {
          workspaceDir,
          ...(moduleRealPath !== undefined ? { modulePath: moduleRealPath } : {}),
        });
        const childEnv = buildChildEnv(
          this.hostEnv,
          workspaceDir,
          request.spec.policy.envAllowlist ?? [],
        );

        const child = spawn(process.execPath, [...nodeArgs, CHILD_RUNNER_REAL_PATH], {
          cwd: workspaceDir,
          env: childEnv,
          stdio: ['ignore', 'pipe', 'pipe', 'ipc'],
          detached: process.platform !== 'win32',
          windowsHide: true,
        });

        let streamOutputBytes = 0;
        let ipcPayloadBytes = 0;
        let sanitizedSuccessData: unknown = null;
        let exited = false;
        let exitCode: number | null = null;
        let exitSignal: string | null = null;
        let terminationReason: 'timeout' | 'aborted' | 'output_limit' | 'ipc_error' | null = null;
        let killedProcessTree = false;
        let killPromise: Promise<void> | null = null;
        let killError: unknown = null;
        let ipcError: Error | null = null;
        let ipcResult: ChildResultMessage | null = null;
        let spawnError: Error | null = null;

        let timeoutTimer: ReturnType<typeof setTimeout> | null = null;

        const clearTimer = () => {
          if (timeoutTimer !== null) {
            clearTimeout(timeoutTimer);
            timeoutTimer = null;
          }
        };

        const triggerKill = (reason: 'timeout' | 'aborted' | 'output_limit') => {
          if (terminationReason !== null || exited) return;
          terminationReason = reason;
          killedProcessTree = true;
          clearTimer();
          if (reason === 'output_limit') {
            child.stdout?.destroy();
            child.stderr?.destroy();
          }
          killPromise = killProcessTree(child).catch(err => {
            killError = err;
          });
        };

        const failWithIpcError = (err: unknown) => {
          const error = err instanceof Error ? err : new Error(String(err));
          if (ipcError === null) {
            ipcError = error;
          }
          if (terminationReason === null) {
            terminationReason = 'ipc_error';
            clearTimer();
            if (!exited) {
              killedProcessTree = true;
              killPromise = killProcessTree(child).catch(killErr => {
                killError = killErr;
              });
            }
          }
        };

        const onAbort = () => {
          triggerKill('aborted');
        };

        abortForDispose = onAbort;
        if (request.abortSignal) {
          request.abortSignal.addEventListener('abort', onAbort, { once: true });
        }

        const onOutputChunk = (chunk: Buffer | string) => {
          streamOutputBytes += typeof chunk === 'string' ? Buffer.byteLength(chunk, 'utf8') : chunk.length;
          if (streamOutputBytes + ipcPayloadBytes > policy.maxOutputBytes) {
            triggerKill('output_limit');
          }
        };
        child.stdout?.on('data', onOutputChunk);
        child.stderr?.on('data', onOutputChunk);

        const lifecyclePromise = new Promise<void>((resolve, reject) => {
          child.on('error', err => {
            spawnError = err;
            clearTimer();
            reject(err);
          });

          child.on('message', (rawMsg: unknown) => {
            if (typeof rawMsg !== 'object' || rawMsg === null || !('type' in rawMsg)) return;
            const msg = rawMsg as { type: string };
            if (msg.type === 'ready') {
              if (terminationReason !== null || exited || !child.connected) return;
              try {
                child.send(
                  {
                    type: 'execute',
                    request: {
                      runId: request.runId,
                      step: request.step,
                      toolCallId: request.toolCallId,
                      toolName: request.toolName,
                      args: request.args,
                      entrypoint: resolvedEntrypoint,
                      workspaceDir,
                      fsMode: policy.fsMode,
                    },
                  },
                  err => {
                    if (err && !exited && terminationReason === null) {
                      failWithIpcError(err);
                    }
                  },
                );
              } catch (err) {
                failWithIpcError(err);
              }
              return;
            }

            if (msg.type === 'result') {
              if (terminationReason !== null) return;
              const resultMsg = rawMsg as ChildResultMessage;
              ipcResult = resultMsg;
              if (resultMsg.ok) {
                const safeData = ensureSerializable(resultMsg.data);
                sanitizedSuccessData = safeData === undefined ? null : safeData;
                ipcPayloadBytes = Buffer.byteLength(JSON.stringify(sanitizedSuccessData), 'utf8');
                if (streamOutputBytes + ipcPayloadBytes > policy.maxOutputBytes) {
                  triggerKill('output_limit');
                  return;
                }
              }
              if (child.connected) {
                child.send({ type: 'shutdown' }, () => {
                  // 子进程已退出时忽略
                });
              }
            }
          });

          child.on('exit', (code, signal) => {
            exited = true;
            exitCode = code;
            exitSignal = signal;
            clearTimer();
            if (policy.allowChildProcess && process.platform !== 'win32' && child.pid && !killedProcessTree) {
              cleanupPosixProcessGroup(child.pid);
            }
            if (killedProcessTree) {
              child.stdout?.destroy();
              child.stderr?.destroy();
            }
          });

          child.on('close', (code, signal) => {
            exited = true;
            if (exitCode === null) exitCode = code;
            if (exitSignal === null) exitSignal = signal;
            clearTimer();
            const finalize = killPromise ?? Promise.resolve();
            finalize.then(() => {
              if (killError !== null) {
                reject(killError);
              } else {
                resolve();
              }
            });
          });
        });

        timeoutTimer = setTimeout(() => {
          triggerKill('timeout');
        }, policy.timeoutMs);

        if (abortedByDispose || request.abortSignal?.aborted) {
          triggerKill('aborted');
        }

        try {
          await lifecyclePromise;
        } finally {
          clearTimer();
          if (request.abortSignal) {
            request.abortSignal.removeEventListener('abort', onAbort);
          }
        }

        if (ipcError !== null) {
          throw ipcError;
        }

        if (spawnError && terminationReason === null && ipcResult === null) {
          throw spawnError;
        }

        const finishedAtMs = Date.now();
        const finishedAt = new Date(finishedAtMs).toISOString();
        const durationMs = Math.max(0, finishedAtMs - startedAtMs);
        const pidField = child.pid !== undefined ? { pid: child.pid } : {};
        const outputBytes = streamOutputBytes + ipcPayloadBytes;

        if (terminationReason === 'output_limit') {
          return {
            outcome: {
              status: 'error',
              code: 'SANDBOX_OUTPUT_LIMIT',
              retryable: false,
              message: `Tool "${request.toolName}" exceeded sandbox output limit (${policy.maxOutputBytes} bytes) and was killed`,
            },
            telemetry: {
              backend: this.name,
              status: 'output_limit',
              startedAt,
              finishedAt,
              durationMs,
              ...pidField,
              exitCode,
              signal: exitSignal,
              killedProcessTree: true,
              killReason: 'output_limit',
              outputBytes,
              policy,
              errorCode: 'SANDBOX_OUTPUT_LIMIT',
            },
          };
        }

        if (terminationReason === 'timeout') {
          return {
            outcome: {
              status: 'error',
              code: 'TOOL_TIMEOUT',
              retryable: false,
              message: `Tool "${request.toolName}" timed out after ${policy.timeoutMs}ms and its sandbox process tree was killed`,
            },
            telemetry: {
              backend: this.name,
              status: 'timeout',
              startedAt,
              finishedAt,
              durationMs,
              ...pidField,
              exitCode,
              signal: exitSignal,
              killedProcessTree: true,
              killReason: 'timeout',
              outputBytes,
              policy,
              errorCode: 'TOOL_TIMEOUT',
            },
          };
        }

        if (terminationReason === 'aborted') {
          return {
            outcome: { status: 'aborted' },
            telemetry: {
              backend: this.name,
              status: 'aborted',
              startedAt,
              finishedAt,
              durationMs,
              ...pidField,
              exitCode,
              signal: exitSignal,
              killedProcessTree: true,
              killReason: 'aborted',
              outputBytes,
              policy,
            },
          };
        }

        if (ipcResult !== null) {
          const resultMsg = ipcResult as ChildResultMessage;
          if (resultMsg.policyViolation) {
            const violation =
              typeof resultMsg.policyViolation.violation === 'string' &&
              resultMsg.policyViolation.violation.length > 0
                ? resultMsg.policyViolation.violation
                : 'POLICY_VIOLATION';
            const violationDetail =
              typeof resultMsg.policyViolation.detail === 'string' &&
              resultMsg.policyViolation.detail.length > 0
                ? resultMsg.policyViolation.detail
                : 'Sandbox policy violated';
            return {
              outcome: {
                status: 'error',
                code: 'SANDBOX_POLICY_VIOLATION',
                retryable: false,
                message: `Tool "${request.toolName}" violated sandbox policy (${violation}): ${violationDetail}`,
              },
              telemetry: {
                backend: this.name,
                status: 'policy_violation',
                startedAt,
                finishedAt,
                durationMs,
                ...pidField,
                exitCode,
                signal: exitSignal,
                killedProcessTree: false,
                outputBytes,
                policy,
                errorCode: 'SANDBOX_POLICY_VIOLATION',
                violation,
                violationDetail,
              },
            };
          }

          if (resultMsg.ok) {
            if (outputBytes > policy.maxOutputBytes) {
              return {
                outcome: {
                  status: 'error',
                  code: 'SANDBOX_OUTPUT_LIMIT',
                  retryable: false,
                  message: `Tool "${request.toolName}" exceeded sandbox output limit (${policy.maxOutputBytes} bytes) and was killed`,
                },
                telemetry: {
                  backend: this.name,
                  status: 'output_limit',
                  startedAt,
                  finishedAt,
                  durationMs,
                  ...pidField,
                  exitCode,
                  signal: exitSignal,
                  killedProcessTree,
                  killReason: 'output_limit',
                  outputBytes,
                  policy,
                  errorCode: 'SANDBOX_OUTPUT_LIMIT',
                },
              };
            }
            const observedLogLines = normalizeObservedLogLines(resultMsg.observedLogLines);

            return {
              outcome: { status: 'success', data: sanitizedSuccessData },
              ...(observedLogLines.length > 0 ? { observedLogLines } : {}),
              telemetry: {
                backend: this.name,
                status: 'success',
                startedAt,
                finishedAt,
                durationMs,
                ...pidField,
                exitCode,
                signal: exitSignal,
                killedProcessTree: false,
                outputBytes,
                policy,
              },
            };
          }

          const errorMessage =
            typeof resultMsg.error?.message === 'string'
              ? resultMsg.error.message
              : 'Unknown sandbox tool error';
          return {
            outcome: {
              status: 'error',
              code: 'TOOL_EXECUTION_ERROR',
              retryable: false,
              message: `Tool "${request.toolName}" failed: ${errorMessage}`,
            },
            telemetry: {
              backend: this.name,
              status: 'error',
              startedAt,
              finishedAt,
              durationMs,
              ...pidField,
              exitCode,
              signal: exitSignal,
              killedProcessTree: false,
              outputBytes,
              policy,
              errorCode: 'TOOL_EXECUTION_ERROR',
            },
          };
        }

        return {
          outcome: {
            status: 'error',
            code: 'SANDBOX_KILLED',
            retryable: false,
            message: `Tool "${request.toolName}" sandbox process terminated abnormally (exitCode=${exitCode}, signal=${exitSignal})`,
          },
          telemetry: {
            backend: this.name,
            status: 'killed',
            startedAt,
            finishedAt,
            durationMs,
            ...pidField,
            exitCode,
            signal: exitSignal,
            killedProcessTree: false,
            killReason: 'oom_or_signal',
            outputBytes,
            policy,
            errorCode: 'SANDBOX_KILLED',
          },
        };
      } finally {
        if (workspaceDir !== null) {
          await fs.promises.rm(workspaceDir, {
            recursive: true,
            force: true,
            maxRetries: 5,
            retryDelay: 50,
          });
        }
      }
    } finally {
      this.activeExecutions.delete(activeEntry);
      resolveDone();
    }
  }

  /** 幂等清理：强杀当前 backend 名下全部在途沙箱进程树并等待工作区清理完毕 */
  async dispose(): Promise<void> {
    const snapshot = Array.from(this.activeExecutions);
    for (const entry of snapshot) {
      entry.abort();
    }
    await Promise.allSettled(snapshot.map(entry => entry.done));
  }
}
