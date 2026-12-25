import type { ExecuteToolOutcome, ToolErrorCode } from './types.js';

export type SandboxFsMode = 'none' | 'readonly_workspace' | 'readwrite_workspace';

export type SandboxExecutionStatus =
  | 'success'
  | 'timeout'
  | 'killed'
  | 'policy_violation'
  | 'output_limit'
  | 'aborted'
  | 'error';

export type SandboxKillReason = 'timeout' | 'aborted' | 'output_limit' | 'oom_or_signal';

export interface ToolSandboxPolicy {
  /** 单次执行墙钟超时（毫秒，正整数） */
  timeoutMs: number;
  /** 子进程 V8 堆内存上限（MB，正整数，默认 128，通过 --max-old-space-size 注入） */
  maxMemoryMb?: number;
  /** stdout + stderr + 序列化 IPC 结果总字节上限（正整数，默认 262144） */
  maxOutputBytes?: number;
  /** 允许透传给子进程 process.env 的宿主机环境变量名白名单；默认 [] */
  envAllowlist?: string[];
  /** 文件系统隔离模式；默认 'readwrite_workspace' */
  fsMode?: SandboxFsMode;
  /** 是否允许沙箱内派生子进程；默认 false（由 Node --permission 底层拦截） */
  allowChildProcess?: boolean;
}

export interface ResolvedToolSandboxPolicy {
  timeoutMs: number;
  maxMemoryMb: number;
  maxOutputBytes: number;
  envAllowlistCount: number;
  fsMode: SandboxFsMode;
  allowChildProcess: boolean;
}

export type ToolSandboxEntrypoint =
  | { kind: 'module'; modulePath: string; exportName?: string }
  | { kind: 'script'; code: string };

export interface ToolSandboxSpec {
  policy: ToolSandboxPolicy;
  entrypoint: ToolSandboxEntrypoint;
  /** 可选预置工作区初始文件（相对路径 -> UTF-8 文本，禁止 .. 与绝对路径） */
  workspaceFiles?: Record<string, string>;
}

export interface SandboxExecutionRequest {
  runId: string;
  step: number;
  toolCallId: string;
  toolName: string;
  args: unknown;
  spec: ToolSandboxSpec;
  abortSignal?: AbortSignal;
}

export interface SandboxExecutionTelemetry {
  backend: string;
  status: SandboxExecutionStatus;
  startedAt: string;
  finishedAt: string;
  durationMs: number;
  pid?: number;
  exitCode: number | null;
  signal: string | null;
  killedProcessTree: boolean;
  killReason?: SandboxKillReason;
  outputBytes: number;
  policy: ResolvedToolSandboxPolicy;
  errorCode?: ToolErrorCode;
  violation?: string;
  violationDetail?: string;
}

export interface SandboxExecutionResult {
  outcome: ExecuteToolOutcome;
  observedLogLines?: number[];
  telemetry: SandboxExecutionTelemetry;
}

export interface SandboxExecutionAuditInput {
  runId: string;
  step: number;
  toolCallId: string;
  toolName: string;
  telemetry: SandboxExecutionTelemetry;
}

export interface ToolSandboxBackend {
  readonly name: string;
  execute(request: SandboxExecutionRequest): Promise<SandboxExecutionResult>;
  /** 幂等清理钩子：强杀当前 backend 名下全部在途沙箱进程树并清理临时工作区 */
  dispose?(): Promise<void>;
}
