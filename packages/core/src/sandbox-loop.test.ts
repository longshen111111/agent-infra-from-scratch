import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { z } from 'zod';
import {
  defineSandboxedTool,
  defineTool,
  ProcessSandboxBackend,
  runAgentLoop,
  ScriptedMockModel,
  type LoopInitialState,
  type LoopProgressEvent,
  type Message,
  type SandboxExecutionAuditInput,
  type SandboxExecutionRequest,
  type SandboxExecutionResult,
  type StepCommitData,
  type TokenUsage,
  type ToolSandboxBackend,
} from './index.js';

const SAMPLE_TOOL_MODULE_PATH = fileURLToPath(
  new URL('./test-fixtures/sample-sandbox-tool.mjs', import.meta.url),
);

function usage(total: number): TokenUsage {
  const input = Math.floor(total * 0.7);
  return { inputTokens: input, outputTokens: total - input, totalTokens: total };
}

class InMemoryCheckpointRecorder {
  readonly messages: Message[] = [];
  readonly commits: StepCommitData[] = [];

  record = async (data: StepCommitData): Promise<void> => {
    this.commits.push(structuredClone(data));
    for (const entry of data.newMessages) {
      expect(entry.msgSeq).toBe(this.messages.length + 1);
      this.messages.push(structuredClone(entry.message));
    }
  };

  toInitialState(): LoopInitialState {
    const latest = this.commits.at(-1)!;
    return {
      stepCount: latest.checkpoint.step,
      messages: structuredClone(this.messages.slice(0, latest.checkpoint.lastMsgSeq)),
      usage: { ...latest.checkpoint.usage },
      observedLogLines: [...latest.checkpoint.observedLogLines],
      callSignatureCounts: { ...latest.checkpoint.callSignatureCounts },
      ...(latest.checkpoint.pendingApproval
        ? { pendingApproval: structuredClone(latest.checkpoint.pendingApproval) }
        : {}),
    };
  }
}

const backendsToDispose: ProcessSandboxBackend[] = [];
const dirsToClean: string[] = [];

function createBackend(): { backend: ProcessSandboxBackend; baseDir: string } {
  const rootDir = path.join(process.cwd(), '.sandbox-tmp');
  fs.mkdirSync(rootDir, { recursive: true });
  const baseDir = fs.mkdtempSync(path.join(rootDir, 'loop-test-'));
  const backend = new ProcessSandboxBackend({ workspaceBaseDir: baseDir });
  backendsToDispose.push(backend);
  dirsToClean.push(baseDir);
  return { backend, baseDir };
}

async function waitForWorkspaceMarker(baseDir: string, filename: string, timeoutMs = 5000): Promise<string> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (fs.existsSync(baseDir)) {
      for (const entry of fs.readdirSync(baseDir, { withFileTypes: true })) {
        if (!entry.isDirectory()) continue;
        const target = path.join(baseDir, entry.name, filename);
        if (fs.existsSync(target)) {
          const content = fs.readFileSync(target, 'utf8').trim();
          if (content.length > 0) return content;
        }
      }
    }
    await new Promise(resolve => setTimeout(resolve, 15));
  }
  throw new Error(`Timed out waiting for sandbox marker "${filename}" in ${baseDir}`);
}

afterEach(async () => {
  while (backendsToDispose.length > 0) {
    const backend = backendsToDispose.pop()!;
    await backend.dispose();
  }
  while (dirsToClean.length > 0) {
    const dir = dirsToClean.pop()!;
    await fs.promises.rm(dir, { recursive: true, force: true, maxRetries: 5, retryDelay: 50 });
  }
});

describe('Module 6 AC-1: runAgentLoop Sandbox Integration, Fail-Closed & HITL Composition', () => {
  it('1. Fail-Closed: throws exact PRD §3.5 error before calling model when tool.sandbox lacks sandboxBackend', async () => {
    const sandboxedTool = defineSandboxedTool({
      name: 'isolated_reader',
      description: 'Reads logs in sandbox',
      inputSchema: z.object({ file: z.string() }),
      sandbox: {
        policy: { timeoutMs: 2000 },
        entrypoint: { kind: 'script', code: 'return { ok: true };' },
      },
    });

    const model = new ScriptedMockModel([
      {
        finishReason: 'stop',
        text: JSON.stringify({ rootCause: 'never reached', evidence: [], missingEvidenceReason: 'n/a' }),
        usage: usage(50),
      },
    ]);

    await expect(
      runAgentLoop({
        runId: 'run_fail_closed',
        model,
        tools: [sandboxedTool],
        userPrompt: '检查日志',
        budget: { maxSteps: 3, maxTotalTokens: 1000, maxRepeatedToolCalls: 2 },
      }),
    ).rejects.toThrowError(
      'Tool "isolated_reader" declares sandbox execution, but no sandboxBackend was provided to runAgentLoop',
    );
    expect(model.recordedCalls).toHaveLength(0);
  });

  it('2. executes mixed in-process and sandboxed tools (module & script) and enforces observedLogLines evidence gate', async () => {
    const { backend } = createBackend();
    const executeSpy = vi.spyOn(backend, 'execute');
    const inProcessSpy = vi.fn((args: { service: string }) => ({
      service: args.service,
      healthy: false,
    }));

    const checkService = defineTool({
      name: 'check_service',
      description: 'In-process health check',
      inputSchema: z.object({ service: z.string().min(1) }),
      execute: inProcessSpy,
    });

    const readLogsModule = defineSandboxedTool({
      name: 'read_logs_module',
      description: 'Read log lines from module entrypoint',
      inputSchema: z.object({
        file: z.string().min(1),
        startLine: z.number().int().min(1),
        endLine: z.number().int().min(1),
      }),
      sandbox: {
        policy: { timeoutMs: 5000, fsMode: 'readonly_workspace' },
        entrypoint: { kind: 'module', modulePath: SAMPLE_TOOL_MODULE_PATH },
        workspaceFiles: {
          'app.log': [
            '2026-12-03T01:00:01Z INFO boot ok',
            '2026-12-03T01:00:02Z ERROR db_pool exhausted',
            '2026-12-03T01:00:03Z ERROR request timeout',
          ].join('\n'),
        },
      },
    });

    const inspectScript = defineSandboxedTool({
      name: 'inspect_script',
      description: 'Script entrypoint recording observed line',
      inputSchema: z.object({ marker: z.string() }),
      sandbox: {
        policy: { timeoutMs: 5000, fsMode: 'none' },
        entrypoint: {
          kind: 'script',
          code: 'ctx.sandbox.recordObservedLogLines([9]); return { marker: args.marker, pid: process.pid };',
        },
      },
    });

    const audits: SandboxExecutionAuditInput[] = [];
    const model = new ScriptedMockModel([
      {
        finishReason: 'tool_calls',
        toolCalls: [
          { id: 'c_health', name: 'check_service', arguments: { service: 'pay' } },
          { id: 'c_mod', name: 'read_logs_module', arguments: { file: 'app.log', startLine: 2, endLine: 3 } },
          { id: 'c_scr', name: 'inspect_script', arguments: { marker: 'ok' } },
        ],
        usage: usage(120),
      },
      {
        finishReason: 'stop',
        text: JSON.stringify({
          rootCause: '支付服务数据库连接池耗尽导致请求超时',
          evidence: [
            { lineNumber: 2, excerpt: 'ERROR db_pool exhausted' },
            { lineNumber: 9, excerpt: 'script marker confirmed' },
          ],
        }),
        usage: usage(100),
      },
    ]);

    const outcome = await runAgentLoop({
      runId: 'run_mixed_tools',
      model,
      tools: [checkService, readLogsModule, inspectScript],
      userPrompt: '排查支付服务故障',
      budget: { maxSteps: 4, maxTotalTokens: 2000, maxRepeatedToolCalls: 2 },
      sandboxBackend: backend,
      onSandboxExecution: input => {
        audits.push(input);
      },
    });

    expect(outcome.status).toBe('completed');
    if (outcome.status !== 'completed') return;
    expect(inProcessSpy).toHaveBeenCalledTimes(1);
    expect(executeSpy).toHaveBeenCalledTimes(2);
    expect(outcome.observedLogLines).toEqual([2, 3, 9]);
    expect(outcome.report.evidence).toHaveLength(2);
    expect(audits).toHaveLength(2);
    expect(audits.map(a => a.toolName)).toEqual(['read_logs_module', 'inspect_script']);
    expect(audits.every(a => a.telemetry.status === 'success')).toBe(true);
  });

  it('3. filters invalid observedLogLines from custom backend and skips sandbox on invalid Zod arguments', async () => {
    const customExecute = vi.fn(
      async (req: SandboxExecutionRequest): Promise<SandboxExecutionResult> => ({
        outcome: { status: 'success', data: { received: req.args } },
        observedLogLines: [0, -3, 2.5, Number.NaN, 4, 4, 8],
        telemetry: {
          backend: 'mock-sandbox',
          status: 'success',
          startedAt: new Date().toISOString(),
          finishedAt: new Date().toISOString(),
          durationMs: 5,
          exitCode: 0,
          signal: null,
          killedProcessTree: false,
          outputBytes: 32,
          policy: {
            timeoutMs: req.spec.policy.timeoutMs,
            maxMemoryMb: 128,
            maxOutputBytes: 262_144,
            envAllowlistCount: 0,
            fsMode: 'none',
            allowChildProcess: false,
          },
        },
      }),
    );

    const mockBackend: ToolSandboxBackend = {
      name: 'mock-sandbox',
      execute: customExecute,
    };

    const strictTool = defineSandboxedTool({
      name: 'strict_reader',
      description: 'Requires positive integer line',
      inputSchema: z.object({ line: z.number().int().min(1) }),
      sandbox: {
        policy: { timeoutMs: 2000, fsMode: 'none' },
        entrypoint: { kind: 'script', code: 'return args;' },
      },
    });

    const events: LoopProgressEvent[] = [];
    const model = new ScriptedMockModel([
      {
        finishReason: 'tool_calls',
        toolCalls: [{ id: 'c_bad', name: 'strict_reader', arguments: { line: 'not-a-number' } }],
        usage: usage(60),
      },
      {
        finishReason: 'tool_calls',
        toolCalls: [{ id: 'c_good', name: 'strict_reader', arguments: { line: 4 } }],
        usage: usage(60),
      },
      {
        finishReason: 'stop',
        text: JSON.stringify({
          rootCause: '验证成功',
          evidence: [{ lineNumber: 4, excerpt: 'valid line' }],
        }),
        usage: usage(60),
      },
    ]);

    const outcome = await runAgentLoop({
      runId: 'run_invalid_args',
      model,
      tools: [strictTool],
      userPrompt: '读取日志',
      budget: { maxSteps: 4, maxTotalTokens: 1000, maxRepeatedToolCalls: 2 },
      sandboxBackend: mockBackend,
      onEvent: e => {
        events.push(e);
      },
    });

    expect(outcome.status).toBe('completed');
    expect(customExecute).toHaveBeenCalledTimes(1);
    expect(customExecute.mock.calls[0]![0].toolCallId).toBe('c_good');
    expect(events.filter(e => e.type === 'tool_sandbox_started')).toHaveLength(1);
    expect(outcome.observedLogLines).toEqual([4, 8]);

    const step2Messages = model.recordedCalls[1]!.messages;
    const badToolMsg = step2Messages.find(m => m.role === 'tool' && m.toolCallId === 'c_bad');
    expect(badToolMsg && badToolMsg.role === 'tool' && JSON.parse(badToolMsg.content)).toMatchObject({
      ok: false,
      code: 'INVALID_ARGUMENTS',
      retryable: true,
    });
  });

  it('4. feeds all 4 sandbox error codes back deterministically (retryable=false) and emits events/audits in exact order', async () => {
    const { backend } = createBackend();

    const timeoutTool = defineSandboxedTool({
      name: 'spin_timeout',
      description: 'Infinite loop tool',
      inputSchema: z.object({}),
      sandbox: {
        policy: { timeoutMs: 250, fsMode: 'none' },
        entrypoint: {
          kind: 'module',
          modulePath: SAMPLE_TOOL_MODULE_PATH,
          exportName: 'spinForever',
        },
      },
    });

    const violationTool = defineSandboxedTool({
      name: 'escape_fs',
      description: 'Attempts path traversal',
      inputSchema: z.object({}),
      sandbox: {
        policy: { timeoutMs: 3000, fsMode: 'readonly_workspace' },
        entrypoint: {
          kind: 'script',
          code: 'return ctx.sandbox.readFile("../outside.txt");',
        },
      },
    });

    const outputLimitTool = defineSandboxedTool({
      name: 'noisy_output',
      description: 'Exceeds maxOutputBytes',
      inputSchema: z.object({}),
      sandbox: {
        policy: { timeoutMs: 3000, maxOutputBytes: 512, fsMode: 'none' },
        entrypoint: {
          kind: 'script',
          code: 'process.stdout.write("A".repeat(4096)); return { done: true };',
        },
      },
    });

    const killedTool = defineSandboxedTool({
      name: 'crash_exit',
      description: 'Exits abnormally without IPC result',
      inputSchema: z.object({}),
      sandbox: {
        policy: { timeoutMs: 3000, fsMode: 'none' },
        entrypoint: {
          kind: 'script',
          code: 'process.exit(2);',
        },
      },
    });

    const timeline: string[] = [];
    const events: LoopProgressEvent[] = [];
    const audits: SandboxExecutionAuditInput[] = [];

    const model = new ScriptedMockModel([
      {
        finishReason: 'tool_calls',
        toolCalls: [
          { id: 'c_timeout', name: 'spin_timeout', arguments: {} },
          { id: 'c_violation', name: 'escape_fs', arguments: {} },
          { id: 'c_output', name: 'noisy_output', arguments: {} },
          { id: 'c_killed', name: 'crash_exit', arguments: {} },
        ],
        usage: usage(150),
      },
      {
        finishReason: 'stop',
        text: JSON.stringify({
          rootCause: '4 个沙箱工具均触发安全护栏',
          evidence: [],
          missingEvidenceReason: '所有诊断工具因超时、越界、输出超限或异常退出未返回日志证据',
        }),
        usage: usage(100),
      },
    ]);

    const outcome = await runAgentLoop({
      runId: 'run_four_errors',
      model,
      tools: [timeoutTool, violationTool, outputLimitTool, killedTool],
      userPrompt: '测试四类沙箱错误',
      budget: { maxSteps: 3, maxTotalTokens: 2000, maxRepeatedToolCalls: 1 },
      sandboxBackend: backend,
      onEvent: e => {
        events.push(e);
        if ('toolCallId' in e) {
          timeline.push(`${e.toolCallId}:event:${e.type}`);
        }
      },
      onSandboxExecution: input => {
        audits.push(input);
        timeline.push(`${input.toolCallId}:audit:${input.telemetry.status}`);
      },
    });

    expect(outcome.status).toBe('completed');
    expect(audits.map(a => ({ id: a.toolCallId, status: a.telemetry.status, code: a.telemetry.errorCode }))).toEqual([
      { id: 'c_timeout', status: 'timeout', code: 'TOOL_TIMEOUT' },
      { id: 'c_violation', status: 'policy_violation', code: 'SANDBOX_POLICY_VIOLATION' },
      { id: 'c_output', status: 'output_limit', code: 'SANDBOX_OUTPUT_LIMIT' },
      { id: 'c_killed', status: 'killed', code: 'SANDBOX_KILLED' },
    ]);

    expect(timeline.filter(x => x.startsWith('c_timeout:'))).toEqual([
      'c_timeout:event:tool_started',
      'c_timeout:event:tool_sandbox_started',
      'c_timeout:event:tool_sandbox_killed',
      'c_timeout:event:tool_sandbox_finished',
      'c_timeout:audit:timeout',
      'c_timeout:event:tool_finished',
    ]);
    expect(timeline.filter(x => x.startsWith('c_violation:'))).toEqual([
      'c_violation:event:tool_started',
      'c_violation:event:tool_sandbox_started',
      'c_violation:event:tool_sandbox_violation',
      'c_violation:event:tool_sandbox_finished',
      'c_violation:audit:policy_violation',
      'c_violation:event:tool_finished',
    ]);
    expect(timeline.filter(x => x.startsWith('c_output:'))).toEqual([
      'c_output:event:tool_started',
      'c_output:event:tool_sandbox_started',
      'c_output:event:tool_sandbox_killed',
      'c_output:event:tool_sandbox_finished',
      'c_output:audit:output_limit',
      'c_output:event:tool_finished',
    ]);
    expect(timeline.filter(x => x.startsWith('c_killed:'))).toEqual([
      'c_killed:event:tool_started',
      'c_killed:event:tool_sandbox_started',
      'c_killed:event:tool_sandbox_finished',
      'c_killed:audit:killed',
      'c_killed:event:tool_finished',
    ]);

    const step2Msgs = model.recordedCalls[1]!.messages;
    const parseToolMsg = (id: string) => {
      const msg = step2Msgs.find(m => m.role === 'tool' && m.toolCallId === id);
      expect(msg).toBeDefined();
      return msg && msg.role === 'tool' ? JSON.parse(msg.content) : null;
    };

    expect(parseToolMsg('c_timeout')).toMatchObject({
      ok: false,
      code: 'TOOL_TIMEOUT',
      retryable: false,
    });
    expect(parseToolMsg('c_violation')).toMatchObject({
      ok: false,
      code: 'SANDBOX_POLICY_VIOLATION',
      retryable: false,
    });
    expect(parseToolMsg('c_output')).toMatchObject({
      ok: false,
      code: 'SANDBOX_OUTPUT_LIMIT',
      retryable: false,
    });
    expect(parseToolMsg('c_killed')).toMatchObject({
      ok: false,
      code: 'SANDBOX_KILLED',
      retryable: false,
    });

    const violationEvent = events.find(e => e.type === 'tool_sandbox_violation');
    expect(violationEvent).toMatchObject({
      type: 'tool_sandbox_violation',
      toolCallId: 'c_violation',
      violation: 'PATH_TRAVERSAL',
    });
  });

  it('5. returns stopped(aborted) when sandbox execution is aborted via AbortSignal', async () => {
    const { backend, baseDir } = createBackend();
    const abortController = new AbortController();

    const spinTool = defineSandboxedTool({
      name: 'spin_abortable',
      description: 'Non-cooperative loop killed by abortSignal',
      inputSchema: z.object({}),
      sandbox: {
        policy: { timeoutMs: 10_000, fsMode: 'readwrite_workspace' },
        entrypoint: {
          kind: 'script',
          code: 'ctx.sandbox.writeFile("ready.pid", String(process.pid)); while (true) {}',
        },
      },
    });

    const timeline: string[] = [];
    const audits: SandboxExecutionAuditInput[] = [];
    const model = new ScriptedMockModel([
      {
        finishReason: 'tool_calls',
        toolCalls: [{ id: 'c_abort', name: 'spin_abortable', arguments: {} }],
        usage: usage(80),
      },
    ]);

    const outcomePromise = runAgentLoop({
      runId: 'run_sandbox_abort',
      model,
      tools: [spinTool],
      userPrompt: '执行可中止沙箱任务',
      budget: { maxSteps: 3, maxTotalTokens: 1000, maxRepeatedToolCalls: 1 },
      abortSignal: abortController.signal,
      sandboxBackend: backend,
      onEvent: e => {
        if ('toolCallId' in e) {
          timeline.push(`event:${e.type}`);
        }
      },
      onSandboxExecution: input => {
        audits.push(input);
        timeline.push(`audit:${input.telemetry.status}`);
      },
    });

    const childPid = Number(await waitForWorkspaceMarker(baseDir, 'ready.pid'));
    expect(Number.isInteger(childPid) && childPid > 0).toBe(true);
    abortController.abort(new Error('user_cancelled'));

    const outcome = await outcomePromise;

    expect(outcome.status).toBe('stopped');
    if (outcome.status !== 'stopped') return;
    expect(outcome.stopReason).toBe('aborted');
    expect(audits).toHaveLength(1);
    expect(audits[0]!.telemetry.status).toBe('aborted');
    expect(audits[0]!.telemetry.killedProcessTree).toBe(true);
    expect(audits[0]!.telemetry.killReason).toBe('aborted');
    expect(timeline).toEqual([
      'event:tool_started',
      'event:tool_sandbox_started',
      'event:tool_sandbox_killed',
      'event:tool_sandbox_finished',
      'audit:aborted',
      'event:tool_finished',
    ]);
  });

  it('6. HITL + sandbox composition: 0 launches before approval & after rejection, exactly 1 launch after approval', async () => {
    const { backend } = createBackend();
    const executeSpy = vi.spyOn(backend, 'execute');
    const recorder = new InMemoryCheckpointRecorder();

    const gatedSandboxTool = defineSandboxedTool({
      name: 'gated_sandbox_reader',
      description: 'Sandboxed tool requiring human approval',
      inputSchema: z.object({ file: z.string().min(1) }),
      requiresApproval: true,
      sandbox: {
        policy: { timeoutMs: 5000, fsMode: 'readonly_workspace' },
        entrypoint: { kind: 'module', modulePath: SAMPLE_TOOL_MODULE_PATH },
        workspaceFiles: {
          'prod.log': [
            '2026-12-03T02:00:01Z INFO healthy',
            '2026-12-03T02:00:02Z ERROR redis OOM',
          ].join('\n'),
        },
      },
    });

    const eventsBeforeApproval: LoopProgressEvent[] = [];
    const model1 = new ScriptedMockModel([
      {
        finishReason: 'tool_calls',
        toolCalls: [{ id: 'c_gated', name: 'gated_sandbox_reader', arguments: { file: 'prod.log' } }],
        usage: usage(100),
      },
    ]);

    const suspendedOutcome = await runAgentLoop({
      runId: 'run_hitl_sandbox',
      model: model1,
      tools: [gatedSandboxTool],
      userPrompt: '审批后读取生产日志',
      budget: { maxSteps: 4, maxTotalTokens: 2000, maxRepeatedToolCalls: 1 },
      sandboxBackend: backend,
      onEvent: e => {
        eventsBeforeApproval.push(e);
      },
      onCheckpoint: recorder.record,
    });

    expect(suspendedOutcome.status).toBe('suspended');
    expect(executeSpy).toHaveBeenCalledTimes(0);
    expect(eventsBeforeApproval.some(e => e.type === 'tool_sandbox_started')).toBe(false);

    // 分支 A：拒绝审批 -> 仍严格为 0 次启动沙箱
    const modelRejected = new ScriptedMockModel([
      {
        finishReason: 'stop',
        text: JSON.stringify({
          rootCause: '人工拒绝读取生产日志',
          evidence: [],
          missingEvidenceReason: '审批被拒绝，无法读取生产日志',
        }),
        usage: usage(80),
      },
    ]);

    const rejectedOutcome = await runAgentLoop({
      runId: 'run_hitl_sandbox',
      model: modelRejected,
      tools: [gatedSandboxTool],
      userPrompt: '审批后读取生产日志',
      budget: { maxSteps: 4, maxTotalTokens: 2000, maxRepeatedToolCalls: 1 },
      initialState: {
        ...recorder.toInitialState(),
        approvalResolution: {
          approvalId: 'apr_reject',
          toolCallId: 'c_gated',
          decision: 'rejected',
          decidedBy: 'sec-ops',
          comment: 'not allowed',
        },
      },
      sandboxBackend: backend,
    });

    expect(rejectedOutcome.status).toBe('completed');
    expect(executeSpy).toHaveBeenCalledTimes(0);

    // 分支 B：批准审批 -> 精确执行 1 次沙箱并闭环
    const auditsApproved: SandboxExecutionAuditInput[] = [];
    const modelApproved = new ScriptedMockModel([
      {
        finishReason: 'stop',
        text: JSON.stringify({
          rootCause: 'Redis 内存耗尽',
          evidence: [{ lineNumber: 2, excerpt: 'ERROR redis OOM' }],
        }),
        usage: usage(90),
      },
    ]);

    const approvedOutcome = await runAgentLoop({
      runId: 'run_hitl_sandbox',
      model: modelApproved,
      tools: [gatedSandboxTool],
      userPrompt: '审批后读取生产日志',
      budget: { maxSteps: 4, maxTotalTokens: 2000, maxRepeatedToolCalls: 1 },
      initialState: {
        ...recorder.toInitialState(),
        approvalResolution: {
          approvalId: 'apr_approve',
          toolCallId: 'c_gated',
          decision: 'approved',
          decidedBy: 'oncall-lead',
        },
      },
      sandboxBackend: backend,
      onSandboxExecution: input => {
        auditsApproved.push(input);
      },
    });

    expect(approvedOutcome.status).toBe('completed');
    if (approvedOutcome.status !== 'completed') return;
    expect(executeSpy).toHaveBeenCalledTimes(1);
    expect(approvedOutcome.observedLogLines).toEqual([1, 2]);
    expect(auditsApproved).toHaveLength(1);
    expect(auditsApproved[0]!.telemetry.status).toBe('success');
  });
});
