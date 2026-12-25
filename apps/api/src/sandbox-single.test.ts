import fs from 'node:fs';
import type { Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import path from 'node:path';
import { afterEach, describe, expect, it } from 'vitest';
import { z } from 'zod';
import {
  defineSandboxedTool,
  ProcessSandboxBackend,
  type LanguageModel,
  type Message,
  type ToolDefinition,
} from '@agent-infra/core';
import type { ApprovalRecord } from './approvals.js';
import { RunManager } from './run-manager.js';
import { InMemoryRunStore, type RunEvent, type RunRecord } from './run-store.js';
import { InMemorySandboxAuditStore, type SandboxExecutionRecord } from './sandbox-audit.js';
import { createRunServer } from './server.js';

interface ParsedSseFrame {
  id: number;
  event: string;
  data: RunEvent;
}

const TEST_TMP_ROOT = path.join(process.cwd(), '.sandbox-tmp');

async function startServer(server: Server): Promise<string> {
  await new Promise<void>(resolve => {
    server.listen(0, '127.0.0.1', () => resolve());
  });
  const addr = server.address() as AddressInfo;
  return `http://127.0.0.1:${addr.port}`;
}

async function stopServer(server: Server): Promise<void> {
  await new Promise<void>(resolve => {
    server.close(() => resolve());
  });
}

function parseSseBlock(block: string): ParsedSseFrame | null {
  const lines = block.split('\n').filter(line => line.length > 0 && !line.startsWith(':'));
  if (lines.length === 0) return null;

  let id = 0;
  let event = '';
  let dataRaw = '';
  for (const line of lines) {
    if (line.startsWith('id:')) {
      id = Number.parseInt(line.slice(3).trim(), 10);
    } else if (line.startsWith('event:')) {
      event = line.slice(6).trim();
    } else if (line.startsWith('data:')) {
      dataRaw += line.slice(5).trim();
    }
  }
  if (!dataRaw) return null;
  return { id, event, data: JSON.parse(dataRaw) as RunEvent };
}

async function openSseCollector(url: string) {
  const controller = new AbortController();
  const res = await fetch(url, { signal: controller.signal });
  expect(res.status).toBe(200);
  expect(res.headers.get('content-type')).toContain('text/event-stream');

  const reader = res.body!.getReader();
  const decoder = new TextDecoder();
  const frames: ParsedSseFrame[] = [];

  const pump = (async () => {
    let buffer = '';
    try {
      while (true) {
        const { value, done } = await reader.read();
        if (done) break;
        buffer += decoder.decode(value, { stream: true });

        let sepIndex = buffer.indexOf('\n\n');
        while (sepIndex !== -1) {
          const rawBlock = buffer.slice(0, sepIndex);
          buffer = buffer.slice(sepIndex + 2);
          const frame = parseSseBlock(rawBlock);
          if (frame) {
            frames.push(frame);
          }
          sepIndex = buffer.indexOf('\n\n');
        }
      }
    } catch (err) {
      if (!(err instanceof Error && err.name === 'AbortError')) {
        throw err;
      }
    } finally {
      reader.releaseLock();
    }
    return frames;
  })();

  return {
    frames,
    pump,
    abort: () => controller.abort(),
  };
}

function isProcessAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    return (err as NodeJS.ErrnoException)?.code === 'EPERM';
  }
}

async function waitForCondition(
  predicate: () => boolean | Promise<boolean>,
  timeoutMs = 10_000,
  intervalMs = 20,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise(resolve => setTimeout(resolve, intervalMs));
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for condition`);
}

async function waitForProcessExit(pid: number, timeoutMs = 8_000): Promise<void> {
  await waitForCondition(() => !isProcessAlive(pid), timeoutMs, 20);
}

async function waitForReadyPidFile(baseDir: string, fileName: string, timeoutMs = 10_000): Promise<number> {
  let parsedPid = 0;
  await waitForCondition(() => {
    if (!fs.existsSync(baseDir)) return false;
    for (const entry of fs.readdirSync(baseDir, { withFileTypes: true })) {
      if (!entry.isDirectory()) continue;
      const target = path.join(baseDir, entry.name, fileName);
      if (!fs.existsSync(target)) continue;
      try {
        const raw = fs.readFileSync(target, 'utf8').trim();
        const pid = Number(raw);
        if (Number.isInteger(pid) && pid > 0) {
          parsedPid = pid;
          return true;
        }
      } catch {
        // Workspace may still be initializing
      }
    }
    return false;
  }, timeoutMs, 20);
  return parsedPid;
}

describe('Module 6 AC-4: Single-node RunManager + Sandbox + SSE + Cancel + HITL', () => {
  const activeServers: Server[] = [];
  const activeBackends: ProcessSandboxBackend[] = [];
  const tempBaseDirs: string[] = [];

  function createIsolatedBackend(hostEnv?: NodeJS.ProcessEnv): {
    backend: ProcessSandboxBackend;
    baseDir: string;
  } {
    fs.mkdirSync(TEST_TMP_ROOT, { recursive: true });
    const baseDir = fs.mkdtempSync(path.join(TEST_TMP_ROOT, 'single-ac4-'));
    tempBaseDirs.push(baseDir);
    const backend = new ProcessSandboxBackend({
      workspaceBaseDir: baseDir,
      hostEnv: hostEnv ?? {
        ...process.env,
        HOST_SUPER_SECRET: 'HOST_SUPER_SECRET_VALUE',
      },
    });
    activeBackends.push(backend);
    return { backend, baseDir };
  }

  afterEach(async () => {
    while (activeServers.length > 0) {
      await stopServer(activeServers.pop()!);
    }
    while (activeBackends.length > 0) {
      await activeBackends.pop()!.dispose();
    }
    while (tempBaseDirs.length > 0) {
      fs.rmSync(tempBaseDirs.pop()!, { recursive: true, force: true });
    }
  });

  it(
    'streams sandbox lifecycle SSE events across success, policy violation, timeout, and output limit with redacted audit records',
    async () => {
      const { backend, baseDir } = createIsolatedBackend();
      const store = new InMemoryRunStore();
      const sandboxAuditStore = new InMemorySandboxAuditStore();
      const seenMessagesOnTurn2: Message[] = [];

      const tools: ToolDefinition[] = [
        defineSandboxedTool({
          name: 'read_logs_sandbox',
          description: 'Read diagnostic logs inside sandbox',
          inputSchema: z.object({
            file: z.string().min(1),
            secretToken: z.string().min(1),
          }),
          sandbox: {
            policy: { timeoutMs: 5_000, fsMode: 'readonly_workspace' },
            workspaceFiles: {
              'service.log': '1 INFO startup ok\n2 ERROR connection pool exhausted\n3 INFO retry',
            },
            entrypoint: {
              kind: 'script',
              code: `
                console.log('SECRET_STDOUT_LEAK_TOKEN');
                const content = ctx.sandbox.readFile(args.file);
                ctx.sandbox.recordObservedLogLines([2]);
                return { matchedLine: content.split('\\n')[1], envLeaked: process.env.HOST_SUPER_SECRET ?? null };
              `,
            },
          },
        }),
        defineSandboxedTool({
          name: 'escape_workspace_sandbox',
          description: 'Attempt workspace escape',
          inputSchema: z.object({ path: z.string().min(1) }),
          sandbox: {
            policy: { timeoutMs: 5_000, fsMode: 'readonly_workspace' },
            entrypoint: {
              kind: 'script',
              code: `
                return ctx.sandbox.readFile(args.path);
              `,
            },
          },
        }),
        defineSandboxedTool({
          name: 'timeout_spin_sandbox',
          description: 'Non-cooperative CPU spin hitting timeoutMs',
          inputSchema: z.object({}),
          sandbox: {
            policy: { timeoutMs: 250 },
            entrypoint: {
              kind: 'script',
              code: `while (true) {}`,
            },
          },
        }),
        defineSandboxedTool({
          name: 'output_flood_sandbox',
          description: 'Floods stdout beyond maxOutputBytes',
          inputSchema: z.object({}),
          sandbox: {
            policy: { timeoutMs: 5_000, maxOutputBytes: 512 },
            entrypoint: {
              kind: 'script',
              code: `
                console.log('X'.repeat(4096));
                await new Promise(resolve => setTimeout(resolve, 2000));
                return { ok: true };
              `,
            },
          },
        }),
      ];

      let turn = 0;
      const model: LanguageModel = {
        generate: async ({ messages }) => {
          turn += 1;
          if (turn === 1) {
            return {
              finishReason: 'tool_calls',
              toolCalls: [
                {
                  id: 'tc_ok',
                  name: 'read_logs_sandbox',
                  arguments: { file: 'service.log', secretToken: 'ARG_SECRET_999' },
                },
                {
                  id: 'tc_violation',
                  name: 'escape_workspace_sandbox',
                  arguments: { path: '../outside.txt' },
                },
                {
                  id: 'tc_timeout',
                  name: 'timeout_spin_sandbox',
                  arguments: {},
                },
                {
                  id: 'tc_output',
                  name: 'output_flood_sandbox',
                  arguments: {},
                },
              ],
              usage: { inputTokens: 120, outputTokens: 60, totalTokens: 180 },
            };
          }
          seenMessagesOnTurn2.push(...messages);
          return {
            finishReason: 'stop',
            text: JSON.stringify({
              rootCause: 'Connection pool exhausted in service.log',
              evidence: [{ lineNumber: 2, excerpt: '2 ERROR connection pool exhausted' }],
            }),
            usage: { inputTokens: 200, outputTokens: 50, totalTokens: 250 },
          };
        },
      };

      const manager = new RunManager({
        store,
        createModel: () => model,
        createTools: () => tools,
        sandboxBackend: backend,
        sandboxAuditStore,
      });
      const server = createRunServer({ store, manager, sandboxAuditStore });
      activeServers.push(server);
      const baseUrl = await startServer(server);

      const createRes = await fetch(`${baseUrl}/runs`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ userPrompt: 'Diagnose service.log in sandbox' }),
      });
      expect(createRes.status).toBe(202);
      const { runId } = (await createRes.json()) as { runId: string };

      const sse = await openSseCollector(`${baseUrl}/runs/${encodeURIComponent(runId)}/events`);
      const frames = await sse.pump;
      await manager.waitForRun(runId);

      const eventTypes = frames.map(f => f.event);
      expect(eventTypes).toContain('tool.sandbox_started');
      expect(eventTypes).toContain('tool.sandbox_violation');
      expect(eventTypes).toContain('tool.sandbox_killed');
      expect(eventTypes).toContain('tool.sandbox_finished');
      expect(eventTypes[eventTypes.length - 1]).toBe('run.completed');

      const eventsFor = (toolCallId: string) =>
        frames.filter(f => f.data.payload.toolCallId === toolCallId).map(f => f.event);

      expect(eventsFor('tc_ok')).toEqual([
        'tool.started',
        'tool.sandbox_started',
        'tool.sandbox_finished',
        'tool.finished',
      ]);
      expect(eventsFor('tc_violation')).toEqual([
        'tool.started',
        'tool.sandbox_started',
        'tool.sandbox_violation',
        'tool.sandbox_finished',
        'tool.finished',
      ]);
      expect(eventsFor('tc_timeout')).toEqual([
        'tool.started',
        'tool.sandbox_started',
        'tool.sandbox_killed',
        'tool.sandbox_finished',
        'tool.finished',
      ]);
      expect(eventsFor('tc_output')).toEqual([
        'tool.started',
        'tool.sandbox_started',
        'tool.sandbox_killed',
        'tool.sandbox_finished',
        'tool.finished',
      ]);

      const killedReasons = frames
        .filter(f => f.event === 'tool.sandbox_killed')
        .map(f => ({
          toolCallId: f.data.payload.toolCallId,
          reason: f.data.payload.reason,
          killedProcessTree: f.data.payload.killedProcessTree,
        }));
      expect(killedReasons).toEqual([
        { toolCallId: 'tc_timeout', reason: 'timeout', killedProcessTree: true },
        { toolCallId: 'tc_output', reason: 'output_limit', killedProcessTree: true },
      ]);

      const runRes = await fetch(`${baseUrl}/runs/${encodeURIComponent(runId)}`);
      expect(runRes.status).toBe(200);
      const runRecord = (await runRes.json()) as RunRecord;
      expect(runRecord.status).toBe('completed');
      expect(runRecord.report?.evidence).toEqual([
        { lineNumber: 2, excerpt: '2 ERROR connection pool exhausted' },
      ]);

      const toolMessages = seenMessagesOnTurn2.filter(m => m.role === 'tool');
      expect(toolMessages.map(m => JSON.parse(m.content).code ?? 'OK')).toEqual([
        'OK',
        'SANDBOX_POLICY_VIOLATION',
        'TOOL_TIMEOUT',
        'SANDBOX_OUTPUT_LIMIT',
      ]);

      const auditRes = await fetch(
        `${baseUrl}/runs/${encodeURIComponent(runId)}/sandbox-executions`,
      );
      expect(auditRes.status).toBe(200);
      const auditBody = (await auditRes.json()) as {
        runId: string;
        executions: SandboxExecutionRecord[];
      };
      expect(auditBody.runId).toBe(runId);
      expect(auditBody.executions).toHaveLength(4);
      expect(
        auditBody.executions.map(e => ({
          toolCallId: e.toolCallId,
          status: e.status,
          errorCode: e.errorCode,
          killedProcessTree: e.killedProcessTree,
        })),
      ).toEqual([
        { toolCallId: 'tc_ok', status: 'success', errorCode: undefined, killedProcessTree: false },
        {
          toolCallId: 'tc_violation',
          status: 'policy_violation',
          errorCode: 'SANDBOX_POLICY_VIOLATION',
          killedProcessTree: false,
        },
        {
          toolCallId: 'tc_timeout',
          status: 'timeout',
          errorCode: 'TOOL_TIMEOUT',
          killedProcessTree: true,
        },
        {
          toolCallId: 'tc_output',
          status: 'output_limit',
          errorCode: 'SANDBOX_OUTPUT_LIMIT',
          killedProcessTree: true,
        },
      ]);
      expect(auditBody.executions[1]?.violationDetail).toBeTruthy();

      // Verify zero leakage of raw args, stdout content, or host env values
      const serializedSse = JSON.stringify(frames);
      const serializedAudit = JSON.stringify(auditBody);
      for (const secret of ['ARG_SECRET_999', 'SECRET_STDOUT_LEAK_TOKEN', 'HOST_SUPER_SECRET_VALUE']) {
        expect(serializedSse).not.toContain(secret);
        expect(serializedAudit).not.toContain(secret);
      }

      const notFoundRes = await fetch(`${baseUrl}/runs/run_missing_ac4/sandbox-executions`);
      expect(notFoundRes.status).toBe(404);
      expect(await notFoundRes.json()).toEqual({ error: 'Run "run_missing_ac4" not found' });

      expect(fs.readdirSync(baseDir)).toEqual([]);
    },
    20_000,
  );

  it(
    'physically kills a non-cooperative while(true) sandbox tool via POST /runs/:id/cancel and converges to cancelled',
    async () => {
      const { backend, baseDir } = createIsolatedBackend();
      const store = new InMemoryRunStore();
      const sandboxAuditStore = new InMemorySandboxAuditStore();

      const tools: ToolDefinition[] = [
        defineSandboxedTool({
          name: 'infinite_spin_tool',
          description: 'Non-cooperative synchronous infinite loop',
          inputSchema: z.object({}),
          sandbox: {
            policy: { timeoutMs: 15_000 },
            entrypoint: {
              kind: 'script',
              code: `
                ctx.sandbox.writeFile('ready.pid', String(process.pid));
                while (true) {}
              `,
            },
          },
        }),
      ];

      const model: LanguageModel = {
        generate: async () => ({
          finishReason: 'tool_calls',
          toolCalls: [{ id: 'tc_spin', name: 'infinite_spin_tool', arguments: {} }],
          usage: { inputTokens: 50, outputTokens: 20, totalTokens: 70 },
        }),
      };

      const manager = new RunManager({
        store,
        createModel: () => model,
        createTools: () => tools,
        sandboxBackend: backend,
        sandboxAuditStore,
      });
      const server = createRunServer({ store, manager, sandboxAuditStore });
      activeServers.push(server);
      const baseUrl = await startServer(server);

      const createRes = await fetch(`${baseUrl}/runs`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ userPrompt: 'Run spinning sandbox tool' }),
      });
      expect(createRes.status).toBe(202);
      const { runId } = (await createRes.json()) as { runId: string };

      const sse = await openSseCollector(`${baseUrl}/runs/${encodeURIComponent(runId)}/events`);
      const childPid = await waitForReadyPidFile(baseDir, 'ready.pid');
      expect(isProcessAlive(childPid)).toBe(true);

      const cancelRes = await fetch(`${baseUrl}/runs/${encodeURIComponent(runId)}/cancel`, {
        method: 'POST',
      });
      expect(cancelRes.status).toBe(200);
      const cancelBody = (await cancelRes.json()) as { status: string; changed: boolean };
      expect(cancelBody.status).toBe('cancelling');
      expect(cancelBody.changed).toBe(true);

      const frames = await sse.pump;
      await manager.waitForRun(runId);
      await waitForProcessExit(childPid);
      expect(isProcessAlive(childPid)).toBe(false);

      const killedFrame = frames.find(f => f.event === 'tool.sandbox_killed');
      expect(killedFrame).toBeDefined();
      expect(killedFrame?.data.payload).toMatchObject({
        toolCallId: 'tc_spin',
        toolName: 'infinite_spin_tool',
        reason: 'aborted',
        killedProcessTree: true,
      });

      const finishedFrame = frames.find(f => f.event === 'tool.sandbox_finished');
      expect(finishedFrame?.data.payload).toMatchObject({
        toolCallId: 'tc_spin',
        status: 'aborted',
        killedProcessTree: true,
      });
      expect(frames[frames.length - 1]?.event).toBe('run.cancelled');

      const runRes = await fetch(`${baseUrl}/runs/${encodeURIComponent(runId)}`);
      const runRecord = (await runRes.json()) as RunRecord;
      expect(runRecord.status).toBe('cancelled');
      expect(runRecord.stopReason).toBe('aborted');

      const auditRes = await fetch(
        `${baseUrl}/runs/${encodeURIComponent(runId)}/sandbox-executions`,
      );
      expect(auditRes.status).toBe(200);
      const auditBody = (await auditRes.json()) as {
        runId: string;
        executions: SandboxExecutionRecord[];
      };
      expect(auditBody.executions).toHaveLength(1);
      expect(auditBody.executions[0]).toMatchObject({
        runId,
        toolCallId: 'tc_spin',
        toolName: 'infinite_spin_tool',
        status: 'aborted',
        killedProcessTree: true,
      });

      expect(manager.getActiveControllerCount()).toBe(0);
      expect(fs.readdirSync(baseDir)).toEqual([]);
    },
    20_000,
  );

  it(
    'composes HITL requiresApproval with sandboxed tool: 0 sandbox executions before approval or after rejection, exactly 1 after approval',
    async () => {
      const { backend, baseDir } = createIsolatedBackend();
      const store = new InMemoryRunStore();
      const sandboxAuditStore = new InMemorySandboxAuditStore();

      const createTools = (): ToolDefinition[] => [
        {
          name: 'read_logs',
          description: 'Read diagnostic log lines in-process',
          inputSchema: z.object({ keyword: z.string().min(1) }),
          execute: async (_args, ctx) => {
            ctx.recordObservedLogLines([42]);
            return { lines: [{ lineNumber: 42, text: 'ERROR worker pool saturated' }] };
          },
        },
        defineSandboxedTool({
          name: 'apply_hotfix',
          description: 'Apply risky hotfix inside isolated sandbox',
          inputSchema: z.object({ service: z.string().min(1) }),
          requiresApproval: true,
          sandbox: {
            policy: { timeoutMs: 5_000, fsMode: 'readwrite_workspace' },
            entrypoint: {
              kind: 'script',
              code: `
                ctx.sandbox.writeFile('hotfix.txt', 'applied:' + args.service);
                return { applied: true, detail: ctx.sandbox.readFile('hotfix.txt') };
              `,
            },
          },
        }),
      ];

      const createModel = (): LanguageModel => {
        return {
          generate: async ({ messages }) => {
            const hasToolMsg = messages.some(m => m.role === 'tool');
            if (!hasToolMsg) {
              return {
                finishReason: 'tool_calls',
                toolCalls: [
                  { id: 'tc_read', name: 'read_logs', arguments: { keyword: 'ERROR' } },
                  { id: 'tc_hotfix', name: 'apply_hotfix', arguments: { service: 'billing' } },
                ],
                usage: { inputTokens: 90, outputTokens: 30, totalTokens: 120 },
              };
            }
            const hotfixMsg = messages.find(
              m => m.role === 'tool' && m.toolName === 'apply_hotfix',
            );
            const parsed = hotfixMsg?.content ? JSON.parse(hotfixMsg.content) : {};
            const rootCause =
              parsed.code === 'APPROVAL_REJECTED'
                ? 'Worker pool saturated; hotfix rejected by operator'
                : 'Worker pool saturated; sandbox hotfix applied';
            return {
              finishReason: 'stop',
              text: JSON.stringify({
                rootCause,
                evidence: [{ lineNumber: 42, excerpt: 'ERROR worker pool saturated' }],
              }),
              usage: { inputTokens: 120, outputTokens: 40, totalTokens: 160 },
            };
          },
        };
      };

      const manager = new RunManager({
        store,
        createModel,
        createTools,
        sandboxBackend: backend,
        sandboxAuditStore,
      });
      const server = createRunServer({ store, manager, sandboxAuditStore });
      activeServers.push(server);
      const baseUrl = await startServer(server);

      // Run 1: Rejected -> sandbox must execute 0 times both while pending and after rejection
      const rejCreateRes = await fetch(`${baseUrl}/runs`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ userPrompt: 'Reject hotfix run' }),
      });
      expect(rejCreateRes.status).toBe(202);
      const { runId: rejRunId } = (await rejCreateRes.json()) as { runId: string };

      await waitForCondition(async () => {
        const snap = await store.getRun(rejRunId);
        return snap?.status === 'waiting_approval';
      });

      const rejPendingAudit = (await (
        await fetch(`${baseUrl}/runs/${encodeURIComponent(rejRunId)}/sandbox-executions`)
      ).json()) as { runId: string; executions: SandboxExecutionRecord[] };
      expect(rejPendingAudit.executions).toEqual([]);

      const rejApprovals = (await (
        await fetch(`${baseUrl}/runs/${encodeURIComponent(rejRunId)}/approvals`)
      ).json()) as { approvals: ApprovalRecord[] };
      expect(rejApprovals.approvals).toHaveLength(1);
      const rejApprovalId = rejApprovals.approvals[0]!.approvalId;

      const rejDecisionRes = await fetch(
        `${baseUrl}/approvals/${encodeURIComponent(rejApprovalId)}/decision`,
        {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            decision: 'rejected',
            decidedBy: 'ops-alice',
            comment: 'Hold deployment',
          }),
        },
      );
      expect(rejDecisionRes.status).toBe(200);

      await waitForCondition(async () => {
        const snap = await store.getRun(rejRunId);
        return snap?.status === 'completed';
      });
      await manager.waitForRun(rejRunId);

      const rejFinalRun = (await (
        await fetch(`${baseUrl}/runs/${encodeURIComponent(rejRunId)}`)
      ).json()) as RunRecord;
      expect(rejFinalRun.status).toBe('completed');
      expect(rejFinalRun.report?.rootCause).toContain('rejected');

      const rejFinalAudit = (await (
        await fetch(`${baseUrl}/runs/${encodeURIComponent(rejRunId)}/sandbox-executions`)
      ).json()) as { runId: string; executions: SandboxExecutionRecord[] };
      expect(rejFinalAudit.executions).toEqual([]);

      // Run 2: Approved -> 0 executions while pending, exactly 1 success execution after approval
      const appCreateRes = await fetch(`${baseUrl}/runs`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ userPrompt: 'Approve hotfix run' }),
      });
      expect(appCreateRes.status).toBe(202);
      const { runId: appRunId } = (await appCreateRes.json()) as { runId: string };

      const sse = await openSseCollector(`${baseUrl}/runs/${encodeURIComponent(appRunId)}/events`);

      await waitForCondition(async () => {
        const snap = await store.getRun(appRunId);
        return snap?.status === 'waiting_approval';
      });

      const appPendingAudit = (await (
        await fetch(`${baseUrl}/runs/${encodeURIComponent(appRunId)}/sandbox-executions`)
      ).json()) as { runId: string; executions: SandboxExecutionRecord[] };
      expect(appPendingAudit.executions).toEqual([]);

      const appApprovals = (await (
        await fetch(`${baseUrl}/runs/${encodeURIComponent(appRunId)}/approvals`)
      ).json()) as { approvals: ApprovalRecord[] };
      expect(appApprovals.approvals).toHaveLength(1);
      const appApprovalId = appApprovals.approvals[0]!.approvalId;

      const appDecisionRes = await fetch(
        `${baseUrl}/approvals/${encodeURIComponent(appApprovalId)}/decision`,
        {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            decision: 'approved',
            decidedBy: 'ops-bob',
            comment: 'Proceed in sandbox',
          }),
        },
      );
      expect(appDecisionRes.status).toBe(200);

      const frames = await sse.pump;
      await manager.waitForRun(appRunId);

      const appFinalRun = (await (
        await fetch(`${baseUrl}/runs/${encodeURIComponent(appRunId)}`)
      ).json()) as RunRecord;
      expect(appFinalRun.status).toBe('completed');
      expect(appFinalRun.report?.rootCause).toContain('sandbox hotfix applied');

      const appFinalAudit = (await (
        await fetch(`${baseUrl}/runs/${encodeURIComponent(appRunId)}/sandbox-executions`)
      ).json()) as { runId: string; executions: SandboxExecutionRecord[] };
      expect(appFinalAudit.executions).toHaveLength(1);
      expect(appFinalAudit.executions[0]).toMatchObject({
        runId: appRunId,
        toolCallId: 'tc_hotfix',
        toolName: 'apply_hotfix',
        backend: 'process',
        status: 'success',
        exitCode: 0,
        killedProcessTree: false,
      });

      const appEventTypes = frames.map(f => f.event);
      expect(appEventTypes).toContain('approval.requested');
      expect(appEventTypes).toContain('run.suspended');
      expect(appEventTypes).toContain('approval.decided');
      expect(appEventTypes).toContain('run.resumed');
      expect(appEventTypes.filter(t => t === 'tool.sandbox_started')).toHaveLength(1);
      expect(appEventTypes.filter(t => t === 'tool.sandbox_finished')).toHaveLength(1);
      expect(appEventTypes[appEventTypes.length - 1]).toBe('run.completed');
      expect(fs.readdirSync(baseDir)).toEqual([]);
    },
    20_000,
  );

  it('fails closed in RunManager when a tool declares sandbox without sandboxBackend', async () => {
    const store = new InMemoryRunStore();
    const sandboxAuditStore = new InMemorySandboxAuditStore();

    const tools: ToolDefinition[] = [
      defineSandboxedTool({
        name: 'isolated_tool',
        description: 'Requires sandbox backend',
        inputSchema: z.object({}),
        sandbox: {
          policy: { timeoutMs: 2_000 },
          entrypoint: { kind: 'script', code: 'return { ok: true };' },
        },
      }),
    ];

    const model: LanguageModel = {
      generate: async () => ({
        finishReason: 'stop',
        text: JSON.stringify({ rootCause: 'never reached', evidence: [], missingEvidenceReason: 'n/a' }),
        usage: { inputTokens: 10, outputTokens: 10, totalTokens: 20 },
      }),
    };

    const manager = new RunManager({
      store,
      createModel: () => model,
      createTools: () => tools,
      sandboxAuditStore,
    });
    const server = createRunServer({ store, manager, sandboxAuditStore });
    activeServers.push(server);
    const baseUrl = await startServer(server);

    const createRes = await fetch(`${baseUrl}/runs`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'Fail closed test' }),
    });
    expect(createRes.status).toBe(202);
    const { runId } = (await createRes.json()) as { runId: string };

    await waitForCondition(async () => {
      const snap = await store.getRun(runId);
      return snap?.status === 'failed';
    });
    await manager.waitForRun(runId);

    const runSnap = (await (
      await fetch(`${baseUrl}/runs/${encodeURIComponent(runId)}`)
    ).json()) as RunRecord;
    expect(runSnap.status).toBe('failed');
    expect(runSnap.errorMessage).toBe(
      'Tool "isolated_tool" declares sandbox execution, but no sandboxBackend was provided to runAgentLoop',
    );

    const auditBody = (await (
      await fetch(`${baseUrl}/runs/${encodeURIComponent(runId)}/sandbox-executions`)
    ).json()) as { runId: string; executions: SandboxExecutionRecord[] };
    expect(auditBody.executions).toEqual([]);
  });
});
