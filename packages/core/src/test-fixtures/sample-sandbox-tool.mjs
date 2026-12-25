const DEFAULT_SAMPLE_LOGS = [
  '2026-12-03T01:00:01Z INFO service=pay boot ok',
  '2026-12-03T01:00:02Z WARN service=pay db_pool active=48/50',
  '2026-12-03T01:00:03Z ERROR service=pay db_pool exhausted (active=50/50)',
  '2026-12-03T01:00:04Z ERROR service=pay POST /pay -> 500 timeout',
];

/** 默认导出：读取工作区或内置诊断日志并登记 observedLogLines */
export default async function readLogs(args, ctx) {
  const file = typeof args?.file === 'string' && args.file.length > 0 ? args.file : 'sample.log';
  const rawLines =
    typeof args?.file === 'string' && args.file.length > 0
      ? ctx.sandbox.readFile(args.file).split(/\r?\n/)
      : DEFAULT_SAMPLE_LOGS;

  const startLine = Number.isInteger(args?.startLine) && args.startLine >= 1 ? args.startLine : 1;
  const endLine =
    Number.isInteger(args?.endLine) && args.endLine >= startLine ? args.endLine : rawLines.length;

  const lines = rawLines.slice(startLine - 1, endLine).map((content, idx) => ({
    lineNumber: startLine + idx,
    content,
  }));

  ctx.sandbox.recordObservedLogLines(lines.map(item => item.lineNumber));

  return {
    file,
    lines,
    pid: process.pid,
    runId: ctx.runId,
    toolCallId: ctx.toolCallId,
  };
}

/** 具名导出：返回沙箱运行时上下文与 Node execArgv 供测试断言 */
export async function inspectRuntime(args, ctx) {
  return {
    args,
    runId: ctx.runId,
    step: ctx.step,
    toolCallId: ctx.toolCallId,
    toolName: ctx.toolName,
    pid: process.pid,
    execArgv: [...process.execArgv],
    workspaceDir: ctx.sandbox.workspaceDir,
    fsMode: ctx.sandbox.fsMode,
    files: ctx.sandbox.listFiles(),
  };
}

/** 具名导出：非合作同步 CPU 死循环，用于超时与取消强杀测试 */
export async function spinForever() {
  while (true) {
    // 同步占用 CPU 以验证宿主机事件循环不被阻塞
  }
}
