import { spawn } from 'node:child_process';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const scriptDir = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(scriptDir, '..');
const viteNodeEntry = path.join(repoRoot, 'node_modules', 'vite-node', 'vite-node.mjs');
const mainTs = path.join(repoRoot, 'apps', 'api', 'src', 'main.ts');

const STARTUP_TIMEOUT_MS = 15_000;
const SHUTDOWN_TIMEOUT_MS = 10_000;

function waitForListeningUrl(child, stdoutChunks, stderrChunks) {
  return new Promise((resolve, reject) => {
    let stdoutBuf = '';
    const onStdout = chunk => {
      const text = chunk.toString();
      stdoutChunks.push(text);
      stdoutBuf += text;
      const match = /\[agent-infra-api\] listening on (http:\/\/127\.0\.0\.1:(\d+))/.exec(stdoutBuf);
      if (match) {
        cleanup();
        resolve({ baseUrl: match[1], port: Number.parseInt(match[2], 10) });
      }
    };
    const onStderr = chunk => {
      stderrChunks.push(chunk.toString());
    };
    const onExit = (code, signal) => {
      cleanup();
      reject(
        new Error(
          `[smoke-run] Server exited before listening (code=${code}, signal=${signal}). stderr=${stderrChunks.join('')}`,
        ),
      );
    };
    const onError = err => {
      cleanup();
      reject(new Error(`[smoke-run] Failed to launch server: ${err.message}`, { cause: err }));
    };
    const timer = setTimeout(() => {
      cleanup();
      reject(
        new Error(
          `[smoke-run] Timed out (${STARTUP_TIMEOUT_MS}ms) waiting for server startup. stdout=${stdoutBuf} stderr=${stderrChunks.join('')}`,
        ),
      );
    }, STARTUP_TIMEOUT_MS);

    const cleanup = () => {
      clearTimeout(timer);
      child.stdout?.off('data', onStdout);
      child.stderr?.off('data', onStderr);
      child.off('exit', onExit);
      child.off('error', onError);
    };

    child.stdout?.on('data', onStdout);
    child.stderr?.on('data', onStderr);
    child.on('exit', onExit);
    child.on('error', onError);
  });
}

function waitForExit(child, timeoutMs) {
  return new Promise((resolve, reject) => {
    if (child.exitCode !== null || child.signalCode !== null) {
      resolve({ code: child.exitCode, signal: child.signalCode });
      return;
    }
    const timer = setTimeout(() => {
      child.off('exit', onExit);
      reject(new Error(`[smoke-run] Timed out (${timeoutMs}ms) waiting for graceful exit`));
    }, timeoutMs);
    const onExit = (code, signal) => {
      clearTimeout(timer);
      resolve({ code, signal });
    };
    child.once('exit', onExit);
  });
}

async function consumeSseUntilCompleted(url) {
  const res = await fetch(url);
  if (res.status !== 200) {
    throw new Error(`[smoke-run] SSE request failed with HTTP ${res.status}`);
  }
  const contentType = res.headers.get('content-type') ?? '';
  if (!contentType.includes('text/event-stream')) {
    throw new Error(`[smoke-run] Unexpected SSE content-type: ${contentType}`);
  }

  const reader = res.body.getReader();
  const decoder = new TextDecoder();
  let buffer = '';
  const events = [];

  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });

      let sepIndex = buffer.indexOf('\n\n');
      while (sepIndex !== -1) {
        const block = buffer.slice(0, sepIndex);
        buffer = buffer.slice(sepIndex + 2);
        const lines = block.split(/\r?\n/).filter(line => line.length > 0 && !line.startsWith(':'));
        let eventName = '';
        for (const line of lines) {
          if (line.startsWith('event:')) {
            eventName = line.slice(6).trim();
          }
        }
        if (eventName) {
          events.push(eventName);
        }
        sepIndex = buffer.indexOf('\n\n');
      }
    }
  } finally {
    reader.releaseLock();
  }

  return events;
}

async function main() {
  const stdoutChunks = [];
  const stderrChunks = [];

  console.log('[smoke-run] Starting app in single/in-memory mode with PORT=0...');
  const child = spawn(process.execPath, [viteNodeEntry, '--script', mainTs], {
    cwd: repoRoot,
    stdio: ['ignore', 'pipe', 'pipe', 'ipc'],
    env: {
      ...process.env,
      MODE: 'single',
      PORT: '0',
      HOST: '127.0.0.1',
      DEMO_STEP_DELAY_MS: '10',
      DATABASE_URL: '',
    },
  });

  try {
    const { baseUrl, port } = await waitForListeningUrl(child, stdoutChunks, stderrChunks);
    console.log(`[smoke-run] Server listening on dynamic port ${port} (${baseUrl})`);

    const submitRes = await fetch(`${baseUrl}/runs`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ userPrompt: 'Smoke run diagnostic check' }),
    });
    if (submitRes.status !== 202) {
      throw new Error(`[smoke-run] POST /runs returned ${submitRes.status}, expected 202`);
    }
    const submitted = await submitRes.json();
    if (!submitted || typeof submitted.runId !== 'string' || submitted.runId.length === 0) {
      throw new Error(`[smoke-run] POST /runs missing runId: ${JSON.stringify(submitted)}`);
    }
    const { runId } = submitted;
    console.log(`[smoke-run] POST /runs -> 202 Accepted (runId=${runId})`);

    const events = await consumeSseUntilCompleted(`${baseUrl}/runs/${encodeURIComponent(runId)}/events`);
    if (events[events.length - 1] !== 'run.completed') {
      throw new Error(
        `[smoke-run] SSE stream ended with "${events[events.length - 1] ?? 'none'}", expected "run.completed". Events=${events.join(',')}`,
      );
    }
    console.log(`[smoke-run] SSE stream completed (${events.length} events: ${events.join(' -> ')})`);

    const getRes = await fetch(`${baseUrl}/runs/${encodeURIComponent(runId)}`);
    if (getRes.status !== 200) {
      throw new Error(`[smoke-run] GET /runs/${runId} returned ${getRes.status}, expected 200`);
    }
    const finalRun = await getRes.json();
    if (finalRun.status !== 'completed') {
      throw new Error(`[smoke-run] Expected final status "completed", got "${finalRun.status}"`);
    }
    const evidenceCount = Array.isArray(finalRun.report?.evidence) ? finalRun.report.evidence.length : 0;
    if (evidenceCount <= 0) {
      throw new Error(`[smoke-run] Expected non-empty report.evidence, got ${JSON.stringify(finalRun.report)}`);
    }
    console.log(`[smoke-run] GET /runs/${runId} -> status=completed, evidenceCount=${evidenceCount}`);

    console.log('[smoke-run] Requesting graceful shutdown...');
    if (process.platform === 'win32') {
      child.send('shutdown');
    } else {
      child.kill('SIGTERM');
    }
    const exit = await waitForExit(child, SHUTDOWN_TIMEOUT_MS);
    if (exit.code !== 0 || exit.signal !== null) {
      throw new Error(
        `[smoke-run] Expected graceful exit code=0/signal=null, got code=${exit.code}/signal=${exit.signal}. stderr=${stderrChunks.join('')}`,
      );
    }
    console.log('[smoke-run] Server exited cleanly with code 0.');
  } finally {
    if (child.exitCode === null && child.signalCode === null) {
      child.kill('SIGKILL');
      await waitForExit(child, 3_000).catch(() => {});
    }
  }
}

main().catch(err => {
  console.error(err instanceof Error ? err.message : String(err));
  process.exitCode = 1;
});
