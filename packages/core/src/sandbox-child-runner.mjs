import fs from 'node:fs';
import path from 'node:path';
import { pathToFileURL } from 'node:url';

const AsyncFunction = Object.getPrototypeOf(async function () {}).constructor;

function sanitizeSerializable(value) {
  const seen = new WeakSet();
  const walk = current => {
    if (typeof current === 'bigint') return current.toString();
    if (current === null || typeof current !== 'object') return current;
    if (seen.has(current)) return '[Circular]';
    seen.add(current);
    if (Array.isArray(current)) return current.map(walk);
    const out = {};
    for (const [key, val] of Object.entries(current)) {
      if (typeof val === 'function' || typeof val === 'symbol') continue;
      out[key] = walk(val);
    }
    return out;
  };
  return walk(value);
}

function resolveWorkspacePath(workspaceDir, relPath, allowRoot) {
  if (typeof relPath !== 'string' || relPath.includes('\0')) {
    throw new Error('Workspace path must be a valid string');
  }
  if (!allowRoot && relPath.length === 0) {
    throw new Error('Workspace file path must not be empty');
  }
  if (
    relPath.startsWith('/') ||
    relPath.startsWith('\\') ||
    path.isAbsolute(relPath) ||
    /^[a-zA-Z]:/.test(relPath)
  ) {
    throw new Error(`Absolute path is not allowed: "${relPath}"`);
  }
  const target = path.resolve(workspaceDir, relPath);
  const relative = path.relative(workspaceDir, target);
  if (
    relative === '..' ||
    relative.startsWith(`..${path.sep}`) ||
    path.isAbsolute(relative) ||
    (!allowRoot && relative === '')
  ) {
    throw new Error(`Path escapes workspace: "${relPath}"`);
  }
  return target;
}

function createSandboxContext(request) {
  const { workspaceDir, fsMode } = request;
  const observedLines = new Set();

  const sandbox = {
    workspaceDir,
    fsMode,
    readFile(relPath) {
      if (fsMode === 'none') {
        throw new Error('Filesystem access is disabled in sandbox policy (fsMode="none")');
      }
      const target = resolveWorkspacePath(workspaceDir, relPath, false);
      return fs.readFileSync(target, 'utf8');
    },
    writeFile(relPath, content) {
      if (fsMode !== 'readwrite_workspace') {
        throw new Error(`Filesystem write is not allowed in fsMode="${fsMode}"`);
      }
      const target = resolveWorkspacePath(workspaceDir, relPath, false);
      fs.mkdirSync(path.dirname(target), { recursive: true });
      fs.writeFileSync(target, String(content), 'utf8');
    },
    listFiles(relDir = '.') {
      if (fsMode === 'none') {
        throw new Error('Filesystem access is disabled in sandbox policy (fsMode="none")');
      }
      const target = resolveWorkspacePath(workspaceDir, relDir, true);
      return fs.readdirSync(target).sort();
    },
    recordObservedLogLines(lines) {
      if (!Array.isArray(lines)) return;
      for (const line of lines) {
        if (typeof line === 'number' && Number.isInteger(line) && line >= 1) {
          observedLines.add(line);
        }
      }
    },
  };

  return {
    ctx: {
      runId: request.runId,
      step: request.step,
      toolCallId: request.toolCallId,
      toolName: request.toolName,
      sandbox,
    },
    getObservedLogLines: () => Array.from(observedLines),
  };
}

async function runEntrypoint(entrypoint, args, ctx) {
  if (entrypoint.kind === 'module') {
    const moduleUrl = pathToFileURL(path.resolve(entrypoint.modulePath)).href;
    const mod = await import(moduleUrl);
    const fn = entrypoint.exportName ? mod[entrypoint.exportName] : mod.default;
    if (typeof fn !== 'function') {
      throw new Error(
        entrypoint.exportName
          ? `Sandbox module "${entrypoint.modulePath}" does not export function "${entrypoint.exportName}"`
          : `Sandbox module "${entrypoint.modulePath}" does not have a default function export`,
      );
    }
    return await fn(args, ctx);
  }

  if (entrypoint.kind === 'script') {
    const fn = new AsyncFunction('args', 'ctx', entrypoint.code);
    return await fn(args, ctx);
  }

  throw new Error(`Unsupported sandbox entrypoint kind: "${String(entrypoint?.kind)}"`);
}

function sendIpcMessage(message) {
  if (typeof process.send !== 'function' || !process.connected) {
    process.exit(1);
    return;
  }
  process.send(message, err => {
    if (err) {
      process.exit(1);
    }
  });
}

process.once('disconnect', () => {
  process.exit(0);
});

let started = false;

process.on('message', async message => {
  if (message?.type === 'shutdown') {
    process.exit(0);
    return;
  }
  if (started || !message || message.type !== 'execute') {
    return;
  }
  started = true;

  const request = message.request;
  const { ctx, getObservedLogLines } = createSandboxContext(request);

  try {
    const rawResult = await runEntrypoint(request.entrypoint, request.args, ctx);
    const safeData = sanitizeSerializable(rawResult);
    sendIpcMessage({
      type: 'result',
      ok: true,
      data: safeData === undefined ? null : safeData,
      observedLogLines: getObservedLogLines(),
    });
  } catch (error) {
    sendIpcMessage({
      type: 'result',
      ok: false,
      error: {
        message: error instanceof Error ? error.message : String(error),
      },
    });
  }
});

sendIpcMessage({ type: 'ready' });
