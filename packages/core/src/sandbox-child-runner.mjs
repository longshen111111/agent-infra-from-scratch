import fs from 'node:fs';
import path from 'node:path';
import { pathToFileURL } from 'node:url';

const AsyncFunction = Object.getPrototypeOf(async function () {}).constructor;

let recordedViolation = null;

class SandboxPolicyViolationError extends Error {
  constructor(violation, detail) {
    super(`Sandbox policy violation (${violation}): ${detail}`);
    this.name = 'SandboxPolicyViolationError';
    this.violation = violation;
    this.detail = detail;
  }
}

function throwViolation(violation, detail) {
  if (recordedViolation === null) {
    recordedViolation = { violation, detail };
  }
  throw new SandboxPolicyViolationError(violation, detail);
}

function extractPermissionDeniedViolation(error) {
  const target =
    error && typeof error === 'object' && error.code === 'ERR_ACCESS_DENIED'
      ? error
      : error &&
          typeof error === 'object' &&
          error.cause &&
          typeof error.cause === 'object' &&
          error.cause.code === 'ERR_ACCESS_DENIED'
        ? error.cause
        : null;
  if (!target) return null;
  const perm = typeof target.permission === 'string' && target.permission.length > 0
    ? target.permission
    : 'NodePermission';
  const msg = typeof target.message === 'string' && target.message.length > 0
    ? target.message
    : 'Access denied';
  return {
    violation: 'PERMISSION_DENIED',
    detail: `${perm}: ${msg}`,
  };
}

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

function isWithinDir(baseDir, candidatePath) {
  const rel = path.relative(baseDir, candidatePath);
  return rel !== '..' && !rel.startsWith(`..${path.sep}`) && !path.isAbsolute(rel);
}

function resolveSyntacticWorkspacePath(workspaceDir, relPath, allowRoot) {
  if (typeof relPath !== 'string' || relPath.includes('\0')) {
    throwViolation('PATH_TRAVERSAL', 'Workspace path must be a valid string');
  }
  if (!allowRoot && relPath.length === 0) {
    throwViolation('PATH_TRAVERSAL', 'Workspace file path must not be empty');
  }
  if (
    relPath.startsWith('/') ||
    relPath.startsWith('\\') ||
    path.isAbsolute(relPath) ||
    /^[a-zA-Z]:/.test(relPath)
  ) {
    throwViolation('PATH_TRAVERSAL', `Absolute path is not allowed: "${relPath}"`);
  }
  const target = path.resolve(workspaceDir, relPath);
  const relative = path.relative(workspaceDir, target);
  if (
    relative === '..' ||
    relative.startsWith(`..${path.sep}`) ||
    path.isAbsolute(relative) ||
    (!allowRoot && relative === '')
  ) {
    throwViolation('PATH_TRAVERSAL', `Path escapes workspace: "${relPath}"`);
  }
  return target;
}

function assertNoSymlinkEscape(workspaceDir, target, relPath) {
  let current = target;
  while (true) {
    let stat = null;
    try {
      stat = fs.lstatSync(current);
    } catch (err) {
      if (err && typeof err === 'object' && err.code === 'ENOENT') {
        if (current === workspaceDir) break;
        const parent = path.dirname(current);
        if (parent === current) break;
        current = parent;
        continue;
      }
      if (err && typeof err === 'object' && err.code === 'ERR_ACCESS_DENIED') {
        throwViolation('SYMLINK_ESCAPE', `Path resolves outside workspace: "${relPath}"`);
      }
      throw err;
    }

    if (stat.isSymbolicLink()) {
      try {
        const realCurrent = fs.realpathSync(current);
        if (!isWithinDir(workspaceDir, realCurrent)) {
          throwViolation('SYMLINK_ESCAPE', `Symlink escapes workspace: "${relPath}"`);
        }
      } catch (err) {
        if (err instanceof SandboxPolicyViolationError) throw err;
        if (err && typeof err === 'object' && err.code === 'ERR_ACCESS_DENIED') {
          throwViolation('SYMLINK_ESCAPE', `Symlink escapes workspace: "${relPath}"`);
        }
        let linkTarget;
        try {
          linkTarget = fs.readlinkSync(current);
        } catch (readlinkErr) {
          if (readlinkErr && typeof readlinkErr === 'object' && readlinkErr.code === 'ERR_ACCESS_DENIED') {
            throwViolation('SYMLINK_ESCAPE', `Symlink escapes workspace: "${relPath}"`);
          }
          throw readlinkErr;
        }
        const resolvedLink = path.resolve(path.dirname(current), linkTarget);
        if (!isWithinDir(workspaceDir, resolvedLink)) {
          throwViolation('SYMLINK_ESCAPE', `Symlink escapes workspace: "${relPath}"`);
        }
      }
    } else {
      let realCurrent;
      try {
        realCurrent = fs.realpathSync(current);
      } catch (err) {
        if (err && typeof err === 'object' && err.code === 'ERR_ACCESS_DENIED') {
          throwViolation('SYMLINK_ESCAPE', `Path resolves outside workspace: "${relPath}"`);
        }
        throw err;
      }
      if (!isWithinDir(workspaceDir, realCurrent)) {
        throwViolation('SYMLINK_ESCAPE', `Path resolves outside workspace: "${relPath}"`);
      }
      break;
    }

    if (current === workspaceDir) break;
    const parent = path.dirname(current);
    if (parent === current) break;
    current = parent;
  }
}

function createSandboxContext(request) {
  const { workspaceDir, fsMode } = request;
  const observedLines = new Set();

  const sandbox = Object.freeze({
    workspaceDir,
    fsMode,
    readFile(relPath) {
      if (fsMode === 'none') {
        throwViolation('FS_DISABLED', 'Filesystem access is disabled in sandbox policy (fsMode="none")');
      }
      const target = resolveSyntacticWorkspacePath(workspaceDir, relPath, false);
      assertNoSymlinkEscape(workspaceDir, target, relPath);
      return fs.readFileSync(target, 'utf8');
    },
    writeFile(relPath, content) {
      if (fsMode === 'none') {
        throwViolation('FS_DISABLED', 'Filesystem access is disabled in sandbox policy (fsMode="none")');
      }
      if (fsMode !== 'readwrite_workspace') {
        throwViolation('FS_READONLY', `Filesystem write is not allowed in fsMode="${fsMode}"`);
      }
      const target = resolveSyntacticWorkspacePath(workspaceDir, relPath, false);
      assertNoSymlinkEscape(workspaceDir, target, relPath);
      fs.mkdirSync(path.dirname(target), { recursive: true });
      fs.writeFileSync(target, String(content), 'utf8');
    },
    listFiles(relDir = '.') {
      if (fsMode === 'none') {
        throwViolation('FS_DISABLED', 'Filesystem access is disabled in sandbox policy (fsMode="none")');
      }
      const target = resolveSyntacticWorkspacePath(workspaceDir, relDir, true);
      assertNoSymlinkEscape(workspaceDir, target, relDir);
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
  });

  return {
    ctx: Object.freeze({
      runId: request.runId,
      step: request.step,
      toolCallId: request.toolCallId,
      toolName: request.toolName,
      sandbox,
    }),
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
    if (recordedViolation !== null) {
      sendIpcMessage({
        type: 'result',
        ok: false,
        policyViolation: recordedViolation,
      });
      return;
    }
    const safeData = sanitizeSerializable(rawResult);
    sendIpcMessage({
      type: 'result',
      ok: true,
      data: safeData === undefined ? null : safeData,
      observedLogLines: getObservedLogLines(),
    });
  } catch (error) {
    if (recordedViolation !== null) {
      sendIpcMessage({
        type: 'result',
        ok: false,
        policyViolation: recordedViolation,
      });
      return;
    }
    const permViolation = extractPermissionDeniedViolation(error);
    if (permViolation !== null) {
      recordedViolation = permViolation;
      sendIpcMessage({
        type: 'result',
        ok: false,
        policyViolation: permViolation,
      });
      return;
    }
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
