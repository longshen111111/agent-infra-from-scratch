import { spawnSync } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import pg from 'pg';

const { Client } = pg;

const DEFAULT_DATABASE_URL =
  'postgresql://agent_infra:agent_infra_dev@127.0.0.1:5432/agent_infra';
const DB_NAME_PATTERN = /^[a-z0-9_]+$/;
const MAX_SOURCE_LINES = 1000;
const SOURCE_EXTENSIONS = new Set(['.ts', '.tsx', '.js', '.mjs', '.cjs']);
const IGNORED_DIRS = new Set([
  'node_modules',
  '.git',
  '.cindy-worktrees',
  'dist',
  'build',
  'coverage',
]);

const scriptDir = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(scriptDir, '..');
const tscBin = path.join(repoRoot, 'node_modules', 'typescript', 'bin', 'tsc');
const vitestBin = path.join(repoRoot, 'node_modules', 'vitest', 'vitest.mjs');
const smokeRunScript = path.join(repoRoot, 'scripts', 'smoke-run.mjs');

function runNodeScript(label, scriptPath, args, env) {
  console.log(`[verify] Starting ${label}...`);
  const result = spawnSync(process.execPath, [scriptPath, ...args], {
    cwd: repoRoot,
    env,
    stdio: 'inherit',
  });

  if (result.error) {
    throw new Error(`[verify] ${label} failed to launch: ${result.error.message}`, {
      cause: result.error,
    });
  }
  if (result.signal) {
    throw new Error(`[verify] ${label} terminated by signal ${result.signal}`);
  }
  if (result.status !== 0) {
    return result.status ?? 1;
  }

  console.log(`[verify] Passed ${label}.`);
  return 0;
}

function buildTempDatabaseUrl(baseUrl, dbName) {
  const parsed = new URL(baseUrl);
  parsed.pathname = `/${dbName}`;
  return parsed.toString();
}

async function runTestsWithTempDatabase() {
  const baseUrl =
    process.env.TEST_DATABASE_URL || process.env.DATABASE_URL || DEFAULT_DATABASE_URL;
  const tempDb = `agent_infra_verify_${process.pid}_${randomBytes(6).toString('hex')}`;
  if (!DB_NAME_PATTERN.test(tempDb)) {
    throw new Error(`[verify] Invalid temp database name: ${tempDb}`);
  }

  const tempDatabaseUrl = buildTempDatabaseUrl(baseUrl, tempDb);
  const adminClient = new Client({ connectionString: baseUrl });
  let connected = false;
  let dbCreated = false;
  let testExitCode = 1;
  let testError = null;
  let cleanupError = null;

  try {
    console.log(`[verify] Connecting to PostgreSQL maintenance database...`);
    await adminClient.connect();
    connected = true;

    await adminClient.query(`CREATE DATABASE "${tempDb}"`);
    dbCreated = true;
    console.log(`[verify] Created temp database: ${tempDb}`);

    testExitCode = runNodeScript(
      'tests (vitest)',
      vitestBin,
      ['run', '--no-file-parallelism'],
      {
        ...process.env,
        TEST_DATABASE_URL: tempDatabaseUrl,
        DATABASE_URL: tempDatabaseUrl,
      },
    );
  } catch (err) {
    testError = err;
  } finally {
    if (connected) {
      try {
        if (dbCreated) {
          await adminClient.query(`DROP DATABASE IF EXISTS "${tempDb}" WITH (FORCE)`);
          console.log(`[verify] Dropped temp database: ${tempDb}`);
        }
      } catch (err) {
        cleanupError = err;
      } finally {
        await adminClient.end().catch(err => {
          cleanupError = cleanupError ?? err;
        });
      }
    }
  }

  if (testError) {
    if (cleanupError) {
      console.error(`[verify] Cleanup error: ${cleanupError.message}`);
    }
    throw testError;
  }
  if (cleanupError) {
    throw new Error(`[verify] Failed to clean up temp database ${tempDb}: ${cleanupError.message}`, {
      cause: cleanupError,
    });
  }

  return testExitCode;
}

function countLines(content) {
  if (content.length === 0) return 0;
  const normalized = content.endsWith('\n') ? content.slice(0, -1) : content;
  if (normalized.length === 0) return 0;
  return normalized.split(/\r?\n/).length;
}

function collectSourceFiles(dir, out) {
  const entries = fs.readdirSync(dir, { withFileTypes: true });
  for (const entry of entries) {
    if (entry.isDirectory()) {
      if (IGNORED_DIRS.has(entry.name)) continue;
      collectSourceFiles(path.join(dir, entry.name), out);
      continue;
    }
    if (entry.isFile() && SOURCE_EXTENSIONS.has(path.extname(entry.name))) {
      out.push(path.join(dir, entry.name));
    }
  }
}

function checkFileLineLimits() {
  const label = `file line limit (<= ${MAX_SOURCE_LINES} lines)`;
  console.log(`[verify] Starting ${label}...`);
  const files = [];
  collectSourceFiles(repoRoot, files);
  files.sort();

  const violations = [];
  for (const filePath of files) {
    const content = fs.readFileSync(filePath, 'utf8');
    const lines = countLines(content);
    if (lines > MAX_SOURCE_LINES) {
      violations.push({ file: path.relative(repoRoot, filePath), lines });
    }
  }

  if (violations.length > 0) {
    for (const v of violations) {
      console.error(`[verify] Line limit exceeded: ${v.file} (${v.lines} > ${MAX_SOURCE_LINES})`);
    }
    return 1;
  }

  console.log(`[verify] Passed ${label} (${files.length} files checked).`);
  return 0;
}

async function main() {
  const lineLimitExit = checkFileLineLimits();
  if (lineLimitExit !== 0) {
    console.error(`[verify] FAILED at file line limit (exit code ${lineLimitExit}).`);
    process.exitCode = lineLimitExit;
    return;
  }

  const typecheckExit = runNodeScript(
    'typecheck (tsc --noEmit, including noUnusedLocals & noUnusedParameters)',
    tscBin,
    ['--noEmit'],
    process.env,
  );
  if (typecheckExit !== 0) {
    console.error(`[verify] FAILED at typecheck (exit code ${typecheckExit}).`);
    process.exitCode = typecheckExit;
    return;
  }

  const testExit = await runTestsWithTempDatabase();
  if (testExit !== 0) {
    console.error(`[verify] FAILED at tests (exit code ${testExit}).`);
    process.exitCode = testExit;
    return;
  }

  const smokeExit = runNodeScript('smoke run', smokeRunScript, [], process.env);
  if (smokeExit !== 0) {
    console.error(`[verify] FAILED at smoke run (exit code ${smokeExit}).`);
    process.exitCode = smokeExit;
    return;
  }

  console.log('[verify] All checks passed (file line limit, typecheck, tests, smoke run).');
}

main().catch(err => {
  console.error(`[verify] ERROR: ${err instanceof Error ? err.message : String(err)}`);
  process.exitCode = 1;
});
