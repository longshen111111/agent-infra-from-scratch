import { spawnSync } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import pg from 'pg';

const { Client } = pg;

const DEFAULT_DATABASE_URL =
  'postgresql://agent_infra:agent_infra_dev@127.0.0.1:5432/agent_infra';
const DB_NAME_PATTERN = /^[a-z0-9_]+$/;

const scriptDir = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(scriptDir, '..');
const tscBin = path.join(repoRoot, 'node_modules', 'typescript', 'bin', 'tsc');
const vitestBin = path.join(repoRoot, 'node_modules', 'vitest', 'vitest.mjs');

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

async function main() {
  const typecheckExit = runNodeScript('typecheck (tsc --noEmit)', tscBin, ['--noEmit'], process.env);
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

  console.log('[verify] All checks passed (typecheck, tests).');
}

main().catch(err => {
  console.error(`[verify] ERROR: ${err instanceof Error ? err.message : String(err)}`);
  process.exitCode = 1;
});
