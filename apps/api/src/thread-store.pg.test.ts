import { Client, Pool } from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import type { DiagnosticReport } from '@agent-infra/core';
import { LeaseLostError } from './distributed/fencing.js';
import { PgRunStore } from './db/pg-run-store.js';
import { PgThreadStore } from './db/pg-thread-store.js';
import { ensureSchema, truncateAllTables } from './db/schema.js';
import { InMemoryRunStore, type RunRecord } from './run-store.js';
import { InMemoryThreadStore } from './thread-store.js';

const DATABASE_URL =
  process.env.TEST_DATABASE_URL ??
  process.env.DATABASE_URL ??
  'postgresql://agent_infra:agent_infra_dev@127.0.0.1:5432/agent_infra';

const SAMPLE_REPORT: DiagnosticReport = {
  rootCause: 'DB connection pool exhausted during traffic spike',
  evidence: [{ lineNumber: 42, excerpt: 'ERROR timeout waiting for connection' }],
};

const EXPECTED_16_TABLES = [
  'action_drafts',
  'authz_audit_logs',
  'checkpoints',
  'memory_items',
  'run_approvals',
  'run_compactions',
  'run_events',
  'run_messages',
  'runs',
  'sandbox_executions',
  'side_effects',
  'tenant_api_keys',
  'tenants',
  'thread_turns',
  'threads',
  'tool_policies',
];

function makeRunRecord(runId: string, prompt = 'Diagnose issue'): RunRecord {
  const now = new Date().toISOString();
  return {
    runId,
    status: 'queued',
    userPrompt: prompt,
    createdAt: now,
    updatedAt: now,
  };
}

function createDeferred<T = void>() {
  let resolve!: (value: T | PromiseLike<T>) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

describe('InMemoryThreadStore', () => {
  it('supports CRUD, clone isolation, and thread context lookup by runId', async () => {
    const runStore = new InMemoryRunStore();
    const threadStore = new InMemoryThreadStore({ runStore });

    const created = await threadStore.createThread({
      resourceId: 'tenant_a',
      title: 'Outage #1',
      metadata: { env: 'prod' },
    });
    created.metadata.env = 'tampered';

    const loaded = await threadStore.getThread(created.threadId);
    expect(loaded).toMatchObject({
      threadId: created.threadId,
      resourceId: 'tenant_a',
      title: 'Outage #1',
      status: 'active',
      summaryThroughTurnSeq: 0,
      summaryStatus: 'idle',
      turnCount: 0,
      metadata: { env: 'prod' },
    });
    expect(loaded?.activeRunId).toBeUndefined();
    expect(await threadStore.getThread('thr_missing')).toBeUndefined();
    expect(await threadStore.listTurns(created.threadId)).toEqual([]);

    const bindRes = await threadStore.reserveAndCreateRun({
      threadId: created.threadId,
      userPrompt: 'Check logs',
      createRun: async () => (await runStore.createRunWithEvent({ record: makeRunRecord('run_m1') })).run,
    });
    expect(bindRes.kind).toBe('bound');
    if (bindRes.kind !== 'bound') return;

    const ctx = await threadStore.getThreadContextByRunId('run_m1');
    expect(ctx?.thread.activeRunId).toBe('run_m1');
    expect(ctx?.turn.turnSeq).toBe(1);
    expect(ctx?.turn.status).toBe('running');
    expect(await threadStore.getThreadContextByRunId('run_unknown')).toBeUndefined();

    const turns = await threadStore.listTurns(created.threadId);
    expect(turns).toHaveLength(1);
    turns[0]!.userPrompt = 'mutated';
    expect((await threadStore.listTurns(created.threadId))[0]?.userPrompt).toBe('Check logs');
  });

  it('serializes concurrent reserveAndCreateRun calls with zero orphan runs', async () => {
    const runStore = new InMemoryRunStore();
    const threadStore = new InMemoryThreadStore({ runStore });
    const thread = await threadStore.createThread({ resourceId: 'tenant_a' });

    const enteredCreate = createDeferred();
    const releaseCreate = createDeferred();
    let createCalls = 0;

    const p1 = threadStore.reserveAndCreateRun({
      threadId: thread.threadId,
      userPrompt: 'turn 1',
      createRun: async () => {
        createCalls += 1;
        enteredCreate.resolve();
        await releaseCreate.promise;
        return (await runStore.createRunWithEvent({ record: makeRunRecord('run_conc_1') })).run;
      },
    });
    await enteredCreate.promise;

    const p2 = threadStore.reserveAndCreateRun({
      threadId: thread.threadId,
      userPrompt: 'turn 2',
      createRun: async () => {
        createCalls += 1;
        return (await runStore.createRunWithEvent({ record: makeRunRecord('run_conc_2') })).run;
      },
    });

    releaseCreate.resolve();
    const [r1, r2] = await Promise.all([p1, p2]);
    expect([r1.kind, r2.kind].sort()).toEqual(['bound', 'conflict_active_run']);
    expect(createCalls).toBe(1);
    expect(await runStore.getRun('run_conc_2')).toBeUndefined();
    expect(await threadStore.listTurns(thread.threadId)).toHaveLength(1);
  });

  it('mutually excludes concurrent reserveAndCreateRun and archiveThread', async () => {
    const runStore = new InMemoryRunStore();
    const threadStore = new InMemoryThreadStore({ runStore });
    const thread = await threadStore.createThread({ resourceId: 'tenant_a' });

    // Archive starts first? Run archive after reserve enters lock: archive must conflict.
    const enteredCreate = createDeferred();
    const releaseCreate = createDeferred();
    const reserveP = threadStore.reserveAndCreateRun({
      threadId: thread.threadId,
      userPrompt: 'turn 1',
      createRun: async () => {
        enteredCreate.resolve();
        await releaseCreate.promise;
        return (await runStore.createRunWithEvent({ record: makeRunRecord('run_race_1') })).run;
      },
    });
    await enteredCreate.promise;
    const archiveP = threadStore.archiveThread(thread.threadId);
    releaseCreate.resolve();

    const [reserveRes, archiveRes] = await Promise.all([reserveP, archiveP]);
    expect(reserveRes.kind).toBe('bound');
    expect(archiveRes.kind).toBe('conflict_active_run');

    // Once healed/completed and archived, subsequent reserve must reject with 0 orphan runs
    await threadStore.completeTurn({ runId: 'run_race_1', status: 'completed' });
    const archived1 = await threadStore.archiveThread(thread.threadId);
    expect(archived1).toMatchObject({ kind: 'archived', changed: true });
    const archived2 = await threadStore.archiveThread(thread.threadId);
    expect(archived2).toMatchObject({ kind: 'archived', changed: false });

    let orphanCalls = 0;
    const afterArchive = await threadStore.reserveAndCreateRun({
      threadId: thread.threadId,
      userPrompt: 'should fail',
      createRun: async () => {
        orphanCalls += 1;
        return (await runStore.createRunWithEvent({ record: makeRunRecord('run_orphan') })).run;
      },
    });
    expect(afterArchive.kind).toBe('archived');
    expect(orphanCalls).toBe(0);
  });

  it('self-heals terminal activeRunId for both reserveAndCreateRun and archiveThread', async () => {
    const runStore = new InMemoryRunStore();
    const threadStore = new InMemoryThreadStore({ runStore });
    const thread = await threadStore.createThread({ resourceId: 'tenant_a' });

    await threadStore.reserveAndCreateRun({
      threadId: thread.threadId,
      userPrompt: 'turn 1',
      createRun: async () => (await runStore.createRunWithEvent({ record: makeRunRecord('run_heal_1') })).run,
    });
    await runStore.transitionRunWithEvent({
      runId: 'run_heal_1',
      to: 'running',
      eventType: 'run.started',
    });
    await runStore.transitionRunWithEvent({
      runId: 'run_heal_1',
      to: 'failed',
      patch: { errorMessage: 'worker crashed', finishedAt: '2026-06-01T10:00:00.000Z' },
      eventType: 'run.failed',
    });

    const nextBind = await threadStore.reserveAndCreateRun({
      threadId: thread.threadId,
      userPrompt: 'turn 2',
      createRun: async () => (await runStore.createRunWithEvent({ record: makeRunRecord('run_heal_2') })).run,
    });
    expect(nextBind.kind).toBe('bound');
    if (nextBind.kind !== 'bound') return;
    expect(nextBind.turn.turnSeq).toBe(2);

    const turnsAfterHeal = await threadStore.listTurns(thread.threadId);
    expect(turnsAfterHeal[0]?.status).toBe('failed');
    expect(turnsAfterHeal[0]?.completedAt).toBe('2026-06-01T10:00:00.000Z');

    // Simulate run_heal_2 ending as completed with report without calling completeTurn
    await runStore.transitionRunWithEvent({
      runId: 'run_heal_2',
      to: 'running',
      eventType: 'run.started',
    });
    await runStore.transitionRunWithEvent({
      runId: 'run_heal_2',
      to: 'completed',
      patch: { report: SAMPLE_REPORT, finishedAt: '2026-06-01T10:05:00.000Z' },
      eventType: 'run.completed',
    });

    const arch = await threadStore.archiveThread(thread.threadId);
    expect(arch).toMatchObject({ kind: 'archived', changed: true });
    expect(arch.kind === 'archived' && arch.thread.activeRunId).toBeUndefined();
    const turnsFinal = await threadStore.listTurns(thread.threadId);
    expect(turnsFinal[1]).toMatchObject({
      status: 'completed',
      assistantSummary: SAMPLE_REPORT.rootCause,
      report: SAMPLE_REPORT,
    });
  });

  it('handles completeTurn conditional clear, completed->cancelled backfill, compactions, and rolling summary CAS', async () => {
    const runStore = new InMemoryRunStore();
    const threadStore = new InMemoryThreadStore({ runStore });
    const thread = await threadStore.createThread({ resourceId: 'tenant_a' });

    await threadStore.reserveAndCreateRun({
      threadId: thread.threadId,
      userPrompt: 'turn 1',
      createRun: async () => (await runStore.createRunWithEvent({ record: makeRunRecord('run_t1') })).run,
    });
    await threadStore.completeTurn({
      runId: 'run_t1',
      status: 'completed',
      assistantSummary: 'initial summary',
      report: SAMPLE_REPORT,
      rollingSummary: { summaryText: 'sum v1', throughTurnSeq: 1 },
    });

    await threadStore.reserveAndCreateRun({
      threadId: thread.threadId,
      userPrompt: 'turn 2',
      createRun: async () => (await runStore.createRunWithEvent({ record: makeRunRecord('run_t2') })).run,
    });

    // Backfill run_t1 from completed -> cancelled must NOT clear run_t2 from activeRunId
    const backfilled = await threadStore.completeTurn({
      runId: 'run_t1',
      status: 'cancelled',
      rollingSummary: { summaryText: 'stale sum', throughTurnSeq: 1 },
    });
    expect(backfilled?.status).toBe('cancelled');
    expect(backfilled?.assistantSummary).toBe('initial summary');

    const tAfterBackfill = await threadStore.getThread(thread.threadId);
    expect(tAfterBackfill?.activeRunId).toBe('run_t2');
    expect(tAfterBackfill?.summaryText).toBe('sum v1');
    expect(tAfterBackfill?.summaryThroughTurnSeq).toBe(1);

    // Compaction validation & upsert
    await expect(
      threadStore.saveRunCompaction('run_t2', { compactedThroughMsgIndex: 0, summary: 'bad' }),
    ).rejects.toThrow(/compactedThroughMsgIndex/);
    await threadStore.saveRunCompaction('run_t2', { compactedThroughMsgIndex: 3, summary: 'c1' });
    await threadStore.saveRunCompaction('run_t2', { compactedThroughMsgIndex: 6, summary: 'c2' });
    expect(await threadStore.getRunCompaction('run_t2')).toEqual({
      compactedThroughMsgIndex: 6,
      summary: 'c2',
    });

    // Status tracking & monotonic CAS
    await threadStore.setSummaryStatus({
      threadId: thread.threadId,
      status: 'failed',
      error: 'llm timeout',
    });
    expect(await threadStore.getThread(thread.threadId)).toMatchObject({
      summaryStatus: 'failed',
      summaryError: 'llm timeout',
    });

    const casFailNonMono = await threadStore.updateRollingSummaryCas({
      threadId: thread.threadId,
      expectedThroughTurnSeq: 1,
      nextThroughTurnSeq: 1,
      summaryText: 'nope',
    });
    expect(casFailNonMono.applied).toBe(false);

    const [casA, casB] = await Promise.all([
      threadStore.updateRollingSummaryCas({
        threadId: thread.threadId,
        expectedThroughTurnSeq: 1,
        nextThroughTurnSeq: 2,
        summaryText: 'winner A',
      }),
      threadStore.updateRollingSummaryCas({
        threadId: thread.threadId,
        expectedThroughTurnSeq: 1,
        nextThroughTurnSeq: 2,
        summaryText: 'winner B',
      }),
    ]);
    expect([casA.applied, casB.applied].sort()).toEqual([false, true]);
    const winnerText = casA.applied ? 'winner A' : 'winner B';
    const afterCas = await threadStore.getThread(thread.threadId);
    expect(afterCas).toMatchObject({
      summaryText: winnerText,
      summaryThroughTurnSeq: 2,
      summaryStatus: 'idle',
    });
    expect(afterCas?.summaryError).toBeUndefined();
  });
});

describe('PgThreadStore (real PostgreSQL)', () => {
  let pool: Pool;
  let runStore: PgRunStore;
  let threadStore: PgThreadStore;

  beforeAll(async () => {
    pool = new Pool({ connectionString: DATABASE_URL });
    await ensureSchema(pool);
    runStore = new PgRunStore({ pool });
    threadStore = new PgThreadStore({ pool });
  });

  beforeEach(async () => {
    await truncateAllTables(pool);
  });

  afterAll(async () => {
    await pool.end();
  });

  async function createQueuedRun(runId: string, prompt = `Prompt for ${runId}`) {
    return (await runStore.createRunWithEvent({ record: makeRunRecord(runId, prompt) })).run;
  }

  it('ensureSchema idempotently creates all 16 tables and truncateAllTables clears thread tables', async () => {
    await ensureSchema(pool);
    await ensureSchema(pool);

    const tablesRes = await pool.query<{ table_name: string }>(
      `
      SELECT table_name
      FROM information_schema.tables
      WHERE table_schema = current_schema()
        AND table_type = 'BASE TABLE'
      ORDER BY table_name
      `,
    );
    expect(tablesRes.rows.map(r => r.table_name)).toEqual(EXPECTED_16_TABLES);

    const thread = await threadStore.createThread({
      resourceId: 'res_schema',
      title: 'Schema check',
      metadata: { source: 'test' },
    });
    const bound = await threadStore.reserveAndCreateRun({
      threadId: thread.threadId,
      userPrompt: 'turn 1',
      createRun: () => createQueuedRun('run_schema_t1'),
    });
    expect(bound.kind).toBe('bound');
    await threadStore.saveRunCompaction('run_schema_t1', {
      compactedThroughMsgIndex: 2,
      summary: 'compact 1',
    });

    await truncateAllTables(pool);

    for (const table of ['threads', 'thread_turns', 'run_compactions', 'runs']) {
      const cnt = await pool.query<{ cnt: string }>(`SELECT COUNT(*)::text AS cnt FROM ${table}`);
      expect(Number(cnt.rows[0]!.cnt)).toBe(0);
    }
  });

  it('serializes concurrent reserveAndCreateRun, leaves 0 orphan runs, and activates deferred next_attempt_at with pg_notify', async () => {
    const thread = await threadStore.createThread({ resourceId: 'res_conc' });
    const listener = new Client({ connectionString: DATABASE_URL });
    await listener.connect();

    try {
      const notified = createDeferred<string>();
      listener.on('notification', msg => {
        if (msg.channel === 'run_available' && msg.payload) {
          notified.resolve(msg.payload);
        }
      });
      await listener.query('LISTEN run_available');

      let createCalls = 0;
      const createDeferredRun = async (runId: string) => {
        createCalls += 1;
        const run = await createQueuedRun(runId);
        // Push next_attempt_at into the future to mimic DistributedRunManager deferStart: true
        await pool.query(
          `UPDATE runs SET next_attempt_at = clock_timestamp() + interval '1 hour' WHERE run_id = $1`,
          [run.runId],
        );
        return run;
      };

      const [r1, r2] = await Promise.all([
        threadStore.reserveAndCreateRun({
          threadId: thread.threadId,
          userPrompt: 'prompt A',
          createRun: () => createDeferredRun('run_pg_conc_1'),
        }),
        threadStore.reserveAndCreateRun({
          threadId: thread.threadId,
          userPrompt: 'prompt B',
          createRun: () => createDeferredRun('run_pg_conc_2'),
        }),
      ]);

      expect([r1.kind, r2.kind].sort()).toEqual(['bound', 'conflict_active_run']);
      expect(createCalls).toBe(1);

      const winner = r1.kind === 'bound' ? r1 : r2;
      if (winner.kind !== 'bound') return;
      const notifiedRunId = await notified.promise;
      expect(notifiedRunId).toBe(winner.turn.runId);

      // Deferred next_attempt_at must now be activated (<= clock_timestamp())
      const dueRes = await pool.query<{ is_due: boolean }>(
        `SELECT next_attempt_at <= clock_timestamp() AS is_due FROM runs WHERE run_id = $1`,
        [winner.turn.runId],
      );
      expect(dueRes.rows[0]?.is_due).toBe(true);

      const runCountRes = await pool.query<{ cnt: string }>(`SELECT COUNT(*)::text AS cnt FROM runs`);
      expect(Number(runCountRes.rows[0]!.cnt)).toBe(1);
      expect(await threadStore.listTurns(thread.threadId)).toHaveLength(1);
    } finally {
      await listener.end();
    }
  });

  it('mutually excludes concurrent reserveAndCreateRun and archiveThread via shared advisory lock', async () => {
    const thread = await threadStore.createThread({ resourceId: 'res_lock' });
    let createCalls = 0;

    const results = await Promise.all([
      threadStore.reserveAndCreateRun({
        threadId: thread.threadId,
        userPrompt: 'race prompt',
        createRun: async () => {
          createCalls += 1;
          return createQueuedRun('run_pg_race_1');
        },
      }),
      threadStore.archiveThread(thread.threadId),
    ]);

    const reserveRes = results[0];
    const archiveRes = results[1];
    const storedThread = await threadStore.getThread(thread.threadId);
    const runCountRes = await pool.query<{ cnt: string }>(`SELECT COUNT(*)::text AS cnt FROM runs`);
    const runCount = Number(runCountRes.rows[0]!.cnt);

    if (reserveRes.kind === 'bound') {
      // Reserve won: archive must conflict and thread stays active with bound run
      expect(archiveRes.kind).toBe('conflict_active_run');
      expect(storedThread?.status).toBe('active');
      expect(storedThread?.activeRunId).toBe('run_pg_race_1');
      expect(runCount).toBe(1);
    } else {
      // Archive won: reserve must return archived with 0 orphan runs
      expect(reserveRes.kind).toBe('archived');
      expect(archiveRes).toMatchObject({ kind: 'archived', changed: true });
      expect(storedThread?.status).toBe('archived');
      expect(storedThread?.activeRunId).toBeUndefined();
      expect(createCalls).toBe(0);
      expect(runCount).toBe(0);
    }
  });

  it('self-heals terminal active_run_id on PG for both reserveAndCreateRun and archiveThread while rejecting non-terminal active_run_id', async () => {
    const thread = await threadStore.createThread({ resourceId: 'res_heal' });

    // Bind run 1 and leave it non-terminal (running): both reserve and archive must conflict
    await threadStore.reserveAndCreateRun({
      threadId: thread.threadId,
      userPrompt: 'turn 1',
      createRun: () => createQueuedRun('run_pg_heal_1'),
    });
    await runStore.transitionRunWithEvent({
      runId: 'run_pg_heal_1',
      to: 'running',
      eventType: 'run.started',
    });

    let blockedCalls = 0;
    const blockedReserve = await threadStore.reserveAndCreateRun({
      threadId: thread.threadId,
      userPrompt: 'blocked',
      createRun: async () => {
        blockedCalls += 1;
        return createQueuedRun('run_pg_blocked');
      },
    });
    expect(blockedReserve.kind).toBe('conflict_active_run');
    expect(blockedCalls).toBe(0);
    expect((await threadStore.archiveThread(thread.threadId)).kind).toBe('conflict_active_run');

    // Simulate SIGKILL + Reaper marking run_pg_heal_1 failed without calling completeTurn
    await runStore.transitionRunWithEvent({
      runId: 'run_pg_heal_1',
      to: 'failed',
      patch: { errorMessage: 'reaped after SIGKILL', finishedAt: '2026-06-02T01:00:00.000Z' },
      eventType: 'run.failed',
    });

    const healedReserve = await threadStore.reserveAndCreateRun({
      threadId: thread.threadId,
      userPrompt: 'turn 2',
      createRun: () => createQueuedRun('run_pg_heal_2'),
    });
    expect(healedReserve.kind).toBe('bound');
    if (healedReserve.kind !== 'bound') return;
    expect(healedReserve.turn.turnSeq).toBe(2);

    const turns1 = await threadStore.listTurns(thread.threadId);
    expect(turns1[0]).toMatchObject({
      runId: 'run_pg_heal_1',
      status: 'failed',
      completedAt: '2026-06-02T01:00:00.000Z',
    });

    // Simulate run_pg_heal_2 completing directly in runs table, then archiveThread must self-heal
    await runStore.transitionRunWithEvent({
      runId: 'run_pg_heal_2',
      to: 'running',
      eventType: 'run.started',
    });
    await runStore.transitionRunWithEvent({
      runId: 'run_pg_heal_2',
      to: 'completed',
      patch: { report: SAMPLE_REPORT, finishedAt: '2026-06-02T01:05:00.000Z' },
      eventType: 'run.completed',
    });

    const archived = await threadStore.archiveThread(thread.threadId);
    expect(archived).toMatchObject({ kind: 'archived', changed: true });
    expect(archived.kind === 'archived' && archived.thread.activeRunId).toBeUndefined();

    const turns2 = await threadStore.listTurns(thread.threadId);
    expect(turns2[1]).toMatchObject({
      runId: 'run_pg_heal_2',
      status: 'completed',
      assistantSummary: SAMPLE_REPORT.rootCause,
      report: SAMPLE_REPORT,
      completedAt: '2026-06-02T01:05:00.000Z',
    });
  });

  it('supports conditional active_run_id clear, completed->cancelled backfill, compactions, and rolling summary CAS on PG', async () => {
    const thread = await threadStore.createThread({
      resourceId: 'res_ops',
      title: 'Ops thread',
      metadata: { service: 'payments' },
    });

    await threadStore.reserveAndCreateRun({
      threadId: thread.threadId,
      userPrompt: 'turn 1',
      createRun: () => createQueuedRun('run_ops_1'),
    });
    await threadStore.completeTurn({
      runId: 'run_ops_1',
      status: 'completed',
      assistantSummary: 'root cause found',
      report: SAMPLE_REPORT,
      rollingSummary: { summaryText: 'summary v1', throughTurnSeq: 1 },
    });

    const ctx1 = await threadStore.getThreadContextByRunId('run_ops_1');
    expect(ctx1?.thread.summaryText).toBe('summary v1');
    expect(ctx1?.thread.activeRunId).toBeUndefined();
    expect(ctx1?.turn.report).toEqual(SAMPLE_REPORT);

    await threadStore.reserveAndCreateRun({
      threadId: thread.threadId,
      userPrompt: 'turn 2',
      createRun: () => createQueuedRun('run_ops_2'),
    });

    // Backfill run_ops_1 from completed -> cancelled must preserve active_run_id=run_ops_2
    const backfilled = await threadStore.completeTurn({
      runId: 'run_ops_1',
      status: 'cancelled',
      rollingSummary: { summaryText: 'older summary', throughTurnSeq: 1 },
    });
    expect(backfilled?.status).toBe('cancelled');
    expect(backfilled?.assistantSummary).toBe('root cause found');
    expect(backfilled?.report).toEqual(SAMPLE_REPORT);

    const threadAfter = await threadStore.getThread(thread.threadId);
    expect(threadAfter?.activeRunId).toBe('run_ops_2');
    expect(threadAfter?.summaryText).toBe('summary v1');
    expect(threadAfter?.summaryThroughTurnSeq).toBe(1);

    // run_compactions upsert & validation
    await expect(
      threadStore.saveRunCompaction('run_ops_2', { compactedThroughMsgIndex: 0, summary: 'bad' }),
    ).rejects.toThrow(/compactedThroughMsgIndex/);
    await threadStore.saveRunCompaction('run_ops_2', {
      compactedThroughMsgIndex: 4,
      summary: 'compact v1',
    });
    await threadStore.saveRunCompaction('run_ops_2', {
      compactedThroughMsgIndex: 9,
      summary: 'compact v2',
    });
    expect(await threadStore.getRunCompaction('run_ops_2')).toEqual({
      compactedThroughMsgIndex: 9,
      summary: 'compact v2',
    });
    expect(await threadStore.getRunCompaction('run_nonexistent')).toBeUndefined();

    // Summary status & error tracking + concurrent CAS
    await threadStore.setSummaryStatus({
      threadId: thread.threadId,
      status: 'failed',
      error: 'provider 503',
    });
    expect(await threadStore.getThread(thread.threadId)).toMatchObject({
      summaryStatus: 'failed',
      summaryError: 'provider 503',
    });

    const [cas1, cas2] = await Promise.all([
      threadStore.updateRollingSummaryCas({
        threadId: thread.threadId,
        expectedThroughTurnSeq: 1,
        nextThroughTurnSeq: 2,
        summaryText: 'pg winner 1',
      }),
      threadStore.updateRollingSummaryCas({
        threadId: thread.threadId,
        expectedThroughTurnSeq: 1,
        nextThroughTurnSeq: 2,
        summaryText: 'pg winner 2',
      }),
    ]);
    expect([cas1.applied, cas2.applied].sort()).toEqual([false, true]);
    const finalSummary = await threadStore.getThread(thread.threadId);
    expect(finalSummary).toMatchObject({
      summaryText: cas1.applied ? 'pg winner 1' : 'pg winner 2',
      summaryThroughTurnSeq: 2,
      summaryStatus: 'idle',
    });
    expect(finalSummary?.summaryError).toBeUndefined();

    const rejectedBackwards = await threadStore.updateRollingSummaryCas({
      threadId: thread.threadId,
      expectedThroughTurnSeq: 2,
      nextThroughTurnSeq: 1,
      summaryText: 'regressed',
    });
    expect(rejectedBackwards.applied).toBe(false);
    expect(rejectedBackwards.thread?.summaryThroughTurnSeq).toBe(2);
  });

  it('rejects stale fencing_token and lost lease on completeTurn and saveRunCompaction with zero dirty writes', async () => {
    const thread = await threadStore.createThread({ resourceId: 'res_fence' });
    await threadStore.reserveAndCreateRun({
      threadId: thread.threadId,
      userPrompt: 'fenced turn',
      createRun: () => createQueuedRun('run_pg_fence_1'),
    });

    const claimed = await runStore.claimNextRun({ workerId: 'worker-a', leaseMs: 10_000 });
    expect(claimed).not.toBeNull();
    const activeFence = claimed!.fence;
    const staleFence = { ...activeFence, fencingToken: activeFence.fencingToken - 1 };

    // Stale token rejected on saveRunCompaction and completeTurn
    await expect(
      threadStore.saveRunCompaction(
        'run_pg_fence_1',
        { compactedThroughMsgIndex: 2, summary: 'dirty' },
        staleFence,
      ),
    ).rejects.toBeInstanceOf(LeaseLostError);
    expect(await threadStore.getRunCompaction('run_pg_fence_1')).toBeUndefined();

    await expect(
      threadStore.completeTurn(
        {
          runId: 'run_pg_fence_1',
          status: 'completed',
          assistantSummary: 'dirty complete',
          rollingSummary: { summaryText: 'dirty sum', throughTurnSeq: 1 },
        },
        staleFence,
      ),
    ).rejects.toBeInstanceOf(LeaseLostError);
    expect((await threadStore.listTurns(thread.threadId))[0]?.status).toBe('running');
    expect((await threadStore.getThread(thread.threadId))?.activeRunId).toBe('run_pg_fence_1');
    expect((await threadStore.getThread(thread.threadId))?.summaryThroughTurnSeq).toBe(0);

    // Valid .withFence() succeeds for saveRunCompaction
    const fencedStore = threadStore.withFence(activeFence);
    await fencedStore.saveRunCompaction('run_pg_fence_1', {
      compactedThroughMsgIndex: 3,
      summary: 'valid compact',
    });
    expect(await threadStore.getRunCompaction('run_pg_fence_1')).toEqual({
      compactedThroughMsgIndex: 3,
      summary: 'valid compact',
    });

    // Lost lease (lease_expires_at IS NULL) rejected on both operations
    await pool.query(`UPDATE runs SET lease_expires_at = NULL WHERE run_id = $1`, [
      'run_pg_fence_1',
    ]);
    await expect(
      fencedStore.saveRunCompaction('run_pg_fence_1', {
        compactedThroughMsgIndex: 5,
        summary: 'after lease lost',
      }),
    ).rejects.toBeInstanceOf(LeaseLostError);
    expect(await threadStore.getRunCompaction('run_pg_fence_1')).toEqual({
      compactedThroughMsgIndex: 3,
      summary: 'valid compact',
    });

    await expect(
      fencedStore.completeTurn({
        runId: 'run_pg_fence_1',
        status: 'completed',
        assistantSummary: 'after lease lost',
      }),
    ).rejects.toBeInstanceOf(LeaseLostError);
    expect((await threadStore.listTurns(thread.threadId))[0]?.status).toBe('running');
    expect((await threadStore.getThread(thread.threadId))?.activeRunId).toBe('run_pg_fence_1');

    // Restore active lease and confirm fenced completeTurn succeeds cleanly
    await pool.query(
      `UPDATE runs SET lease_expires_at = clock_timestamp() + interval '10 seconds' WHERE run_id = $1`,
      ['run_pg_fence_1'],
    );
    const completed = await fencedStore.completeTurn({
      runId: 'run_pg_fence_1',
      status: 'completed',
      assistantSummary: 'clean fenced complete',
      report: SAMPLE_REPORT,
      rollingSummary: { summaryText: 'clean sum', throughTurnSeq: 1 },
    });
    expect(completed?.status).toBe('completed');
    expect(await threadStore.getThread(thread.threadId)).toMatchObject({
      summaryText: 'clean sum',
      summaryThroughTurnSeq: 1,
      summaryStatus: 'idle',
    });
    expect((await threadStore.getThread(thread.threadId))?.activeRunId).toBeUndefined();
  });
});
