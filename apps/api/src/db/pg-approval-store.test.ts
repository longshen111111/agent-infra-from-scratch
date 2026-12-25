import { Pool } from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { LeaseLostError } from '../distributed/fencing.js';
import type { RunEvent } from '../run-store.js';
import { PgRunStore } from './pg-run-store.js';
import { ensureSchema, truncateAllTables } from './schema.js';

const DATABASE_URL =
  process.env.TEST_DATABASE_URL ??
  process.env.DATABASE_URL ??
  'postgresql://agent_infra:agent_infra_dev@127.0.0.1:5432/agent_infra';

describe('PgRunStore + pg-approval-store (real PostgreSQL)', () => {
  let pool: Pool;
  let store: PgRunStore;

  beforeAll(async () => {
    pool = new Pool({ connectionString: DATABASE_URL });
    await ensureSchema(pool);
    store = new PgRunStore({ pool });
  });

  beforeEach(async () => {
    await truncateAllTables(pool);
  });

  afterAll(async () => {
    await pool.end();
  });

  async function createQueuedRun(
    runId: string,
    opts?: { maxAttempts?: number; approvalTimeoutMs?: number },
  ) {
    const now = new Date().toISOString();
    return store.createRunWithEvent({
      record: {
        runId,
        status: 'queued',
        userPrompt: `Prompt for ${runId}`,
        createdAt: now,
        updatedAt: now,
        ...(opts?.approvalTimeoutMs !== undefined
          ? { approvalTimeoutMs: opts.approvalTimeoutMs }
          : {}),
      },
      maxAttempts: opts?.maxAttempts ?? 3,
    });
  }

  it('persists approvalTimeoutMs, populates pendingApprovalId only while waiting_approval, and excludes waiting_approval from listIncompleteRuns', async () => {
    await createQueuedRun('run_t5_meta', { approvalTimeoutMs: 45_000 });
    const queued = await store.getRun('run_t5_meta');
    expect(queued?.approvalTimeoutMs).toBe(45_000);
    expect(queued?.pendingApprovalId).toBeUndefined();

    const claimed = await store.claimNextRun({ workerId: 'w1', leaseMs: 10_000 });
    expect(claimed?.run.status).toBe('running');
    expect(claimed?.isRecovery).toBe(false);
    expect(claimed?.event.type).toBe('run.started');
    expect(claimed?.run.pendingApprovalId).toBeUndefined();

    const suspended = await store.suspendRunForApproval({
      runId: 'run_t5_meta',
      approvalId: 'apr_meta_1',
      step: 1,
      toolCallId: 'tc_1',
      toolName: 'create_ticket',
      arguments: { title: 'Restart DB' },
      fence: claimed!.fence,
    });
    expect(suspended.run.status).toBe('waiting_approval');
    expect(suspended.run.pendingApprovalId).toBe('apr_meta_1');

    const fetched = await store.getRun('run_t5_meta');
    expect(fetched?.status).toBe('waiting_approval');
    expect(fetched?.pendingApprovalId).toBe('apr_meta_1');
    expect(fetched?.approvalTimeoutMs).toBe(45_000);

    const incomplete = await store.listIncompleteRuns();
    expect(incomplete.map(r => r.runId)).toEqual([]);
  });

  it('suspendRunForApproval clears lease, rolls back attempt_count, emits ordered events, and rejects stale fence with zero side effects', async () => {
    await createQueuedRun('run_t5_susp', { maxAttempts: 2 });
    const claimed = await store.claimNextRun({ workerId: 'w1', leaseMs: 10_000 });
    expect(claimed).not.toBeNull();
    expect(claimed!.run.attemptCount).toBe(1);

    const events: RunEvent[] = [];
    const unsub = store.subscribe('run_t5_susp', e => events.push(e));

    const staleFence = { ...claimed!.fence, fencingToken: claimed!.fence.fencingToken - 1 };
    await expect(
      store.suspendRunForApproval({
        runId: 'run_t5_susp',
        approvalId: 'apr_stale',
        step: 1,
        toolCallId: 'tc_stale',
        toolName: 'create_ticket',
        arguments: { title: 'Ghost' },
        fence: staleFence,
      }),
    ).rejects.toBeInstanceOf(LeaseLostError);

    expect(await store.getApproval('apr_stale')).toBeUndefined();
    expect((await store.getRun('run_t5_susp'))?.status).toBe('running');
    expect(events).toEqual([]);

    const result = await store.suspendRunForApproval({
      runId: 'run_t5_susp',
      approvalId: 'apr_real',
      step: 1,
      toolCallId: 'tc_1',
      toolName: 'create_ticket',
      arguments: { title: 'Scale pool', count: 2 },
      expiresAt: new Date(Date.now() + 60_000).toISOString(),
      fence: claimed!.fence,
    });
    unsub();

    expect(result.approval.status).toBe('pending');
    expect(result.run.leaseOwner).toBeUndefined();
    expect(result.run.leaseExpiresAt).toBeUndefined();
    expect(result.run.attemptCount).toBe(0);
    expect(result.run.pendingApprovalId).toBe('apr_real');
    expect(events.map(e => e.type)).toEqual(['approval.requested', 'run.suspended']);
    expect(events[0]!.payload).toMatchObject({
      approvalId: 'apr_real',
      step: 1,
      toolCallId: 'tc_1',
      toolName: 'create_ticket',
      arguments: { title: 'Scale pool', count: 2 },
    });
    expect(events[1]!.payload).toEqual({
      status: 'waiting_approval',
      approvalId: 'apr_real',
      reason: 'tool_approval',
    });

    const dbRow = await pool.query<{
      lease_owner: string | null;
      lease_expires_at: Date | null;
      attempt_count: number;
    }>(`SELECT lease_owner, lease_expires_at, attempt_count FROM runs WHERE run_id = $1`, [
      'run_t5_susp',
    ]);
    expect(dbRow.rows[0]).toEqual({
      lease_owner: null,
      lease_expires_at: null,
      attempt_count: 0,
    });
  });

  it('decideApproval handles concurrent approved vs rejected, idempotent replay, and avoids poison-pill across repeated suspensions', async () => {
    await createQueuedRun('run_t5_decide', { maxAttempts: 2 });

    let lastFencingToken = 0;
    for (let round = 1; round <= 3; round += 1) {
      const claimed = await store.claimNextRun({ workerId: `w${round}`, leaseMs: 10_000 });
      expect(claimed).not.toBeNull();
      expect(claimed!.fence.fencingToken).toBe(lastFencingToken + 1);
      lastFencingToken = claimed!.fence.fencingToken;
      expect(claimed!.run.attemptCount).toBe(1);

      if (round === 1) {
        expect(claimed!.isRecovery).toBe(false);
        expect(claimed!.event.type).toBe('run.started');
      } else {
        expect(claimed!.isRecovery).toBe(true);
        expect(claimed!.event.type).toBe('run.resumed');
      }

      const approvalId = `apr_round_${round}`;
      await store.suspendRunForApproval({
        runId: 'run_t5_decide',
        approvalId,
        step: round,
        toolCallId: `tc_${round}`,
        toolName: 'create_ticket',
        arguments: { round },
        fence: claimed!.fence,
      });

      if (round === 1) {
        const [a, b] = await Promise.all([
          store.decideApproval({
            approvalId,
            decision: 'approved',
            decidedBy: 'alice',
            comment: 'looks safe',
            idempotencyKey: 'idem_r1_approve',
          }),
          store.decideApproval({
            approvalId,
            decision: 'rejected',
            decidedBy: 'bob',
            comment: 'too risky',
            idempotencyKey: 'idem_r1_reject',
          }),
        ]);
        const kinds = [a.kind, b.kind].sort();
        expect(kinds).toEqual(['applied', 'conflict']);

        const winner = a.kind === 'applied' ? a : b;
        if (winner.kind !== 'applied') throw new Error(`Expected applied, got ${winner.kind}`);
        const winnerDecision = winner.approval.status as 'approved' | 'rejected';
        const winnerKey = winnerDecision === 'approved' ? 'idem_r1_approve' : 'idem_r1_reject';

        const replay = await store.decideApproval({
          approvalId,
          decision: winnerDecision,
          idempotencyKey: winnerKey,
        });
        expect(replay.kind).toBe('idempotent');
        if (replay.kind !== 'idempotent') throw new Error(`Expected idempotent, got ${replay.kind}`);
        expect(replay.approval.status).toBe(winnerDecision);

        const wrongDecisionSameKey = await store.decideApproval({
          approvalId,
          decision: winnerDecision === 'approved' ? 'rejected' : 'approved',
          idempotencyKey: winnerKey,
        });
        expect(wrongDecisionSameKey.kind).toBe('conflict');

        const afterReplay = await store.getRun('run_t5_decide');
        expect(afterReplay?.status).toBe('queued');
        expect(afterReplay?.pendingApprovalId).toBeUndefined();
        expect(afterReplay?.attemptCount).toBe(0);
      } else {
        const decided = await store.decideApproval({
          approvalId,
          decision: 'approved',
          decidedBy: 'alice',
        });
        expect(decided.kind).toBe('applied');
      }
    }

    const finalClaim = await store.claimNextRun({ workerId: 'w_final', leaseMs: 10_000 });
    expect(finalClaim?.isRecovery).toBe(true);
    expect(finalClaim?.event.type).toBe('run.resumed');
    expect(finalClaim?.run.attemptCount).toBe(1);

    const approvals = await store.listApprovalsByRun('run_t5_decide');
    expect(approvals.map(a => a.approvalId)).toEqual(['apr_round_1', 'apr_round_2', 'apr_round_3']);
    expect(await store.decideApproval({ approvalId: 'apr_missing', decision: 'approved' })).toEqual({
      kind: 'not_found',
    });
  });

  it('commitStepCheckpoint upserts pending_approval_json on conflict and loadRecoveryState restores pendingApproval + approvalResolution', async () => {
    await createQueuedRun('run_t5_cp');
    const claimed = await store.claimNextRun({ workerId: 'w1', leaseMs: 10_000 });

    await store.commitStepCheckpoint(
      {
        runId: 'run_t5_cp',
        step: 1,
        newMessages: [
          { msgSeq: 1, message: { role: 'user', content: 'diagnose' } },
          {
            msgSeq: 2,
            message: {
              role: 'assistant',
              toolCalls: [{ id: 'tc_apr', name: 'create_ticket', arguments: { sev: 'P1' } }],
            },
          },
        ],
        checkpoint: {
          step: 1,
          lastMsgSeq: 2,
          usage: { inputTokens: 10, outputTokens: 5, totalTokens: 15 },
          observedLogLines: [42],
          callSignatureCounts: { 'create_ticket:{}': 1 },
        },
      },
      claimed!.fence,
    );

    const pendingApproval = {
      approvalId: 'apr_cp_1',
      step: 1,
      toolCall: { id: 'tc_apr', name: 'create_ticket', arguments: { sev: 'P1' } },
      remainingToolCalls: [],
    };
    await store.commitStepCheckpoint(
      {
        runId: 'run_t5_cp',
        step: 1,
        newMessages: [{ msgSeq: 1, message: { role: 'user', content: 'should-not-overwrite' } }],
        checkpoint: {
          step: 1,
          lastMsgSeq: 2,
          usage: { inputTokens: 12, outputTokens: 6, totalTokens: 18 },
          observedLogLines: [42, 44],
          callSignatureCounts: { 'create_ticket:{}': 1 },
          pendingApproval,
        },
      },
      claimed!.fence,
    );

    await store.suspendRunForApproval({
      runId: 'run_t5_cp',
      approvalId: 'apr_cp_1',
      step: 1,
      toolCallId: 'tc_apr',
      toolName: 'create_ticket',
      arguments: { sev: 'P1' },
      fence: claimed!.fence,
    });

    const beforeDecision = await store.loadRecoveryState('run_t5_cp');
    expect(beforeDecision?.messages[0]).toEqual({ role: 'user', content: 'diagnose' });
    expect(beforeDecision?.usage).toEqual({ inputTokens: 12, outputTokens: 6, totalTokens: 18 });
    expect(beforeDecision?.observedLogLines).toEqual([42, 44]);
    expect(beforeDecision?.pendingApproval).toEqual(pendingApproval);
    expect(beforeDecision?.approvalResolution).toBeUndefined();

    await store.decideApproval({
      approvalId: 'apr_cp_1',
      decision: 'rejected',
      decidedBy: 'lead',
      comment: 'use read-only check first',
    });

    const afterDecision = await store.loadRecoveryState('run_t5_cp');
    expect(afterDecision?.pendingApproval).toEqual(pendingApproval);
    expect(afterDecision?.approvalResolution).toEqual({
      approvalId: 'apr_cp_1',
      toolCallId: 'tc_apr',
      decision: 'rejected',
      decidedBy: 'lead',
      comment: 'use read-only check first',
    });

    const { approvalId: _omit, ...withoutId } = pendingApproval;
    await store.commitStepCheckpoint({
      runId: 'run_t5_cp',
      step: 1,
      newMessages: [],
      checkpoint: {
        step: 1,
        lastMsgSeq: 2,
        usage: { inputTokens: 12, outputTokens: 6, totalTokens: 18 },
        observedLogLines: [42, 44],
        callSignatureCounts: { 'create_ticket:{}': 1 },
        pendingApproval: withoutId,
      },
    });
    const fallbackResolved = await store.loadRecoveryState('run_t5_cp');
    expect(fallbackResolved?.approvalResolution?.approvalId).toBe('apr_cp_1');
    expect(fallbackResolved?.approvalResolution?.decision).toBe('rejected');
  });

  it('cancels pending approvals atomically on waiting_approval -> cancelled and never deadlocks with concurrent decideApproval', async () => {
    await createQueuedRun('run_t5_cancel');
    const claimed = await store.claimNextRun({ workerId: 'w1', leaseMs: 10_000 });
    await store.suspendRunForApproval({
      runId: 'run_t5_cancel',
      approvalId: 'apr_cancel_1',
      step: 1,
      toolCallId: 'tc_1',
      toolName: 'create_ticket',
      arguments: {},
      fence: claimed!.fence,
    });

    const events: RunEvent[] = [];
    const unsub = store.subscribe('run_t5_cancel', e => events.push(e));
    const cancelled = await store.transitionRunWithEvent({
      runId: 'run_t5_cancel',
      expectedStatuses: ['waiting_approval'],
      to: 'cancelled',
      eventType: 'run.cancelled',
      eventPayload: { status: 'cancelled', stopReason: 'cancelled', reason: 'user_aborted' },
    });
    unsub();

    expect(cancelled?.applied).toBe(true);
    expect(cancelled?.run.status).toBe('cancelled');
    expect(cancelled?.run.pendingApprovalId).toBeUndefined();
    expect((await store.getApproval('apr_cancel_1'))?.status).toBe('cancelled');
    expect(events.map(e => e.type)).toEqual(['approval.decided', 'run.cancelled']);
    expect(events[0]!.payload).toEqual({
      approvalId: 'apr_cancel_1',
      decision: 'cancelled',
      reason: 'user_aborted',
    });

    const lateDecision = await store.decideApproval({
      approvalId: 'apr_cancel_1',
      decision: 'approved',
    });
    expect(lateDecision.kind).toBe('conflict');
    expect((await store.getRun('run_t5_cancel'))?.status).toBe('cancelled');

    for (let i = 0; i < 5; i += 1) {
      const id = `run_t5_race_${i}`;
      const aprId = `apr_race_${i}`;
      await createQueuedRun(id);
      const c = await store.claimNextRun({ workerId: 'w1', leaseMs: 10_000 });
      await store.suspendRunForApproval({
        runId: id,
        approvalId: aprId,
        step: 1,
        toolCallId: 'tc_race',
        toolName: 'create_ticket',
        arguments: { i },
        fence: c!.fence,
      });
      const [cancelRes, decideRes] = await Promise.all([
        store.transitionRunWithEvent({
          runId: id,
          expectedStatuses: ['waiting_approval'],
          to: 'cancelled',
          eventType: 'run.cancelled',
          eventPayload: { status: 'cancelled', reason: 'race' },
        }),
        store.decideApproval({ approvalId: aprId, decision: 'approved', decidedBy: 'ops' }),
      ]);
      const cancelWon = Boolean(cancelRes?.applied);
      const decideWon = decideRes.kind === 'applied';
      expect(cancelWon !== decideWon).toBe(true);
      expect((await store.getRun(id))?.status).toBe(cancelWon ? 'cancelled' : 'queued');
      expect((await store.getApproval(aprId))?.status).toBe(cancelWon ? 'cancelled' : 'approved');
    }
  });

  it('reapExpiredApprovals expires overdue approvals, fails waiting_approval runs, and rejects late decisions', async () => {
    await createQueuedRun('run_t5_exp');
    const c1 = await store.claimNextRun({ workerId: 'w1', leaseMs: 10_000 });
    const expiredAt = new Date(Date.now() - 5_000).toISOString();
    await store.suspendRunForApproval({
      runId: 'run_t5_exp',
      approvalId: 'apr_exp_1',
      step: 1,
      toolCallId: 'tc_exp',
      toolName: 'create_ticket',
      arguments: {},
      expiresAt: expiredAt,
      fence: c1!.fence,
    });

    await createQueuedRun('run_t5_future');
    const c2 = await store.claimNextRun({ workerId: 'w1', leaseMs: 10_000 });
    await store.suspendRunForApproval({
      runId: 'run_t5_future',
      approvalId: 'apr_future_1',
      step: 1,
      toolCallId: 'tc_future',
      toolName: 'create_ticket',
      arguments: {},
      expiresAt: new Date(Date.now() + 60_000).toISOString(),
      fence: c2!.fence,
    });

    const events: RunEvent[] = [];
    const unsub = store.subscribe('run_t5_exp', e => events.push(e));
    const reaped = await store.reapExpiredApprovals(new Date());
    unsub();

    expect(reaped).toEqual({
      expiredApprovalIds: ['apr_exp_1'],
      failedRunIds: ['run_t5_exp'],
    });
    expect((await store.getApproval('apr_exp_1'))?.status).toBe('expired');
    expect((await store.getApproval('apr_future_1'))?.status).toBe('pending');
    const failedRun = await store.getRun('run_t5_exp');
    expect(failedRun?.status).toBe('failed');
    expect(failedRun?.stopReason).toBe('approval_expired');
    expect(failedRun?.pendingApprovalId).toBeUndefined();
    expect(events.map(e => e.type)).toEqual(['approval.decided', 'run.failed']);
    expect(events[0]!.payload).toEqual({
      approvalId: 'apr_exp_1',
      decision: 'expired',
      reason: 'approval_expired',
    });
    expect(events[1]!.payload).toMatchObject({
      status: 'failed',
      stopReason: 'approval_expired',
      approvalId: 'apr_exp_1',
    });

    const late = await store.decideApproval({ approvalId: 'apr_exp_1', decision: 'approved' });
    expect(late.kind).toBe('conflict');
    expect((await store.getRun('run_t5_exp'))?.status).toBe('failed');
  });
});
