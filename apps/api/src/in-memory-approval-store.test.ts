import { describe, expect, it } from 'vitest';
import { InMemoryRunStore, type RunRecord } from './run-store.js';
import { InvalidRunTransitionError } from './state-machine.js';
import { LeaseLostError } from './distributed/fencing.js';

function makeRunRecord(overrides: Partial<RunRecord> = {}): RunRecord {
  const now = new Date().toISOString();
  return {
    runId: overrides.runId ?? 'run_1',
    status: overrides.status ?? 'queued',
    userPrompt: '排查故障',
    createdAt: now,
    updatedAt: now,
    ...overrides,
  };
}

async function createRunningRun(
  store: InMemoryRunStore,
  runId: string,
  extra: Partial<RunRecord> = {},
): Promise<RunRecord> {
  const now = new Date().toISOString();
  await store.createRunWithEvent(
    makeRunRecord({
      runId,
      status: 'queued',
      ...extra,
    }),
  );
  const res = await store.transitionRunWithEvent({
    runId,
    expectedStatuses: ['queued'],
    to: 'running',
    patch: {
      startedAt: now,
      leaseOwner: 'worker-1',
      leaseExpiresAt: new Date(Date.now() + 30_000).toISOString(),
      fencingToken: 1,
      attemptCount: extra.attemptCount ?? 1,
    },
    eventType: 'run.started',
  });
  return res!.run;
}

describe('Module 5 T4: InMemoryRunStore Approval Contract', () => {
  it('1. suspendRunForApproval: 迁入 waiting_approval、清租约、回退 attemptCount 并按序发送事件', async () => {
    const store = new InMemoryRunStore();
    await createRunningRun(store, 'run_s1', { attemptCount: 2 });

    const args = { title: 'DB down', meta: { tags: ['p0'] } };
    const { approval, run } = await store.suspendRunForApproval({
      runId: 'run_s1',
      step: 1,
      toolCallId: 'tc_1',
      toolName: 'createTicket',
      arguments: args,
      expiresAt: '2099-01-01T00:00:00.000Z',
      fence: { runId: 'run_s1', ownerId: 'worker-1', fencingToken: 1 },
    });

    // 深拷贝保护：外部修改不影响存储
    args.meta.tags.push('mutated');
    const storedApproval = await store.getApproval(approval.approvalId);
    expect(storedApproval?.arguments).toEqual({ title: 'DB down', meta: { tags: ['p0'] } });
    expect(approval.status).toBe('pending');
    expect(approval.approvalId).toMatch(/^apr_/);
    expect(approval.expiresAt).toBe('2099-01-01T00:00:00.000Z');

    expect(run.status).toBe('waiting_approval');
    expect(run.pendingApprovalId).toBe(approval.approvalId);
    expect(run.leaseOwner).toBeUndefined();
    expect(run.leaseExpiresAt).toBeUndefined();
    expect(run.attemptCount).toBe(1);

    const fetched = await store.getRun('run_s1');
    expect(fetched?.status).toBe('waiting_approval');
    expect(fetched?.pendingApprovalId).toBe(approval.approvalId);

    const incomplete = await store.listIncompleteRuns();
    expect(incomplete.map(r => r.runId)).toEqual([]);

    const events = await store.listEventsAfter('run_s1', 0);
    expect(events.map(e => e.type)).toEqual([
      'run.queued',
      'run.started',
      'approval.requested',
      'run.suspended',
    ]);
    expect(events[2]!.payload).toEqual({
      approvalId: approval.approvalId,
      step: 1,
      toolCallId: 'tc_1',
      toolName: 'createTicket',
      arguments: { title: 'DB down', meta: { tags: ['p0'] } },
      expiresAt: '2099-01-01T00:00:00.000Z',
    });
    expect(events[3]!.payload).toEqual({
      status: 'waiting_approval',
      approvalId: approval.approvalId,
      reason: 'tool_approval',
    });
  });

  it('2. suspendRunForApproval: fence 校验拦截、非法状态迁移、唯一约束与缺失 Run 均显式报错且不污染状态', async () => {
    const store = new InMemoryRunStore();
    await store.createRunWithEvent(makeRunRecord({ runId: 'run_q' }));
    await expect(
      store.suspendRunForApproval({
        runId: 'run_q',
        step: 1,
        toolCallId: 'tc_q',
        toolName: 't',
        arguments: {},
      }),
    ).rejects.toThrow(InvalidRunTransitionError);

    await expect(
      store.suspendRunForApproval({
        runId: 'missing',
        step: 1,
        toolCallId: 'tc_m',
        toolName: 't',
        arguments: {},
      }),
    ).rejects.toThrow(/not found/);

    await expect(
      store.suspendRunForApproval({
        runId: 'missing',
        step: 1,
        toolCallId: 'tc_m',
        toolName: 't',
        arguments: {},
        fence: { runId: 'missing', ownerId: 'worker-1', fencingToken: 1 },
      }),
    ).rejects.toThrow(LeaseLostError);

    await createRunningRun(store, 'run_f', { attemptCount: 1 });
    await expect(
      store.suspendRunForApproval({
        runId: 'run_f',
        step: 1,
        toolCallId: 'tc_f',
        toolName: 'createTicket',
        arguments: {},
        fence: { runId: 'run_f', ownerId: 'worker-1', fencingToken: 99 },
      }),
    ).rejects.toThrow(LeaseLostError);

    const afterFenceFail = await store.getRun('run_f');
    expect(afterFenceFail?.status).toBe('running');
    expect(afterFenceFail?.leaseOwner).toBe('worker-1');
    expect(await store.listApprovalsByRun('run_f')).toEqual([]);

    await store.suspendRunForApproval({
      runId: 'run_f',
      step: 1,
      toolCallId: 'tc_f',
      toolName: 'createTicket',
      arguments: {},
    });
    // 将 run 重新置为 running 后再插入同 (runId, step, toolCallId) 仍应被唯一约束拦住
    await store.transitionRunWithEvent({
      runId: 'run_f',
      to: 'queued',
      eventType: 'run.queued',
    });
    await store.transitionRunWithEvent({
      runId: 'run_f',
      to: 'running',
      eventType: 'run.started',
    });
    await expect(
      store.suspendRunForApproval({
        runId: 'run_f',
        step: 1,
        toolCallId: 'tc_f',
        toolName: 'createTicket',
        arguments: {},
      }),
    ).rejects.toThrow(/already exists/);
  });

  it('3. decideApproval: 首次生效、同 key 幂等重放、冲突矩阵与未知 ID 处理', async () => {
    const store = new InMemoryRunStore();
    expect(
      await store.decideApproval({
        approvalId: 'apr_unknown',
        decision: 'approved',
      }),
    ).toEqual({ kind: 'not_found' });

    await createRunningRun(store, 'run_d1', { attemptCount: 1 });
    const { approval } = await store.suspendRunForApproval({
      runId: 'run_d1',
      step: 1,
      toolCallId: 'tc_d1',
      toolName: 'createTicket',
      arguments: { title: 't1' },
    });

    const applied = await store.decideApproval({
      approvalId: approval.approvalId,
      decision: 'approved',
      decidedBy: 'alice',
      comment: 'ok',
      idempotencyKey: 'idem-1',
    });
    expect(applied.kind).toBe('applied');
    if (applied.kind !== 'applied') return;
    expect(applied.approval.status).toBe('approved');
    expect(applied.approval.decidedBy).toBe('alice');
    expect(applied.approval.decisionComment).toBe('ok');
    expect(applied.approval.decisionIdempotencyKey).toBe('idem-1');
    expect(applied.approval.decidedAt).toBeDefined();
    expect(applied.run.status).toBe('queued');
    expect(applied.run.pendingApprovalId).toBeUndefined();
    expect(applied.run.attemptCount).toBe(0);
    expect(applied.run.nextAttemptAt).toBeDefined();

    const afterApplyEvents = await store.listEventsAfter('run_d1', 0);
    expect(afterApplyEvents.slice(-2).map(e => e.type)).toEqual([
      'approval.decided',
      'run.queued',
    ]);
    expect(afterApplyEvents[afterApplyEvents.length - 2]!.payload).toEqual({
      approvalId: approval.approvalId,
      decision: 'approved',
      decidedBy: 'alice',
      comment: 'ok',
    });
    expect(afterApplyEvents[afterApplyEvents.length - 1]!.payload).toEqual({
      status: 'queued',
      reason: 'approval_decided',
      approvalId: approval.approvalId,
    });

    // 同 idempotencyKey + 同 decision -> idempotent，不追加新事件
    const idem = await store.decideApproval({
      approvalId: approval.approvalId,
      decision: 'approved',
      idempotencyKey: 'idem-1',
    });
    expect(idem.kind).toBe('idempotent');
    expect((await store.listEventsAfter('run_d1', 0)).length).toBe(afterApplyEvents.length);

    // 同 idempotencyKey + 不同 decision -> conflict
    const diffDecision = await store.decideApproval({
      approvalId: approval.approvalId,
      decision: 'rejected',
      idempotencyKey: 'idem-1',
    });
    expect(diffDecision.kind).toBe('conflict');

    // 无 idempotencyKey 重复提交 -> conflict
    const noKey = await store.decideApproval({
      approvalId: approval.approvalId,
      decision: 'approved',
    });
    expect(noKey.kind).toBe('conflict');

    // Run 状态非 waiting_approval 但审批单仍 pending -> conflict
    await createRunningRun(store, 'run_d2');
    const s2 = await store.suspendRunForApproval({
      runId: 'run_d2',
      step: 1,
      toolCallId: 'tc_d2',
      toolName: 'createTicket',
      arguments: {},
    });
    await store.transitionRunWithEvent({
      runId: 'run_d2',
      to: 'queued',
      eventType: 'run.queued',
    });
    const badStateRes = await store.decideApproval({
      approvalId: s2.approval.approvalId,
      decision: 'approved',
    });
    expect(badStateRes.kind).toBe('conflict');
  });

  it('4. commitStepCheckpoint & loadRecoveryState: 深拷贝 pendingApproval、匹配 approvalResolution 与同 step 覆盖清除', async () => {
    const store = new InMemoryRunStore();
    await createRunningRun(store, 'run_rec');
    const { approval } = await store.suspendRunForApproval({
      runId: 'run_rec',
      step: 1,
      toolCallId: 'tc_r',
      toolName: 'createTicket',
      arguments: { a: 1 },
    });

    const pending = {
      step: 1,
      toolCall: { id: 'tc_r', name: 'createTicket', arguments: { a: 1 } },
      remainingToolCalls: [{ id: 'tc_next', name: 'postNotice', arguments: { ch: '#ops' } }],
    };
    await store.commitStepCheckpoint({
      runId: 'run_rec',
      step: 1,
      newMessages: [
        { msgSeq: 1, message: { role: 'user', content: 'hi' } },
      ],
      checkpoint: {
        step: 1,
        lastMsgSeq: 1,
        usage: { inputTokens: 10, outputTokens: 5, totalTokens: 15 },
        observedLogLines: [3],
        callSignatureCounts: {},
        pendingApproval: pending,
      },
    });
    pending.remainingToolCalls.push({ id: 'mutated', name: 'x', arguments: { ch: '#mutated' } });

    const beforeDecision = await store.loadRecoveryState('run_rec');
    expect(beforeDecision?.pendingApproval?.remainingToolCalls).toEqual([
      { id: 'tc_next', name: 'postNotice', arguments: { ch: '#ops' } },
    ]);
    expect(beforeDecision?.approvalResolution).toBeUndefined();

    await store.decideApproval({
      approvalId: approval.approvalId,
      decision: 'rejected',
      decidedBy: 'bob',
      comment: 'no',
    });

    const afterDecision = await store.loadRecoveryState('run_rec');
    expect(afterDecision?.pendingApproval?.toolCall.id).toBe('tc_r');
    expect(afterDecision?.approvalResolution).toEqual({
      approvalId: approval.approvalId,
      toolCallId: 'tc_r',
      decision: 'rejected',
      decidedBy: 'bob',
      comment: 'no',
    });

    // 同 step 覆盖写入且不带 pendingApproval -> 清除旧 pendingApproval
    await store.commitStepCheckpoint({
      runId: 'run_rec',
      step: 1,
      newMessages: [
        { msgSeq: 2, message: { role: 'tool', toolCallId: 'tc_r', toolName: 'createTicket', content: '{}' } },
      ],
      checkpoint: {
        step: 1,
        lastMsgSeq: 2,
        usage: { inputTokens: 10, outputTokens: 5, totalTokens: 15 },
        observedLogLines: [3],
        callSignatureCounts: {},
      },
    });
    const cleared = await store.loadRecoveryState('run_rec');
    expect(cleared?.pendingApproval).toBeUndefined();
    expect(cleared?.approvalResolution).toBeUndefined();
    expect(cleared?.messages).toHaveLength(2);
  });

  it('5. waiting_approval -> cancelled 联动取消未决审批单并拒绝后续决策', async () => {
    const store = new InMemoryRunStore();
    await createRunningRun(store, 'run_cancel');
    const { approval } = await store.suspendRunForApproval({
      runId: 'run_cancel',
      step: 1,
      toolCallId: 'tc_c',
      toolName: 'createTicket',
      arguments: {},
    });

    const cancelled = await store.transitionRunWithEvent({
      runId: 'run_cancel',
      expectedStatuses: ['waiting_approval'],
      to: 'cancelled',
      patch: { stopReason: 'cancelled', finishedAt: new Date().toISOString() },
      eventType: 'run.cancelled',
      eventPayload: { status: 'cancelled', reason: 'user_cancelled' },
    });
    expect(cancelled?.applied).toBe(true);
    expect(cancelled?.run.pendingApprovalId).toBeUndefined();

    const updatedApproval = await store.getApproval(approval.approvalId);
    expect(updatedApproval?.status).toBe('cancelled');
    expect(updatedApproval?.decidedAt).toBeDefined();

    const events = await store.listEventsAfter('run_cancel', 0);
    expect(events.slice(-2).map(e => e.type)).toEqual(['approval.decided', 'run.cancelled']);
    expect(events[events.length - 2]!.payload).toEqual({
      approvalId: approval.approvalId,
      decision: 'cancelled',
      reason: 'user_cancelled',
    });

    const lateDecision = await store.decideApproval({
      approvalId: approval.approvalId,
      decision: 'approved',
    });
    expect(lateDecision.kind).toBe('conflict');
  });

  it('6. reapExpiredApprovals: 仅收敛已到期审批单并将对应 Run 置为 failed(approval_expired)', async () => {
    const store = new InMemoryRunStore();
    await createRunningRun(store, 'run_exp');
    await createRunningRun(store, 'run_live');
    await createRunningRun(store, 'run_no_exp');

    const { approval: expApproval } = await store.suspendRunForApproval({
      runId: 'run_exp',
      step: 1,
      toolCallId: 'tc_exp',
      toolName: 'createTicket',
      arguments: {},
      expiresAt: '2026-01-01T00:00:00.000Z',
    });
    const { approval: liveApproval } = await store.suspendRunForApproval({
      runId: 'run_live',
      step: 1,
      toolCallId: 'tc_live',
      toolName: 'createTicket',
      arguments: {},
      expiresAt: '2026-01-02T00:00:00.000Z',
    });
    const { approval: noExpApproval } = await store.suspendRunForApproval({
      runId: 'run_no_exp',
      step: 1,
      toolCallId: 'tc_no_exp',
      toolName: 'createTicket',
      arguments: {},
    });

    const res = await store.reapExpiredApprovals(new Date('2026-01-01T00:00:00.000Z'));
    expect(res).toEqual({
      expiredApprovalIds: [expApproval.approvalId],
      failedRunIds: ['run_exp'],
    });

    expect((await store.getApproval(expApproval.approvalId))?.status).toBe('expired');
    expect((await store.getApproval(liveApproval.approvalId))?.status).toBe('pending');
    expect((await store.getApproval(noExpApproval.approvalId))?.status).toBe('pending');

    const failedRun = await store.getRun('run_exp');
    expect(failedRun?.status).toBe('failed');
    expect(failedRun?.stopReason).toBe('approval_expired');
    expect(failedRun?.pendingApprovalId).toBeUndefined();
    expect(failedRun?.finishedAt).toBe('2026-01-01T00:00:00.000Z');

    const events = await store.listEventsAfter('run_exp', 0);
    expect(events.slice(-2).map(e => e.type)).toEqual(['approval.decided', 'run.failed']);
    expect(events[events.length - 2]!.payload).toEqual({
      approvalId: expApproval.approvalId,
      decision: 'expired',
      reason: 'approval_expired',
    });
    expect(events[events.length - 1]!.payload).toMatchObject({
      status: 'failed',
      stopReason: 'approval_expired',
      approvalId: expApproval.approvalId,
    });

    const lateDecision = await store.decideApproval({
      approvalId: expApproval.approvalId,
      decision: 'approved',
    });
    expect(lateDecision.kind).toBe('conflict');
  });

  it('7. listApprovalsByRun: 按 createdAt 升序返回且返回对象隔离外部修改', async () => {
    const store = new InMemoryRunStore();
    await createRunningRun(store, 'run_list');
    const a1 = await store.suspendRunForApproval({
      runId: 'run_list',
      step: 1,
      toolCallId: 'tc_1',
      toolName: 't1',
      arguments: { step: 1 },
    });
    await store.decideApproval({ approvalId: a1.approval.approvalId, decision: 'approved' });
    await store.transitionRunWithEvent({
      runId: 'run_list',
      to: 'running',
      eventType: 'run.started',
    });
    const a2 = await store.suspendRunForApproval({
      runId: 'run_list',
      step: 2,
      toolCallId: 'tc_2',
      toolName: 't2',
      arguments: { step: 2 },
    });

    const list = await store.listApprovalsByRun('run_list');
    expect(list.map(a => a.approvalId)).toEqual([a1.approval.approvalId, a2.approval.approvalId]);
    list[0]!.toolName = 'mutated';
    expect((await store.getApproval(a1.approval.approvalId))?.toolName).toBe('t1');
  });
});
