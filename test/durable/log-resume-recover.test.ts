// appendRunLog, auditPageFromLog, withoutLog, resume/rerun state, recovery.

import {
  appendRunLog,
  auditAction,
  auditPageFromLog,
  downstreamNodeIds,
  InMemoryRunStore,
  isActiveRunStatus,
  markInterrupted,
  recoverInterruptedRuns,
  rerunState,
  resumeStateFromRecord,
  sampleRunRecord,
  trimRunLogs,
  withoutLog,
  type RunLogEntry,
} from '../../src/durable';
import { approvalPipeline, forkJoinPipeline } from './helpers';

const entry = (seq: number, eventType: string, extra: Partial<RunLogEntry> = {}): RunLogEntry => ({
  seq,
  at: `2026-03-01T00:00:${String(seq).padStart(2, '0')}.000Z`,
  eventType,
  ...extra,
});

describe('trimRunLogs', () => {
  const lines = (from: number, n: number) => Array.from({ length: n }, (_, i) => entry(from + i, 'e'));
  const runs = () => [
    { id: 'old-done', status: 'completed', log: lines(1, 3) },
    { id: 'busy', status: 'running', log: lines(1, 3) },
    { id: 'me', status: 'running', log: lines(1, 3) },
    { id: 'old-failed', status: 'failed', log: lines(1, 3) },
  ];
  const sizes = (rs: { id: string; log?: RunLogEntry[] }[]) => rs.map((r) => r.log?.length ?? 0);

  it('returns the same runs when under the total, without mutating', () => {
    const input = runs();
    const out = trimRunLogs(input, 12, { keep: 'me' });
    expect(out).not.toBe(input);
    out.forEach((r, i) => expect(r).toBe(input[i]));
  });

  it('drops the oldest lines of idle runs first, then other active runs, then keep', () => {
    const input = runs();
    const idle = trimRunLogs(input, 8, { keep: 'me' });
    expect(sizes(idle)).toEqual([0, 3, 3, 2]);
    expect(idle[3].log?.map((e) => e.seq)).toEqual([2, 3]);
    expect(sizes(input)).toEqual([3, 3, 3, 3]);
    expect(idle[1]).toBe(input[1]);
    expect(sizes(trimRunLogs(input, 4, { keep: 'me' }))).toEqual([0, 1, 3, 0]);
    const last = trimRunLogs(input, 2, { keep: 'me' });
    expect(sizes(last)).toEqual([0, 0, 2, 0]);
    expect(last[2].log?.map((e) => e.seq)).toEqual([2, 3]);
    expect(sizes(trimRunLogs(input, -1, { keep: 'me' }))).toEqual([0, 0, 0, 0]);
  });

  it('without keep, every run is "other"; isActive overrides the status test', () => {
    expect(sizes(trimRunLogs(runs(), 5))).toEqual([0, 2, 3, 0]);
    const mixed: { id: string; status?: string; log?: RunLogEntry[] }[] = [{ id: 'x' }, { id: 'y', status: 'idle', log: lines(1, 2) }, ...runs()];
    const out = trimRunLogs(mixed, 9, {
      keep: 'me',
      isActive: (r) => r.id === 'old-done',
    });
    expect(sizes(out)).toEqual([0, 0, 3, 0, 3, 3]);
  });
});

describe('appendRunLog / withoutLog', () => {
  it('keeps the newest lines under the cap', () => {
    const r: { log?: RunLogEntry[] } = {};
    for (let i = 1; i <= 5; i++) appendRunLog(r, entry(i, 'e'), 3);
    expect(r.log?.map((e) => e.seq)).toEqual([3, 4, 5]);
    expect(appendRunLog({} as { log?: RunLogEntry[] }, entry(1, 'e'), 0).log).toEqual([]);
    expect(appendRunLog({} as { log?: RunLogEntry[] }, entry(1, 'e')).log).toHaveLength(1);
  });
  it('drops the log from a record', () => {
    expect(withoutLog({ id: 'x', log: [] })).toEqual({ id: 'x' });
    expect(withoutLog(null)).toBeNull();
  });
});

describe('auditPageFromLog', () => {
  const log = [
    entry(1, 'pipeline.start', { actor: 'alice', status: 'pending' }),
    entry(2, 'pipeline:step:started', { stepId: 'a', status: 'running' }),
    entry(3, 'pipeline:step:failed', { stepId: 'a', status: 'failed', message: 'boom', detail: { code: 'x' } }),
    entry(4, 'pipeline.approve', { stepId: 'g', status: 'awaiting', detail: { decision: 'reject' }, actor: 'bob' }),
    entry(5, 'pipeline:run:completed', { status: 'rejected' }),
  ];

  it('pages newest first with ui-components AuditRow fields', () => {
    const page = auditPageFromLog({ id: 'run-1', pipelineId: 'p', log }, { limit: 2 });
    expect(page.items.map((i) => i.auditId)).toEqual(['run-1:5', 'run-1:4']);
    expect(page.nextCursor).toBe('4');
    expect(page.items[0]).toMatchObject({ action: 'pipeline.run.completed', outcome: 'rejected', actorUserId: 'executor', pipelineId: 'p', runId: 'run-1' });
    expect(page.items[1]).toMatchObject({ decision: 'rejected', actorUserId: 'bob', details: { stepId: 'g', status: 'awaiting' } });
    const next = auditPageFromLog({ id: 'run-1', pipelineId: 'p', log }, { limit: '2', cursor: page.nextCursor });
    expect(next.items.map((i) => i.trace?.seq)).toEqual([3, 2]);
    expect(next.items[0]).toMatchObject({ outcome: 'error', trace: { seq: 3, stepId: 'a', status: 'failed', message: 'boom', code: 'x' } });
  });

  it('filters by time and action, from a bare log', () => {
    const page = auditPageFromLog(log, { since: log[1].at, until: log[3].at, actions: ['pipeline.step.started', 'pipeline.approve'] }, {
      runId: 'r',
      pipelineId: 'p',
      defaultActor: 'sys',
    });
    expect(page.items.map((i) => i.trace?.seq)).toEqual([4, 2]);
    expect(page.items[1].actorUserId).toBe('sys');
    expect(page.nextCursor).toBeUndefined();
    const bare = auditPageFromLog(log, { limit: 1000, since: 'not a date' });
    expect(bare.items).toHaveLength(5);
    expect(bare.items[0]).toMatchObject({ auditId: 'run:5', pipelineId: '' });
    expect(bare.items[0].runId).toBeUndefined();
    expect(auditPageFromLog({ id: 'x', pipelineId: 'p' }).items).toEqual([]);
    expect(auditPageFromLog(log, { actions: 'pipeline.approve,' }).items).toHaveLength(1);
    expect(auditAction('pipeline:step:failed')).toBe('pipeline.step.failed');
  });
});

describe('resumeStateFromRecord / rerunState', () => {
  it('starts from the trigger without a checkpoint and carries the trigger', () => {
    const r = sampleRunRecord('run-0001', {
      definition: approvalPipeline(),
      triggerPayload: { x: 1 },
      triggeredBy: { userId: 'u' },
      replays: 2,
    });
    expect(resumeStateFromRecord(r)).toMatchObject({
      runId: 'run-0001',
      currentStepIds: ['trigger'],
      context: { steps: {} },
      steps: {},
      sequenceNumber: 0,
      completedStepCount: 0,
      triggeredBy: { userId: 'u', triggerType: 'manual', payload: { x: 1 } },
      replayAttempts: 2,
    });
    const noTrigger = sampleRunRecord('run-0002');
    expect(resumeStateFromRecord(noTrigger).currentStepIds).toEqual(['trigger']);
    expect(resumeStateFromRecord(noTrigger).triggeredBy).toEqual({ triggerType: 'manual', payload: {} });
  });

  it('merges saved decisions into unfinished approval steps and rebuilds context from outputs', () => {
    const r = sampleRunRecord('run-0001', {
      definition: approvalPipeline(),
      steps: {
        a: { status: 'completed', replay: 0 },
        gate: {
          status: 'awaiting',
          replay: 0,
          approvals: [
            { userId: 'u', decision: 'approve', at: 'A', comment: 'c', scope: 's', verified: true },
            { userId: 'v', decision: 'approve', at: 'B', verified: true },
            { userId: 'x', decision: 'approve', at: 'C' },
          ],
        },
        b: { status: 'pending', replay: 0, approvals: [] },
      },
      checkpoint: {
        sequenceNumber: 2,
        currentStepIds: ['gate'],
        completedStepCount: 1,
        steps: {
          a: { nodeId: 'a', status: 'completed', output: { v: 1 } },
          gate: { nodeId: 'gate', status: 'awaiting', approvals: [{ userId: 'v', decision: 'approve', at: 'B' }] },
        },
        joinStates: {},
        firedJoins: [],
      },
    });
    const s = resumeStateFromRecord(r);
    expect(s.context).toEqual({ steps: { a: { v: 1 } }, v: 1 });
    expect(s.steps?.gate.approvals).toEqual([
      { userId: 'v', decision: 'approve', at: 'B' },
      { userId: 'u', decision: 'approve', comment: 'c', at: 'A' },
    ]);
    r.checkpoint!.steps = {};
    expect(resumeStateFromRecord(r).steps?.gate).toMatchObject({ nodeId: 'gate', status: 'pending' });
    r.checkpoint!.context = { kept: true };
    expect(resumeStateFromRecord(r).context).toEqual({ kept: true });
  });

  it('rerunState rewinds via distributed-core, keeping a non-re-run branch’s join arrival', () => {
    const def = forkJoinPipeline();
    const done = (id: string) => ({ nodeId: id, status: 'completed' as const, output: { [id]: 1 }, sourceHandle: 'out' });
    const r = sampleRunRecord('run-0001', {
      definition: def,
      status: 'completed',
      steps: Object.fromEntries(['fork', 'left', 'right', 'join', 'after'].map((id) => [id, { status: 'completed', replay: 0 }])),
      checkpoint: {
        sequenceNumber: 6,
        currentStepIds: ['after'],
        completedStepCount: 6,
        steps: Object.fromEntries(['trigger', 'fork', 'left', 'right', 'join', 'after'].map((id) => [id, done(id)])),
        joinStates: {},
        firedJoins: ['join'],
      },
    });
    const s = rerunState(r, 'right');
    expect(s.currentStepIds).toEqual(['right']);
    expect(s.firedJoins).toEqual([]);
    expect(s.joinStates?.join.map((a) => a.sourceStepId)).toEqual(['left']);
    expect(s.steps?.right.status).toBe('pending');
    expect(s.steps?.left.status).toBe('completed');
    expect(s.replayAttempts).toBe(1);
    expect(() => rerunState(r, 'nope')).toThrow();
    expect([...downstreamNodeIds(def, 'right')].sort()).toEqual(['after', 'join', 'right']);
  });
});

describe('recoverInterruptedRuns', () => {
  const at = (ms: number) => new Date(ms).toISOString();

  it('claims and launches active runs; skips, windows and interrupts the rest', async () => {
    const store = new InMemoryRunStore();
    const now = Date.parse('2026-04-01T00:00:00.000Z');
    const seed = (id: string, status: string, updatedMs = now) =>
      store.transact(id, `seed-${id}`, () => sampleRunRecord(id, { status: status as never, updatedAt: at(updatedMs) }));
    await seed('fresh', 'running');
    await seed('old', 'awaiting_approval', now - 60_000);
    await seed('mine', 'running');
    await seed('broken', 'pending');
    await seed('lost', 'running');
    await seed('done', 'completed');
    await store.claim('lost', 'other', 1);
    const launched: string[] = [];
    const res = await recoverInterruptedRuns({
      store,
      owner: 'me',
      now: () => now,
      window: 10_000,
      skip: (r) => r.id === 'mine',
      claim: (r) => (r.id === 'lost' ? Promise.resolve(null) : store.claim(r.id, 'me', r.epoch)),
      launch: (r) => {
        if (r.id === 'broken') throw new Error('nope');
        launched.push(r.id);
      },
    });
    expect(res).toEqual({
      scanned: 5,
      resumed: ['fresh'],
      interrupted: ['old', 'broken'],
      claimLost: ['lost'],
      skipped: ['mine'],
    });
    expect(launched).toEqual(['fresh']);
    expect(await store.get('fresh')).toMatchObject({ epoch: 2, owner: 'me' });
    expect(await store.get('old')).toMatchObject({ status: 'interrupted', error: { message: expect.stringMatching(/recovery window/) } });
    expect(await store.get('broken')).toMatchObject({ status: 'interrupted', error: { message: 'Could not resume after restart: nope' } });
    expect((await store.get('broken'))?.log?.at(-1)).toMatchObject({ eventType: 'pipeline:run:interrupted' });
  });

  it('uses store.claim by default and treats a throwing claim as lost', async () => {
    const store = new InMemoryRunStore();
    await store.transact('a', 's', () => sampleRunRecord('a', { status: 'running' }));
    const res = await recoverInterruptedRuns({ store, launch: () => {} });
    expect(res.resumed).toEqual(['a']);
    expect((await store.get('a'))?.owner).toBe('local');
    const res2 = await recoverInterruptedRuns({
      store,
      launch: () => {},
      claim: () => Promise.reject(new Error('x')),
    });
    expect(res2.claimLost).toEqual(['a']);
  });

  it("onUnrecoverable: 'interrupt' marks a lost-claim run interrupted; 'skip' leaves it", async () => {
    const seedLost = async () => {
      const store = new InMemoryRunStore();
      await store.transact('lost', 's', () => sampleRunRecord('lost', { status: 'running' }));
      await store.transact('gone', 's2', () => sampleRunRecord('gone', { status: 'running' }));
      return store;
    };
    const lostClaim = (store: InMemoryRunStore) => async (r: { id: string }) => {
      // Another process finished 'gone' between the scan and the claim.
      if (r.id === 'gone') await store.transact('gone', 'fin', (cur) => ({ ...cur!, status: 'completed' }));
      return null;
    };
    const skipStore = await seedLost();
    const skipped = await recoverInterruptedRuns({ store: skipStore, launch: () => {}, claim: lostClaim(skipStore) });
    expect(skipped).toMatchObject({ claimLost: ['lost', 'gone'], interrupted: [] });
    expect((await skipStore.get('lost'))?.status).toBe('running');

    const store = await seedLost();
    const res = await recoverInterruptedRuns({
      store,
      launch: () => {},
      claim: lostClaim(store),
      onUnrecoverable: 'interrupt',
    });
    expect(res).toMatchObject({ claimLost: ['lost', 'gone'], interrupted: ['lost'], resumed: [] });
    const rec = await store.get('lost');
    expect(rec).toMatchObject({ status: 'interrupted', error: { message: 'Could not resume after restart: Pipeline run moved' } });
    expect(rec?.log?.at(-1)).toMatchObject({ eventType: 'pipeline:run:interrupted' });
    expect((await store.get('gone'))?.status).toBe('completed');
  });

  it('a run that cannot launch (missing definition) is interrupted in both modes', async () => {
    for (const mode of ['skip', 'interrupt'] as const) {
      const store = new InMemoryRunStore();
      await store.transact('a', 's', () => sampleRunRecord('a', { status: 'running' }));
      const res = await recoverInterruptedRuns({
        store,
        onUnrecoverable: mode,
        launch: () => {
          throw new Error('Pipeline definition missing');
        },
      });
      expect(res).toMatchObject({ resumed: [], interrupted: ['a'], claimLost: [] });
      expect((await store.get('a'))?.status).toBe('interrupted');
    }
  });

  it('markInterrupted is idempotent per epoch and leaves finished runs alone', async () => {
    const store = new InMemoryRunStore();
    await store.transact('a', 's', () => sampleRunRecord('a', { status: 'completed' }));
    expect((await markInterrupted(store, { id: 'a', epoch: 1 }, 'r')).changed).toBe(false);
    expect((await markInterrupted(store, { id: 'missing', epoch: 1 }, 'r')).record).toBeNull();
    expect(isActiveRunStatus('running')).toBe(true);
    expect(isActiveRunStatus('interrupted')).toBe(false);
  });
});
