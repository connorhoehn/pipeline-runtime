// foldPipelineEvent, slimCheckpoint, commitRunChange, runLogEntry, pipelineEventFrame.

import {
  commitRunChange,
  foldPipelineEvent,
  FOLDED_EVENT_TYPES,
  pipelineEventFrame,
  runLogEntry,
  slimCheckpoint,
  type DurableRunRecord,
} from '../../src/durable';
import { approvalPipeline, gateBesidePipeline, linearPipeline } from './helpers';

const T = '2026-02-01T00:00:00.000Z';
function record(def = approvalPipeline(), over: Partial<DurableRunRecord> = {}): DurableRunRecord {
  return {
    id: 'run-0001',
    pipelineId: def.id,
    status: 'pending',
    startedAt: T,
    updatedAt: T,
    replays: 0,
    epoch: 1,
    runSeq: 0,
    revision: 1,
    definition: def,
    steps: Object.fromEntries(def.nodes.filter((n) => n.type !== 'trigger').map((n) => [n.id, { status: 'pending', replay: 0 }])),
    checkpoint: null,
    meta: { workId: 'w' },
    ...over,
  } as DurableRunRecord;
}

describe('foldPipelineEvent', () => {
  it('folds exactly the documented event set', () => {
    expect(FOLDED_EVENT_TYPES).toHaveLength(10);
    const r = record();
    for (const type of ['pipeline:step:skipped', 'pipeline:llm:token', 'pipeline:run:cancelled'])
      expect(foldPipelineEvent(r, type, {}, T)).toEqual({ record: r, changed: false });
  });

  it('ignores steps the record does not track and leaves the input untouched', () => {
    const r = record();
    expect(foldPipelineEvent(r, 'pipeline:step:started', { stepId: 'trigger', at: T }, T).changed).toBe(false);
    const out = foldPipelineEvent(r, 'pipeline:step:started', { stepId: 'a', at: T }, T);
    expect(out.changed).toBe(true);
    expect(r.steps.a.status).toBe('pending');
    expect(out.record.steps.a).toEqual({ status: 'running', startedAt: T, replay: 0 });
    expect(out.change).toMatchObject({ eventType: 'pipeline:step:started', stepId: 'a', status: 'running', runSeq: 1, at: T });
    expect(out.record).toMatchObject({ revision: 2, runSeq: 1, updatedAt: T });
    expect(out.record.log).toHaveLength(1);
  });

  it('run started/resumed set running; a run resumed while it waits for a person does not change', () => {
    expect(foldPipelineEvent(record(), 'pipeline:run:started', {}, T).record.status).toBe('running');
    expect(foldPipelineEvent(record(), 'pipeline:run:resumed', {}, T).record.status).toBe('running');
    const waiting = record(undefined, { status: 'awaiting_approval' });
    expect(foldPipelineEvent(waiting, 'pipeline:run:started', {}, T).record.status).toBe('awaiting_approval');
    expect(foldPipelineEvent(waiting, 'pipeline:run:resumed', {}, T)).toEqual({ record: waiting, changed: false });
  });

  it('a resume re-entering the gate the record waits at is the same wait: no change, so no frame', () => {
    const waiting = record(undefined, { status: 'awaiting_approval', revision: 7, runSeq: 7 });
    waiting.steps.gate = { status: 'awaiting', replay: 0, startedAt: '2026-01-01T00:00:00.000Z' };
    for (const type of ['pipeline:step:started', 'pipeline:approval:requested'])
      expect(foldPipelineEvent(waiting, type, { stepId: 'gate', at: T }, T)).toEqual({ record: waiting, changed: false });
    // A gate the record does not wait at (an interrupted run resumed by a person) starts again.
    const resumed = { ...waiting, status: 'running' as const };
    const out = foldPipelineEvent(resumed, 'pipeline:step:started', { stepId: 'gate', at: T }, T);
    expect(out.changed).toBe(true);
    expect(out.record.steps.gate).toMatchObject({ status: 'running', startedAt: T });
  });

  it('a gate completed after a re-entry lasts its whole wait; any other step keeps the executor duration', () => {
    const waiting = record(undefined, { status: 'awaiting_approval' });
    waiting.steps.gate = { status: 'awaiting', replay: 0, startedAt: '2026-01-31T00:00:00.000Z' };
    const gate = foldPipelineEvent(waiting, 'pipeline:step:completed', { stepId: 'gate', at: T, durationMs: 1000, output: { decision: 'approve' } }, T);
    expect(gate.record.steps.gate.durationMs).toBe(86_400_000);
    // The executor's own start (no restart in between): its duration stands.
    waiting.steps.gate.startedAt = '2026-01-31T23:59:59.000Z';
    expect(foldPipelineEvent(waiting, 'pipeline:step:completed', { stepId: 'gate', at: T, durationMs: 1000, output: {} }, T).record.steps.gate.durationMs).toBe(1000);
    const work = record(undefined, { status: 'running' });
    work.steps.a = { status: 'running', replay: 0, startedAt: '2026-01-01T00:00:00.000Z' };
    expect(foldPipelineEvent(work, 'pipeline:step:completed', { stepId: 'a', at: T, durationMs: 5, output: {} }, T).record.steps.a.durationMs).toBe(5);
  });

  it('step started clears the previous outcome but keeps replay and meta', () => {
    const r = record();
    r.steps.a = { status: 'failed', error: 'x', code: 'c', completedAt: T, durationMs: 3, outputs: {}, replay: 2, meta: { k: 1 } };
    expect(foldPipelineEvent(r, 'pipeline:step:started', { stepId: 'a', at: 'S' }, T).record.steps.a).toEqual({
      status: 'running',
      startedAt: 'S',
      replay: 2,
      meta: { k: 1 },
    });
  });

  it('step completed keeps the keyed output, or the whole output', () => {
    const r = record(undefined, { status: 'awaiting_approval' });
    const keyed = foldPipelineEvent(r, 'pipeline:step:completed', { stepId: 'a', at: 'C', durationMs: 5, output: { a: { v: 1 }, other: 2 } }, T);
    expect(keyed.record.steps.a).toMatchObject({ status: 'completed', completedAt: 'C', durationMs: 5, outputs: { v: 1 } });
    expect(keyed.record.status).toBe('running');
    expect(foldPipelineEvent(r, 'pipeline:step:completed', { stepId: 'a', output: { v: 2 } }, T).record.steps.a.outputs).toEqual({ v: 2 });
    expect(foldPipelineEvent(r, 'pipeline:step:completed', { stepId: 'a', output: 'text' }, T).record.steps.a.outputs).toBe('text');
  });

  it('approval completion keeps host fields from approve()', () => {
    const r = record();
    r.steps.gate.approvals = [{ userId: 'u', decision: 'approve', at: 'A', scope: { setId: 's' } }];
    const out = foldPipelineEvent(r, 'pipeline:step:completed', {
      stepId: 'gate',
      output: { decision: 'approve', comment: 'fine', approvals: [{ userId: 'u', decision: 'approve', at: 'B' }, { userId: 'v', decision: 'approve', at: 'C' }] },
    }, T);
    expect(out.record.steps.gate.outputs).toEqual({ decision: 'approve', comment: 'fine' });
    expect(out.record.steps.gate.approvals).toEqual([
      { userId: 'u', decision: 'approve', at: 'B', scope: { setId: 's' } },
      { userId: 'v', decision: 'approve', at: 'C' },
    ]);
    expect(out.record.log?.[0]).toMatchObject({ message: 'Approved', detail: { decision: 'approve', comment: 'fine' } });
    const bare = foldPipelineEvent(record(), 'pipeline:step:completed', { stepId: 'gate', output: { decision: 'reject' } }, T);
    expect(bare.record.steps.gate.outputs).toEqual({ decision: 'reject' });
    expect(bare.record.log?.[0].message).toBe('Rejected');
  });

  it('step failed records the error, the failure code and meta', () => {
    const out = foldPipelineEvent(record(), 'pipeline:step:failed', { stepId: 'a', error: 'x'.repeat(3000), at: 'F', durationMs: 1 }, T, {
      failure: { code: 'blocked', meta: { resolve: 'r' } },
    });
    expect(out.record.steps.a).toMatchObject({ status: 'failed', code: 'blocked', meta: { resolve: 'r' } });
    expect(out.record.steps.a.error).toHaveLength(2000);
    expect(out.record.log?.[0]).toMatchObject({ detail: { code: 'blocked' } });
    expect(out.record.log?.[0].message).toHaveLength(500);
    const plain = foldPipelineEvent(record(), 'pipeline:step:failed', { stepId: 'a' }, T);
    expect(plain.record.steps.a).toMatchObject({ error: 'Step failed', code: 'failed' });
  });

  it('approval requested and recorded', () => {
    const req = foldPipelineEvent(record(), 'pipeline:approval:requested', { stepId: 'gate' }, T).record;
    expect(req.status).toBe('awaiting_approval');
    expect(req.steps.gate.status).toBe('awaiting');
    const rec = foldPipelineEvent(req, 'pipeline:approval:recorded', { stepId: 'gate', userId: 'u', decision: 'approve', comment: 'c', at: 'R' }, T);
    expect(rec.record.status).toBe('running');
    expect(rec.record.steps.gate.approvals).toEqual([{ userId: 'u', decision: 'approve', comment: 'c', at: 'R', verified: true }]);
    const again = foldPipelineEvent(rec.record, 'pipeline:approval:recorded', { stepId: 'gate', userId: 'u', decision: 'approve', at: 'S' }, T);
    expect(again.record.steps.gate.approvals).toHaveLength(1);
    expect(foldPipelineEvent(req, 'pipeline:approval:recorded', { stepId: 'gate', reason: 'duplicate' }, T).changed).toBe(false);
  });

  it('a step completing while another awaits a person keeps the run awaiting', () => {
    // The order behind a run that could not be approved: the gate waits, a
    // step beside it starts and completes, then the person decides.
    let r = record(gateBesidePipeline(), { status: 'running' });
    r = foldPipelineEvent(r, 'pipeline:step:started', { stepId: 'gate' }, T).record;
    r = foldPipelineEvent(r, 'pipeline:step:started', { stepId: 'side' }, T).record;
    r = foldPipelineEvent(r, 'pipeline:approval:requested', { stepId: 'gate' }, T).record;
    expect(r.status).toBe('awaiting_approval');
    const done = foldPipelineEvent(r, 'pipeline:step:completed', { stepId: 'side', output: {}, durationMs: 5 }, T);
    expect(done.changed).toBe(true);
    expect(done.record.steps.side.status).toBe('completed');
    expect(done.record.status).toBe('awaiting_approval');
    expect(done.record.steps.gate.status).toBe('awaiting');
    // The decision ends the wait; the gate's own completion follows.
    const decided = foldPipelineEvent(done.record, 'pipeline:approval:recorded', { stepId: 'gate', userId: 'u', decision: 'approve', at: 'R' }, T).record;
    expect(decided.status).toBe('running');
    expect(foldPipelineEvent(decided, 'pipeline:step:completed', { stepId: 'gate', output: {}, durationMs: 9 }, T).record.status).toBe('running');
  });

  it('a decision on one gate keeps the run awaiting while another gate waits', () => {
    let r = record(gateBesidePipeline(), { status: 'running' });
    r = foldPipelineEvent(r, 'pipeline:approval:requested', { stepId: 'gate' }, T).record;
    // A second gate waiting beside it (the record's steps carry the state).
    r = { ...r, steps: { ...r.steps, side: { ...r.steps.side, status: 'awaiting' } } };
    const one = foldPipelineEvent(r, 'pipeline:approval:recorded', { stepId: 'gate', userId: 'u', decision: 'reject', at: 'R' }, T).record;
    expect(one.status).toBe('awaiting_approval');
  });

  it('a gate short of its quorum keeps the run awaiting', () => {
    let r = record(gateBesidePipeline(2), { status: 'running' });
    r = foldPipelineEvent(r, 'pipeline:approval:requested', { stepId: 'gate' }, T).record;
    const first = foldPipelineEvent(r, 'pipeline:approval:recorded', { stepId: 'gate', userId: 'u1', decision: 'approve', at: 'R' }, T).record;
    expect(first.status).toBe('awaiting_approval');
    expect(first.steps.gate.approvals).toHaveLength(1);
    const second = foldPipelineEvent(first, 'pipeline:approval:recorded', { stepId: 'gate', userId: 'u2', decision: 'approve', at: 'S' }, T).record;
    expect(second.status).toBe('running');
    // A timeout's decision settles the gate whatever its quorum.
    expect(foldPipelineEvent(r, 'pipeline:approval:recorded', { stepId: 'gate', userId: 'system:timeout', decision: 'approve', at: 'R' }, T).record.status).toBe('running');
  });

  it('checkpoint is slimmed and not logged; an oversized one keeps the previous', () => {
    const payload = {
      runId: 'run-0001',
      sequenceNumber: 3,
      at: 'K',
      context: { steps: { a: { v: 1 } } },
      currentStepIds: ['a'],
      steps: { a: { nodeId: 'a', status: 'completed' as const, input: { huge: true }, output: { v: 1 }, sourceHandle: 'out' } },
    };
    const out = foldPipelineEvent(record(), 'pipeline:run:checkpoint', payload, T);
    expect(out.record.checkpoint).toEqual({
      sequenceNumber: 3,
      at: 'K',
      currentStepIds: ['a'],
      completedStepCount: 0,
      context: { steps: { a: { v: 1 } } },
      steps: { a: { nodeId: 'a', status: 'completed', output: { v: 1 }, sourceHandle: 'out' } },
      joinStates: {},
      firedJoins: [],
    });
    expect(out.record.log ?? []).toHaveLength(0);
    expect(out.change?.eventType).toBe('pipeline:run:checkpoint');
    const tooBig = foldPipelineEvent(record(), 'pipeline:run:checkpoint', { ...payload, context: { blob: 'x'.repeat(500) } }, T, {
      maxCheckpointBytes: 200,
    });
    expect(tooBig.changed).toBe(false);
  });

  it('run completed: success, rejection, and a failed branch reads as failure', () => {
    const ok = foldPipelineEvent(record(), 'pipeline:run:completed', { at: 'D' }, T).record;
    expect(ok).toMatchObject({ status: 'completed', completedAt: 'D', error: null, rejection: null });
    const rej = foldPipelineEvent(record(), 'pipeline:run:completed', {
      status: 'rejected',
      rejection: { stepId: 'gate', userId: 'u', at: 'X' },
    }, T).record;
    expect(rej).toMatchObject({ status: 'rejected', rejection: { stepId: 'gate' } });
    expect(rej.log?.[0].message).toBe('Rejected');
    const r = record();
    r.steps.b = { status: 'failed', error: 'bad', code: 'c', replay: 0 };
    expect(foldPipelineEvent(r, 'pipeline:run:completed', {}, T).record).toMatchObject({
      status: 'failed',
      error: { stepId: 'b', message: 'bad', code: 'c' },
    });
    const r2 = record();
    r2.steps.b = { status: 'failed', replay: 0 };
    expect(foldPipelineEvent(r2, 'pipeline:run:completed', {}, T).record.error).toEqual({ stepId: 'b', message: 'Step failed' });
  });

  it('run failed names a tracked step', () => {
    const r = record();
    r.steps.a.code = 'k';
    const out = foldPipelineEvent(r, 'pipeline:run:failed', { error: { nodeId: 'a', message: 'oops' }, at: 'F' }, T);
    expect(out.record).toMatchObject({ status: 'failed', completedAt: 'F', error: { stepId: 'a', message: 'oops', code: 'k' } });
    expect(out.record.log?.[0]).toMatchObject({ message: 'oops', detail: { stepId: 'a' } });
    expect(foldPipelineEvent(record(), 'pipeline:run:failed', { error: { nodeId: 'trigger' } }, T).record.error).toEqual({
      message: 'Pipeline failed',
    });
    expect(foldPipelineEvent(record(), 'pipeline:run:failed', {}, T).record.error).toEqual({ message: 'Pipeline failed' });
  });
});

describe('slimCheckpoint', () => {
  it('truncates the largest step outputs first to fit the budget', () => {
    const big = 'x'.repeat(2000);
    const cp = slimCheckpoint(
      {
        runId: 'r',
        sequenceNumber: 1,
        at: 'K',
        context: { steps: { a: { big }, b: { small: 1 } } },
        currentStepIds: ['b'],
        steps: {
          a: { nodeId: 'a', status: 'completed', output: { big } },
          b: { nodeId: 'b', status: 'completed', output: { small: 1 } },
          c: { status: 'pending' } as never,
        },
        completedStepCount: 2,
        joinStates: { j: [] },
        firedJoins: ['j'],
      },
      1000,
    )!;
    expect(cp.droppedContextStepKeys).toEqual(['a']);
    expect(cp.steps.a.output).toEqual({ truncated: true, size: expect.any(Number) });
    expect((cp.context!.steps as Record<string, unknown>).a).toEqual(cp.steps.a.output);
    expect(cp.steps.b.output).toEqual({ small: 1 });
    expect(cp.steps.c.nodeId).toBe('c');
    expect(cp).toMatchObject({ completedStepCount: 2, joinStates: { j: [] }, firedJoins: ['j'] });
  });

  it('omits context with checkpointContext: false and measures the budget without it', () => {
    const payload = {
      runId: 'r',
      sequenceNumber: 1,
      at: 'K',
      context: { blob: 'x'.repeat(2000), steps: { a: { v: 1 } } },
      currentStepIds: ['a'],
      steps: { a: { nodeId: 'a', status: 'completed' as const, output: { v: 1 } } },
    };
    // With context the payload cannot fit 500 (only step outputs can be truncated).
    expect(slimCheckpoint(payload, 500)).toBeNull();
    const cp = slimCheckpoint(payload, 500, { checkpointContext: false })!;
    expect(cp).not.toHaveProperty('context');
    expect(cp.steps.a.output).toEqual({ v: 1 });
    expect(cp.droppedContextStepKeys).toBeUndefined();
    expect(slimCheckpoint(payload, undefined, { checkpointContext: true })!.context).toEqual(payload.context);
    // Without context, oversized outputs are still truncated largest first.
    const big = slimCheckpoint(
      { ...payload, steps: { a: { nodeId: 'a', status: 'completed', output: { big: 'y'.repeat(2000) } } } },
      500,
      { checkpointContext: false },
    )!;
    expect(big).not.toHaveProperty('context');
    expect(big.droppedContextStepKeys).toEqual(['a']);
    expect(big.steps.a.output).toEqual({ truncated: true, size: expect.any(Number) });
  });

  it('foldPipelineEvent forwards checkpointContext to the slimmed checkpoint', () => {
    const payload = {
      runId: 'run-0001',
      sequenceNumber: 2,
      at: 'K',
      context: { blob: 'x'.repeat(500) },
      currentStepIds: ['a'],
      steps: {},
    };
    const slim = foldPipelineEvent(record(), 'pipeline:run:checkpoint', payload, T, {
      maxCheckpointBytes: 300,
      checkpointContext: false,
    });
    expect(slim.changed).toBe(true);
    expect(slim.record.checkpoint).not.toHaveProperty('context');
    expect(foldPipelineEvent(record(), 'pipeline:run:checkpoint', payload, T, { maxCheckpointBytes: 300 }).changed).toBe(false);
  });

  it('handles a payload with no steps or context', () => {
    expect(slimCheckpoint({ runId: 'r', sequenceNumber: 0, at: 'K', currentStepIds: [] } as never)).toMatchObject({
      steps: {},
      context: {},
    });
    expect(slimCheckpoint({ runId: 'r', sequenceNumber: 0, at: 'K', currentStepIds: [], context: { s: 'x'.repeat(300) } } as never, 100)).toBeNull();
  });
});

describe('commitRunChange / runLogEntry / pipelineEventFrame', () => {
  it('book-keeps, logs with actor and host description, and frames the change', () => {
    const r = record(linearPipeline());
    const change = commitRunChange(r, { eventType: 'pipeline.start' }, T, {
      actor: 'alice',
      logCap: 1,
      describe: (_rec, c) => (c.eventType === 'pipeline.start' ? { message: 'Run 1 started', detail: { n: 1 } } : undefined),
    });
    expect(change).toEqual({ eventType: 'pipeline.start', status: 'pending', runSeq: 1, at: T });
    expect(r.log).toEqual([
      { seq: 1, at: T, eventType: 'pipeline.start', status: 'pending', message: 'Run 1 started', detail: { n: 1 }, actor: 'alice' },
    ]);
    commitRunChange(r, { eventType: 'pipeline.x', stepId: 'a' }, T, { logCap: 1 });
    expect(r.log).toHaveLength(1);
    expect(r.log?.[0]).toMatchObject({ stepId: 'a', status: 'pending' });
    const frame = pipelineEventFrame(r, change);
    expect(frame).toEqual({
      type: 'pipeline:event',
      eventType: 'pipeline.start',
      payload: { workId: 'w', runId: 'run-0001', status: 'pending', runSeq: 1, at: T },
      channel: 'pipeline:run:run-0001',
    });
    expect(pipelineEventFrame({ id: 'z' }, { ...change, stepId: 's' }).payload).toEqual({
      runId: 'z',
      stepId: 's',
      status: 'pending',
      runSeq: 1,
      at: T,
    });
  });

  it('describes interrupted and completed-with-error runs', () => {
    const r = record(undefined, { status: 'interrupted', error: { message: 'gone' } });
    expect(runLogEntry(r, { eventType: 'pipeline:run:interrupted' }, T)).toMatchObject({ message: 'gone', status: 'interrupted' });
    const c = record(undefined, { status: 'failed', error: { message: 'bad' } });
    expect(runLogEntry(c, { eventType: 'pipeline:run:completed' }, T).message).toBe('bad');
    const n = record(undefined, { status: 'completed' });
    expect(runLogEntry(n, { eventType: 'pipeline:run:completed' }, T).message).toBeUndefined();
  });
});
