// End-to-end: DurableRunner over the real distributed-core PipelineExecutor.

import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import * as path from 'node:path';
import {
  auditPageFromLog,
  DurableCommandError,
  DurableRunner,
  InMemoryRunStore,
  JsonFileRunStore,
  type DurablePipelineFrame,
  type DurableRunnerOptions,
  type RunStore,
} from '../../src/durable';
import {
  approvalPipeline,
  forkJoinPipeline,
  gateBesidePipeline,
  linearPipeline,
  settled,
  waitFor,
  workHandler,
} from './helpers';

const runners: DurableRunner[] = [];
const stores: RunStore[] = [];
let dir: string;

beforeEach(async () => {
  dir = await mkdtemp(path.join(tmpdir(), 'durable-e2e-'));
});
afterEach(async () => {
  for (const r of runners.splice(0)) await r.close();
  for (const s of stores.splice(0)) await s.close?.();
  await rm(dir, { recursive: true, force: true });
});

function makeRunner(store: RunStore, extra: Partial<DurableRunnerOptions> = {}) {
  const frames: DurablePipelineFrame[] = [];
  const runner = new DurableRunner({
    store,
    ownerNodeId: 'test-node',
    emit: (f) => frames.push(f),
    executorOptions: { speedMultiplier: 0.01 },
    allowDefaultApprover: true,
    ...extra,
  });
  runners.push(runner);
  return { runner, frames };
}
async function fileStore(name = 'runs.json') {
  const s = await JsonFileRunStore.open(path.join(dir, name));
  stores.push(s);
  return s;
}

describe('DurableRunner end to end', () => {
  it('a step finishing beside a waiting gate leaves the run approvable', async () => {
    const store = new InMemoryRunStore();
    let release!: () => void;
    const held = new Promise<void>((r) => (release = r));
    const { handlers } = workHandler({ side: () => held });
    const { runner } = makeRunner(store, { customStepHandlers: handlers });
    const { runId } = await runner.start({ definition: gateBesidePipeline(), commandId: 'start-beside' });
    await waitFor(store, runId, (r) => r.status === 'awaiting_approval' && r.steps.side.status === 'running');
    release();
    const after = await waitFor(store, runId, (r) => r.steps.side.status === 'completed');
    expect(after.status).toBe('awaiting_approval');
    expect(after.steps.gate.status).toBe('awaiting');
    expect((await runner.approve(runId, 'gate', 'approve')).duplicate).toBe(false);
    const done = await waitFor(store, runId, settled);
    expect(done.status).toBe('completed');
    expect(done.steps.after.status).toBe('completed');
  });

  it('start → approval → approve completes, with ordered frames and an audit trail', async () => {
    const store = new InMemoryRunStore();
    const { calls, handlers } = workHandler();
    const { runner, frames } = makeRunner(store, { customStepHandlers: handlers, exclusiveBy: 'workId' });
    const started = await runner.start({
      definition: approvalPipeline(),
      commandId: 'start-1',
      meta: { workId: 'w1' },
    });
    expect(started.duplicate).toBe(false);
    const runId = started.runId;
    await waitFor(store, runId, (r) => r.status === 'awaiting_approval');

    // Idempotent start, and one active run per key.
    expect((await runner.start({ definition: approvalPipeline(), commandId: 'start-1' })).duplicate).toBe(true);
    const again = await runner.start({ definition: approvalPipeline(), commandId: 'start-2', meta: { workId: 'w1' } });
    expect(again).toMatchObject({ runId, resumed: true, duplicate: false });
    expect((await runner.activeFor('workId', 'w1'))?.id).toBe(runId);

    await expect(runner.approve(runId, 'a', 'approve')).rejects.toMatchObject({ status: 400 });
    const approved = await runner.approve(runId, 'gate', 'approve', {
      commandId: 'approve-1',
      comment: 'ok',
      extra: { scope: { setId: 's1' } },
    });
    expect(approved.duplicate).toBe(false);
    expect((await runner.approve(runId, 'gate', 'approve', { commandId: 'approve-1' })).duplicate).toBe(true);

    const done = await waitFor(store, runId, settled);
    expect(done.status).toBe('completed');
    expect(done.steps.gate.outputs).toEqual({ decision: 'approve', comment: 'ok' });
    expect(done.steps.gate.approvals?.[0]).toMatchObject({ userId: 'local', decision: 'approve', scope: { setId: 's1' } });
    expect(done.steps.b.outputs).toEqual({ call: 1 });
    expect(calls).toEqual({ a: 1, b: 1 });
    expect(done.steps.trigger).toBeUndefined();
    expect(done.checkpoint?.steps.a.output).toBeDefined();

    // Frames: one channel, runSeq strictly increasing, meta carried.
    const seqs = frames.map((f) => f.payload.runSeq);
    expect(seqs).toEqual([...seqs].sort((x, y) => x - y));
    expect(new Set(seqs).size).toBe(seqs.length);
    expect(frames.every((f) => f.channel === `pipeline:run:${runId}` && f.payload.workId === 'w1')).toBe(true);
    expect(frames[0]).toMatchObject({ type: 'pipeline:event', eventType: 'pipeline.start', payload: { runSeq: 1 } });
    expect(frames.at(-1)?.eventType).toBe('pipeline:run:completed');

    const page = auditPageFromLog(done, { actions: 'pipeline.approve' });
    expect(page.items).toHaveLength(1);
    expect(page.items[0]).toMatchObject({ actorUserId: 'local', decision: 'approved', runId, pipelineId: 'approval-pipeline' });
  });

  it('a rejected gate settles rejected', async () => {
    const store = new InMemoryRunStore();
    const { handlers } = workHandler();
    const { runner } = makeRunner(store, { customStepHandlers: handlers });
    const { runId } = await runner.start({ definition: approvalPipeline(), commandId: 's' });
    await waitFor(store, runId, (r) => r.status === 'awaiting_approval');
    await runner.approve(runId, 'gate', 'reject', { comment: 'no' });
    const done = await waitFor(store, runId, settled);
    expect(done.status).toBe('rejected');
    expect(done.rejection).toMatchObject({ stepId: 'gate', comment: 'no' });
    expect(done.log?.at(-1)?.message).toBe('no');
  });

  it('failure → resume continues from the checkpoint without re-running finished steps', async () => {
    const store = new InMemoryRunStore();
    const { calls, handlers } = workHandler({
      flaky: (n) => (n === 1 ? { status: 'failed', error: 'boom', retry: false, code: 'flaky_down', meta: { hint: 'retry' } } : undefined),
    });
    const { runner } = makeRunner(store, { customStepHandlers: handlers });
    const { runId } = await runner.start({ definition: linearPipeline(), commandId: 's' });
    const failed = await waitFor(store, runId, settled);
    expect(failed.status).toBe('failed');
    expect(failed.error).toMatchObject({ stepId: 'flaky', message: 'boom', code: 'flaky_down' });
    expect(failed.steps.flaky).toMatchObject({ status: 'failed', code: 'flaky_down', meta: { hint: 'retry' } });

    await expect(runner.rerun(runId, 'nope')).rejects.toMatchObject({ status: 400 });
    await expect(runner.resume(runId, { expectedRevision: 0 })).rejects.toMatchObject({ status: 409 });
    const resumed = await runner.resume(runId, { commandId: 'resume-1', expectedRevision: failed.revision });
    expect(resumed.record.epoch).toBe(2);
    const done = await waitFor(store, runId, settled);
    expect(done.status).toBe('completed');
    expect(done.error).toBeNull();
    expect(calls).toEqual({ a: 1, flaky: 2, b: 1 });
    await expect(runner.resume(runId)).rejects.toBeInstanceOf(DurableCommandError);
  });

  it('a throwing handler fails the step with its code', async () => {
    const store = new InMemoryRunStore();
    const { handlers } = workHandler({
      a: () => {
        throw Object.assign(new Error('refused here'), { code: 'policy' });
      },
      flaky: () => {
        throw new Error('plain');
      },
    });
    const { runner } = makeRunner(store, { customStepHandlers: handlers });
    const { runId } = await runner.start({ definition: linearPipeline(), commandId: 's' });
    const failed = await waitFor(store, runId, settled);
    expect(failed.steps.a).toMatchObject({ status: 'failed', code: 'policy', error: 'refused here' });
  });

  it('rerun from a step after a restart, below a fork/join, re-runs only that branch', async () => {
    const file = path.join(dir, 'runs.json');
    let store = await JsonFileRunStore.open(file);
    const counts = workHandler();
    const first = makeRunner(store, { customStepHandlers: counts.handlers });
    const { runId } = await first.runner.start({ definition: forkJoinPipeline(), commandId: 's' });
    const done = await waitFor(store, runId, settled);
    expect(done.status).toBe('completed');
    expect(counts.calls).toEqual({ left: 1, right: 1, after: 1 });
    await first.runner.close();
    await store.close();

    // A new process over the same file.
    store = await fileStore();
    const { runner, frames } = makeRunner(store, { customStepHandlers: counts.handlers });
    await expect(runner.rerun(runId, 'right', { expectedRevision: 1 })).rejects.toMatchObject({ status: 409 });
    const rerun = await runner.rerun(runId, 'right', { commandId: 'rerun-1' });
    expect(rerun.record).toMatchObject({ status: 'running', replays: 1, epoch: 2 });
    expect(rerun.record.steps.right).toEqual({ status: 'pending', replay: 1 });
    expect(rerun.record.steps.left.status).toBe('completed');
    const after = await waitFor(store, runId, settled);
    expect(after.status).toBe('completed');
    expect(after.steps.after.replay).toBe(1);
    expect(counts.calls).toEqual({ left: 1, right: 2, after: 2 });
    expect(frames[0]).toMatchObject({ eventType: 'pipeline.rerun', payload: { stepId: 'right' } });
    expect((await runner.rerun(runId, 'right', { commandId: 'rerun-1' })).duplicate).toBe(true);
  });

  it('checkpointContext: false stores no context; resume and rerun after a restart rebuild it', async () => {
    const file = path.join(dir, 'slim.json');
    const seen: Record<string, unknown[]> = {};
    const { calls, handlers } = workHandler({
      flaky: (n) => (n === 1 ? { status: 'failed', error: 'boom', retry: false } : undefined),
    });
    const base = handlers.get('test:work')!;
    const spy = new Map([
      [
        'test:work',
        {
          ...base,
          execute: (node: Parameters<typeof base.execute>[0], context: Parameters<typeof base.execute>[1], helpers: Parameters<typeof base.execute>[2]) => {
            (seen[node.id] ??= []).push(JSON.parse(JSON.stringify((context as { steps?: unknown }).steps ?? {})));
            return base.execute(node, context, helpers);
          },
        },
      ],
    ]);
    let store = await JsonFileRunStore.open(file);
    const first = makeRunner(store, { customStepHandlers: spy, checkpointContext: false });
    const { runId } = await first.runner.start({ definition: linearPipeline(), commandId: 's' });
    const failed = await waitFor(store, runId, settled);
    expect(failed.status).toBe('failed');
    expect(failed.checkpoint).not.toBeNull();
    expect(failed.checkpoint).not.toHaveProperty('context');
    await first.runner.close();
    await store.close();

    // A new process over the same file: resume continues past the failure.
    store = await fileStore('slim.json');
    const { runner } = makeRunner(store, { customStepHandlers: spy, checkpointContext: false });
    await runner.resume(runId, { commandId: 'resume-1' });
    const done = await waitFor(store, runId, settled);
    expect(done.status).toBe('completed');
    expect(calls).toEqual({ a: 1, flaky: 2, b: 1 });
    expect(done.checkpoint).not.toHaveProperty('context');
    // The resumed step saw the upstream output rebuilt from step records.
    expect(seen.flaky[1]).toMatchObject({ a: { a: { call: 1 } } });

    // Re-run a finished step: the rewound checkpoint also omits context.
    for (let i = 0; runner.isLive(runId) && i < 200; i++) await new Promise((r) => setTimeout(r, 10));
    const rerun = await runner.rerun(runId, 'b', { commandId: 'rerun-1' });
    expect(rerun.record.checkpoint).not.toHaveProperty('context');
    const again = await waitFor(store, runId, (r) => settled(r) && r.replays === 1);
    expect(again.status).toBe('completed');
    expect(calls).toEqual({ a: 1, flaky: 2, b: 2 });
    expect(seen.b[1]).toMatchObject({ a: { a: { call: 1 } }, flaky: { flaky: { call: 2 } } });
  });

  it('cancel disposes the executor and records the outcome in one change', async () => {
    const store = new InMemoryRunStore();
    const cancelled: string[] = [];
    const { handlers } = workHandler({
      a: (_n, signal) =>
        new Promise((resolve) => signal.addEventListener('abort', () => resolve({ status: 'cancelled' }), { once: true })),
    });
    const { runner } = makeRunner(store, {
      customStepHandlers: handlers,
      hooks: { onCancel: (_r, stepId) => void cancelled.push(stepId) },
    });
    const { runId } = await runner.start({ definition: linearPipeline(), commandId: 's' });
    await waitFor(store, runId, (r) => r.steps.a.status === 'running');
    const res = await runner.cancel(runId, { commandId: 'cancel-1' });
    expect(res.record.status).toBe('cancelled');
    expect(res.record.steps.a.status).toBe('cancelled');
    expect(res.record.steps.b.status).toBe('skipped');
    expect(cancelled).toEqual(['a']);
    expect((await runner.cancel(runId, { commandId: 'cancel-1' })).duplicate).toBe(true);
    await expect(runner.cancel(runId)).rejects.toMatchObject({ status: 409 });
    await new Promise((r) => setTimeout(r, 50));
    expect((await store.get(runId))?.status).toBe('cancelled');
    expect(runner.isLive(runId)).toBe(false);
  });

  it('close() records no outcome; recover() resumes the same run id and approve waits for the gate', async () => {
    let store = await fileStore('a.json');
    const counts = workHandler();
    const first = makeRunner(store, { customStepHandlers: counts.handlers });
    const { runId } = await first.runner.start({ definition: approvalPipeline(), commandId: 's', meta: { workId: 'w' } });
    const waiting = await waitFor(store, runId, (r) => r.status === 'awaiting_approval');
    await first.runner.close();
    await expect(first.runner.start({ definition: approvalPipeline(), commandId: 'x' })).rejects.toMatchObject({ status: 503 });
    expect((await store.get(runId))?.revision).toBe(waiting.revision);
    await store.close();
    stores.splice(stores.indexOf(store), 1);

    store = await fileStore('a.json');
    const { runner, frames } = makeRunner(store, { customStepHandlers: counts.handlers });
    const recovered = await runner.recover();
    expect(recovered).toMatchObject({ scanned: 1, resumed: [runId], interrupted: [], claimLost: [] });
    // A run waiting for a person is re-attached without a change or a frame.
    expect(frames).toEqual([]);
    // Straight after recover() the resumed executor may not have reached the gate.
    await runner.approve(runId, 'gate', 'approve');
    const done = await waitFor(store, runId, settled);
    expect(done).toMatchObject({ id: runId, status: 'completed', epoch: 2, owner: 'test-node' });
    expect(counts.calls).toEqual({ a: 1, b: 1 });
  });

  it('approve() whose authoriser rejects persists nothing', async () => {
    const store = new InMemoryRunStore();
    const { handlers } = workHandler();
    const { runner } = makeRunner(store, {
      customStepHandlers: handlers,
      executorOptions: { speedMultiplier: 0.01, authorizeApproval: (_r, _s, user) => user === 'alice' },
    });
    const { runId } = await runner.start({ definition: approvalPipeline(), commandId: 's' });
    await waitFor(store, runId, (r) => r.status === 'awaiting_approval');
    const before = await store.get(runId);
    await expect(runner.approve(runId, 'gate', 'approve', { userId: 'mallory' })).rejects.toBeDefined();
    const after = await store.get(runId);
    expect(after?.steps.gate.approvals ?? []).toEqual([]);
    expect(after?.revision).toBe(before?.revision);
    await runner.approve(runId, 'gate', 'approve', { userId: 'alice' });
    expect((await waitFor(store, runId, settled)).status).toBe('completed');
  });

  it('a run restarted with a saved unauthorised approval keeps the gate closed', async () => {
    const { store, handlers, runId } = await seedAwaiting();
    await store.transact(runId, 'forge', (cur) => ({
      ...cur!,
      steps: {
        ...cur!.steps,
        gate: {
          ...cur!.steps.gate,
          approvals: [{ userId: 'mallory', decision: 'approve', at: '2026-01-01T00:00:00.000Z' }],
        },
      },
    }));
    const { runner } = makeRunner(store, { customStepHandlers: handlers });
    expect(await runner.recover()).toMatchObject({ resumed: [runId] });
    await new Promise((r) => setTimeout(r, 300));
    const rec = await store.get(runId);
    expect(rec?.status).toBe('awaiting_approval');
    expect(rec?.steps.gate.status).toBe('awaiting');
  });

  it('approve() without an approver is rejected unless the runner opts into the default', async () => {
    const store = new InMemoryRunStore();
    const { handlers } = workHandler();
    const strict = new DurableRunner({ store, ownerNodeId: 'n', executorOptions: { speedMultiplier: 0.01 }, customStepHandlers: handlers });
    runners.push(strict);
    const { runId } = await strict.start({ definition: approvalPipeline(), commandId: 's' });
    await waitFor(store, runId, (r) => r.status === 'awaiting_approval');
    await expect(strict.approve(runId, 'gate', 'approve')).rejects.toMatchObject({ status: 400, code: 'approver' });
    expect((await store.get(runId))?.steps.gate.approvals ?? []).toEqual([]);
  });

  it('recover() marks a run interrupted when it cannot be resumed', async () => {
    const store = new InMemoryRunStore();
    const { handlers } = workHandler();
    const seed = makeRunner(store, { customStepHandlers: handlers });
    const { runId } = await seed.runner.start({ definition: approvalPipeline(), commandId: 's' });
    await waitFor(store, runId, (r) => r.status === 'awaiting_approval');
    await seed.runner.close();
    // The executor refuses to construct: a handler registered under the wrong kind.
    const broken = new Map([['test:work', { ...handlers.get('test:work')!, kind: 'other' }]]);
    const { runner, frames } = makeRunner(store, { customStepHandlers: broken });
    const res = await runner.recover();
    expect(res.interrupted).toEqual([runId]);
    const rec = await store.get(runId);
    expect(rec?.status).toBe('interrupted');
    expect(rec?.error?.message).toMatch(/Could not resume after restart/);
    expect(frames.at(-1)).toMatchObject({ eventType: 'pipeline:run:interrupted', payload: { status: 'interrupted' } });
  });

  // A store whose scan returns a stale epoch, so the runner's claim loses.
  function staleScan(store: RunStore): RunStore {
    return new Proxy(store, {
      get(target, prop, recv) {
        if (prop === 'listByStatus')
          return async (...a: Parameters<RunStore['listByStatus']>) =>
            (await target.listByStatus(...a)).map((r) => ({ ...r, epoch: r.epoch - 1 }));
        const v = Reflect.get(target, prop, recv);
        return typeof v === 'function' ? v.bind(target) : v;
      },
    });
  }

  async function seedAwaiting() {
    const store = new InMemoryRunStore();
    const { handlers } = workHandler();
    const seed = makeRunner(store, { customStepHandlers: handlers });
    const { runId } = await seed.runner.start({ definition: approvalPipeline(), commandId: 's' });
    await waitFor(store, runId, (r) => r.status === 'awaiting_approval');
    await seed.runner.close();
    return { store, handlers, runId };
  }

  it("recover() skips a lost-claim run by default and interrupts it with onUnrecoverable: 'interrupt'", async () => {
    const { store, handlers, runId } = await seedAwaiting();
    const a = makeRunner(staleScan(store), { customStepHandlers: handlers });
    expect(await a.runner.recover()).toMatchObject({ claimLost: [runId], interrupted: [], resumed: [] });
    expect((await store.get(runId))?.status).toBe('awaiting_approval');
    expect(a.frames).toEqual([]);

    const b = makeRunner(staleScan(store), { customStepHandlers: handlers, onUnrecoverable: 'interrupt' });
    expect(await b.runner.recover()).toMatchObject({ claimLost: [runId], interrupted: [runId], resumed: [] });
    const rec = await store.get(runId);
    expect(rec).toMatchObject({ status: 'interrupted', error: { message: 'Could not resume after restart: Pipeline run moved' } });
    expect(rec?.log?.at(-1)).toMatchObject({ eventType: 'pipeline:run:interrupted' });
    expect(b.frames.at(-1)).toMatchObject({ eventType: 'pipeline:run:interrupted', payload: { status: 'interrupted' } });
    // Resume continues it.
    await b.runner.resume(runId, { commandId: 'r' });
    await waitFor(store, runId, (r) => r.status === 'awaiting_approval');
  });

  it('recover({onUnrecoverable}) overrides the runner option', async () => {
    const { store, handlers, runId } = await seedAwaiting();
    const a = makeRunner(staleScan(store), { customStepHandlers: handlers, onUnrecoverable: 'interrupt' });
    expect(await a.runner.recover({ onUnrecoverable: 'skip' })).toMatchObject({ interrupted: [] });
    const b = makeRunner(staleScan(store), { customStepHandlers: handlers });
    expect(await b.runner.recover({ onUnrecoverable: 'interrupt' })).toMatchObject({ interrupted: [runId] });
  });

  it.each(['skip', 'interrupt'] as const)('recover() interrupts a run with no definition (%s)', async (mode) => {
    const { store, handlers, runId } = await seedAwaiting();
    await store.transact(runId, 'break', (cur) => ({ ...cur!, definition: undefined as never, checkpoint: null }));
    const { runner, frames } = makeRunner(store, { customStepHandlers: handlers, onUnrecoverable: mode });
    expect(await runner.recover()).toMatchObject({ interrupted: [runId], resumed: [] });
    expect((await store.get(runId))?.status).toBe('interrupted');
    expect(frames.at(-1)).toMatchObject({ eventType: 'pipeline:run:interrupted' });
  });

  describe('a run waiting for a person across a restart', () => {
    const settle = (ms = 300) => new Promise((r) => setTimeout(r, ms));

    it('keeps its gate\'s waiting-since, updatedAt, revision and log, and sends no frame', async () => {
      const { store, handlers, runId } = await seedAwaiting();
      const before = (await store.get(runId))!;
      expect(before.steps.gate).toMatchObject({ status: 'awaiting' });
      for (let restart = 0; restart < 2; restart++) {
        const { runner, frames } = makeRunner(store, { customStepHandlers: handlers });
        expect(await runner.recover()).toMatchObject({ resumed: [runId], interrupted: [], claimLost: [] });
        // The resumed executor re-enters the gate; nothing it says about it is a change.
        await settle();
        expect(runner.isLive(runId)).toBe(true);
        const after = (await store.get(runId))!;
        expect(after.steps.gate.startedAt).toBe(before.steps.gate.startedAt);
        expect(after.updatedAt).toBe(before.updatedAt);
        expect(after.revision).toBe(before.revision);
        expect(after.runSeq).toBe(before.runSeq);
        expect(after.log).toEqual(before.log);
        expect(after).toMatchObject({ status: 'awaiting_approval', epoch: before.epoch + restart + 1, owner: 'test-node' });
        expect(frames).toEqual([]);
        await runner.close();
      }
      // Approved after the restarts: the gate's duration is the whole wait.
      const { runner } = makeRunner(store, { customStepHandlers: handlers });
      await runner.recover();
      await settle(50);
      await runner.approve(runId, 'gate', 'approve');
      const done = await waitFor(store, runId, settled);
      expect(done.status).toBe('completed');
      expect(done.steps.gate.startedAt).toBe(before.steps.gate.startedAt);
      expect(done.steps.gate.durationMs).toBe(
        Date.parse(done.steps.gate.completedAt!) - Date.parse(before.steps.gate.startedAt!),
      );
    });

    it('a record an earlier version re-stamped is restored from its log once, in one revision and no frame', async () => {
      const { store, handlers, runId } = await seedAwaiting();
      const original = (await store.get(runId))!;
      // What 1.7.x recovery wrote at each restart: four committed lines and a new gate start.
      const stamp = '2099-01-01T00:00:00.000Z';
      await store.transact(runId, 'old-restart', (cur) => {
        const rec = cur!;
        for (const [eventType, stepId] of [
          ['pipeline:run:recovered'],
          ['pipeline:run:resumed'],
          ['pipeline:step:started', 'gate'],
          ['pipeline:approval:requested', 'gate'],
        ] as const) {
          rec.revision++;
          rec.runSeq++;
          rec.log = [...(rec.log ?? []), { seq: rec.runSeq, at: stamp, eventType, ...(stepId ? { stepId } : {}) }];
        }
        rec.steps.gate.startedAt = stamp;
        rec.updatedAt = stamp;
        return rec;
      });
      const stamped = (await store.get(runId))!;
      const { runner, frames } = makeRunner(store, { customStepHandlers: handlers });
      await runner.recover();
      await settle();
      const repaired = (await store.get(runId))!;
      expect(repaired.steps.gate.startedAt).toBe(original.log!.find((l) => l.stepId === 'gate' && l.eventType === 'pipeline:step:started')!.at);
      expect(repaired.updatedAt).toBe(original.updatedAt);
      expect(repaired.revision).toBe(stamped.revision + 1);
      expect(repaired.log!.at(-1)).toMatchObject({
        eventType: 'pipeline:run:repaired',
        detail: { gates: [{ stepId: 'gate', was: stamp, since: repaired.steps.gate.startedAt, evidence: 'log' }] },
      });
      expect(frames).toEqual([]);
      await runner.close();
      // The next restart finds nothing to restore.
      const next = makeRunner(store, { customStepHandlers: handlers });
      await next.runner.recover();
      await settle();
      expect(await store.get(runId)).toMatchObject({ revision: repaired.revision, updatedAt: repaired.updatedAt });
      expect(next.frames).toEqual([]);
    });
  });
});
