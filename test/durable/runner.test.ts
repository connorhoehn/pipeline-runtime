// DurableRunner command edges: refusals, hooks, update(), definition adoption.

import {
  DurableRunner,
  InMemoryRunStore,
  type DurablePipelineFrame,
  type DurableRunnerOptions,
  type RunStore,
} from '../../src/durable';
import { approvalPipeline, definition, edge, linearPipeline, settled, trigger, waitFor, work, workHandler } from './helpers';

const runners: DurableRunner[] = [];
afterEach(async () => {
  for (const r of runners.splice(0)) await r.close();
});
function make(store: RunStore, extra: Partial<DurableRunnerOptions> = {}) {
  const frames: DurablePipelineFrame[] = [];
  const runner = new DurableRunner({
    store,
    ownerNodeId: 'n',
    emit: (f) => frames.push(f),
    executorOptions: { speedMultiplier: 0.01 },
    allowDefaultApprover: true,
    ...extra,
  });
  runners.push(runner);
  return { runner, frames };
}

describe('DurableRunner commands', () => {
  it('refuses unknown runs and bad input', async () => {
    const { runner } = make(new InMemoryRunStore());
    for (const p of [
      runner.resume('missing'),
      runner.rerun('missing', 'a'),
      runner.cancel('missing'),
      runner.approve('missing', 'gate', 'approve'),
      runner.update('missing', 'c', () => undefined),
    ])
      await expect(p).rejects.toMatchObject({ status: 404 });
    await expect(runner.approve('x', 'gate', 'maybe' as never)).rejects.toMatchObject({ status: 400, code: 'decision' });
    expect(await runner.get('missing')).toBeNull();
    expect(await runner.activeFor('workId', 'none')).toBeNull();
  });

  it('beforeStart can refuse; a taken run id is refused', async () => {
    const store = new InMemoryRunStore();
    const { handlers } = workHandler();
    const { runner } = make(store, {
      customStepHandlers: handlers,
      hooks: {
        beforeStart: (o) => {
          if (o.meta?.blocked) throw new Error('policy says no');
        },
      },
    });
    await expect(runner.start({ definition: linearPipeline(), commandId: 'a', meta: { blocked: true } })).rejects.toThrow('policy says no');
    const ok = await runner.start({ definition: linearPipeline(), commandId: 'b', runId: 'fixed-run-1', triggerPayload: { x: 1 } });
    expect(ok.record).toMatchObject({ id: 'fixed-run-1', triggerPayload: { x: 1 }, triggeredBy: { userId: 'local', triggerType: 'manual' } });
    await expect(runner.start({ definition: linearPipeline(), commandId: 'c', runId: 'fixed-run-1' })).rejects.toMatchObject({ status: 409 });
    await waitFor(store, 'fixed-run-1', settled);
  });

  it('refuses rerun of an active run and approve of a step that is not waiting', async () => {
    const store = new InMemoryRunStore();
    const { handlers } = workHandler();
    const { runner } = make(store, { customStepHandlers: handlers, approvalWaitMs: 30 });
    const { runId } = await runner.start({ definition: approvalPipeline(), commandId: 's' });
    await waitFor(store, runId, (r) => r.status === 'awaiting_approval');
    await expect(runner.rerun(runId, 'a')).rejects.toMatchObject({ status: 409 });
    await runner.approve(runId, 'gate', 'approve');
    const done = await waitFor(store, runId, settled);
    await expect(runner.approve(runId, 'gate', 'approve')).rejects.toMatchObject({ status: 409 });
    expect(done.status).toBe('completed');
  });

  it('update() commits host changes with a frame; a throwing emit and a refused fold are survivable', async () => {
    const store = new InMemoryRunStore();
    const { handlers } = workHandler();
    const foldErrors: string[] = [];
    const { runner } = make(store, {
      customStepHandlers: handlers,
      emit: () => {
        throw new Error('socket gone');
      },
      hooks: { onFoldError: (_id, type) => void foldErrors.push(type) },
    });
    const { runId } = await runner.start({ definition: approvalPipeline(), commandId: 's' });
    await waitFor(store, runId, (r) => r.status === 'awaiting_approval');
    const res = await runner.update(runId, 'attach-1', (rec) => {
      rec.steps.a.meta = { hostRun: 'h1' };
      return { eventType: 'pipeline:step:attached', stepId: 'a' };
    });
    expect(res.change).toMatchObject({ eventType: 'pipeline:step:attached', stepId: 'a', status: 'completed' });
    expect((await runner.update(runId, 'attach-1', () => undefined)).duplicate).toBe(true);
    expect((await runner.update(runId, 'noop', () => undefined)).change).toBeUndefined();
    await expect(runner.update(runId, 'stale', () => undefined, { expectedRevision: 0 })).rejects.toMatchObject({ status: 409 });

    // The store starts refusing writes: folds fail, the runner keeps going.
    const realTransact = store.transact.bind(store);
    store.transact = (id, cmd, fn) =>
      cmd.startsWith(`pipeline:${runId}:1:`) ? Promise.reject(new Error('disk full')) : realTransact(id, cmd, fn);
    await runner.approve(runId, 'gate', 'approve');
    await new Promise((r) => setTimeout(r, 100));
    expect(foldErrors.length).toBeGreaterThan(0);
    store.transact = realTransact;
  });

  it('resume adopts a newer definition that keeps the finished steps', async () => {
    const store = new InMemoryRunStore();
    let available = false;
    const { calls, handlers } = workHandler({
      flaky: () => (available ? undefined : { status: 'failed', error: 'Not available yet', code: 'not_installed' }),
    });
    const v2 = () => {
      const d = definition(
        'linear-pipeline',
        [trigger, work('a'), work('flaky'), work('b'), work('c')],
        [edge('trigger', 'a'), edge('a', 'flaky'), edge('flaky', 'b'), edge('b', 'c')],
      );
      return { ...d, version: 2 };
    };
    let offer: 'none' | 'same' | 'other' | 'incompatible' | 'v2' = 'none';
    const { runner } = make(store, {
      customStepHandlers: handlers,
      hooks: {
        adoptDefinition: () => {
          if (offer === 'same') return { definition: linearPipeline() };
          if (offer === 'other') return { definition: { ...v2(), id: 'different' } };
          if (offer === 'incompatible') {
            const d = v2();
            d.nodes = d.nodes.map((n) => (n.id === 'a' ? { ...n, type: 'approval' as const } : n));
            return { definition: d };
          }
          if (offer === 'v2') return { definition: v2(), pipelineVersion: 2 };
          return undefined;
        },
      },
    });
    const { runId } = await runner.start({ definition: linearPipeline(), commandId: 's' });
    let failed = await waitFor(store, runId, settled);
    for (const o of ['same', 'other', 'incompatible'] as const) {
      offer = o;
      await runner.resume(runId);
      failed = await waitFor(store, runId, (r) => settled(r) && r.epoch > failed.epoch);
      expect(failed.pipelineVersion).toBe(1);
      expect(failed.status).toBe('failed');
    }
    offer = 'v2';
    available = true;
    await runner.resume(runId);
    const done = await waitFor(store, runId, (r) => settled(r) && r.epoch > failed.epoch);
    expect(done).toMatchObject({ status: 'completed', pipelineVersion: 2 });
    expect(Object.keys(done.steps)).toEqual(['a', 'flaky', 'b', 'c']);
    expect(calls).toMatchObject({ a: 1, b: 1, c: 1 });
  });

  it('a run with no language-model client fails its llm step; recover() after close is refused', async () => {
    const store = new InMemoryRunStore();
    const llm = definition(
      'llm-pipeline',
      [
        trigger,
        {
          id: 'ask',
          type: 'llm',
          position: { x: 0, y: 0 },
          data: { type: 'llm', provider: 'x', model: 'm', systemPrompt: '', userPromptTemplate: 'hi', streaming: true },
        },
      ],
      [edge('trigger', 'ask')],
    );
    const { runner } = make(store);
    const { runId } = await runner.start({ definition: llm, commandId: 's' });
    const done = await waitFor(store, runId, settled);
    expect(done.status).toBe('failed');
    expect(done.steps.ask.error).toMatch(/no language model client/);
    await runner.close();
    expect(() => runner.recover()).toThrow(/stopping/);
  });

  it('close() while the executor is still publishing approval:requested does not hang', async () => {
    // Regression: distributed-core 0.50.0's executor never settled when it was
    // disposed between that emit and registering its cancel hook (fixed in 0.50.1).
    const store = new InMemoryRunStore();
    const { handlers } = workHandler();
    let closing: Promise<void> | undefined;
    const holder: { runner?: DurableRunner } = {};
    const { runner } = make(store, {
      customStepHandlers: handlers,
      emit: (f) => {
        if (f.eventType === 'pipeline:approval:requested') closing = holder.runner!.close();
      },
    });
    holder.runner = runner;
    const { runId } = await runner.start({ definition: approvalPipeline(), commandId: 's' });
    await waitFor(store, runId, (r) => r.status === 'awaiting_approval');
    await new Promise((r) => setTimeout(r, 20));
    await closing;
    expect(runner.isLive(runId)).toBe(false);
    expect((await store.get(runId))?.status).toBe('awaiting_approval');
  });

  it('cancel() during the approval-requested publish forgets the executor so the run can be re-run', async () => {
    const store = new InMemoryRunStore();
    const { handlers } = workHandler();
    let cancelling: Promise<unknown> | undefined;
    const holder: { runner?: DurableRunner; runId?: string } = {};
    const { runner } = make(store, {
      customStepHandlers: handlers,
      emit: (f) => {
        if (f.eventType === 'pipeline:approval:requested' && !cancelling)
          cancelling = holder.runner!.cancel(f.payload.runId);
      },
    });
    holder.runner = runner;
    const { runId } = await runner.start({ definition: approvalPipeline(), commandId: 's' });
    await waitFor(store, runId, (r) => r.status === 'cancelled');
    await cancelling;
    expect(runner.isLive(runId)).toBe(false);
    await runner.rerun(runId, 'gate');
    await waitFor(store, runId, (r) => r.status === 'awaiting_approval');
    await runner.approve(runId, 'gate', 'approve');
    expect((await waitFor(store, runId, settled)).status).toBe('completed');
  });
});
