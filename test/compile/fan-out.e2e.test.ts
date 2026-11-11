// expandEach output run through DurableRunner and the real distributed-core
// executor: children run once each, a failed child resumes alone, and a
// re-run of one child leaves its siblings alone and still completes the join.

import type { PipelineNode } from 'distributed-core/applications/pipeline';
import { expandEach, type FanOutChildInfo } from '../../src/compile';
import { DurableRunner, InMemoryRunStore, type RunStore } from '../../src/durable';
import { definition, edge, settled, trigger, waitFor, work, workHandler } from '../durable/helpers';

const runners: DurableRunner[] = [];
afterEach(async () => {
  for (const r of runners.splice(0)) await r.close();
});

const each = (n: PipelineNode, input: string): PipelineNode =>
  ({ ...n, data: { ...n.data, each: input } }) as unknown as PipelineNode;

/** trigger → plan → build(each shots) → preview(each shots) → edit */
const episode = (shotIds: string[]) =>
  expandEach(
    definition(
      'episode',
      [trigger, work('plan'), each(work('build'), 'shots'), each(work('preview'), 'shots'), work('edit')],
      [edge('trigger', 'plan'), edge('plan', 'build'), edge('build', 'preview'), edge('preview', 'edit')],
    ),
    { shots: shotIds.map((id) => ({ id })) },
  );

function makeRunner(store: RunStore, behaviour: Parameters<typeof workHandler>[0] = {}) {
  const counts = workHandler(behaviour);
  const runner = new DurableRunner({
    store,
    ownerNodeId: 'test-node',
    customStepHandlers: counts.handlers,
    executorOptions: { speedMultiplier: 0.01 },
    allowDefaultApprover: true,
  });
  runners.push(runner);
  return { runner, calls: counts.calls };
}

describe('fan-out under DurableRunner', () => {
  it('three shots: every child runs once and the join releases edit once', async () => {
    const store = new InMemoryRunStore();
    const seen: FanOutChildInfo[] = [];
    const counts = workHandler();
    const base = counts.handlers.get('test:work')!;
    const runner = new DurableRunner({
      store,
      ownerNodeId: 'test-node',
      customStepHandlers: new Map([
        [
          'test:work',
          {
            ...base,
            execute: (node, ctx, helpers) => {
              const info = (node.data as { fanOut?: FanOutChildInfo }).fanOut;
              if (info) seen.push(info);
              return base.execute(node, ctx, helpers);
            },
          },
        ],
      ]),
      executorOptions: { speedMultiplier: 0.01 },
    });
    runners.push(runner);
    const { runId } = await runner.start({ definition: episode(['s1', 's2', 's3']), commandId: 's' });
    const done = await waitFor(store, runId, settled);
    expect(done.status).toBe('completed');
    expect(counts.calls).toEqual({
      plan: 1,
      'build[s1]': 1,
      'build[s2]': 1,
      'build[s3]': 1,
      'preview[s1]': 1,
      'preview[s2]': 1,
      'preview[s3]': 1,
      edit: 1,
    });
    expect(done.steps['preview-each-join'].status).toBe('completed');
    expect(seen.filter((s) => s.nodeId === 'build').map((s) => s.itemId).sort()).toEqual(['s1', 's2', 's3']);
  });

  it('one shot and zero shots both complete', async () => {
    const store = new InMemoryRunStore();
    const { runner, calls } = makeRunner(store);
    const one = await runner.start({ definition: episode(['only']), commandId: 'one' });
    expect((await waitFor(store, one.runId, settled)).status).toBe('completed');
    expect(calls).toEqual({ plan: 1, 'build[only]': 1, 'preview[only]': 1, edit: 1 });

    const none = await runner.start({ definition: episode([]), commandId: 'none' });
    const done = await waitFor(store, none.runId, settled);
    expect(done.status).toBe('completed');
    expect(done.steps['preview-each-join'].status).toBe('completed');
    expect(calls).toEqual({ plan: 2, 'build[only]': 1, 'preview[only]': 1, edit: 2 });
  });

  it('a failed child resumes alone and the join completes', async () => {
    const store = new InMemoryRunStore();
    const { runner, calls } = makeRunner(store, {
      'build[s2]': (n) => (n === 1 ? { status: 'failed', error: 'render crashed', retry: false } : undefined),
    });
    const { runId } = await runner.start({ definition: episode(['s1', 's2', 's3']), commandId: 's' });
    const failed = await waitFor(store, runId, settled);
    expect(failed.status).toBe('failed');
    expect(failed.steps['build[s2]'].status).toBe('failed');
    expect(failed.steps['preview[s1]'].status).toBe('completed');
    expect(calls.edit).toBeUndefined();

    // build[s2] fell off the checkpoint frontier while its siblings ran on;
    // resume still retries it, and the join keeps the siblings' arrivals.
    expect(failed.checkpoint?.currentStepIds).not.toContain('build[s2]');
    const resumed = await runner.resume(runId, { commandId: 'resume-1' });
    expect(resumed.record.steps['build[s2]']).toEqual({ status: 'pending', replay: 0 });
    expect(resumed.record.checkpoint?.currentStepIds[0]).toBe('build[s2]');
    const done = await waitFor(store, runId, settled);
    expect(done.status).toBe('completed');
    expect(done.steps['preview-each-join']).toMatchObject({ status: 'completed' });
    expect(done.steps['preview-each-join'].error).toBeUndefined();
    expect(done.replays).toBe(0);
    expect(calls).toEqual({
      plan: 1,
      'build[s1]': 1,
      'build[s2]': 2,
      'build[s3]': 1,
      'preview[s1]': 1,
      'preview[s2]': 1,
      'preview[s3]': 1,
      edit: 1,
    });
  });

  it('a failed child can also be re-run by id, siblings untouched', async () => {
    const store = new InMemoryRunStore();
    const { runner, calls } = makeRunner(store, {
      'preview[s3]': (n) => (n === 1 ? { status: 'failed', error: 'boom', retry: false } : undefined),
    });
    const { runId } = await runner.start({ definition: episode(['s1', 's2', 's3']), commandId: 's' });
    expect((await waitFor(store, runId, settled)).status).toBe('failed');
    await runner.rerun(runId, 'preview[s3]', { commandId: 'rerun-1' });
    const done = await waitFor(store, runId, settled);
    expect(done.status).toBe('completed');
    expect(calls['preview[s3]']).toBe(2);
    expect(calls['build[s3]']).toBe(1);
    expect(calls['preview[s1]']).toBe(1);
    expect(calls.edit).toBe(1);
  });

  it('re-running one child after completion re-runs only it, its chain and what follows the join', async () => {
    const store = new InMemoryRunStore();
    const { runner, calls } = makeRunner(store);
    const { runId } = await runner.start({ definition: episode(['s1', 's2', 's3']), commandId: 's' });
    expect((await waitFor(store, runId, settled)).status).toBe('completed');

    const rerun = await runner.rerun(runId, 'build[s2]', { commandId: 'rerun-1' });
    expect(rerun.record.steps['build[s2]']).toEqual({ status: 'pending', replay: 1 });
    expect(rerun.record.steps['build[s1]'].status).toBe('completed');
    const done = await waitFor(store, runId, settled);
    expect(done.status).toBe('completed');
    expect(calls).toEqual({
      plan: 1,
      'build[s1]': 1,
      'build[s2]': 2,
      'build[s3]': 1,
      'preview[s1]': 1,
      'preview[s2]': 2,
      'preview[s3]': 1,
      edit: 2,
    });
    expect(done.steps['build[s2]'].replay).toBe(1);
    expect(done.steps['preview[s2]'].replay).toBe(1);
    expect(done.steps['build[s1]'].replay ?? 0).toBe(0);
    expect(done.steps.edit.replay).toBe(1);
  });
});
