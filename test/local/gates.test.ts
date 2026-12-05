// Admission gates with fixture readings (the cases of the app's
// test_handbuilt_job_gate.py), a gate holding a lane's head and releasing it,
// status (who holds, who waits and why), the cross-process event feed, and
// a pipeline step whose work is a local job.

import { DurableRunner, InMemoryRunStore } from '../../src/durable';
import {
  freeDiskGate,
  localProcessStepHandler,
  parseTopMemory,
  processMemoryGate,
  type AdmissionGate,
  type LocalJobEvent,
} from '../../src/local';
import { definition, edge, settled, trigger, waitFor as waitForRun } from '../durable/helpers';
import { openQueue, sh, sleep, tempDir, waitFor } from './support';
import type { PipelineNode } from 'distributed-core/applications/pipeline';

jest.setTimeout(30_000);

const GB = 1024 ** 3;
const top = (...lines: string[]) =>
  ['Processes: 612 total', 'PhysMem: 47G used', '', 'COMMAND          MEM', ...lines].join('\n');

describe('admission gates', () => {
  it('reads Blender footprint from top: units add up, other programs and headers are ignored', () => {
    expect(parseTopMemory(top('Terminal         1368M', 'Adobe Photoshop  20G'), 'Blender').bytes).toBe(0);
    const heavy = parseTopMemory(top('Blender          18G', 'Blender          2048M', 'Blender          512K+'), 'Blender');
    expect(heavy.processes).toBe(3);
    expect(heavy.bytes).toBe(18 * GB + 2 * GB + 512 * 1024);
    expect(parseTopMemory(top('Adobe Photoshop  20G'), 'Adobe Photoshop').bytes).toBe(20 * GB);
  });

  it('closes the memory gate at the limit and opens below it', async () => {
    const gate = (lines: string[], limitGb = 8) =>
      processMemoryGate({ processName: 'Blender', limitBytes: limitGb * GB, readTop: async () => top(...lines) });
    expect((await gate([]).check({} as never)).ok).toBe(true);
    expect((await gate(['Blender          5282M']).check({} as never)).ok).toBe(true);
    const closed = await gate(['Blender          5282M', 'Blender          4096M']).check({} as never);
    expect(closed.ok).toBe(false);
    expect(closed.reason).toMatch(/Blender holds 9\.2 GB \(2 running\); limit 8 GB/);
    expect((await gate(['Blender          18G'], 24).check({} as never)).ok).toBe(true);
  });

  it('closes the disk gate under the floor', async () => {
    const at = (free: number) => freeDiskGate({ path: '/', floorBytes: 5 * GB, freeBytes: async () => free });
    expect((await at(4 * GB).check({} as never)).ok).toBe(false);
    expect((await at(5 * GB).check({} as never)).ok).toBe(true);
    expect((await freeDiskGate({ path: '/', floorBytes: 0 }).check({} as never)).ok).toBe(true);
  });
});

describe('local jobs: gates in the queue, status and events', () => {
  let t: ReturnType<typeof tempDir>;
  beforeEach(() => (t = tempDir()));
  afterEach(() => t.cleanup());

  it('a closed gate holds the lane head (and the job behind it) until it opens; readings are kept', async () => {
    let held = 20 * GB;
    const memory = processMemoryGate({
      processName: 'Blender',
      limitBytes: 8 * GB,
      readTop: async () => top(`Blender          ${Math.round(held / 1024 ** 2)}M`),
    });
    const q = openQueue(t.file, { lanes: { render: { slots: 2, gates: [memory] }, light: { slots: 1 } } });
    try {
      const head = q.submit(sh('true', { label: 'render A' }));
      const next = q.submit(sh('true', { label: 'render B', key: 'b' }));
      const light = q.submit(sh('true', { lane: 'light' }));
      const runs = [q.wait(head.id), q.wait(next.id)];
      expect((await q.wait(light.id)).state).toBe('succeeded'); // another lane is not held up
      await waitFor(() => q.get(head.id)?.waitReason?.startsWith('gate memory:Blender'), 3000, 'the gate');
      const status = q.status();
      const render = status.lanes.find((l) => l.lane === 'render')!;
      expect(render.running).toEqual([]);
      expect(render.waiting.map((w) => [w.label, w.position])).toEqual([
        ['render A', 1],
        ['render B', 2],
      ]);
      expect(render.waiting[0].waitReason).toMatch(/Blender holds 20 GB/);
      expect(render.waiting[1].waitReason).toBe('lane render: behind render A');
      held = 2 * GB;
      const [a] = await Promise.all(runs);
      expect(a.state).toBe('succeeded');
      expect(a.gates?.[0]).toMatchObject({ gate: 'memory:Blender', ok: true, reading: { heldBytes: 2 * GB } });
    } finally {
      q.close();
    }
  });

  it('status shows the holder with its pid and deadline; history and the event feed follow every process', async () => {
    const q = openQueue(t.file, { lanes: { render: { slots: 1 } } });
    const seen: LocalJobEvent[] = [];
    const stop = q.watch((e) => seen.push(e), { intervalMs: 30 });
    try {
      const a = q.submit(sh('sleep 0.8', { key: 'k', label: 'long' }));
      const pa = q.wait(a.id);
      await waitFor(() => q.get(a.id)?.state === 'running', 5000, 'the run');
      const b = q.submit(sh('true', { label: 'short' }));
      const pb = q.wait(b.id);
      await sleep(150);
      const lane = q.status().lanes[0];
      expect(lane.running[0]).toMatchObject({ label: 'long', state: 'running', key: 'k' });
      expect(lane.running[0].pid).toBeGreaterThan(0);
      expect(lane.running[0].deadlineAt).toBeGreaterThan(Date.now());
      expect(lane.waiting[0]).toMatchObject({ label: 'short', position: 1, waitReason: 'lane render: 1 of 1 slots busy (long)' });
      await Promise.all([pa, pb]);
      await waitFor(() => seen.filter((e) => e.type === 'finished').length === 2, 3000, 'the feed');
      expect(seen.map((e) => e.seq)).toEqual([...seen.map((e) => e.seq)].sort((x, y) => x - y));
      const later = await q.run(sh('true', { key: 'k', label: 'again' }));
      expect(later.state).toBe('succeeded');
      const hist = q.history({ key: 'k' });
      expect(hist.map((j) => j.spec.label)).toEqual(['again', 'long']);
      expect(hist[1].durationMs).toBeGreaterThanOrEqual(700);
      expect(q.history({ states: ['succeeded'], limit: 2 }).length).toBe(2);
    } finally {
      stop();
      q.close();
    }
  });

  it('a gate that throws keeps the job waiting with the reason', async () => {
    const broken: AdmissionGate = {
      name: 'probe',
      check: async () => {
        throw new Error('top is missing');
      },
    };
    const q = openQueue(t.file, { lanes: { render: { slots: 1, gates: [broken] } } });
    try {
      const job = await q.run(sh('true', { waitLimitMs: 300 }));
      expect(job.state).toBe('expired');
      expect(q.events({ jobId: job.id }).find((e) => e.type === 'waiting')?.detail?.reason).toBe(
        'gate probe: probe could not read: top is missing',
      );
    } finally {
      q.close();
    }
  });
});

describe('local jobs as a pipeline step', () => {
  it('runs a chain of local jobs through DurableRunner and records each job on its step', async () => {
    const t = tempDir();
    const q = openQueue(t.file, { lanes: { render: { slots: 1 } } });
    try {
      const step = (id: string, script: string): PipelineNode =>
        ({
          id,
          type: 'local:process',
          position: { x: 0, y: 0 },
          data: { type: 'local:process', lane: 'render', key: id, command: '/bin/sh', args: ['-c', script], deadlineMs: 5000 },
        }) as unknown as PipelineNode;
      const store = new InMemoryRunStore();
      const runner = new DurableRunner({
        store,
        ownerNodeId: 'test',
        customStepHandlers: new Map([['local:process', localProcessStepHandler(q)]]),
      });
      const def = definition(
        'solve-render-board',
        [trigger, step('solve', 'echo solved'), step('render', 'echo rendered'), step('board', 'exit 5')],
        [edge('trigger', 'solve'), edge('solve', 'render'), edge('render', 'board')],
      );
      const { runId } = await runner.start({ definition: def, commandId: 'c1' });
      const rec = await waitForRun(store, runId, settled, 15_000);
      expect(rec.status).toBe('failed');
      expect(rec.steps.solve.status).toBe('completed');
      expect(JSON.stringify(rec.steps.render.outputs)).toContain('rendered');
      expect(rec.steps.board.status).toBe('failed');
      const jobs = q.history();
      expect(jobs.map((j) => j.spec.idempotencyKey)).toEqual([`${runId}:board`, `${runId}:render`, `${runId}:solve`]);
      expect(jobs[0].exitCode).toBe(5);
      await runner.close();
    } finally {
      q.close();
      t.cleanup();
    }
  });
});
