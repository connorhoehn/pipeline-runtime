// 1.9.1 admission: gates see the queue (no back-reference), admission is
// serialised across processes and reserves room for a settling period, and
// waiters wake on a state change instead of at their next poll.

import { LocalJobQueue, processMemoryGate, type AdmissionGate, type AdmissionGateContext } from '../../src/local';
import { openQueue, sh, sleep, submitter, tempDir, waitFor } from './support';

jest.setTimeout(60_000);
const GB = 1024 ** 3;

describe('local jobs 1.9.1: admission', () => {
  let t: ReturnType<typeof tempDir>;
  beforeEach(() => (t = tempDir()));
  afterEach(() => t.cleanup());

  it('a gate gets a read-only view of its lane: counts, holders, the job key and lane', async () => {
    const seen: AdmissionGateContext[] = [];
    // The app's transition shim, rewritten on the context: closed while an outside slot plus ours fill the lane.
    const outside = { slots: 1 };
    const shim: AdmissionGate = {
      name: 'outside-slots',
      check: async (ctx) => {
        seen.push(ctx);
        return outside.slots + ctx.lane.running >= ctx.lane.slots
          ? { ok: false, reason: `${outside.slots} outside job(s) hold ${ctx.lane.name} slots` }
          : { ok: true };
      },
    };
    const q = openQueue(t.file, { lanes: { render: { slots: 2, gates: [shim] } } });
    try {
      const a = q.submit(sh('sleep 0.8', { key: 'k-a', label: 'A' }));
      const ra = q.wait(a.id);
      await waitFor(() => q.get(a.id)?.state === 'running', 5000, 'A to run');
      const b = q.submit(sh('true', { key: 'k-b', label: 'B' }));
      const rb = q.wait(b.id);
      await waitFor(() => q.get(b.id)?.waitReason?.includes('outside job'), 5000, 'B held by the shim');
      outside.slots = 0;
      await Promise.all([ra, rb]);
      const forB = seen.filter((c) => c.job.id === b.id);
      expect(forB[0].job.key).toBe('k-b');
      expect(forB[0].lane).toMatchObject({ name: 'render', slots: 2, running: 1, waiting: 1 });
      expect(forB[0].lane.holders).toEqual([expect.objectContaining({ id: a.id, label: 'A', key: 'k-a', state: 'running' })]);
      expect(forB[0].reserved).toBe(0);
    } finally {
      q.close();
    }
  });

  it('two submitter processes cannot both pass a memory gate at once: the first admission reserves its hint', async () => {
    const fixture = { heldBytes: 5.5 * GB, limitBytes: 8 * GB, reserveBytes: 3 * GB, settleMs: 1500, delayMs: 300 };
    const lanes = { render: { slots: 2, fixtureMemory: fixture } };
    const a = submitter(t.file, sh('sleep 2.5', { label: 'A' }), lanes);
    const b = submitter(t.file, sh('sleep 2.5', { label: 'B' }), lanes);
    const [ra, rb] = await Promise.all([a.done, b.done]);
    const [first, second] = [ra!, rb!].sort((x, y) => x.admittedAt! - y.admittedAt!);
    expect([first.state, second.state]).toEqual(['succeeded', 'succeeded']);
    expect(first.reservations).toEqual([expect.objectContaining({ gate: 'memory:Fixture', amount: 3 * GB })]);
    // The second waited out the first's settling period (the fixture's reading never changes; the first
    // job's own measured footprint, a shell and a sleep, is taken off its reservation).
    expect(second.admittedAt! - first.admittedAt!).toBeGreaterThanOrEqual(fixture.settleMs - 100);
    expect(second.lastWaitReason).toMatch(/Fixture holds 5.5 GB \(1 running\) \+ 3 GB reserved by jobs just admitted; limit 8 GB/);

    // The same race with nothing reserved: both pass and run together (what 1.9.0 and job.sh did).
    const c = submitter(t.file, sh('sleep 1', { label: 'C' }), { render: { slots: 2, fixtureMemory: { ...fixture, reserveBytes: 0 } } });
    const d = submitter(t.file, sh('sleep 1', { label: 'D' }), { render: { slots: 2, fixtureMemory: { ...fixture, reserveBytes: 0 } } });
    const [rc, rd] = await Promise.all([c.done, d.done]);
    expect(Math.abs(rc!.admittedAt! - rd!.admittedAt!)).toBeLessThan(1000);
  });

  it('a hint at submit overrides the gate default; a measured job stops reserving what it already holds', async () => {
    const gate = processMemoryGate({
      processName: 'Fixture',
      limitBytes: 8 * GB,
      reserveBytes: 1 * GB,
      probe: { measure: 'footprint', read: async () => ({ measure: 'footprint', processes: [] }) },
    });
    const job = { spec: { reserve: { 'memory:Fixture': 3 * GB } }, memoryMeasure: 'footprint', peakMemoryBytes: 2 * GB } as never;
    expect(gate.reserve!.amount(job)).toBe(3 * GB);
    expect(gate.reserve!.measured!(job)).toBe(2 * GB);
    expect(gate.reserve!.amount({ spec: {} } as never)).toBe(1 * GB);
    expect(gate.reserve!.measured!({ spec: {}, memoryMeasure: 'rss', peakMemoryBytes: GB } as never)).toBeUndefined();
  });

  const latency = async (push: boolean) => {
    const q1 = openQueue(t.file, { lanes: { render: { slots: 1 } }, push });
    const q2 = openQueue(t.file, { lanes: { render: { slots: 1 } }, push, pollMs: 1500 });
    try {
      const a = q1.submit(sh('sleep 0.5', { label: 'A' }));
      const ra = q1.wait(a.id);
      await waitFor(() => q1.get(a.id)?.state === 'running', 5000, 'A to run');
      const b = q2.submit(sh('true', { label: 'B' }));
      const rb = q2.wait(b.id);
      const [doneA] = await Promise.all([ra, rb]);
      return q2.get(b.id)!.admittedAt! - doneA.finishedAt!;
    } finally {
      q1.close();
      q2.close();
    }
  };

  it('a waiter is woken when a slot frees: admitted within 250 ms (polling every 1.5 s)', async () => {
    const polled = [await latency(false), await latency(false)];
    const pushed = [await latency(true), await latency(true), await latency(true)];
    process.stdout.write(`wake latency ms: polling ${polled.join(', ')}; push ${pushed.join(', ')}\n`);
    for (const ms of pushed) expect(ms).toBeLessThan(250);
  });

  it('watch delivers another process\'s events on the notify file, not the interval', async () => {
    const q = openQueue(t.file);
    const other = LocalJobQueue.open({ file: t.file, recover: false });
    try {
      const got: number[] = [];
      const stop = other.watch(() => got.push(Date.now()), { intervalMs: 5000 });
      await sleep(100);
      const at = Date.now();
      q.submit(sh('true'));
      await waitFor(() => got.length > 0, 3000, 'the event');
      stop();
      expect(got[0] - at).toBeLessThan(250);
    } finally {
      q.close();
      other.close();
    }
  });
});
