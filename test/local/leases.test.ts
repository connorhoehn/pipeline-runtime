// Slots, keyed mutexes, FIFO and takeover across separate OS processes:
// submitters in their own processes contend for one slot and for one key;
// a waiter blocked on its own key holds nobody up; a dead holder is taken
// over and a reused pid is not trusted; a crashed file reopens and recovers.

import { spawn } from 'node:child_process';
import * as path from 'node:path';
import { LocalJobDb, systemProcessTable, type LocalJobRecord } from '../../src/local';
import { alive, openQueue, readPid, sh, sleep, stubborn, submitter, tempDir, waitFor } from './support';

jest.setTimeout(60_000);

const span = (j: LocalJobRecord | null) => [j!.startedAt!, j!.startedAt! + j!.durationMs!] as const;
const overlap = (a: readonly [number, number], b: readonly [number, number]) => a[0] < b[1] && b[0] < a[1];

describe('local jobs: leases across processes', () => {
  let t: ReturnType<typeof tempDir>;
  beforeEach(() => (t = tempDir()));
  afterEach(() => t.cleanup());

  it('two submitter processes contend for one slot and run one after the other', async () => {
    const lanes = { render: { slots: 1 } };
    const a = submitter(t.file, sh('sleep 0.6'), lanes);
    const b = submitter(t.file, sh('sleep 0.6'), lanes);
    const [ra, rb] = await Promise.all([a.done, b.done]);
    expect([ra?.state, rb?.state]).toEqual(['succeeded', 'succeeded']);
    expect(overlap(span(ra), span(rb))).toBe(false);
    expect(ra!.submitter.pid).not.toBe(rb!.submitter.pid);
  });

  it('two submitter processes writing the same key never overlap, though slots are free', async () => {
    const lanes = { render: { slots: 3 } };
    // long enough that the third submitter's start-up (it transpiles the sources) lands inside them
    const a = submitter(t.file, sh('sleep 1.2', { key: 'part-mina-hand' }), lanes);
    const b = submitter(t.file, sh('sleep 1.2', { key: 'part-mina-hand' }), lanes);
    const c = submitter(t.file, sh('sleep 1.2', { key: 'part-gus-ear' }), lanes);
    const [ra, rb, rc] = await Promise.all([a.done, b.done, c.done]);
    expect(overlap(span(ra), span(rb))).toBe(false);
    // a different key runs beside one of them
    expect(overlap(span(rc), span(ra)) || overlap(span(rc), span(rb))).toBe(true);
  });

  it('FIFO within a lane, and a waiter blocked on its own key holds nobody up', async () => {
    const q = openQueue(t.file, { lanes: { render: { slots: 2 } } });
    try {
      const a = q.submit(sh('sleep 1', { key: 'k1', label: 'A' }));
      const pa = q.wait(a.id);
      await waitFor(() => q.get(a.id)?.state === 'running', 15_000, 'A to run');
      const b = q.submit(sh('sleep 0.2', { key: 'k1', label: 'B' })); // blocked on k1 (A holds it)
      const c = q.submit(sh('sleep 2', { key: 'k2', label: 'C' })); // newer, free key: takes the free slot
      const d = q.submit(sh('sleep 0.2', { key: 'k3', label: 'D' })); // newest: waits for a slot behind B
      const [ra, rb, rc, rd] = await Promise.all([pa, q.wait(b.id), q.wait(c.id), q.wait(d.id)]);
      expect(rc.admittedAt!).toBeLessThan(ra.finishedAt!);
      expect(rb.admittedAt!).toBeGreaterThanOrEqual(ra.finishedAt!);
      expect(rb.admittedAt!).toBeLessThan(rd.admittedAt!);
      const reasons = q.events({ jobId: d.id }).filter((e) => e.type === 'waiting').map((e) => e.detail?.reason);
      expect(reasons.join(' | ')).toMatch(/slots busy|behind B/);
      const bReasons = q.events({ jobId: b.id }).filter((e) => e.type === 'waiting').map((e) => e.detail?.reason);
      expect(bReasons[0]).toBe('key k1 is held by A');
    } finally {
      q.close();
    }
  });

  it('a dead holder is taken over: its orphaned group is killed and its slot freed', async () => {
    const lanes = { render: { slots: 1 } };
    const s = submitter(t.file, sh(stubborn(t.dir), { deadlineMs: 30_000 }), lanes);
    const id = await s.jobId;
    const q = openQueue(t.file, { lanes });
    try {
      const running = await waitFor(() => {
        const j = q.get(id);
        return j?.state === 'running' && readPid(path.join(t.dir, 'grandchild')) ? j : undefined;
      }, 15_000, 'the job to run');
      s.proc.kill('SIGKILL');
      process.kill(running.supervisor!.pid, 'SIGKILL'); // the holder is gone; its child is an orphan
      await s.done;
      const grandchild = readPid(path.join(t.dir, 'grandchild'))!;
      await waitFor(() => !alive(running.supervisor!.pid), 15_000, 'the supervisor to die');
      expect(alive(running.child!.pid)).toBe(true);
      const swept = q.sweep();
      expect(swept.reaped).toEqual([id]);
      expect(q.get(id)?.state).toBe('interrupted');
      await waitFor(() => !alive(running.child!.pid) && !alive(grandchild), 15_000, 'the orphan to die');
      const next = await q.run(sh('true'));
      expect(next.state).toBe('succeeded');
    } finally {
      q.close();
    }
  });

  it('a reused pid is not trusted: as a submitter it is abandoned, as a child it is never killed', async () => {
    const q = openQueue(t.file);
    const db = new LocalJobDb(t.file);
    const bystander = spawn('/bin/sleep', ['30'], { detached: true, stdio: 'ignore' });
    try {
      const boot = systemProcessTable.bootTime();
      const waiting = q.submit(sh('true'));
      // the same live pid (this test), but another process's start time
      db.tx(() => db.put({ ...db.get(waiting.id)!, submitter: { pid: process.pid, startedAt: 'Thu Jan  1 00:00:00 1970', boot } }));
      const running = q.submit(sh('true', { key: 'other' }));
      db.tx(() =>
        db.put({
          ...db.get(running.id)!,
          state: 'running',
          supervisor: { pid: process.pid, startedAt: 'not this one', boot },
          child: { pid: bystander.pid!, pgid: bystander.pid!, startedAt: 'not this one either' },
          startedAt: Date.now(),
          deadlineAt: Date.now() + 60_000,
        }),
      );
      const swept = q.sweep();
      expect(swept.abandoned).toEqual([waiting.id]);
      expect(swept.interrupted).toEqual([running.id]);
      expect(swept.reaped).toEqual([]);
      expect(alive(bystander.pid!)).toBe(true);
    } finally {
      bystander.kill('SIGKILL');
      db.close();
      q.close();
    }
  });

  it('a crashed job file reopens and recovers: orphans reaped, dead waiters abandoned, the lane free again', async () => {
    const lanes = { render: { slots: 1 } };
    const a = submitter(t.file, sh(stubborn(t.dir), { deadlineMs: 30_000 }), lanes);
    const aId = await a.jobId;
    const peek = new LocalJobDb(t.file);
    const running = await waitFor(() => {
      const j = peek.get(aId);
      return j?.state === 'running' && readPid(path.join(t.dir, 'grandchild')) ? j : undefined;
    }, 15_000, 'A to run');
    const b = submitter(t.file, sh('true'), lanes);
    const bId = await b.jobId;
    await waitFor(() => peek.get(bId)?.waitReason, 15_000, 'B to wait');
    // the crash: every participant dies at once, nothing is closed
    a.proc.kill('SIGKILL');
    b.proc.kill('SIGKILL');
    process.kill(running.supervisor!.pid, 'SIGKILL');
    await Promise.all([a.done, b.done]);
    await waitFor(() => !alive(running.supervisor!.pid), 15_000, 'the supervisor to die');
    peek.close();
    const events: string[] = [];
    const q = openQueue(t.file, { lanes, onEvent: (e) => events.push(`${e.type}:${e.jobId === aId ? 'A' : 'B'}`) });
    try {
      expect(q.get(aId)?.state).toBe('interrupted');
      expect(q.get(bId)?.state).toBe('abandoned');
      expect(events).toEqual(expect.arrayContaining(['reaped:A', 'interrupted:A', 'abandoned:B']));
      await waitFor(() => !alive(running.child!.pid), 15_000, 'the orphan to die');
      expect((await q.run(sh('true'))).state).toBe('succeeded');
      expect(q.history({ lane: 'render' }).map((j) => j.state)).toEqual(['succeeded', 'abandoned', 'interrupted']);
    } finally {
      q.close();
    }
  });

  it('an idempotent submit re-attaches to the live job instead of starting another', async () => {
    const q = openQueue(t.file);
    try {
      const first = q.submit(sh('sleep 0.5', { idempotencyKey: 'run-1:render' }));
      const again = q.submit(sh('sleep 0.5', { idempotencyKey: 'run-1:render' }));
      expect(again.id).toBe(first.id);
      await Promise.all([q.wait(first.id), q.wait(again.id)]);
      expect(q.submit(sh('sleep 0.5', { idempotencyKey: 'run-1:render' })).id).toBe(first.id);
      await sleep(10);
      expect(q.history().length).toBe(1);
    } finally {
      q.close();
    }
  });
});
