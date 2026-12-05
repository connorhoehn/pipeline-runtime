// The process step: a hard deadline that kills the whole group (a child that
// ignores SIGTERM, its grandchild), also when the submitter process is killed
// first; exit codes, output under a cap, cancellation, retry, the wait limit.

import { existsSync, writeFileSync } from 'node:fs';
import * as path from 'node:path';
import { localJobExitStatus, type LocalJobQueue } from '../../src/local';
import { SUPERVISOR, alive, openQueue, readPid, sh, sleep, stubborn, submitter, tempDir, waitFor } from './support';

jest.setTimeout(30_000);

describe('local jobs: the process step', () => {
  let t: ReturnType<typeof tempDir>;
  let q: LocalJobQueue;
  beforeEach(() => {
    t = tempDir();
    // RSS here: cheap and immediate. The footprint measure (macOS top) is covered in lifecycle.test.ts.
    q = openQueue(t.file, { memoryProbe: 'rss', supervisor: { ...SUPERVISOR, memorySampleMs: 200 } });
  });
  afterEach(() => {
    q.close();
    t.cleanup();
  });

  it('records exit code, output and duration of a job that ends by itself', async () => {
    const chunks: string[] = [];
    const job = await q.run(sh('echo out; echo err >&2; exit 7'), { onOutput: (_s, c) => chunks.push(c) });
    expect(job.state).toBe('failed');
    expect(job.exitCode).toBe(7);
    expect(localJobExitStatus(job)).toBe(7);
    expect(job.output?.stdoutTail).toBe('out\n');
    expect(job.output?.stderrTail).toBe('err\n');
    expect(job.durationMs).toBeGreaterThanOrEqual(0);
    expect(chunks.join('')).toContain('out');
    const ran = await q.run(sh('sleep 2'));
    // Sampled from the group over its life; a reading still in flight at the exit lands just after.
    const slow = await waitFor(() => (q.get(ran.id)?.peakMemoryBytes ? q.get(ran.id) : undefined), 8000, 'the peak');
    expect(slow.peakMemoryBytes).toBeGreaterThan(0);
    expect(slow.memoryMeasure).toBe('rss');
    expect(slow.heartbeatAt).toBeGreaterThan(slow.startedAt!);
    const ok = await q.run(sh('true'));
    expect([ok.state, localJobExitStatus(ok)]).toEqual(['succeeded', 0]);
  });

  it('kills a child that ignores SIGTERM, and its grandchild, at the deadline', async () => {
    const started = Date.now();
    const job = await q.run(sh(stubborn(t.dir), { deadlineMs: 600, graceMs: 300 }));
    const child = readPid(path.join(t.dir, 'child'))!;
    const grandchild = readPid(path.join(t.dir, 'grandchild'))!;
    expect(job.state).toBe('timed-out');
    expect(localJobExitStatus(job)).toBe(124);
    expect(job.signal).toBe('SIGKILL'); // SIGTERM was ignored
    expect(Date.now() - started).toBeGreaterThanOrEqual(900);
    await waitFor(() => !alive(child) && !alive(grandchild), 3000, 'the group to die');
  });

  it('still kills the job at its deadline when the submitter process is SIGKILLed first', async () => {
    const s = submitter(t.file, sh(stubborn(t.dir), { deadlineMs: 1500, graceMs: 300 }));
    const id = await s.jobId;
    const running = await waitFor(() => {
      const j = q.get(id);
      return j?.state === 'running' && existsSync(path.join(t.dir, 'grandchild')) ? j : undefined;
    }, 10_000, 'the job to run');
    const child = readPid(path.join(t.dir, 'child'))!;
    const grandchild = readPid(path.join(t.dir, 'grandchild'))!;
    expect(running.child?.pgid).toBe(running.child?.pid);
    s.proc.kill('SIGKILL');
    expect(await s.done).toBeNull();
    expect(alive(child)).toBe(true);
    const done = await waitFor(() => {
      const j = q.get(id);
      return j && j.state !== 'running' ? j : undefined;
    }, 10_000, 'the deadline');
    expect(done.state).toBe('timed-out');
    await waitFor(() => !alive(child) && !alive(grandchild), 3000, 'the group to die');
  });

  it('cancels a running job: the group is killed and the record says cancelled', async () => {
    const id = q.submit(sh(stubborn(t.dir), { graceMs: 200 })).id;
    const waiting = q.wait(id);
    await waitFor(() => readPid(path.join(t.dir, 'grandchild')), 10_000, 'the child');
    q.cancel(id);
    const job = await waiting;
    expect(job.state).toBe('cancelled');
    expect(localJobExitStatus(job)).toBe(130);
    await waitFor(() => !alive(readPid(path.join(t.dir, 'grandchild'))!), 3000, 'the grandchild to die');
  });

  it('an aborted waiter cancels its job', async () => {
    const ac = new AbortController();
    const waiting = q.run(sh('sleep 20'), { signal: ac.signal });
    await sleep(300);
    ac.abort();
    expect((await waiting).state).toBe('cancelled');
  });

  it('keeps output under the cap and the tail in the record', async () => {
    const job = await q.run(sh('i=0; while [ $i -lt 200 ]; do echo line$i; i=$((i+1)); done', { outputCapBytes: 100 }));
    expect(job.output?.truncated).toBe(true);
    expect(job.output?.stdoutBytes).toBeGreaterThan(100);
    expect(job.output?.stdoutTail).toContain('line199');
  });

  it('retries a transient failure per its policy and keeps both attempts in the log', async () => {
    const marker = path.join(t.dir, 'tried');
    const job = await q.run(
      sh(`if [ -f "${marker}" ]; then exit 0; fi; touch "${marker}"; exit 3`, {
        retry: { maxAttempts: 2, on: ['failed'], exitCodes: [3] },
      }),
    );
    expect([job.state, job.attempt]).toEqual(['succeeded', 2]);
    expect(q.events({ jobId: job.id }).map((e) => e.type)).toEqual(
      expect.arrayContaining(['submitted', 'admitted', 'started', 'retried', 'finished']),
    );
    const noRetry = await q.run(sh('exit 4', { retry: { maxAttempts: 3, on: ['failed'], exitCodes: [3] } }));
    expect([noRetry.state, noRetry.attempt]).toEqual(['failed', 1]);
  });

  it('gives up at the wait limit (exit status 75)', async () => {
    const holder = q.run(sh('sleep 1.5'));
    await sleep(200);
    const job = await q.run(sh('true', { waitLimitMs: 300 }));
    expect(job.state).toBe('expired');
    expect(localJobExitStatus(job)).toBe(75);
    await holder;
  });

  it('a command that cannot start fails with its reason', async () => {
    writeFileSync(path.join(t.dir, 'x'), '');
    const job = await q.run({ lane: 'render', command: path.join(t.dir, 'no-such-program'), deadlineMs: 1000 });
    expect(job.state).toBe('failed');
    expect(job.error).toMatch(/cannot run/);
  });
});
