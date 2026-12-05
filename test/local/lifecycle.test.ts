// 1.9.1 lifecycle: an expired job says what it waited for; peak memory by the
// gate's measure for the whole group; a deadline that can mean dead; a child
// whose supervisor dies before recording its pid is still reaped; a clear
// error on a Node without node:sqlite.

import { spawn, spawnSync } from 'node:child_process';
import { existsSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import * as path from 'node:path';
import {
  LocalJobDb,
  identify,
  parseTopProcesses,
  groupBytes,
  processMemoryGate,
  systemProcessTable,
  type LocalJobQueue,
} from '../../src/local';
import { REGISTER, SUPERVISOR } from './support-paths';
import { alive, openQueue, readPid, sh, stubborn, tempDir, waitFor } from './support';

jest.setTimeout(60_000);
const MB = 1024 ** 2;

describe('local jobs 1.9.1: lifecycle', () => {
  let t: ReturnType<typeof tempDir>;
  let q: LocalJobQueue;
  beforeEach(() => {
    t = tempDir();
    q = openQueue(t.file, { lanes: { render: { slots: 1 } }, supervisor: { ...SUPERVISOR, memorySampleMs: 1000 } });
  });
  afterEach(() => {
    q.close();
    t.cleanup();
  });

  it('an expired job keeps what it waited for, in wait, history and its error', async () => {
    const holder = q.submit(sh('sleep 1.2', { label: 'holder' }));
    const ran = q.wait(holder.id);
    await waitFor(() => q.get(holder.id)?.state === 'running', 5000, 'the holder');
    const job = await q.run(sh('true', { label: 'late', waitLimitMs: 300 }));
    await ran;
    expect(job.state).toBe('expired');
    expect(job.waitReason).toBeUndefined();
    expect(job.lastWaitReason).toBe('lane render: 1 of 1 slots busy (holder)');
    expect(job.error).toMatch(/^never ran: waited 0 s \(limit 0 s\) waiting for lane render: 1 of 1 slots busy \(holder\)$/);
    expect(q.history({ states: ['expired'] })[0].lastWaitReason).toBe(job.lastWaitReason);
  });

  it('records the peak memory of the whole process group by the gate\'s measure', async () => {
    const alloc = `${process.execPath} -e "const b = Buffer.alloc(120 * 2 ** 20, 1); setTimeout(() => b.length, 4000)"`;
    const ran = await q.run(sh(`${alloc} & ${alloc} & wait`));
    expect(ran.state).toBe('succeeded');
    const job = await waitFor(() => ((q.get(ran.id)?.peakMemoryBytes ?? 0) > 2 * 110 * MB ? q.get(ran.id) : undefined), 10_000, `the peak (seen ${q.get(ran.id)?.peakMemoryBytes})`);
    const measure = process.platform === 'darwin' ? 'footprint' : 'rss';
    expect(job.memoryMeasure).toBe(measure);
    expect(job.peakMemoryBytes).toBeGreaterThan(2 * 110 * MB); // two children of one group, summed
    // The gate reads the same measure by default.
    const reading = await processMemoryGate({ processName: 'no-such-process', limitBytes: 1 }).check({} as never);
    expect(reading.reading?.measure).toBe(measure);
  });

  it('parses top with pids and groups and sums a group', () => {
    const rows = parseTopProcesses('PID   PGRP  COMMAND          MEM\n10 10 Blender 2G\n11 10 Blender 512M+\n12 12 Google Chrome He 300M\n');
    expect(rows.map((r) => r.command)).toEqual(['Blender', 'Blender', 'Google Chrome He']);
    expect(groupBytes(rows, 10)).toBe(2 * 1024 * MB + 512 * MB);
  });

  /** Run a stubborn job; return its record and when its child was seen gone (polled every 10 ms). */
  const stubbornRun = async (extra: Parameters<typeof sh>[1]) => {
    const pidFile = path.join(t.dir, 'child');
    rmSync(pidFile, { force: true });
    const running = q.run(sh(stubborn(t.dir), extra));
    const pid = await waitFor(() => readPid(pidFile), 5000, 'the child');
    let goneAt = 0;
    while (!goneAt) {
      if (!alive(pid)) goneAt = Date.now();
      else await new Promise((r) => setTimeout(r, 10));
    }
    return { job: await running, goneAt };
  };

  it("deadlineMeans 'dead': a job that ignores TERM is dead by its deadline, not grace after it", async () => {
    const dead = await stubbornRun({ deadlineMs: 1500, graceMs: 600, deadlineMeans: 'dead' });
    expect(dead.job.state).toBe('timed-out');
    expect(dead.goneAt).toBeLessThanOrEqual(dead.job.deadlineAt! + 100);
    expect(dead.goneAt).toBeGreaterThanOrEqual(dead.job.deadlineAt! - 100); // TERM was ignored: KILL at the deadline
    expect(alive(readPid(path.join(t.dir, 'grandchild'))!)).toBe(false);
    // A grace longer than a tenth of the run is cut to that: a 2 s job with a 5 s grace still runs 1.8 s before TERM.
    const short = await q.run(sh('trap "echo term; exit 0" TERM; sleep 5 & wait', { deadlineMs: 2000, graceMs: 5000, deadlineMeans: 'dead' }));
    expect(short.durationMs!).toBeGreaterThanOrEqual(1800 - 100);
    expect(short.output?.stdoutTail).toBe('term\n');
    // The default: TERM at the deadline, KILL a grace later.
    const late = await stubbornRun({ deadlineMs: 800, graceMs: 600 });
    expect(late.goneAt).toBeGreaterThanOrEqual(late.job.deadlineAt! + 600 - 50);
  });

  it('writes its launch intent first; a child whose supervisor died before recording it is reaped by the sweep', async () => {
    // Normal path: the pid file names the recorded child.
    const ok = await q.run(sh('true'));
    expect(Number(readFileSync(ok.launch!.pidFile, 'utf8'))).toBe(ok.child!.pid);

    // The window: a record in `starting` with its launch intent, a supervisor that is gone, and the child running.
    const job = q.submit(sh('sleep 30'));
    const pidFile = path.join(t.dir, 'launch.pid');
    const db = new LocalJobDb(t.file);
    db.tx(() => {
      const j = db.get(job.id)!;
      Object.assign(j, {
        state: 'starting',
        admittedAt: Date.now(),
        supervisor: { pid: 999_999, startedAt: 'gone', boot: systemProcessTable.bootTime() },
        launch: { pidFile, at: Date.now() },
      });
      delete j.waitingSince;
      db.put(j);
    });
    db.close();
    const child = spawn('/bin/sh', ['-c', 'echo $$ > "$0" && exec "$@"', pidFile, '/bin/sh', '-c', 'sleep 30 & echo $! > "$0.gc"; wait', pidFile], {
      detached: true,
      stdio: 'ignore',
    });
    child.unref();
    await waitFor(() => existsSync(`${pidFile}.gc`), 5000, 'the orphan');
    const grandchild = Number(readFileSync(`${pidFile}.gc`, 'utf8'));
    const res = q.sweep();
    expect(res.reaped).toEqual([job.id]);
    expect(q.get(job.id)?.state).toBe('interrupted');
    await waitFor(() => !alive(child.pid!) && !alive(grandchild), 3000, 'the orphan group to die');

    // No pid file yet within the launch window: left for the next sweep; past it: given up.
    const later = q.submit(sh('true', { key: 'later' }));
    const db2 = new LocalJobDb(t.file);
    const stage = (at: number) =>
      db2.tx(() => {
        const j = db2.get(later.id)!;
        Object.assign(j, {
          state: 'starting',
          admittedAt: Date.now(),
          supervisor: { pid: 999_999, startedAt: 'gone', boot: systemProcessTable.bootTime() },
          launch: { pidFile: path.join(t.dir, 'never.pid'), at },
        });
        db2.put(j);
      });
    stage(Date.now());
    q.sweep();
    expect(q.get(later.id)?.state).toBe('starting');
    stage(Date.now() - 6000);
    q.sweep();
    expect(q.get(later.id)?.state).toBe('interrupted');
    db2.close();
    expect(identify(systemProcessTable)).not.toBeNull();
  });

  it('on a Node without node:sqlite, /local says what it needs; the root entry still loads', () => {
    const block = path.join(t.dir, 'no-sqlite.js');
    writeFileSync(
      block,
      `const M = require('module'); const load = M._load;
       M._load = function (r, ...a) { if (r === 'node:sqlite') throw new Error('No such built-in module: node:sqlite'); return load.call(this, r, ...a); };`,
    );
    const src = path.join(__dirname, '../../src');
    const run = (entry: string) =>
      spawnSync(process.execPath, ['-r', REGISTER, '-r', block, '-e', `try { require(${JSON.stringify(entry)}); console.log('loaded') } catch (e) { console.log(e.message) }`], {
        encoding: 'utf8',
      }).stdout.trim();
    expect(run(path.join(src, 'local'))).toMatch(/needs node:sqlite \(Node >=22\.13\.0\); this is Node v\d+/);
    expect(run(path.join(src, 'index'))).toBe('loaded');
  });
});
