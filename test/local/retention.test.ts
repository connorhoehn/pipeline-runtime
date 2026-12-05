// 1.9.1 retention: finished jobs, their events and output folders are pruned
// by age and by count per lane, on open and by prune(); waiting and running
// jobs are never touched; it is idempotent and safe from several processes;
// a 1.9.0 job file opens and works unchanged.

import { spawn } from 'node:child_process';
import { existsSync, mkdirSync } from 'node:fs';
import * as path from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { LocalJobDb, LocalJobQueue, type LocalJobRecord } from '../../src/local';
import { REGISTER } from './support-paths';
import { openQueue, sh, tempDir, waitFor } from './support';

jest.setTimeout(60_000);
const HOUR = 3_600_000;
const DAY = 24 * HOUR;

/** Back-date finished jobs (the queue never prunes a job that ended in the last ten minutes). */
function age(file: string, ids: string[], ms: number) {
  const db = new LocalJobDb(file);
  db.tx(() => {
    for (const id of ids) {
      const j = db.get(id)!;
      j.finishedAt = Date.now() - ms;
      db.put(j);
    }
  });
  db.close();
}

const pruner = (file: string, retention: object) =>
  new Promise<{ jobs: string[]; events: number; folders: number }>((resolve, reject) => {
    const p = spawn(process.execPath, ['-r', REGISTER, path.join(__dirname, 'pruner.ts'), file, JSON.stringify(retention)], {
      stdio: ['ignore', 'pipe', 'inherit'],
    });
    let out = '';
    p.stdout.on('data', (c: Buffer) => (out += c));
    p.on('exit', (code) => (code === 0 ? resolve(JSON.parse(out)) : reject(new Error(`pruner exit ${code}`))));
  });

describe('local jobs 1.9.1: retention', () => {
  let t: ReturnType<typeof tempDir>;
  beforeEach(() => (t = tempDir()));
  afterEach(() => t.cleanup());

  it('prunes by count per lane and by age, with events and output folders; never live or recent jobs; idempotent', async () => {
    const q = openQueue(t.file, { lanes: { a: { slots: 1 }, b: { slots: 1 }, live: { slots: 1 } } });
    try {
      const a: LocalJobRecord[] = [];
      for (let i = 0; i < 5; i++) a.push(await q.run(sh('echo a', { lane: 'a' })));
      const b1 = await q.run(sh('echo b1', { lane: 'b' }));
      const b2 = await q.run(sh('echo b2', { lane: 'b' }));
      const recent = await q.run(sh('true', { lane: 'b' }));
      age(t.file, a.map((j) => j.id), HOUR);
      age(t.file, [b1.id], 2 * DAY);
      age(t.file, [b2.id], HOUR);
      // A running and a waiting job, also old by submission.
      const running = q.submit(sh('sleep 3', { lane: 'live' }));
      const runningDone = q.wait(running.id);
      await waitFor(() => q.get(running.id)?.state === 'running', 5000, 'the live job');
      const waiting = q.submit(sh('true', { lane: 'live' }));
      const outDir = (id: string) => path.join(`${t.file}.output`, id);
      expect(existsSync(outDir(a[0].id))).toBe(true);
      // An output folder whose job row is already gone (a crashed prune).
      mkdirSync(outDir('00000000-0000-4000-8000-000000000000'), { recursive: true });

      const byCount = q.prune({ keepPerLane: 2 });
      expect(byCount.jobs.sort()).toEqual([a[0].id, a[1].id, a[2].id, b1.id].sort());
      expect(byCount.events).toBeGreaterThanOrEqual(4 * 4); // submitted, admitted, started, finished each
      expect(byCount.folders).toBe(5);
      expect(q.events({ jobId: a[0].id })).toEqual([]);
      expect(existsSync(outDir(a[0].id))).toBe(false);
      expect(existsSync(outDir(a[3].id))).toBe(true);
      expect(q.prune({ keepPerLane: 2 })).toEqual({ jobs: [], events: 0, folders: 0 });

      const byAge = q.prune({ maxAgeMs: 30 * 60_000 });
      expect(byAge.jobs.sort()).toEqual([a[3].id, a[4].id, b2.id].sort());
      expect(q.prune({ maxAgeMs: 0, keepPerLane: 0 }).jobs).toEqual([]); // `recent` ended under ten minutes ago
      expect(q.get(recent.id)?.state).toBe('succeeded');
      expect(q.get(running.id)?.state).toBe('running');
      expect(q.get(waiting.id)?.state).toBe('waiting');
      q.cancel(waiting.id);
      await runningDone;
    } finally {
      q.close();
    }
  });

  it('prunes on open, and several processes pruning at once remove each job once', async () => {
    const q = openQueue(t.file);
    const ids: string[] = [];
    for (let i = 0; i < 12; i++) ids.push((await q.run(sh('true'))).id);
    q.close();
    age(t.file, ids, 2 * DAY);
    const results = await Promise.all([1, 2, 3].map(() => pruner(t.file, { keepPerLane: 4 })));
    const removed = results.flatMap((r) => r.jobs);
    expect(removed.sort()).toEqual(ids.slice(0, 8).sort());
    expect(new Set(removed).size).toBe(8);
    const reopened = LocalJobQueue.open({ file: t.file, retention: { maxAgeMs: DAY } });
    try {
      expect(reopened.history({ limit: 100 })).toEqual([]);
      expect(existsSync(path.join(`${t.file}.output`, ids[11]))).toBe(false);
    } finally {
      reopened.close();
    }
  });

  it('opens a job file written by 1.9.0 (same schema, older records) and works on it', async () => {
    // The 1.9.0 file, as 1.9.0 created it.
    const raw = new DatabaseSync(t.file);
    raw.exec(`PRAGMA journal_mode = WAL;
      CREATE TABLE lj_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
      CREATE TABLE lj_jobs (id TEXT PRIMARY KEY, seq INTEGER NOT NULL, lane TEXT NOT NULL, key TEXT, state TEXT NOT NULL,
        idem TEXT, submitted_at INTEGER NOT NULL, record TEXT NOT NULL);
      CREATE INDEX lj_jobs_state ON lj_jobs (state, lane, seq);
      CREATE INDEX lj_jobs_idem ON lj_jobs (idem);
      CREATE INDEX lj_jobs_submitted ON lj_jobs (submitted_at);
      CREATE TABLE lj_events (seq INTEGER PRIMARY KEY AUTOINCREMENT, job_id TEXT NOT NULL, at INTEGER NOT NULL, type TEXT NOT NULL, detail TEXT);
      CREATE INDEX lj_events_job ON lj_events (job_id, seq);
      INSERT INTO lj_meta VALUES ('schema', 'pipeline-runtime/local-jobs-sqlite@1');`);
    const old = Date.now() - 3 * DAY;
    const done = {
      id: '11111111-1111-4111-8111-111111111111', seq: 1, lane: 'render', key: 'part-x', state: 'succeeded',
      spec: { lane: 'render', key: 'part-x', command: '/bin/sh', args: ['-c', 'true'], deadlineMs: 1000 },
      attempt: 1, submitter: { pid: 999_999, startedAt: 'Mon Nov 24 09:00:00 2026', boot: 1 }, submittedAt: old,
      startedAt: old, finishedAt: old + 5000, durationMs: 5000, waitedMs: 0, exitCode: 0, signal: null, peakRssBytes: 228 * 2 ** 20,
    };
    const waiter = {
      ...done, id: '22222222-2222-4222-8222-222222222222', seq: 2, key: 'part-y', state: 'waiting', submittedAt: Date.now(),
      waitingSince: Date.now(), waitReason: 'lane render: 2 of 2 slots busy', finishedAt: undefined, peakRssBytes: undefined,
    };
    for (const r of [done, waiter])
      raw.prepare('INSERT INTO lj_jobs VALUES (?, ?, ?, ?, ?, NULL, ?, ?)').run(r.id, r.seq, r.lane, r.key, r.state, r.submittedAt, JSON.stringify(r));
    raw.close();

    const q = openQueue(t.file, { retention: { maxAgeMs: 30 * DAY } });
    try {
      expect(q.get(waiter.id)?.state).toBe('abandoned'); // its submitter is gone: recovered on open
      expect(q.get(waiter.id)?.lastWaitReason).toBeUndefined(); // 1.9.0 did not keep it; nothing invented
      expect(q.history({ key: 'part-x' })[0]).toMatchObject({ state: 'succeeded', peakRssBytes: 228 * 2 ** 20 });
      expect(q.status().lanes.flatMap((l) => l.waiting)).toEqual([]);
      const fresh = await q.run(sh('true', { key: 'part-x' }));
      expect(fresh.state).toBe('succeeded');
      expect(fresh.seq).toBe(3);
      expect(q.prune({ maxAgeMs: DAY }).jobs).toEqual([done.id]);
    } finally {
      q.close();
    }
  });
});
