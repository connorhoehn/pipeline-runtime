// The local job file: one SQLite database (Node's built-in `node:sqlite`) that
// every participant on the machine opens. WAL lets readers run beside a
// writer; every change is one `BEGIN IMMEDIATE` transaction, so SQLite's file
// lock is the cross-process mutex and the busy timeout is the wait for it.

import { closeSync, mkdirSync, openSync, writeFileSync } from 'node:fs';
import * as path from 'node:path';
import type { DatabaseSync as DatabaseSyncType } from 'node:sqlite';
import type { LocalJobEvent, LocalJobEventType, LocalJobRecord, LocalJobState } from './types';

/** The Node this entry needs: `node:sqlite` without a flag (22.13 on the 22 line, 23.4 on 23, any 24+). */
export const LOCAL_JOBS_NODE = '>=22.13.0';

function loadSqlite(): typeof import('node:sqlite') {
  try {
    // eslint-disable-next-line @typescript-eslint/no-require-imports
    return require('node:sqlite');
  } catch (error) {
    throw new Error(
      `@connorhoehn/pipeline-runtime/local needs node:sqlite (Node ${LOCAL_JOBS_NODE}); this is Node ${process.version}: ` +
        `${(error as Error)?.message ?? error}. The root and /durable entries do not need it.`,
    );
  }
}
const { DatabaseSync } = loadSqlite();

/** Schema id kept in `lj_meta`. */
export const LOCAL_JOB_SCHEMA = 'pipeline-runtime/local-jobs-sqlite@1';

const DDL = `
CREATE TABLE IF NOT EXISTS lj_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS lj_jobs (
  id     TEXT PRIMARY KEY,
  seq    INTEGER NOT NULL,
  lane   TEXT NOT NULL,
  key    TEXT,
  state  TEXT NOT NULL,
  idem   TEXT,
  submitted_at INTEGER NOT NULL,
  record TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS lj_jobs_state ON lj_jobs (state, lane, seq);
CREATE INDEX IF NOT EXISTS lj_jobs_idem ON lj_jobs (idem);
CREATE INDEX IF NOT EXISTS lj_jobs_submitted ON lj_jobs (submitted_at);
CREATE TABLE IF NOT EXISTS lj_events (
  seq    INTEGER PRIMARY KEY AUTOINCREMENT,
  job_id TEXT NOT NULL,
  at     INTEGER NOT NULL,
  type   TEXT NOT NULL,
  detail TEXT
);
CREATE INDEX IF NOT EXISTS lj_events_job ON lj_events (job_id, seq);
`;

interface JobRow {
  record: string;
}
interface EventRow {
  seq: number;
  job_id: string;
  at: number;
  type: string;
  detail: string | null;
}

export class LocalJobDb {
  private readonly db: DatabaseSyncType;
  private depth = 0;
  private changed = false;
  /** Touched after every committed change of a job's state, so waiters can watch it instead of polling (1.9.1). */
  readonly notifyFile: string;

  constructor(
    readonly file: string,
    busyTimeoutMs = 10_000,
  ) {
    mkdirSync(path.dirname(path.resolve(file)), { recursive: true });
    this.db = new DatabaseSync(file);
    this.db.exec(`PRAGMA busy_timeout = ${Math.max(0, Math.floor(busyTimeoutMs))}`);
    this.db.exec('PRAGMA journal_mode = WAL');
    this.db.exec('PRAGMA synchronous = NORMAL');
    this.notifyFile = `${file}.notify`;
    try {
      closeSync(openSync(this.notifyFile, 'a'));
    } catch {
      /* push is an optimisation; polling still works */
    }
    this.tx(() => {
      this.db.exec(DDL);
      this.db.prepare('INSERT OR IGNORE INTO lj_meta (key, value) VALUES (?, ?)').run('schema', LOCAL_JOB_SCHEMA);
    });
  }

  /** Run `fn` as one write transaction (nested calls join the outer one). `fn` must not await. */
  tx<T>(fn: () => T): T {
    if (this.depth > 0) return fn();
    this.db.exec('BEGIN IMMEDIATE');
    this.depth++;
    try {
      const out = fn();
      this.db.exec('COMMIT');
      if (this.changed) this.notify();
      return out;
    } catch (error) {
      try {
        this.db.exec('ROLLBACK');
      } catch {
        /* already rolled back */
      }
      throw error;
    } finally {
      this.depth--;
      this.changed = false;
    }
  }

  private notify() {
    try {
      writeFileSync(this.notifyFile, `${Date.now()} ${process.pid}\n`);
    } catch {
      /* polling still works */
    }
  }

  meta(key: string): string | undefined {
    const row = this.db.prepare('SELECT value FROM lj_meta WHERE key = ?').get(key) as { value: string } | undefined;
    return row?.value;
  }

  setMeta(key: string, value: string | undefined): void {
    if (value === undefined) this.db.prepare('DELETE FROM lj_meta WHERE key = ?').run(key);
    else this.db.prepare('INSERT INTO lj_meta (key, value) VALUES (?, ?) ON CONFLICT (key) DO UPDATE SET value = excluded.value').run(key, value);
  }

  /** Finished jobs a retention policy lets go: ended before `before`, or past the newest `keepPerLane` of their lane; never one that ended after `floor`. */
  prunable(states: readonly LocalJobState[], opts: { before?: number; keepPerLane?: number; floor: number }): string[] {
    const marks = states.map(() => '?').join(', ');
    const ended = "COALESCE(json_extract(record, '$.finishedAt'), submitted_at)";
    const rows = this.db
      .prepare(
        `SELECT id, ${ended} AS ended, ROW_NUMBER() OVER (PARTITION BY lane ORDER BY seq DESC) AS n
         FROM lj_jobs WHERE state IN (${marks})`,
      )
      .all(...states) as unknown as Array<{ id: string; ended: number; n: number }>;
    return rows
      .filter((r) => Number(r.ended) < opts.floor)
      .filter(
        (r) =>
          (opts.before !== undefined && Number(r.ended) < opts.before) ||
          (opts.keepPerLane !== undefined && Number(r.n) > opts.keepPerLane),
      )
      .map((r) => r.id);
  }

  /** Delete jobs and their events; returns the number of events deleted. */
  remove(ids: string[]): number {
    let events = 0;
    for (let i = 0; i < ids.length; i += 200) {
      const chunk = ids.slice(i, i + 200);
      const marks = chunk.map(() => '?').join(', ');
      events += Number(this.db.prepare(`DELETE FROM lj_events WHERE job_id IN (${marks})`).run(...chunk).changes);
      this.db.prepare(`DELETE FROM lj_jobs WHERE id IN (${marks})`).run(...chunk);
    }
    return events;
  }

  /** Which of these ids have a job row. */
  existing(ids: string[]): Set<string> {
    const out = new Set<string>();
    for (let i = 0; i < ids.length; i += 200) {
      const chunk = ids.slice(i, i + 200);
      const rows = this.db.prepare(`SELECT id FROM lj_jobs WHERE id IN (${chunk.map(() => '?').join(', ')})`).all(...chunk) as unknown as Array<{ id: string }>;
      for (const r of rows) out.add(r.id);
    }
    return out;
  }

  get(id: string): LocalJobRecord | undefined {
    const row = this.db.prepare('SELECT record FROM lj_jobs WHERE id = ?').get(id) as JobRow | undefined;
    return row ? (JSON.parse(row.record) as LocalJobRecord) : undefined;
  }

  put(job: LocalJobRecord): void {
    this.db
      .prepare(
        `INSERT INTO lj_jobs (id, seq, lane, key, state, idem, submitted_at, record) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT (id) DO UPDATE SET state = excluded.state, record = excluded.record`,
      )
      .run(
        job.id,
        job.seq,
        job.lane,
        job.key,
        job.state,
        job.spec.idempotencyKey ?? null,
        job.submittedAt,
        JSON.stringify(job),
      );
  }

  nextSeq(): number {
    const row = this.db.prepare('SELECT COALESCE(MAX(seq), 0) + 1 AS n FROM lj_jobs').get() as { n: number };
    return Number(row.n);
  }

  /** Jobs in these states, oldest first. */
  inStates(states: readonly LocalJobState[], lane?: string): LocalJobRecord[] {
    const marks = states.map(() => '?').join(', ');
    const sql = `SELECT record FROM lj_jobs WHERE state IN (${marks})${lane === undefined ? '' : ' AND lane = ?'} ORDER BY seq`;
    const params = lane === undefined ? [...states] : [...states, lane];
    return (this.db.prepare(sql).all(...params) as unknown as JobRow[]).map((r) => JSON.parse(r.record));
  }

  latestByIdempotencyKey(idem: string): LocalJobRecord | undefined {
    const row = this.db.prepare('SELECT record FROM lj_jobs WHERE idem = ? ORDER BY seq DESC LIMIT 1').get(idem) as
      | JobRow
      | undefined;
    return row ? JSON.parse(row.record) : undefined;
  }

  query(where: string[], params: Array<string | number>, limit: number): LocalJobRecord[] {
    const sql = `SELECT record FROM lj_jobs${where.length ? ` WHERE ${where.join(' AND ')}` : ''} ORDER BY submitted_at DESC, seq DESC LIMIT ?`;
    return (this.db.prepare(sql).all(...params, limit) as unknown as JobRow[]).map((r) => JSON.parse(r.record));
  }

  event(jobId: string, at: number, type: LocalJobEventType, detail?: Record<string, unknown>): LocalJobEvent {
    if (type !== 'heartbeat') this.changed = true;
    const res = this.db
      .prepare('INSERT INTO lj_events (job_id, at, type, detail) VALUES (?, ?, ?, ?)')
      .run(jobId, at, type, detail ? JSON.stringify(detail) : null);
    return { seq: Number(res.lastInsertRowid), jobId, at, type, ...(detail ? { detail } : {}) };
  }

  events(opts: { sinceSeq?: number; jobId?: string; limit?: number }): LocalJobEvent[] {
    const where = ['seq > ?'];
    const params: Array<string | number> = [opts.sinceSeq ?? 0];
    if (opts.jobId) {
      where.push('job_id = ?');
      params.push(opts.jobId);
    }
    const rows = this.db
      .prepare(`SELECT seq, job_id, at, type, detail FROM lj_events WHERE ${where.join(' AND ')} ORDER BY seq LIMIT ?`)
      .all(...params, opts.limit ?? 1000) as unknown as EventRow[];
    return rows.map((r) => ({
      seq: Number(r.seq),
      jobId: r.job_id,
      at: Number(r.at),
      type: r.type as LocalJobEventType,
      ...(r.detail ? { detail: JSON.parse(r.detail) } : {}),
    }));
  }

  lastEventSeq(): number {
    const row = this.db.prepare('SELECT COALESCE(MAX(seq), 0) AS n FROM lj_events').get() as { n: number };
    return Number(row.n);
  }

  close(): void {
    try {
      this.db.close();
    } catch {
      /* already closed */
    }
  }
}
