// LocalJobQueue: heavy local jobs (headless renders) shared by many separate
// processes on one machine, through one SQLite file and no daemon.
//
// A submitter records its job and waits; while it waits it admits the job
// itself, inside one transaction, when the lane has a free slot, no live job
// holds the job's key, and no older waiter of the lane could start. The
// lane's gates (measured memory, free disk) are read first. An admitted job
// gets a detached supervisor (see supervisor.ts) that keeps its deadline even
// if the submitter dies. Every participant sweeps on each poll: waiters whose
// submitter died are abandoned, jobs whose supervisor died or that ran past
// their deadline have their process group killed.

import { spawn } from 'node:child_process';
import { closeSync, existsSync, mkdirSync, openSync, readdirSync, readSync, rmSync, statSync, watch, type FSWatcher } from 'node:fs';
import * as path from 'node:path';
import { randomUUID } from 'node:crypto';
import { LocalJobDb } from './db';
import { defaultMemoryMeasure, type MemoryMeasure } from './memory';
import { cachingProcessTable, identify, isAlive, launchedGroup, ownsGroup, systemProcessTable, type ProcessTable } from './proc';
import { DEFAULT_GRACE_MS } from './supervisor';
import { settle } from './transitions';
import {
  LOCAL_JOB_ACTIVE_STATES,
  isLocalJobFinal,
  type AdmissionGate,
  type AdmissionGateContext,
  type LocalGateLaneView,
  type LocalJobEvent,
  type LocalJobRetention,
  type LocalPruneResult,
  type LocalJobState,
  type LocalJobHistoryFilter,
  type LocalJobRecord,
  type LocalJobSpec,
  type LocalJobSummary,
  type LocalLaneStatus,
  type LocalQueueStatus,
  type LocalSweepResult,
  type NamedGateReading,
  type ProcessIdentity,
} from './types';

export interface LocalLaneConfig {
  /** Jobs of this lane that run at once. */
  slots: number;
  /** Read in order before the lane's head job takes a slot. */
  gates?: AdmissionGate[];
}

export interface LocalJobQueueOptions {
  /** The SQLite file every participant opens. */
  file: string;
  /** Lanes this process knows; an unknown lane has one slot and no gates. */
  lanes?: Record<string, LocalLaneConfig>;
  /** Where each job's output goes (`<dir>/<job id>/attempt-N.out`). Default `<file>.output`. */
  outputDir?: string;
  /**
   * How to start the supervisor. Default: this Node and the compiled
   * `supervisor-main.js`. `memorySampleMs`: how often it measures the job's
   * group (default 5000 ms for `footprint`, which runs `top`; the tick for `rss`).
   */
  supervisor?: { execPath?: string; execArgv?: string[]; script?: string; tickMs?: number; memorySampleMs?: number };
  /** The measure a job's peak memory is recorded by; give the memory gate the same one. Default `footprint` on macOS, else `rss`. */
  memoryProbe?: MemoryMeasure;
  /** Finished jobs kept (rows, events, output folders); applied on `open` and by `prune()`. Default: kept forever. */
  retention?: LocalJobRetention;
  /** Wake waiters through a watched notify file when a job changes state, polling as the fallback. Default true. */
  push?: boolean;
  /** A process that takes the admission lease and dies frees it after this long at most. Default 30 s. */
  admissionLeaseMs?: number;
  processTable?: ProcessTable;
  /** Poll interval while waiting. Default 1000 ms. */
  pollMs?: number;
  /** An admitted job whose supervisor has not claimed it after this long is interrupted. Default 30 s. */
  startTimeoutMs?: number;
  /** A job is reaped this long after its deadline plus grace. Default 2000 ms. */
  reapSlackMs?: number;
  /** A waiter sweeps at most this often. Default 2000 ms. */
  sweepEveryMs?: number;
  /** SQLite busy timeout. Default 10 s. */
  busyTimeoutMs?: number;
  /** Events this process writes (for every process's events use `watch`). */
  onEvent?: (event: LocalJobEvent) => void;
  /** Sweep once on open (recover what a crash or reboot left). Default true. */
  recover?: boolean;
}

export interface LocalJobWaitOptions {
  /** Aborting cancels the job. */
  signal?: AbortSignal;
  /** Output as the job writes it (read from its files). */
  onOutput?: (stream: 'stdout' | 'stderr', chunk: string) => void;
}

const median = (xs: number[]): number | undefined => {
  if (!xs.length) return undefined;
  const s = [...xs].sort((a, b) => a - b);
  return s[Math.floor(s.length / 2)];
};

const holds = (j: LocalJobRecord) => j.state === 'starting' || j.state === 'running';

const FINAL_STATES: readonly LocalJobState[] = [
  'succeeded',
  'failed',
  'timed-out',
  'cancelled',
  'interrupted',
  'abandoned',
  'expired',
];
/** Jobs that ended less than this long ago are never pruned (a waiter may be reading its result). */
export const PRUNE_FLOOR_MS = 10 * 60_000;
const LEASE = 'admission-lease';
const OUTPUT_FOLDER = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
/** A lost supervisor's child gets this long to write its pid file before the job is given up. */
const LAUNCH_WINDOW_MS = 5000;

/** When the group must be gone: the deadline plus grace, or the deadline itself for `deadlineMeans: 'dead'`. */
export const killDueAt = (j: LocalJobRecord): number | undefined =>
  j.deadlineAt === undefined
    ? undefined
    : j.deadlineAt + (j.spec.deadlineMeans === 'dead' ? 0 : (j.spec.graceMs ?? DEFAULT_GRACE_MS));

const who = (j: LocalJobRecord) => j.spec.label ?? j.id;

export class LocalJobQueue {
  private readonly db: LocalJobDb;
  private readonly table: ProcessTable;
  private readonly me: ProcessIdentity;
  private readonly outputDir: string;
  private lastSweep = 0;
  private watcher?: FSWatcher;
  private readonly wakers = new Set<() => void>();

  private constructor(private readonly opts: LocalJobQueueOptions) {
    this.db = new LocalJobDb(opts.file, opts.busyTimeoutMs);
    this.table = opts.processTable ?? cachingProcessTable(systemProcessTable);
    this.me = identify(this.table) ?? { pid: process.pid, startedAt: '', boot: this.table.bootTime() };
    this.outputDir = opts.outputDir ?? `${opts.file}.output`;
  }

  /** Open (or create) the job file; by default sweeps what a crash or reboot left. */
  static open(opts: LocalJobQueueOptions): LocalJobQueue {
    const q = new LocalJobQueue(opts);
    if (opts.recover !== false) q.recover();
    if (opts.retention) {
      try {
        q.prune();
      } catch {
        /* a busy file: the next open prunes */
      }
    }
    return q;
  }

  get file(): string {
    return this.db.file;
  }

  /** This process as holders are recorded. */
  get identity(): ProcessIdentity {
    return { ...this.me };
  }

  private lane(name: string): LocalLaneConfig {
    return this.opts.lanes?.[name] ?? { slots: 1 };
  }

  private publish(events: LocalJobEvent[]) {
    if (!this.opts.onEvent) return;
    for (const e of events) {
      try {
        this.opts.onEvent(e);
      } catch {
        /* a listener's error is its own */
      }
    }
  }

  /**
   * Record a job (state `waiting`). With `idempotencyKey`, a live or
   * succeeded job with that key is returned instead (a waiting one is
   * adopted by this process if its submitter is gone).
   */
  submit(spec: LocalJobSpec): LocalJobRecord {
    if (!spec.lane) throw new Error('local job: lane is required');
    if (!spec.command) throw new Error('local job: command is required');
    if (!(Number.isFinite(spec.deadlineMs) && spec.deadlineMs > 0)) throw new Error('local job: deadlineMs must be > 0');
    const events: LocalJobEvent[] = [];
    const job = this.db.tx(() => {
      const now = Date.now();
      if (spec.idempotencyKey) {
        const prior = this.db.latestByIdempotencyKey(spec.idempotencyKey);
        if (prior && (!isLocalJobFinal(prior.state) || prior.state === 'succeeded')) {
          if (prior.state === 'waiting' && !isAlive(this.table, prior.submitter)) {
            prior.submitter = this.me;
            this.db.put(prior);
          }
          return prior;
        }
      }
      const j: LocalJobRecord = {
        id: randomUUID(),
        seq: this.db.nextSeq(),
        lane: spec.lane,
        key: spec.key ?? null,
        state: 'waiting',
        spec: { ...spec, args: spec.args ?? [] },
        attempt: 1,
        submitter: this.me,
        submittedAt: now,
        waitedMs: 0,
        waitingSince: now,
      };
      this.db.put(j);
      events.push(
        this.db.event(j.id, now, 'submitted', {
          lane: j.lane,
          key: j.key,
          label: spec.label ?? null,
          command: spec.command,
          submitterPid: this.me.pid,
        }),
      );
      return j;
    });
    this.publish(events);
    return job;
  }

  /** Submit and wait for the job's final record. */
  run(spec: LocalJobSpec, opts: LocalJobWaitOptions = {}): Promise<LocalJobRecord> {
    return this.wait(this.submit(spec).id, opts);
  }

  /**
   * Wait for a job's final record, admitting it (and each retry) while it
   * waits. Several processes may wait for one job; admission happens once.
   */
  async wait(id: string, opts: LocalJobWaitOptions = {}): Promise<LocalJobRecord> {
    const poll = Math.max(20, this.opts.pollMs ?? 1000);
    const tails = { stdout: { file: '', at: 0 }, stderr: { file: '', at: 0 } };
    const onAbort = () => this.cancel(id, 'aborted by the waiter');
    if (opts.signal?.aborted) onAbort();
    opts.signal?.addEventListener('abort', onAbort, { once: true });
    try {
      for (;;) {
        if (Date.now() - this.lastSweep >= (this.opts.sweepEveryMs ?? 2000)) this.sweep();
        let job = this.db.get(id);
        if (!job) throw new Error(`local job ${id}: not found`);
        if (job.state === 'waiting') job = (await this.admit(id)) ?? job;
        this.follow(job, tails, opts.onOutput);
        if (isLocalJobFinal(job.state)) return job;
        await this.nap(poll);
      }
    } finally {
      opts.signal?.removeEventListener('abort', onAbort);
    }
  }

  /** Why `job` cannot take a slot now, or undefined. Pure over `active`. */
  private blocker(job: LocalJobRecord, active: LocalJobRecord[], now: number): string | undefined {
    if (job.notBefore && job.notBefore > now) return `retry ${job.attempt} waits until ${new Date(job.notBefore).toISOString()}`;
    const keyBlock = (j: LocalJobRecord) => {
      if (j.key === null) return undefined;
      const holder = active.find((o) => o.id !== j.id && o.key === j.key && holds(o));
      if (holder) return `key ${j.key} is held by ${holder.spec.label ?? holder.id}`;
      const older = active.find((o) => o.state === 'waiting' && o.key === j.key && o.seq < j.seq);
      if (older) return `key ${j.key}: behind ${older.spec.label ?? older.id}`;
      return undefined;
    };
    const own = keyBlock(job);
    if (own) return own;
    const slots = this.lane(job.lane).slots;
    const holders = active.filter((o) => o.lane === job.lane && holds(o));
    if (holders.length >= slots)
      return `lane ${job.lane}: ${holders.length} of ${slots} slots busy (${holders.map(who).join(', ')})`;
    const ahead = active.find(
      (o) =>
        o.lane === job.lane &&
        o.state === 'waiting' &&
        o.seq < job.seq &&
        !(o.notBefore && o.notBefore > now) &&
        !keyBlock(o),
    );
    if (ahead) return `lane ${job.lane}: behind ${ahead.spec.label ?? ahead.id}`;
    return undefined;
  }

  private noteWait(job: LocalJobRecord, reason: string, now: number, events: LocalJobEvent[]) {
    if (job.waitReason === reason) return;
    job.waitReason = reason;
    job.lastWaitReason = reason;
    this.db.put(job);
    events.push(this.db.event(job.id, now, 'waiting', { reason }));
  }

  private expired(job: LocalJobRecord, now: number): boolean {
    const limit = job.spec.waitLimitMs;
    if (limit === undefined) return false;
    return job.waitedMs + (job.waitingSince !== undefined ? now - job.waitingSince : 0) > limit;
  }

  /** What an expired job says: how long it waited and for what. */
  private expiry(job: LocalJobRecord, now: number) {
    const waited = job.waitedMs + (job.waitingSince !== undefined ? now - job.waitingSince : 0);
    const why = job.lastWaitReason ? ` waiting for ${job.lastWaitReason}` : '';
    const error = `never ran: waited ${Math.round(waited / 1000)} s (limit ${Math.round((job.spec.waitLimitMs ?? 0) / 1000)} s)${why}`;
    return { state: 'expired' as const, error };
  }

  /** The lane as a gate sees it. */
  private laneView(lane: string, active: LocalJobRecord[]): LocalGateLaneView {
    const holders = active.filter((j) => j.lane === lane && holds(j));
    return {
      name: lane,
      slots: this.lane(lane).slots,
      running: holders.length,
      waiting: active.filter((j) => j.lane === lane && j.state === 'waiting').length,
      holders: holders.map((j) => ({
        id: j.id,
        ...(j.spec.label ? { label: j.spec.label } : {}),
        key: j.key,
        state: j.state,
        ...(j.child ? { pid: j.child.pid } : {}),
        ...(j.startedAt !== undefined ? { startedAt: j.startedAt } : {}),
      })),
    };
  }

  /** What jobs admitted within a gate's settling period still reserve against it. */
  private reservedFor(gate: AdmissionGate, active: LocalJobRecord[], now: number) {
    const reservations: AdmissionGateContext['reservations'] = [];
    if (gate.reserve) {
      for (const j of active) {
        if (!holds(j)) continue;
        for (const r of j.reservations ?? []) {
          if (r.gate !== gate.name || r.until <= now) continue;
          const amount = Math.max(0, r.amount - (gate.reserve.measured?.(j) ?? 0));
          if (amount > 0) reservations.push({ jobId: j.id, ...(j.spec.label ? { label: j.spec.label } : {}), amount, until: r.until });
        }
      }
    }
    return { reserved: reservations.reduce((sum, r) => sum + r.amount, 0), reservations };
  }

  /**
   * Admission is serialised across processes: one lease (a row in the file)
   * is held from reading the gates to recording the admission, so two jobs
   * cannot both read room that only one of them will find.
   */
  private takeLease(token: string): boolean {
    const ttl = this.opts.admissionLeaseMs ?? 30_000;
    return this.db.tx(() => {
      const now = Date.now();
      const raw = this.db.meta(LEASE);
      if (raw) {
        try {
          const held = JSON.parse(raw) as ProcessIdentity & { until: number; token: string };
          if (held.token !== token && held.until > now && isAlive(this.table, held)) return false;
        } catch {
          /* unreadable: take it */
        }
      }
      this.db.setMeta(LEASE, JSON.stringify({ ...this.me, until: now + ttl, token }));
      return true;
    });
  }

  private holdsLease(token: string): boolean {
    try {
      return (JSON.parse(this.db.meta(LEASE) ?? '{}') as { token?: string }).token === token;
    } catch {
      return false;
    }
  }

  private releaseLease(token: string) {
    try {
      this.db.tx(() => {
        if (this.holdsLease(token)) this.db.setMeta(LEASE, undefined);
      });
    } catch {
      /* it expires */
    }
  }

  /** Sleep up to `ms`, waking early when any process changes a job's state (the notify file). */
  private nap(ms: number): Promise<void> {
    return new Promise((resolve) => {
      const done = () => {
        clearTimeout(timer);
        this.wakers.delete(done);
        resolve();
      };
      const timer = setTimeout(done, ms);
      this.wakers.add(done);
      this.ensureWatch();
    });
  }

  private ensureWatch() {
    if (this.watcher || this.opts.push === false) return;
    try {
      this.watcher = watch(this.db.notifyFile, { persistent: false }, () => {
        for (const wake of [...this.wakers]) wake();
      });
      this.watcher.on('error', () => {
        this.watcher?.close();
        this.watcher = undefined;
      });
    } catch {
      this.watcher = undefined;
    }
  }

  /** One admission attempt for a waiting job; returns the job as it stands after. */
  private async admit(id: string): Promise<LocalJobRecord | undefined> {
    const events: LocalJobEvent[] = [];
    const ready = this.db.tx(() => {
      const now = Date.now();
      const active = this.db.inStates(LOCAL_JOB_ACTIVE_STATES);
      const job = active.find((j) => j.id === id);
      if (!job || job.state !== 'waiting') return false;
      if (this.expired(job, now)) {
        events.push(...settle(this.db, job, this.expiry(job, now), now));
        return false;
      }
      const reason = this.blocker(job, active, now);
      if (reason) this.noteWait(job, reason, now, events);
      return !reason;
    });
    this.publish(events.splice(0));
    if (!ready) return this.db.get(id);

    const token = randomUUID();
    if (!this.takeLease(token)) return this.db.get(id);
    let admitted: LocalJobRecord | undefined;
    try {
      const pending = this.db.get(id);
      if (!pending || pending.state !== 'waiting') return pending;
      const gates = this.lane(pending.lane).gates ?? [];
      const seen = this.db.inStates(LOCAL_JOB_ACTIVE_STATES);
      const view = this.laneView(pending.lane, seen);
      const readings: NamedGateReading[] = [];
      for (const gate of gates) {
        let r;
        try {
          r = await gate.check({ job: pending, lane: view, ...this.reservedFor(gate, seen, Date.now()) });
        } catch (error) {
          r = { ok: false, reason: `${gate.name} could not read: ${(error as Error)?.message ?? error}` };
        }
        readings.push({ gate: gate.name, at: Date.now(), ...r });
        if (!r.ok) break;
      }
      const closed = readings.find((r) => !r.ok);
      admitted = this.db.tx(() => {
        const now = Date.now();
        const active = this.db.inStates(LOCAL_JOB_ACTIVE_STATES);
        const job = active.find((j) => j.id === id);
        if (!job || job.state !== 'waiting' || !this.holdsLease(token)) return undefined;
        if (closed) {
          this.noteWait(job, `gate ${closed.gate}: ${closed.reason ?? 'closed'}`, now, events);
          return undefined;
        }
        const reason = this.blocker(job, active, now);
        if (reason) {
          this.noteWait(job, reason, now, events);
          return undefined;
        }
        const reservations = gates.flatMap((g) => {
          const amount = g.reserve?.amount(job) ?? 0;
          return g.reserve && amount > 0 ? [{ gate: g.name, amount, until: now + g.reserve.settleMs }] : [];
        });
        if (reservations.length) job.reservations = reservations;
        else delete job.reservations;
        this.db.setMeta(LEASE, undefined);
      const dir = path.join(this.outputDir, job.id);
      job.state = 'starting';
      job.admittedAt = now;
      if (job.waitingSince !== undefined) job.waitedMs += now - job.waitingSince;
      delete job.waitingSince;
      delete job.waitReason;
      delete job.notBefore;
      delete job.supervisor;
      delete job.child;
      delete job.startedAt;
      delete job.deadlineAt;
      delete job.heartbeatAt;
      delete job.exitCode;
      delete job.signal;
      job.gates = readings;
      job.output = {
        stdoutPath: path.join(dir, `attempt-${job.attempt}.out`),
        stderrPath: path.join(dir, `attempt-${job.attempt}.err`),
        stdoutBytes: 0,
        stderrBytes: 0,
        truncated: false,
        stdoutTail: '',
        stderrTail: '',
      };
      this.db.put(job);
      events.push(
        this.db.event(job.id, now, 'admitted', {
          attempt: job.attempt,
          waitedMs: job.waitedMs,
          gates: readings.map((r) => ({ gate: r.gate, ok: r.ok, reading: r.reading ?? null })),
        }),
      );
      return job;
    });
    } finally {
      this.releaseLease(token);
    }
    this.publish(events);
    if (admitted) this.startSupervisor(admitted);
    return this.db.get(id);
  }

  private startSupervisor(job: LocalJobRecord) {
    const sup = this.opts.supervisor ?? {};
    const script = sup.script ?? path.join(__dirname, 'supervisor-main.js');
    const dir = path.join(this.outputDir, job.id);
    let fd: number | undefined;
    try {
      mkdirSync(dir, { recursive: true });
      fd = openSync(path.join(dir, 'supervisor.log'), 'a');
      const child = spawn(
        sup.execPath ?? process.execPath,
        [
          ...(sup.execArgv ?? []),
          script,
          this.db.file,
          job.id,
          String(sup.tickMs ?? 1000),
          this.opts.memoryProbe ?? defaultMemoryMeasure(),
          String(sup.memorySampleMs ?? ''),
        ],
        { detached: true, stdio: ['ignore', 'ignore', fd] },
      );
      child.on('error', (error) => this.failStart(job.id, error));
      child.unref();
    } catch (error) {
      this.failStart(job.id, error as Error);
    } finally {
      if (fd !== undefined) closeSync(fd);
    }
  }

  private failStart(id: string, error: Error) {
    const events = this.db.tx(() => {
      const j = this.db.get(id);
      if (!j || j.state !== 'starting' || j.supervisor) return [];
      return settle(this.db, j, { state: 'failed', error: `cannot start its supervisor: ${error.message}` });
    });
    this.publish(events);
  }

  private follow(
    job: LocalJobRecord,
    tails: Record<'stdout' | 'stderr', { file: string; at: number }>,
    onOutput?: LocalJobWaitOptions['onOutput'],
  ) {
    if (!onOutput || !job.output) return;
    for (const stream of ['stdout', 'stderr'] as const) {
      const file = stream === 'stdout' ? job.output.stdoutPath : job.output.stderrPath;
      const t = tails[stream];
      if (t.file !== file) Object.assign(t, { file, at: 0 });
      if (!existsSync(file)) continue;
      const size = statSync(file).size;
      if (size <= t.at) continue;
      const fd = openSync(file, 'r');
      try {
        const buf = Buffer.alloc(size - t.at);
        const n = readSync(fd, buf, 0, buf.length, t.at);
        t.at += n;
        if (n) onOutput(stream, buf.subarray(0, n).toString('utf8'));
      } finally {
        closeSync(fd);
      }
    }
  }

  /**
   * Cancel a job: a waiting one ends at once; a running one's supervisor
   * kills its group at its next heartbeat. Returns the record.
   */
  cancel(id: string, reason = 'cancelled'): LocalJobRecord | undefined {
    const events: LocalJobEvent[] = [];
    const job = this.db.tx(() => {
      const j = this.db.get(id);
      if (!j || isLocalJobFinal(j.state)) return j;
      j.cancelRequested = true;
      if (j.state === 'waiting') {
        events.push(...settle(this.db, j, { state: 'cancelled', error: reason }));
      } else {
        this.db.put(j);
        events.push(this.db.event(j.id, Date.now(), 'cancel-requested', { reason, by: this.me.pid }));
      }
      return j;
    });
    this.publish(events);
    return job;
  }

  get(id: string): LocalJobRecord | undefined {
    return this.db.get(id);
  }

  /**
   * Reap and release: waiters whose submitter is gone are abandoned; jobs
   * whose supervisor is gone, or that run past their deadline plus grace,
   * have their process group killed (only when it is still theirs) and end
   * `interrupted` or `timed-out` (or are retried per their policy).
   */
  sweep(): LocalSweepResult {
    const res: LocalSweepResult = { abandoned: [], interrupted: [], retried: [], reaped: [] };
    const events: LocalJobEvent[] = [];
    const startTimeout = this.opts.startTimeoutMs ?? 30_000;
    const slack = this.opts.reapSlackMs ?? 2000;
    this.lastSweep = Date.now();
    this.db.tx(() => {
      const now = Date.now();
      const end = (j: LocalJobRecord, e: Parameters<typeof settle>[2], bucket: string[]) => {
        const written = settle(this.db, j, e, now);
        events.push(...written);
        (written.some((w) => w.type === 'retried') ? res.retried : bucket).push(j.id);
      };
      for (const j of this.db.inStates(LOCAL_JOB_ACTIVE_STATES)) {
        if (j.state === 'waiting') {
          if (!isAlive(this.table, j.submitter))
            end(j, { state: 'abandoned', error: `its submitter (pid ${j.submitter.pid}) is gone` }, res.abandoned);
          else if (this.expired(j, now))
            end(j, this.expiry(j, now), []);
          continue;
        }
        if (j.state === 'starting') {
          const lost = j.supervisor
            ? !isAlive(this.table, j.supervisor)
            : !isAlive(this.table, j.submitter) || now - (j.admittedAt ?? now) > startTimeout;
          if (!lost) continue;
          // The supervisor wrote its intent before it started the child; the
          // child writes its pid first thing. Kill that group if it is there.
          if (j.launch) {
            const pgid = launchedGroup(this.table, j.launch.pidFile, j.supervisor?.boot);
            if (pgid === undefined && now - j.launch.at < LAUNCH_WINDOW_MS && !existsSync(j.launch.pidFile)) continue;
            if (pgid !== undefined && this.table.signalGroup(pgid, 'SIGKILL')) {
              res.reaped.push(j.id);
              events.push(
                this.db.event(j.id, now, 'reaped', { pgid, why: 'its supervisor was lost before it recorded the child', by: this.me.pid }),
              );
            }
          }
          end(j, { state: 'interrupted', error: 'its supervisor never started the child' }, res.interrupted);
          continue;
        }
        const supAlive = isAlive(this.table, j.supervisor);
        const due = killDueAt(j);
        const overdue = due !== undefined && now > due + slack;
        if (supAlive && !overdue) continue;
        if (j.child && ownsGroup(this.table, j.child, j.supervisor?.boot)) {
          this.table.signalGroup(j.child.pgid, 'SIGKILL');
          res.reaped.push(j.id);
          events.push(
            this.db.event(j.id, now, 'reaped', {
              pgid: j.child.pgid,
              why: overdue ? 'past its deadline' : 'its supervisor is gone',
              by: this.me.pid,
            }),
          );
        }
        if (overdue)
          end(j, { state: 'timed-out', error: `reaped ${Math.round((now - j.deadlineAt!) / 1000)} s past its deadline` }, []);
        else end(j, { state: 'interrupted', error: `its supervisor (pid ${j.supervisor?.pid}) is gone` }, res.interrupted);
      }
    });
    this.publish(events);
    return res;
  }

  /** What `open` runs: one sweep. */
  recover(): LocalSweepResult {
    return this.sweep();
  }

  private estimates(lane: string) {
    const done = this.db.query(['state = ?', 'lane = ?'], ['succeeded', lane], 200);
    const byKey = new Map<string, number[]>();
    for (const j of done) {
      if (j.durationMs === undefined) continue;
      const k = j.key ?? '';
      byKey.set(k, [...(byKey.get(k) ?? []), j.durationMs]);
    }
    const laneMedian = median(done.flatMap((j) => (j.durationMs === undefined ? [] : [j.durationMs])));
    return (j: LocalJobRecord) => median(byKey.get(j.key ?? '') ?? []) ?? laneMedian;
  }

  /** Who holds what and who waits, and why; never changes anything. */
  status(): LocalQueueStatus {
    const now = Date.now();
    const active = this.db.inStates(LOCAL_JOB_ACTIVE_STATES);
    const names = new Set([...Object.keys(this.opts.lanes ?? {}), ...active.map((j) => j.lane)]);
    const lanes: LocalLaneStatus[] = [...names].sort().map((lane) => {
      const slots = this.lane(lane).slots;
      const est = this.estimates(lane);
      const summary = (j: LocalJobRecord): LocalJobSummary => ({
        id: j.id,
        ...(j.spec.label ? { label: j.spec.label } : {}),
        key: j.key,
        state: j.state,
        attempt: j.attempt,
        submitterPid: j.submitter.pid,
        ...(j.child ? { pid: j.child.pid } : {}),
        submittedAt: j.submittedAt,
        ...(j.startedAt !== undefined ? { startedAt: j.startedAt } : {}),
        ...(j.deadlineAt !== undefined ? { deadlineAt: j.deadlineAt } : {}),
        elapsedMs: now - (j.startedAt ?? j.submittedAt),
        ...(j.waitReason ? { waitReason: j.waitReason } : {}),
        ...(est(j) !== undefined ? { estimateDurationMs: est(j) } : {}),
        ...(killDueAt(j) !== undefined && now > killDueAt(j)! ? { overdue: true } : {}),
      });
      const running = active.filter((j) => j.lane === lane && holds(j)).map(summary);
      const left = running
        .map((r) => Math.max(0, (r.startedAt ?? now) + (r.estimateDurationMs ?? 0) - now))
        .sort((a, b) => a - b);
      const free = Math.max(0, slots - running.length);
      const waiting = active
        .filter((j) => j.lane === lane && j.state === 'waiting')
        .map((j, i) => {
          const s = summary(j);
          const position = i + 1;
          const d = s.estimateDurationMs;
          let start: number | undefined;
          if (position <= free) start = 0;
          else if (d !== undefined) {
            const k = position - free - 1;
            start = (left[k % Math.max(1, slots)] ?? 0) + Math.floor(k / Math.max(1, slots)) * d;
          }
          return { ...s, position, ...(start !== undefined ? { estimateStartMs: start } : {}) };
        });
      return { lane, slots, running, waiting };
    });
    return { at: now, lanes };
  }

  /** Past and present jobs, newest first. */
  history(filter: LocalJobHistoryFilter = {}): LocalJobRecord[] {
    const where: string[] = [];
    const params: Array<string | number> = [];
    const add = (clause: string, value: string | number) => {
      where.push(clause);
      params.push(value);
    };
    if (filter.lane) add('lane = ?', filter.lane);
    if (filter.key) add('key = ?', filter.key);
    if (filter.since !== undefined) add('submitted_at >= ?', filter.since);
    if (filter.states?.length) {
      where.push(`state IN (${filter.states.map(() => '?').join(', ')})`);
      params.push(...filter.states);
    }
    return this.db.query(where, params, filter.limit ?? 50);
  }

  /**
   * Delete finished jobs the retention policy lets go (default: the queue's
   * `retention`), with their events and output folders, and any output folder
   * whose job is gone. Never touches a waiting or running job, nor one that
   * ended in the last ten minutes; safe to run from several processes at once.
   */
  prune(policy: LocalJobRetention | undefined = this.opts.retention): LocalPruneResult {
    const res: LocalPruneResult = { jobs: [], events: 0, folders: 0 };
    if (!policy || (policy.maxAgeMs === undefined && policy.keepPerLane === undefined)) return res;
    this.db.tx(() => {
      const now = Date.now();
      res.jobs = this.db.prunable(FINAL_STATES, {
        before: policy.maxAgeMs === undefined ? undefined : now - policy.maxAgeMs,
        keepPerLane: policy.keepPerLane,
        floor: now - PRUNE_FLOOR_MS,
      });
      res.events = this.db.remove(res.jobs);
    });
    if (existsSync(this.outputDir)) {
      const names = readdirSync(this.outputDir).filter((n) => OUTPUT_FOLDER.test(n));
      const kept = this.db.existing(names);
      for (const n of names) {
        if (kept.has(n)) continue;
        rmSync(path.join(this.outputDir, n), { recursive: true, force: true });
        res.folders++;
      }
    }
    return res;
  }

  /** The queue's log across every process, in order. */
  events(opts: { sinceSeq?: number; jobId?: string; limit?: number } = {}): LocalJobEvent[] {
    return this.db.events(opts);
  }

  /**
   * Call `listener` with every new event from any process (polls the file).
   * Starts after the newest event unless `sinceSeq` is given. Returns a stop function.
   */
  watch(listener: (event: LocalJobEvent) => void, opts: { sinceSeq?: number; intervalMs?: number } = {}): () => void {
    let since = opts.sinceSeq ?? this.db.lastEventSeq();
    const poll = () => {
      let batch: LocalJobEvent[];
      try {
        batch = this.db.events({ sinceSeq: since, limit: 500 });
      } catch {
        return;
      }
      for (const e of batch) {
        since = e.seq;
        try {
          listener(e);
        } catch {
          /* the listener's own */
        }
      }
    };
    const timer = setInterval(poll, Math.max(20, opts.intervalMs ?? 1000));
    timer.unref();
    let watcher: FSWatcher | undefined;
    if (this.opts.push !== false) {
      try {
        watcher = watch(this.db.notifyFile, { persistent: false }, poll);
        watcher.on('error', () => watcher?.close());
      } catch {
        watcher = undefined;
      }
    }
    return () => {
      clearInterval(timer);
      watcher?.close();
    };
  }

  close(): void {
    this.watcher?.close();
    this.watcher = undefined;
    this.db.close();
  }
}
