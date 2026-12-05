// The per-job supervisor: a detached process (its own session) that the
// queue starts once a job is admitted. It runs the child in the child's own
// process group, writes its output under a size cap, heartbeats into the job
// file, enforces the deadline on the wall clock (so a sleeping Mac does not
// stretch it), and kills the whole group: SIGTERM, then SIGKILL after the
// grace. It outlives the submitter, so a job is killed at its deadline even
// when nobody waits for it. If the supervisor itself is lost, any queue
// participant reaps the group on sight (`LocalJobQueue.sweep`).

import { spawn } from 'node:child_process';
import { accessSync, closeSync, constants, mkdirSync, openSync, statSync, writeSync } from 'node:fs';
import * as path from 'node:path';
import { LocalJobDb } from './db';
import { defaultMemoryMeasure, groupBytes, memoryProbe, type MemoryMeasure, type MemoryProbe } from './memory';
import { identify, systemProcessTable, type ProcessTable } from './proc';
import { settle, type AttemptEnd } from './transitions';
import type { LocalJobRecord } from './types';

export const DEFAULT_OUTPUT_CAP_BYTES = 16 * 1024 * 1024;
export const DEFAULT_GRACE_MS = 5000;
const TAIL_BYTES = 8 * 1024;
const HEARTBEAT_EVENT_MS = 30_000;

export interface RunSupervisorOptions {
  file: string;
  jobId: string;
  /** Heartbeat and deadline check interval. Default 1000 ms. */
  tickMs?: number;
  processTable?: ProcessTable;
  /** How the job's group is measured (the memory gate's measure). Default `footprint` on macOS, else `rss`. */
  memoryProbe?: MemoryMeasure | MemoryProbe;
  /** How often. Default 5000 ms for `footprint`, `tickMs` for `rss`. */
  memorySampleMs?: number;
}

/**
 * The child is started through `/bin/sh`, which writes its own pid (the
 * group's leader, as the shell then execs the command) to the pid file
 * before anything else, so a supervisor lost before it records the pid still
 * leaves the group findable by the next sweep.
 */
const LAUNCHER = 'echo $$ > "$0" && exec "$@"';

/** Whether `command` names an executable file (as `spawn` would find it), so the shell's exec cannot fail on it. */
function runnable(command: string, cwd: string | undefined, PATH: string | undefined): boolean {
  const ok = (file: string) => {
    try {
      accessSync(file, constants.X_OK);
      return statSync(file).isFile();
    } catch {
      return false;
    }
  };
  if (command.includes('/')) return ok(path.resolve(cwd ?? process.cwd(), command));
  return (PATH ?? '').split(path.delimiter).some((dir) => dir && ok(path.join(dir, command)));
}

class CappedSink {
  bytes = 0;
  truncated = false;
  private tail = Buffer.alloc(0);
  private readonly fd: number;

  constructor(
    file: string,
    private readonly cap: number,
  ) {
    mkdirSync(path.dirname(file), { recursive: true });
    this.fd = openSync(file, 'w');
  }

  write(chunk: Buffer) {
    const room = Math.max(0, this.cap - this.bytes);
    if (room > 0) writeSync(this.fd, chunk, 0, Math.min(room, chunk.length));
    if (chunk.length > room) this.truncated = true;
    this.bytes += chunk.length;
    this.tail = Buffer.concat([this.tail, chunk]);
    if (this.tail.length > TAIL_BYTES) this.tail = this.tail.subarray(this.tail.length - TAIL_BYTES);
  }

  text() {
    return this.tail.toString('utf8');
  }

  close() {
    try {
      closeSync(this.fd);
    } catch {
      /* closed */
    }
  }
}

/** Run one admitted job to its end. Resolves when the attempt is settled (or was not this supervisor's). */
export async function runSupervisor(opts: RunSupervisorOptions): Promise<void> {
  const table = opts.processTable ?? systemProcessTable;
  const tickMs = Math.max(20, opts.tickMs ?? 1000);
  const db = new LocalJobDb(opts.file);
  const me = identify(table) ?? { pid: process.pid, startedAt: '', boot: table.bootTime() };
  const mine = (j: LocalJobRecord | undefined): j is LocalJobRecord =>
    !!j && j.supervisor?.pid === me.pid && j.supervisor.startedAt === me.startedAt;

  const job = db.tx(() => {
    const j = db.get(opts.jobId);
    if (!j || j.state !== 'starting' || j.supervisor) return undefined;
    if (j.cancelRequested) {
      settle(db, j, { state: 'cancelled', error: 'cancelled before it started' });
      return undefined;
    }
    j.supervisor = me;
    if (j.output) j.launch = { pidFile: path.join(path.dirname(j.output.stdoutPath), `attempt-${j.attempt}.pid`), at: Date.now() };
    db.put(j);
    return j;
  });
  if (!job || !job.output) {
    db.close();
    return;
  }

  const spec = job.spec;
  const cap = spec.outputCapBytes ?? DEFAULT_OUTPUT_CAP_BYTES;
  const out = new CappedSink(job.output.stdoutPath, cap);
  const err = new CappedSink(job.output.stderrPath, cap);
  const graceMs = spec.graceMs ?? DEFAULT_GRACE_MS;
  const outputFields = () => ({
    stdoutPath: job.output!.stdoutPath,
    stderrPath: job.output!.stderrPath,
    stdoutBytes: out.bytes,
    stderrBytes: err.bytes,
    truncated: out.truncated || err.truncated,
    stdoutTail: out.text(),
    stderrTail: err.text(),
  });

  const finish = (end: AttemptEnd, at?: number, keepOpen = false) => {
    out.close();
    err.close();
    const settled = db.tx(() => {
      const j = db.get(opts.jobId);
      if (!mine(j) || (j.state !== 'running' && j.state !== 'starting')) return false;
      j.output = outputFields();
      settle(db, j, end, at);
      return true;
    });
    if (!keepOpen) db.close();
    return settled;
  };

  const env = { ...process.env, ...(spec.env ?? {}) };
  if (!runnable(spec.command, spec.cwd, env.PATH)) {
    finish({ state: 'failed', exitCode: null, error: `cannot run ${spec.command}: not found or not executable` });
    return;
  }
  mkdirSync(path.dirname(job.launch!.pidFile), { recursive: true });
  const child = spawn('/bin/sh', ['-c', LAUNCHER, job.launch!.pidFile, spec.command, ...(spec.args ?? [])], {
    cwd: spec.cwd,
    env,
    detached: true,
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  child.stdout?.on('data', (c: Buffer) => out.write(c));
  child.stderr?.on('data', (c: Buffer) => err.write(c));
  const exited = new Promise<{ code: number | null; signal: NodeJS.Signals | null }>((resolve) =>
    child.once('exit', (code, signal) => resolve({ code, signal })),
  );

  const started = await new Promise<Error | null>((resolve) => {
    child.once('spawn', () => resolve(null));
    child.once('error', (e) => resolve(e));
  });

  if (started || child.pid === undefined) {
    finish({ state: 'failed', exitCode: null, error: `cannot run ${spec.command}: ${started?.message ?? 'no pid'}` });
    return;
  }

  const pid = child.pid;
  const runningNow = db.tx(() => {
    const j = db.get(opts.jobId);
    if (!mine(j) || j.state !== 'starting') return undefined;
    const now = Date.now();
    j.state = 'running';
    j.child = { pid, pgid: pid, startedAt: table.startTime(pid) };
    j.startedAt = now;
    j.deadlineAt = now + spec.deadlineMs;
    j.heartbeatAt = now;
    j.output = outputFields();
    db.put(j);
    db.event(j.id, now, 'started', { pid, pgid: pid, deadlineAt: j.deadlineAt, attempt: j.attempt });
    return j;
  });
  if (!runningNow) {
    table.signalGroup(pid, 'SIGKILL');
    out.close();
    err.close();
    db.close();
    return;
  }

  const deadlineAt = runningNow.deadlineAt!;
  // 'term' (default): TERM at the deadline, KILL `graceMs` later.
  // 'dead': TERM `graceMs` before the deadline, KILL at it.
  // In 'dead' mode the TERM lead is at most a tenth of the run, so a short job is not stopped at its start.
  const dead = spec.deadlineMeans === 'dead';
  const termDue = dead ? deadlineAt - Math.min(graceMs, Math.floor(spec.deadlineMs / 10)) : deadlineAt;
  let killFor: 'deadline' | 'cancel' | 'interrupt' | 'reaped' | undefined;
  let termAt = 0;
  let killed = false;
  let peak = 0;
  let measure: MemoryMeasure | undefined;
  let lastHeartbeatEvent = Date.now();
  const timers: NodeJS.Timeout[] = [];
  const at = (when: number, fn: () => void) => timers.push(setTimeout(fn, Math.max(0, when - Date.now())));

  const killNow = () => {
    if (killed) return;
    killed = true;
    table.signalGroup(pid, 'SIGKILL');
  };
  const kill = (why: NonNullable<typeof killFor>) => {
    killFor ??= why;
    if (termAt) return;
    termAt = Date.now();
    if (why === 'reaped') return killNow();
    table.signalGroup(pid, 'SIGTERM');
    at(why === 'deadline' && dead ? deadlineAt : termAt + graceMs, killNow);
  };
  at(termDue, () => kill('deadline'));
  if (dead) at(deadlineAt, () => (kill('deadline'), killNow()));

  // Peak memory by the gate's measure, for the whole group, over the job's life.
  const probe = typeof opts.memoryProbe === 'object' ? opts.memoryProbe : memoryProbe(opts.memoryProbe ?? defaultMemoryMeasure());
  const sampleMs = Math.max(tickMs, opts.memorySampleMs ?? (probe.measure === 'footprint' ? 5000 : tickMs));
  let inflight: Promise<void> | undefined;
  const sample = () => (inflight ??= measureOnce().finally(() => (inflight = undefined)));
  const measureOnce = async () => {
    try {
      const r = await probe.read();
      const bytes = groupBytes(r.processes, pid);
      measure = r.measure;
      if (bytes > peak) peak = bytes;
    } catch {
      /* the next sample */
    }
  };
  void sample();
  const sampler = setInterval(() => void sample(), sampleMs);

  const tick = () => {
    const now = Date.now();
    try {
      db.tx(() => {
        const j = db.get(opts.jobId);
        if (!mine(j) || j.state !== 'running') {
          kill('reaped');
          return;
        }
        j.heartbeatAt = now;
        if (peak) {
          j.peakMemoryBytes = peak;
          j.memoryMeasure = measure;
        }
        j.output = outputFields();
        if (j.cancelRequested) kill('cancel');
        db.put(j);
        if (now - lastHeartbeatEvent >= HEARTBEAT_EVENT_MS) {
          lastHeartbeatEvent = now;
          db.event(j.id, now, 'heartbeat', { peakMemoryBytes: peak || null, memoryMeasure: measure ?? null, stdoutBytes: out.bytes });
        }
      });
    } catch {
      /* the file is busy; the next tick heartbeats */
    }
    if (now >= termDue) kill('deadline');
    if (termAt && now >= (killFor === 'deadline' && dead ? deadlineAt : termAt + graceMs)) killNow();
  };
  const timer = setInterval(tick, tickMs);
  for (const s of ['SIGTERM', 'SIGINT', 'SIGHUP'] as const) process.on(s, () => kill('interrupt'));

  const exit = await exited;
  clearInterval(timer);
  clearInterval(sampler);
  for (const t of timers) clearTimeout(t);
  const exitedAt = Date.now();
  // Whatever the child left running in its group goes with it.
  table.signalGroup(pid, 'SIGKILL');
  // Let the pipes drain what was already written.
  await new Promise((r) => setTimeout(r, 50));
  child.stdout?.destroy();
  child.stderr?.destroy();
  const rss = peak;
  const base = { exitCode: exit.code, signal: exit.signal };
  const end: AttemptEnd =
    killFor === 'deadline'
      ? { ...base, state: 'timed-out', error: `killed at its ${Math.round(spec.deadlineMs / 1000)} s deadline` }
      : killFor === 'cancel'
        ? { ...base, state: 'cancelled' }
        : killFor === 'interrupt'
          ? { ...base, state: 'interrupted', error: 'its supervisor was stopped' }
          : exit.code === 0
            ? { ...base, state: 'succeeded' }
            : { ...base, state: 'failed' };
  if (killFor === 'reaped') {
    out.close();
    err.close();
    db.close();
    return;
  }
  if (rss) {
    db.tx(() => {
      const j = db.get(opts.jobId);
      if (mine(j) && j.state === 'running') {
        j.peakMemoryBytes = Math.max(j.peakMemoryBytes ?? 0, rss);
        j.memoryMeasure = measure;
        db.put(j);
      }
    });
  }
  const settled = finish(end, exitedAt, true);
  // A reading in flight was taken while the group lived (top is slow under load): add it once it lands,
  // without holding the slot for it.
  if (settled) {
    if (inflight) await Promise.race([inflight, new Promise((r) => setTimeout(r, 5000))]);
    if (peak > rss) {
      try {
        db.tx(() => {
          const j = db.get(opts.jobId);
          if (!j || !mine(j) || j.attempt !== runningNow.attempt || (j.peakMemoryBytes ?? 0) >= peak) return;
          j.peakMemoryBytes = peak;
          j.memoryMeasure = measure;
          db.put(j);
        });
      } catch {
        /* the record keeps the earlier peak */
      }
    }
  }
  db.close();
}
