// Process identity and process-group control on one machine (macOS first,
// POSIX generally). A holder is trusted only while its pid is alive with the
// start time it recorded, in the same boot, so a reused pid is never taken for
// the job that once had it.

import { execFileSync } from 'node:child_process';
import { readFileSync, statSync } from 'node:fs';
import * as os from 'node:os';
import type { ProcessIdentity } from './types';

/** What the queue asks the OS; swap it in tests. */
export interface ProcessTable {
  /** The start time of a live pid, or `null` when there is no such process. */
  startTime(pid: number): string | null;
  /** This boot, in seconds since the epoch. */
  bootTime(): number;
  /** Whether any process is left in the group. */
  groupAlive(pgid: number): boolean;
  /** Signal the whole group; `false` when it no longer exists. */
  signalGroup(pgid: number, signal: NodeJS.Signals): boolean;
  /** Resident bytes of the group, or `null` when unknown. */
  groupRss(pgid: number): number | null;
}

/** Whether a process with this pid exists (any owner). */
export const pidExists = (pid: number): boolean => {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return (error as NodeJS.ErrnoException).code === 'EPERM';
  }
};

/** The OS's own process table through `ps` and `kill`. */
export const systemProcessTable: ProcessTable = {
  startTime(pid) {
    if (!pidExists(pid)) return null;
    try {
      const out = execFileSync('ps', ['-o', 'lstart=', '-p', String(pid)], {
        encoding: 'utf8',
        stdio: ['ignore', 'pipe', 'ignore'],
      }).trim();
      return out.replace(/\s+/g, ' ') || null;
    } catch {
      return null;
    }
  },
  bootTime() {
    return Math.round(Date.now() / 1000 - os.uptime());
  },
  groupAlive(pgid) {
    if (!Number.isInteger(pgid) || pgid <= 1) return false;
    try {
      process.kill(-pgid, 0);
      return true;
    } catch (error) {
      return (error as NodeJS.ErrnoException).code === 'EPERM';
    }
  },
  signalGroup(pgid, signal) {
    if (!Number.isInteger(pgid) || pgid <= 1) return false;
    try {
      process.kill(-pgid, signal);
      return true;
    } catch {
      return false;
    }
  },
  groupRss(pgid) {
    try {
      const out = execFileSync('ps', ['-A', '-o', 'pgid=,rss='], {
        encoding: 'utf8',
        stdio: ['ignore', 'pipe', 'ignore'],
      });
      let kb = 0;
      for (const line of out.split('\n')) {
        const [g, r] = line.trim().split(/\s+/);
        if (Number(g) === pgid) kb += Number(r) || 0;
      }
      return kb * 1024;
    } catch {
      return null;
    }
  },
};

/** Boots within this many seconds of each other are the same boot (`os.uptime()` jitter). */
const SAME_BOOT_S = 60;

export const sameBoot = (a: number, b: number): boolean => Math.abs(a - b) < SAME_BOOT_S;

/** The identity of `pid` now, or `null` when it is not running. */
export function identify(table: ProcessTable, pid: number = process.pid): ProcessIdentity | null {
  const startedAt = table.startTime(pid);
  return startedAt ? { pid, startedAt, boot: table.bootTime() } : null;
}

/** Whether the process the identity names is still the one running under that pid. */
export function isAlive(table: ProcessTable, who: ProcessIdentity | undefined): boolean {
  if (!who) return false;
  if (!sameBoot(who.boot, table.bootTime())) return false;
  return table.startTime(who.pid) === who.startedAt;
}

/**
 * Whether a recorded child's group is still that job's group: its leader runs
 * with the recorded start time, or the leader is gone but members remain in
 * the same boot (a live group's id is not handed out again). A pid reused by
 * another program is not the job's.
 */
export function ownsGroup(
  table: ProcessTable,
  child: { pid: number; pgid: number; startedAt: string | null } | undefined,
  boot: number | undefined,
): boolean {
  if (!child || boot === undefined || !sameBoot(boot, table.bootTime())) return false;
  const now = table.startTime(child.pid);
  if (now !== null) return child.startedAt !== null && now === child.startedAt;
  return table.groupAlive(child.pgid);
}

/**
 * A table that remembers a live pid's start time for `ttlMs` (a start time
 * never changes while the process lives; a dead pid is always asked again),
 * so many waiters polling many holders do not each run `ps` every second.
 */
export function cachingProcessTable(table: ProcessTable, ttlMs = 10_000): ProcessTable {
  const seen = new Map<number, { startedAt: string; at: number }>();
  return {
    ...table,
    startTime(pid) {
      const hit = seen.get(pid);
      const now = Date.now();
      if (hit && now - hit.at < ttlMs && pidExists(pid)) return hit.startedAt;
      const startedAt = table.startTime(pid);
      if (startedAt === null) seen.delete(pid);
      else seen.set(pid, { startedAt, at: now });
      return startedAt;
    },
  };
}

/**
 * The process group a supervisor launched through its pid file (1.9.1): the
 * child writes `$$` there first thing and then execs the command, so the pid
 * is the group's leader. Trusted only in the same boot, and only when the
 * pid's start time matches the file's (a pid reused later is not the job's);
 * a leader that is gone with members left is still the group.
 */
export function launchedGroup(table: ProcessTable, pidFile: string, boot: number | undefined): number | undefined {
  if (boot !== undefined && !sameBoot(boot, table.bootTime())) return undefined;
  let pid: number;
  let written: number;
  try {
    pid = Number(readFileSync(pidFile, 'utf8').trim());
    written = statSync(pidFile).mtimeMs;
  } catch {
    return undefined;
  }
  if (!Number.isInteger(pid) || pid <= 1) return undefined;
  const started = table.startTime(pid);
  if (started === null) return table.groupAlive(pid) ? pid : undefined;
  const at = Date.parse(started);
  if (!Number.isFinite(at)) return undefined;
  return Math.abs(at - written) <= 5000 ? pid : undefined;
}
