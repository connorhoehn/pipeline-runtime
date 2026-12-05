// Memory probes: one measure shared by the memory gate (what named processes
// hold now) and the supervisor's sampling (what a job's process group held at
// its peak), so a job's recorded peak and the gate that admits the next job
// speak the same number. Added in 1.9.1.
//
// - `footprint` (macOS, the default there): `top -l 1 -stats pid,pgrp,command,mem`.
//   top's MEM is the real footprint: it counts GPU and compressed memory that
//   `ps` RSS leaves out. If `top` cannot be read the probe falls back to RSS
//   and says so in `measure`.
// - `rss` (the default elsewhere): `ps -A -o pid=,pgid=,rss=,comm=`.

import { execFile } from 'node:child_process';
import * as path from 'node:path';

export type MemoryMeasure = 'footprint' | 'rss';

/** One process's memory as a probe reads it. */
export interface ProcessMemory {
  pid: number;
  pgid: number;
  /** top's command (cut at 16 characters) or the executable's base name. */
  command: string;
  bytes: number;
}

export interface MemoryReading {
  /** What was measured (a footprint probe that fell back reports `rss`). */
  measure: MemoryMeasure;
  processes: ProcessMemory[];
}

/** Reads every process's memory by one measure. */
export interface MemoryProbe {
  readonly measure: MemoryMeasure;
  read(): Promise<MemoryReading>;
}

const UNITS: Record<string, number> = { B: 1, K: 1024, M: 1024 ** 2, G: 1024 ** 3, T: 1024 ** 4 };
const MEM = /^(\d+(?:\.\d+)?)([BKMGT]?)[+-]?$/;

/**
 * top's `pid,pgrp,command,mem` lines (also its older `command,mem` lines, which
 * carry no pid: pid and pgid are 0 there). Values look like `512K`, `5282M`,
 * `18G` and may end in `+` or `-`; headers and other lines are ignored.
 */
export function parseTopProcesses(text: string): ProcessMemory[] {
  const out: ProcessMemory[] = [];
  for (const line of text.split('\n')) {
    const parts = line.trim().split(/\s+/);
    if (parts.length < 2) continue;
    const mem = MEM.exec(parts[parts.length - 1]);
    if (!mem) continue;
    const bytes = Number(mem[1]) * UNITS[mem[2] || 'B'];
    const withPid = parts.length >= 4 && /^\d+$/.test(parts[0]) && /^\d+$/.test(parts[1]);
    out.push({
      pid: withPid ? Number(parts[0]) : 0,
      pgid: withPid ? Number(parts[1]) : 0,
      command: parts.slice(withPid ? 2 : 0, -1).join(' '),
      bytes,
    });
  }
  return out;
}

/** `ps -A -o pid=,pgid=,rss=,comm=` lines (rss in KiB). */
export function parsePsProcesses(text: string): ProcessMemory[] {
  const out: ProcessMemory[] = [];
  for (const line of text.split('\n')) {
    const m = /^\s*(\d+)\s+(\d+)\s+(\d+)\s+(.+?)\s*$/.exec(line);
    if (!m) continue;
    out.push({ pid: Number(m[1]), pgid: Number(m[2]), command: path.basename(m[4]), bytes: Number(m[3]) * 1024 });
  }
  return out;
}

/** Bytes held by the processes of one group. */
export const groupBytes = (processes: ProcessMemory[], pgid: number): number =>
  processes.reduce((sum, p) => (p.pgid === pgid ? sum + p.bytes : sum), 0);

/** A reading that takes longer than this is given up (a `top` stuck behind others): the probe falls back. */
const READ_TIMEOUT_MS = 4000;

const run = (cmd: string, args: string[]): Promise<string> =>
  new Promise((resolve, reject) =>
    execFile(cmd, args, { maxBuffer: 16 * 1024 * 1024, timeout: READ_TIMEOUT_MS, killSignal: 'SIGKILL' }, (error, stdout) =>
      error ? reject(error) : resolve(stdout),
    ),
  );

/** RSS from `ps`. */
export const rssProbe: MemoryProbe = {
  measure: 'rss',
  async read() {
    return { measure: 'rss', processes: parsePsProcesses(await run('ps', ['-A', '-o', 'pid=,pgid=,rss=,comm='])) };
  },
};

/** The real footprint from macOS `top`; `readTop` replaces the command (fixtures). Falls back to RSS when top fails. */
export function footprintProbe(opts: { readTop?: () => Promise<string> } = {}): MemoryProbe {
  const readTop = opts.readTop ?? (() => run('top', ['-l', '1', '-stats', 'pid,pgrp,command,mem']));
  return {
    measure: 'footprint',
    async read() {
      try {
        return { measure: 'footprint', processes: parseTopProcesses(await readTop()) };
      } catch (error) {
        if (opts.readTop) throw error;
        return rssProbe.read();
      }
    },
  };
}

/** The default measure on this platform: `footprint` on macOS, `rss` elsewhere. */
export const defaultMemoryMeasure = (): MemoryMeasure => (process.platform === 'darwin' ? 'footprint' : 'rss');

/** A probe by name (the name is what crosses into the supervisor process). */
export function memoryProbe(measure: MemoryMeasure = defaultMemoryMeasure()): MemoryProbe {
  return measure === 'footprint' ? footprintProbe() : rssProbe;
}
