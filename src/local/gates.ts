// Admission gates: measured checks a lane's head job passes before it takes a
// slot. Two ship here for macOS: the memory already held by named processes,
// by real footprint, and a free-disk floor.

import { statfs } from 'node:fs/promises';
import { footprintProbe, memoryProbe, parseTopProcesses, type MemoryMeasure, type MemoryProbe } from './memory';
import type { AdmissionGate, AdmissionGateContext, GateReading } from './types';

/**
 * Bytes held by processes whose command is `name`, from `top -l 1 -stats
 * command,mem` (or `pid,pgrp,command,mem`) output. top's MEM column is the
 * real footprint (it counts GPU and compressed memory, which `ps` RSS leaves
 * out). Values look like `512K`, `5282M`, `18G` and may end in `+` or `-`;
 * other lines are ignored.
 */
export function parseTopMemory(text: string, name: string): { bytes: number; processes: number } {
  let bytes = 0;
  let processes = 0;
  for (const p of parseTopProcesses(text)) {
    if (p.command !== name) continue;
    bytes += p.bytes;
    processes++;
  }
  return { bytes, processes };
}

const gib = (bytes: number) => Math.round((bytes / 1024 ** 3) * 10) / 10;

/** Default settling period of a memory reservation. */
export const DEFAULT_MEMORY_SETTLE_MS = 60_000;

export interface ProcessMemoryGateOptions {
  /** The command name, e.g. `Blender` (top cuts names at 16 characters). */
  processName: string;
  /** Closed while those processes hold, plus what is reserved, this many bytes or more together. */
  limitBytes: number;
  /** The measure; the queue's `memoryProbe` must name the same one so job peaks agree. Default: `footprint` on macOS, else `rss`. */
  probe?: MemoryProbe | MemoryMeasure;
  /** top's output (a fixture); implies the `footprint` measure. Kept from 1.9.0. */
  readTop?: () => Promise<string>;
  /** Reserved for each admitted job unless its `spec.reserve[name]` says otherwise. Default 0 (no reservation). */
  reserveBytes?: number;
  /** How long a reservation counts after admission. Default 60 s. */
  settleMs?: number;
  /** Default `memory:<processName>`. */
  name?: string;
}

/**
 * Open while the named processes hold less than `limitBytes`, counting what
 * jobs admitted in the last `settleMs` reserved and have not yet grown into;
 * none running is always open.
 */
export function processMemoryGate(opts: ProcessMemoryGateOptions): AdmissionGate {
  const probe: MemoryProbe = opts.readTop
    ? footprintProbe({ readTop: opts.readTop })
    : typeof opts.probe === 'object'
      ? opts.probe
      : memoryProbe(opts.probe);
  const name = opts.name ?? `memory:${opts.processName}`;
  return {
    name,
    reserve: {
      amount: (job) => job.spec.reserve?.[name] ?? opts.reserveBytes,
      settleMs: opts.settleMs ?? DEFAULT_MEMORY_SETTLE_MS,
      measured: (job) => (job.memoryMeasure === probe.measure ? job.peakMemoryBytes : undefined),
    },
    async check(ctx?: Partial<AdmissionGateContext>): Promise<GateReading> {
      const { measure, processes: all } = await probe.read();
      const mine = all.filter((p) => p.command === opts.processName);
      const bytes = mine.reduce((sum, p) => sum + p.bytes, 0);
      const reserved = ctx?.reserved ?? 0;
      const reading = { heldBytes: bytes, processes: mine.length, reservedBytes: reserved, limitBytes: opts.limitBytes, measure };
      if (bytes + reserved < opts.limitBytes) return { ok: true, reading };
      const also = reserved ? ` + ${gib(reserved)} GB reserved by jobs just admitted` : '';
      return {
        ok: false,
        reason: `${opts.processName} holds ${gib(bytes)} GB (${mine.length} running)${also}; limit ${gib(opts.limitBytes)} GB`,
        reading,
      };
    },
  };
}

export interface FreeDiskGateOptions {
  /** A path on the disk to watch. */
  path: string;
  /** Closed below this many free bytes. */
  floorBytes: number;
  /** Free bytes for a path; default `fs.statfs` (available to this user). */
  freeBytes?: (path: string) => Promise<number>;
  /** Default `disk`. */
  name?: string;
}

const statfsFree = async (p: string): Promise<number> => {
  const s = await statfs(p);
  return Number(s.bavail) * Number(s.bsize);
};

/** Open while the disk under `path` has at least `floorBytes` free. */
export function freeDiskGate(opts: FreeDiskGateOptions): AdmissionGate {
  const free = opts.freeBytes ?? statfsFree;
  return {
    name: opts.name ?? 'disk',
    async check(): Promise<GateReading> {
      const freeBytes = await free(opts.path);
      const reading = { freeBytes, floorBytes: opts.floorBytes, path: opts.path };
      return freeBytes >= opts.floorBytes
        ? { ok: true, reading }
        : { ok: false, reason: `${gib(freeBytes)} GB free under ${opts.path}; floor ${gib(opts.floorBytes)} GB`, reading };
    },
  };
}
