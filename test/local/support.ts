// Shared fixtures for the local-job tests: a temp job file, a queue whose
// supervisor runs from the TypeScript sources, separate submitter processes,
// and small polling helpers.

import { spawn, type ChildProcess } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync, existsSync } from 'node:fs';
import { tmpdir } from 'node:os';
import * as path from 'node:path';
import { LocalJobQueue, type LocalJobQueueOptions, type LocalJobRecord, type LocalJobSpec } from '../../src/local';
import { REGISTER, SUPERVISOR } from './support-paths';

export { SUPERVISOR };

export function tempDir(): { dir: string; file: string; cleanup: () => void } {
  const dir = mkdtempSync(path.join(tmpdir(), 'local-jobs-'));
  return { dir, file: path.join(dir, 'jobs.sqlite'), cleanup: () => rmSync(dir, { recursive: true, force: true }) };
}

export function openQueue(file: string, opts: Partial<LocalJobQueueOptions> = {}): LocalJobQueue {
  return LocalJobQueue.open({ file, supervisor: SUPERVISOR, pollMs: 40, sweepEveryMs: 0, ...opts });
}

export const sh = (script: string, extra: Partial<LocalJobSpec> = {}): LocalJobSpec => ({
  lane: 'render',
  command: '/bin/sh',
  args: ['-c', script],
  deadlineMs: 10_000,
  ...extra,
});

export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

export async function waitFor<T>(probe: () => T | undefined | false, timeoutMs = 10_000, what = 'condition'): Promise<T> {
  const until = Date.now() + timeoutMs;
  for (;;) {
    const v = probe();
    if (v) return v;
    if (Date.now() > until) throw new Error(`timed out waiting for ${what}`);
    await sleep(25);
  }
}

export function alive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return (error as NodeJS.ErrnoException).code === 'EPERM';
  }
}

export const readPid = (file: string): number | undefined =>
  existsSync(file) ? Number(readFileSync(file, 'utf8').trim()) || undefined : undefined;

/** A submitter in its own OS process; `done` resolves with the job's final record (or null if it was killed). */
export function submitter(
  file: string,
  spec: LocalJobSpec,
  lanes: Record<string, { slots: number; fixtureMemory?: Record<string, number> }> = {},
): { proc: ChildProcess; jobId: Promise<string>; done: Promise<LocalJobRecord | null> } {
  const proc = spawn(
    process.execPath,
    ['-r', REGISTER, path.join(__dirname, 'submitter.ts'), file, JSON.stringify(spec), JSON.stringify(lanes)],
    { stdio: ['ignore', 'pipe', 'pipe'] },
  );
  let out = '';
  let resolveId: (id: string) => void;
  const jobId = new Promise<string>((r) => (resolveId = r));
  proc.stdout!.on('data', (c: Buffer) => {
    out += c.toString();
    const m = /submitted (\S+)/.exec(out);
    if (m) resolveId(m[1]);
  });
  proc.stderr!.on('data', (c: Buffer) => process.stderr.write(c));
  const done = new Promise<LocalJobRecord | null>((resolve) =>
    proc.on('exit', () => {
      const line = out.split('\n').find((l) => l.startsWith('{'));
      resolve(line ? (JSON.parse(line) as LocalJobRecord) : null);
    }),
  );
  return { proc, jobId, done };
}

/** A shell script that ignores SIGTERM, starts a grandchild in its group, writes both pids into `dir`, and waits. */
export const stubborn = (dir: string, seconds = 30) =>
  `trap "" TERM; sleep ${seconds} & echo $! > "${dir}/grandchild"; echo $$ > "${dir}/child"; wait; wait`;
