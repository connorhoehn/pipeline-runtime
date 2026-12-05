// How a job ends an attempt: a final state, or another attempt per its retry
// policy. Shared by the queue (sweeps, cancels, wait limits) and the
// supervisor (a child's exit), and always called inside a transaction.

import { constants } from 'node:os';
import type { LocalJobDb } from './db';
import type { LocalJobEvent, LocalJobRecord, LocalJobState } from './types';

export interface AttemptEnd {
  state: Exclude<LocalJobState, 'waiting' | 'starting' | 'running'>;
  exitCode?: number | null;
  signal?: string | null;
  error?: string;
}

/** Whether this end gets another attempt under the job's retry policy. */
export function retryAllowed(job: LocalJobRecord, end: AttemptEnd): boolean {
  const retry = job.spec.retry;
  if (!retry || job.attempt >= retry.maxAttempts || job.cancelRequested) return false;
  const on = retry.on ?? ['interrupted'];
  if (end.state !== 'failed' && end.state !== 'timed-out' && end.state !== 'interrupted') return false;
  if (!on.includes(end.state)) return false;
  if (end.state === 'failed' && retry.exitCodes?.length)
    return typeof end.exitCode === 'number' && retry.exitCodes.includes(end.exitCode);
  return true;
}

const EVENT_FOR: Partial<Record<LocalJobState, LocalJobEvent['type']>> = {
  interrupted: 'interrupted',
  abandoned: 'abandoned',
  expired: 'expired',
};

/** End the job's attempt: write the record and its event; returns the events written. */
export function settle(db: LocalJobDb, job: LocalJobRecord, end: AttemptEnd, now = Date.now()): LocalJobEvent[] {
  if (job.startedAt !== undefined) job.durationMs = now - job.startedAt;
  if (end.exitCode !== undefined) job.exitCode = end.exitCode;
  if (end.signal !== undefined) job.signal = end.signal;
  if (end.error !== undefined) job.error = end.error;
  else if (end.state === 'succeeded') delete job.error;
  if (job.state === 'waiting' && job.waitingSince !== undefined) {
    job.waitedMs += now - job.waitingSince;
    delete job.waitingSince;
  }
  const detail = {
    state: end.state,
    attempt: job.attempt,
    exitCode: job.exitCode ?? null,
    signal: job.signal ?? null,
    durationMs: job.durationMs ?? null,
    peakMemoryBytes: job.peakMemoryBytes ?? job.peakRssBytes ?? null,
    memoryMeasure: job.memoryMeasure ?? (job.peakRssBytes ? 'rss' : null),
    ...(end.error ? { error: end.error } : {}),
  };
  if (retryAllowed(job, end)) {
    const backoff = Math.max(0, job.spec.retry?.backoffMs ?? 0);
    job.state = 'waiting';
    job.attempt += 1;
    job.waitingSince = now;
    if (backoff) job.notBefore = now + backoff;
    delete job.admittedAt;
    delete job.waitReason;
    db.put(job);
    return [db.event(job.id, now, 'retried', { ...detail, nextAttempt: job.attempt, notBefore: job.notBefore ?? null })];
  }
  job.state = end.state;
  job.finishedAt = now;
  delete job.waitReason;
  delete job.notBefore;
  db.put(job);
  return [db.event(job.id, now, EVENT_FOR[end.state] ?? 'finished', detail)];
}

/**
 * The shell exit status for a job, with `tools/gate/blender-bg.sh`'s
 * conventions: the child's own code (128 + N for signal N), 124 for a job
 * killed at its deadline, 75 for one that never ran (wait limit, lost
 * supervisor, abandoned: try again), 130 for a cancel, `null` while active.
 */
export function localJobExitStatus(job: LocalJobRecord): number | null {
  switch (job.state) {
    case 'succeeded':
      return 0;
    case 'failed': {
      if (typeof job.exitCode === 'number') return job.exitCode;
      const n = job.signal ? signalNumber(job.signal) : undefined;
      return n ? 128 + n : 1;
    }
    case 'timed-out':
      return 124;
    case 'cancelled':
      return 130;
    case 'expired':
    case 'interrupted':
    case 'abandoned':
      return 75;
    default:
      return null;
  }
}

function signalNumber(signal: string): number | undefined {
  return (constants.signals as Record<string, number>)[signal];
}
