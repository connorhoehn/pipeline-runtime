// Boot recovery: resume every run a stopped process left active.

import { commitRunChange, type CommitChangeOptions } from './fold';
import type { RunStore, TransactResult } from './store';
import { ACTIVE_RUN_STATUSES, type DurableRunRecord, type DurableRunStatus } from './types';

export interface RecoverInterruptedRunsOptions {
  store: RunStore;
  /**
   * Start an executor for a claimed record. Throwing (or rejecting) marks
   * the run `interrupted` with the error.
   */
  launch: (record: DurableRunRecord) => unknown | Promise<unknown>;
  /** This process; recorded as the claimed run's `owner`. Default `'local'`. */
  owner?: string;
  /** Clock; default `Date.now`. */
  now?: () => number;
  /**
   * Resume only runs updated within this many milliseconds; older ones are
   * marked `interrupted`. Default: no limit.
   */
  window?: number;
  /** Statuses to recover. Default `ACTIVE_RUN_STATUSES`. */
  statuses?: readonly DurableRunStatus[];
  /** Skip a run (e.g. one this process is already executing). */
  skip?: (record: DurableRunRecord) => boolean;
  /**
   * Take the run. Default: `store.claim(id, owner, record.epoch)`. Return
   * `null` when another process won.
   */
  claim?: (record: DurableRunRecord) => Promise<DurableRunRecord | null>;
  /** Record that a run could not be resumed. Default: `markInterrupted`. */
  interrupt?: (record: DurableRunRecord, reason: string) => Promise<unknown>;
  /**
   * What to do with a run whose claim is lost (another process won, or the
   * claim threw). `'skip'` (default) leaves it as is and lists it only in
   * `claimLost`. `'interrupt'` re-reads it and, if it is still active, marks
   * it `interrupted` via `interrupt` so a host can offer Resume; the id is
   * then listed in both `claimLost` and `interrupted`. Runs whose launch
   * throws are marked `interrupted` in either mode.
   */
  onUnrecoverable?: UnrecoverableRunPolicy;
}

/** See `RecoverInterruptedRunsOptions.onUnrecoverable`. */
export type UnrecoverableRunPolicy = 'skip' | 'interrupt';

/** Reason recorded on a run interrupted because its claim was lost. */
const CLAIM_LOST_REASON = 'Could not resume after restart: Pipeline run moved';

export interface RecoverInterruptedRunsResult {
  scanned: number;
  resumed: string[];
  interrupted: string[];
  claimLost: string[];
  skipped: string[];
}

/**
 * Mark an active run `interrupted` (idempotent per epoch). Does nothing when
 * the run is no longer active.
 */
export async function markInterrupted(
  store: RunStore,
  record: Pick<DurableRunRecord, 'id' | 'epoch'>,
  reason: string,
  opts: CommitChangeOptions = {},
): Promise<TransactResult> {
  return store.transact(record.id, `pipeline:${record.id}:interrupted:${record.epoch}`, (cur, { at }) => {
    if (!cur || !ACTIVE_RUN_STATUSES.includes(cur.status)) return null;
    Object.assign(cur, {
      status: 'interrupted',
      completedAt: at,
      error: { message: reason.slice(0, 2000) },
    });
    commitRunChange(cur, { eventType: 'pipeline:run:interrupted' }, at, opts);
    return cur;
  });
}

/**
 * Resume every active run in `store`: claim it (compare-and-set on its
 * epoch, so two processes never both resume one run), then `launch` it.
 * Runs outside `window`, and runs whose launch throws, become `interrupted`.
 */
export async function recoverInterruptedRuns(
  opts: RecoverInterruptedRunsOptions,
): Promise<RecoverInterruptedRunsResult> {
  const { store, launch } = opts;
  const owner = opts.owner ?? 'local';
  const now = opts.now ?? Date.now;
  const claim = opts.claim ?? ((r: DurableRunRecord) => store.claim(r.id, owner, r.epoch));
  const interrupt = opts.interrupt ?? ((r: DurableRunRecord, reason: string) => markInterrupted(store, r, reason));
  const result: RecoverInterruptedRunsResult = {
    scanned: 0,
    resumed: [],
    interrupted: [],
    claimLost: [],
    skipped: [],
  };
  const runs = await store.listByStatus(opts.statuses ?? ACTIVE_RUN_STATUSES);
  result.scanned = runs.length;
  for (const record of runs) {
    if (opts.skip?.(record)) {
      result.skipped.push(record.id);
      continue;
    }
    if (opts.window !== undefined && !(Date.parse(record.updatedAt) >= now() - opts.window)) {
      await interrupt(record, 'Not resumed after restart: idle longer than the recovery window').catch(() => {});
      result.interrupted.push(record.id);
      continue;
    }
    let claimed: DurableRunRecord | null;
    try {
      claimed = await claim(record);
    } catch {
      claimed = null;
    }
    if (!claimed) {
      result.claimLost.push(record.id);
      if (opts.onUnrecoverable === 'interrupt') {
        const current = await store.get(record.id).catch(() => null);
        if (current && ACTIVE_RUN_STATUSES.includes(current.status)) {
          await interrupt(current, CLAIM_LOST_REASON).catch(() => {});
          result.interrupted.push(record.id);
        }
      }
      continue;
    }
    try {
      await launch(claimed);
      result.resumed.push(record.id);
    } catch (error) {
      await interrupt(claimed, `Could not resume after restart: ${(error as Error).message}`).catch(() => {});
      result.interrupted.push(record.id);
    }
  }
  return result;
}

/** One waiting gate whose waiting-since `restoreGateWaits` put back. */
export interface RestoredGateWait {
  stepId: string;
  /** The step's `startedAt` before: the restart that last re-stamped it. */
  was: string | undefined;
  /** The waiting-since read from the run's log. */
  since: string;
  /**
   * `'log'`: the line that opened the wait. `'trimmed-log'`: the log lost its
   * oldest lines, so `since` is the oldest evidence left and the wait may
   * have begun earlier.
   */
  evidence: 'log' | 'trimmed-log';
}

/** What `restoreGateWaits` found to restore on a record. */
export interface GateWaitRepair {
  gates: RestoredGateWait[];
  /** The time of the record's last real change, when its `updatedAt` is later. */
  updatedAt?: string;
}

/** The repair's own log line (never counted as a change by a later repair). */
export const GATE_WAIT_REPAIRED = 'pipeline:run:repaired';
/** Run-level lines after which a gate's next start is a new wait. */
const WAIT_ENDS = new Set([
  'pipeline.start',
  'pipeline.rerun',
  'pipeline.resume',
  'pipeline:run:started',
  'pipeline:run:cancelled',
  'pipeline:run:interrupted',
  'pipeline:run:failed',
  'pipeline:run:completed',
]);
/** Lines naming a gate that do not end its wait (a decision short of its quorum, a progress line). */
const WAIT_GOES_ON = new Set(['pipeline.approve', 'pipeline:step:progress']);
/** Boot recovery re-attaching a run (no change of its own while a gate waits). */
const REATTACH = new Set(['pipeline:run:recovered', 'pipeline:run:resumed']);

/**
 * Before 1.8.0 every boot recovery of a run waiting for a person re-stamped
 * it: the claim and the resumed executor's `pipeline:run:resumed`, the
 * gate's `pipeline:step:started` and `pipeline:approval:requested` were each
 * committed, so the gate's `startedAt` and the run's `updatedAt` became the
 * restart's. This reads the record's own log back to what it was: each gate
 * the record waits at waited since the line that opened its current wait
 * (re-entries after a restart are the same wait), and the run last changed
 * at its newest line that was not a re-attachment (or its checkpoint).
 * Pure; `null` when there is nothing to restore (a record written by 1.8.0+,
 * or one already repaired).
 */
export function restoreGateWaits(record: DurableRunRecord): GateWaitRepair | null {
  if (record.status !== 'awaiting_approval') return null;
  const log = record.log ?? [];
  const gates = Object.keys(record.steps).filter((id) => record.steps[id].status === 'awaiting');
  if (!gates.length || !log.length) return null;
  const state = new Map(gates.map((id) => [id, { since: undefined as string | undefined, waiting: false }]));
  const later = (a: string | undefined, b: string | undefined) => (!a || (b && Date.parse(b) > Date.parse(a)) ? b : a);
  let lastReal = record.checkpoint?.at;
  for (const line of log) {
    const gate = line.stepId ? state.get(line.stepId) : undefined;
    let real = true;
    if (line.eventType === GATE_WAIT_REPAIRED) real = false;
    else if (gate) {
      if (line.eventType === 'pipeline:step:started') {
        if (gate.waiting) real = false;
        else gate.since = line.at;
      } else if (line.eventType === 'pipeline:approval:requested') {
        if (gate.waiting) real = false;
        else {
          gate.waiting = true;
          gate.since ??= line.at;
        }
      } else if (!WAIT_GOES_ON.has(line.eventType)) Object.assign(gate, { since: undefined, waiting: false });
    } else if (!line.stepId && REATTACH.has(line.eventType) && [...state.values()].some((g) => g.waiting)) real = false;
    else if (!line.stepId && WAIT_ENDS.has(line.eventType))
      for (const g of state.values()) Object.assign(g, { since: undefined, waiting: false });
    if (real) lastReal = later(lastReal, line.at);
  }
  const trimmed = (log[0]?.seq ?? 1) > 1;
  const restored: RestoredGateWait[] = [];
  for (const [stepId, g] of state) {
    const was = record.steps[stepId].startedAt;
    if (g.since && (!was || Date.parse(g.since) < Date.parse(was)))
      restored.push({ stepId, was, since: g.since, evidence: trimmed ? 'trimmed-log' : 'log' });
  }
  const updatedAt = lastReal && Date.parse(lastReal) < Date.parse(record.updatedAt) ? lastReal : undefined;
  return restored.length || updatedAt ? { gates: restored, ...(updatedAt ? { updatedAt } : {}) } : null;
}
