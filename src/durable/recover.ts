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
