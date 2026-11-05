// The capped run log and the audit page served from it.

import { ACTIVE_RUN_STATUSES } from './types';
import type {
  AuditQuery,
  DurableAuditPage,
  DurableAuditRow,
  DurableRunRecord,
  RunLogEntry,
} from './types';

/** Default per-run log cap. */
export const RUN_LOG_LIMIT = 500;

/**
 * Append one line to `record.log`, keeping the newest `cap` lines.
 * Mutates and returns `record`.
 */
export function appendRunLog<R extends Pick<DurableRunRecord, 'log'>>(
  record: R,
  entry: RunLogEntry,
  cap: number = RUN_LOG_LIMIT,
): R {
  const log = [...(record.log ?? []), entry];
  record.log = cap > 0 ? log.slice(-cap) : [];
  return record;
}

/** Options for `trimRunLogs`. */
export interface TrimRunLogsOptions<R> {
  /** Id of the run being written: its log is trimmed last. */
  keep?: string;
  /** Which runs count as active. Default: `status` is in `ACTIVE_RUN_STATUSES`. */
  isActive?: (record: R) => boolean;
}

type LoggedRun = { id: string; status?: string; log?: RunLogEntry[] };

/**
 * Cap the total log lines across many runs (a store that keeps every run's
 * log in one file). Oldest lines go first, in this order: idle runs other
 * than `keep`, then active ones other than `keep`, then `keep` itself; runs
 * within a group in the order given. Pure: returns a new array in the same
 * order, with trimmed runs shallow-copied and the rest unchanged.
 */
export function trimRunLogs<R extends LoggedRun>(
  records: readonly R[],
  total: number,
  opts: TrimRunLogsOptions<R> = {},
): R[] {
  const cap = Math.max(0, total);
  const out = [...records];
  let size = out.reduce((n, r) => n + (r.log?.length ?? 0), 0);
  if (size <= cap) return out;
  const isActive =
    opts.isActive ?? ((r: R) => (ACTIVE_RUN_STATUSES as readonly string[]).includes(r.status as string));
  const idx = out.map((_, i) => i);
  const other = idx.filter((i) => out[i].id !== opts.keep);
  const order = [
    ...other.filter((i) => !isActive(out[i])),
    ...other.filter((i) => isActive(out[i])),
    ...idx.filter((i) => out[i].id === opts.keep),
  ];
  for (const i of order) {
    if (size <= cap) break;
    const log = out[i].log;
    if (!log?.length) continue;
    const drop = Math.min(log.length, size - cap);
    out[i] = { ...out[i], log: log.slice(drop) };
    size -= drop;
  }
  return out;
}

/** A record without its log (the log is served by the audit page). */
export function withoutLog<R extends Pick<DurableRunRecord, 'log'>>(record: R): Omit<R, 'log'>;
export function withoutLog(record: null | undefined): null | undefined;
export function withoutLog<R extends Pick<DurableRunRecord, 'log'>>(
  record: R | null | undefined,
): Omit<R, 'log'> | null | undefined {
  if (!record) return record;
  const { log: _log, ...rest } = record;
  return rest;
}

/** The audit action for an event type: audit actions use dots. */
export const auditAction = (eventType: string): string => eventType.replaceAll(':', '.');

/** Context the log itself does not carry. */
export interface AuditPageContext {
  runId?: string;
  pipelineId?: string;
  /** Actor for lines without one. Default `'executor'`. */
  defaultActor?: string;
}

/**
 * ui-components' `AuditPage` (`{items, nextCursor?}`, newest first) from a
 * run log. Accepts a record (its `log`, `id` and `pipelineId` are used) or a
 * bare log plus `context`. `cursor` is the `seq` to continue below.
 */
export function auditPageFromLog(
  source: readonly RunLogEntry[] | Pick<DurableRunRecord, 'log' | 'id' | 'pipelineId'>,
  query: AuditQuery = {},
  context: AuditPageContext = {},
): DurableAuditPage {
  const log = Array.isArray(source) ? (source as readonly RunLogEntry[]) : ((source as DurableRunRecord).log ?? []);
  const runId = context.runId ?? (Array.isArray(source) ? undefined : (source as DurableRunRecord).id);
  const pipelineId =
    context.pipelineId ?? (Array.isArray(source) ? undefined : (source as DurableRunRecord).pipelineId) ?? '';
  const max = Math.min(1000, Math.max(1, Number.parseInt(String(query.limit ?? ''), 10) || 100));
  const after = query.since ? Date.parse(query.since) : NaN;
  const before = query.until ? Date.parse(query.until) : NaN;
  const below = query.cursor ? Number.parseInt(query.cursor, 10) : NaN;
  const actionList = Array.isArray(query.actions)
    ? query.actions
    : query.actions
      ? String(query.actions).split(',')
      : [];
  const wanted = actionList.length ? new Set(actionList.filter(Boolean)) : null;
  const rows = [...log].reverse().filter((e) => {
    const t = Date.parse(e.at);
    return (
      (!Number.isFinite(after) || t >= after) &&
      (!Number.isFinite(before) || t <= before) &&
      (!Number.isFinite(below) || e.seq < below) &&
      (!wanted || wanted.has(auditAction(e.eventType)))
    );
  });
  const page = rows.slice(0, max);
  const items = page.map((e): DurableAuditRow => {
    const failed = e.status === 'failed' || e.eventType.endsWith(':failed');
    const decision = e.detail?.decision;
    const shared = {
      ...(e.stepId ? { stepId: e.stepId } : {}),
      ...(e.status !== undefined ? { status: e.status } : {}),
      ...(e.message ? { message: e.message } : {}),
    };
    return {
      auditId: `${runId ?? 'run'}:${e.seq}`,
      timestamp: e.at,
      action: auditAction(e.eventType),
      actorUserId: e.actor ?? context.defaultActor ?? 'executor',
      pipelineId,
      ...(runId ? { runId } : {}),
      ...(decision ? { decision: decision === 'reject' ? ('rejected' as const) : ('approved' as const) } : {}),
      ...(failed
        ? { outcome: 'error' as const }
        : e.status === 'rejected'
          ? { outcome: 'rejected' as const }
          : {}),
      details: shared,
      trace: { seq: e.seq, ...shared, ...(e.detail ?? {}) },
    };
  });
  return {
    items,
    ...(rows.length > page.length ? { nextCursor: String(page[page.length - 1].seq) } : {}),
  };
}
