// The capped run log and the audit page served from it.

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
