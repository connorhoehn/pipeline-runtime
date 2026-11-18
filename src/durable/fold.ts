// Pure event fold: one distributed-core executor event applied to a run
// record. Ported from Studio's pipeline runner (the folded event set and
// their semantics) with platform-api's checkpoint slimming.

import type { PipelineDefinition, PipelineEventMap } from 'distributed-core/applications/pipeline';
import { appendRunLog, RUN_LOG_LIMIT } from './log';
import type {
  CheckpointStep,
  CommittedChange,
  DurableApprovalRecord,
  DurableCheckpoint,
  DurablePipelineFrame,
  DurableRunRecord,
  RunChange,
  RunLogEntry,
} from './types';

/** Executor events that change a record; every other event is progress noise. */
export const FOLDED_EVENT_TYPES: readonly string[] = [
  'pipeline:run:started',
  'pipeline:run:resumed',
  'pipeline:run:completed',
  'pipeline:run:failed',
  'pipeline:run:checkpoint',
  'pipeline:step:started',
  'pipeline:step:completed',
  'pipeline:step:failed',
  'pipeline:approval:requested',
  'pipeline:approval:recorded',
];
const FOLDED = new Set(FOLDED_EVENT_TYPES);
/** Changes that are not worth a log line (the next step event says it). */
const UNLOGGED = new Set(['pipeline:run:checkpoint']);

/** Default checkpoint budget (serialized JSON characters). */
export const DEFAULT_MAX_CHECKPOINT_BYTES = 256 * 1024;

export const clone = <T>(v: T): T => (v === undefined ? v : (JSON.parse(JSON.stringify(v)) as T));
const short = (v: unknown, max = 500): string | undefined =>
  typeof v === 'string' && v ? v.slice(0, max) : undefined;
const isObject = (v: unknown): v is Record<string, unknown> =>
  !!v && typeof v === 'object' && !Array.isArray(v);

/** The definition's node for `stepId`, if any. */
export function definitionNode(definition: Pick<PipelineDefinition, 'nodes'>, stepId: string) {
  return definition.nodes.find((n) => n.id === stepId);
}
const isApproval = (record: DurableRunRecord, stepId: string): boolean => {
  const node = definitionNode(record.definition, stepId);
  return node?.type === 'approval' || node?.data?.type === 'approval';
};

/** Options for `slimCheckpoint`. */
export interface SlimCheckpointOptions {
  /**
   * Keep the accumulated `context` on the checkpoint. Default `true`. With
   * `false` the context is omitted and the budget is measured without it;
   * resume rebuilds the context from completed step outputs.
   */
  checkpointContext?: boolean;
}

/**
 * Slim a `pipeline:run:checkpoint` payload for storage, platform-api style:
 *
 *   1. Step records keep only what resume needs (status, timestamps, output,
 *      error, sourceHandle, approvals) — inputs are context snapshots and
 *      are dropped.
 *   2. Over `maxBytes`, the largest step outputs (in `context.steps` and on
 *      the step record together) become `{truncated: true, size}` markers,
 *      largest first, listed in `droppedContextStepKeys`.
 *   3. Still over budget: returns `null` — keep the previous checkpoint;
 *      stale-but-valid beats truncated wholesale.
 *
 * With `{checkpointContext: false}` the `context` is omitted before any of
 * this, so only step outputs count against the budget.
 */
export function slimCheckpoint(
  payload: PipelineEventMap['pipeline:run:checkpoint'],
  maxBytes: number = DEFAULT_MAX_CHECKPOINT_BYTES,
  opts: SlimCheckpointOptions = {},
): DurableCheckpoint | null {
  const steps: Record<string, CheckpointStep> = {};
  for (const [id, raw] of Object.entries(payload.steps ?? {})) {
    const s = raw ?? ({} as CheckpointStep);
    steps[id] = clone({
      nodeId: s.nodeId ?? id,
      status: s.status,
      ...(s.startedAt !== undefined ? { startedAt: s.startedAt } : {}),
      ...(s.completedAt !== undefined ? { completedAt: s.completedAt } : {}),
      ...(s.durationMs !== undefined ? { durationMs: s.durationMs } : {}),
      ...(s.output !== undefined ? { output: s.output } : {}),
      ...(s.error !== undefined ? { error: s.error } : {}),
      ...(s.sourceHandle !== undefined ? { sourceHandle: s.sourceHandle } : {}),
      ...(s.approvals !== undefined ? { approvals: s.approvals } : {}),
    });
  }
  const cp: DurableCheckpoint = {
    sequenceNumber: payload.sequenceNumber,
    at: payload.at,
    currentStepIds: [...payload.currentStepIds],
    completedStepCount: payload.completedStepCount ?? 0,
    ...(opts.checkpointContext === false ? {} : { context: clone(payload.context ?? {}) }),
    steps,
    joinStates: clone(payload.joinStates ?? {}),
    firedJoins: [...(payload.firedJoins ?? [])],
  };
  let size = JSON.stringify(cp).length;
  if (size > maxBytes) {
    const ctxSteps = isObject(cp.context?.steps) ? (cp.context!.steps as Record<string, unknown>) : {};
    const keys = new Set([...Object.keys(ctxSteps), ...Object.keys(steps).filter((k) => steps[k].output !== undefined)]);
    const bySize = [...keys]
      .map((k) => ({
        k,
        bytes:
          JSON.stringify(ctxSteps[k] ?? null).length + JSON.stringify(steps[k]?.output ?? null).length,
      }))
      .sort((a, b) => b.bytes - a.bytes);
    const dropped: string[] = [];
    for (const { k, bytes } of bySize) {
      if (size <= maxBytes) break;
      const marker = { truncated: true, size: bytes };
      if (k in ctxSteps) ctxSteps[k] = marker;
      if (steps[k]?.output !== undefined) steps[k].output = marker;
      dropped.push(k);
      size = JSON.stringify({ ...cp, droppedContextStepKeys: dropped }).length;
    }
    if (dropped.length) cp.droppedContextStepKeys = dropped;
  }
  return size > maxBytes ? null : cp;
}

/** A host hook for log lines: extra message/detail for a change. */
export type DescribeChange = (
  record: DurableRunRecord,
  change: RunChange,
) => { message?: string; detail?: Record<string, unknown> } | undefined;

/**
 * One log line for a committed change: what happened, to which step, and a
 * small detail object. Outputs stay on the step; the line never copies one.
 */
export function runLogEntry(
  record: DurableRunRecord,
  change: RunChange,
  at: string,
  opts: { actor?: string; describe?: DescribeChange } = {},
): RunLogEntry {
  const step = change.stepId ? record.steps[change.stepId] : undefined;
  let message: string | undefined;
  let detail: Record<string, unknown> | undefined;
  if (step) {
    if (step.status === 'failed') message = short(step.error);
    const out = isObject(step.outputs) ? step.outputs : {};
    if (change.stepId && isApproval(record, change.stepId)) {
      const last = step.approvals?.[step.approvals.length - 1];
      const decision = (out.decision as string | undefined) ?? last?.decision;
      if (decision) {
        const comment = short(out.comment ?? last?.comment, 300);
        detail = { decision, ...(comment ? { comment } : {}) };
        message = decision === 'reject' ? 'Rejected' : 'Approved';
      }
    }
    if (step.code) detail = { ...(detail ?? {}), code: step.code };
  } else if (change.eventType === 'pipeline:run:failed' || change.eventType === 'pipeline:run:interrupted') {
    message = short(record.error?.message);
    if (record.error?.stepId) detail = { stepId: record.error.stepId };
  } else if (change.eventType === 'pipeline:run:completed') {
    message =
      record.status === 'rejected'
        ? short(record.rejection?.comment) || 'Rejected'
        : short(record.error?.message);
  }
  const extra = opts.describe?.(record, change);
  if (extra?.message) message = short(extra.message);
  if (extra?.detail) detail = { ...(detail ?? {}), ...extra.detail };
  return {
    seq: record.runSeq,
    at,
    eventType: change.eventType,
    ...(change.stepId ? { stepId: change.stepId } : {}),
    status: change.status ?? (step ? step.status : record.status),
    ...(message ? { message } : {}),
    ...(detail ? { detail } : {}),
    ...(opts.actor ? { actor: opts.actor } : {}),
  };
}

export interface CommitChangeOptions {
  /** Per-run log cap (default 500). */
  logCap?: number;
  /** Who caused the change (commands); executor events leave it unset. */
  actor?: string;
  describe?: DescribeChange;
}

/**
 * Book-keep one change on a record (mutating it): bump `revision` and
 * `runSeq`, set `updatedAt`, and append a log line (checkpoints excepted).
 * Returns the committed change the live frame is built from.
 */
export function commitRunChange(
  record: DurableRunRecord,
  change: RunChange,
  at: string,
  opts: CommitChangeOptions = {},
): CommittedChange {
  record.revision++;
  record.runSeq++;
  record.updatedAt = at;
  if (!UNLOGGED.has(change.eventType))
    appendRunLog(record, runLogEntry(record, change, at, opts), opts.logCap ?? RUN_LOG_LIMIT);
  return {
    ...change,
    status: change.status ?? (change.stepId ? record.steps[change.stepId]?.status : undefined) ?? record.status,
    runSeq: record.runSeq,
    at,
  };
}

/** The realtime frame for a committed change on `pipeline:run:<id>`. */
export function pipelineEventFrame(
  record: Pick<DurableRunRecord, 'id' | 'meta'>,
  change: CommittedChange,
): DurablePipelineFrame {
  return {
    type: 'pipeline:event',
    eventType: change.eventType,
    payload: {
      ...(record.meta ?? {}),
      runId: record.id,
      ...(change.stepId ? { stepId: change.stepId } : {}),
      status: change.status,
      runSeq: change.runSeq,
      at: change.at,
    },
    channel: `pipeline:run:${record.id}`,
  };
}

export interface FoldOptions extends CommitChangeOptions {
  /** For `pipeline:step:failed`: the handler's failure code and extra fields. */
  failure?: { code?: string; meta?: Record<string, unknown> };
  /** Checkpoint budget; see `slimCheckpoint`. */
  maxCheckpointBytes?: number;
  /** Keep `context` on stored checkpoints. Default `true`; see `slimCheckpoint`. */
  checkpointContext?: boolean;
}

export interface FoldResult {
  record: DurableRunRecord;
  changed: boolean;
  /** Present when `changed`. */
  change?: CommittedChange;
}

/**
 * A live run's status from its steps: `awaiting_approval` while any step
 * waits for a person (each such step stays approvable), else `running`.
 * `decided` names a gate whose decision was just recorded: it no longer
 * waits, though its step completes only with the executor's next event.
 */
function runWaitStatus(record: DurableRunRecord, decided?: string): DurableRunRecord['status'] {
  const waiting = Object.entries(record.steps).some(([id, s]) => s.status === 'awaiting' && id !== decided);
  return waiting ? 'awaiting_approval' : 'running';
}

/** Whether a recorded decision settles approval step `stepId`: a rejection, a timeout, or its quorum of approvals. */
function gateDecided(record: DurableRunRecord, stepId: string, p: { userId?: unknown; decision?: unknown }): boolean {
  if (p.decision === 'reject' || p.userId === 'system:timeout') return true;
  const required = Number((definitionNode(record.definition, stepId)?.data as { requiredCount?: unknown } | undefined)?.requiredCount);
  const approvals = new Set((record.steps[stepId]?.approvals ?? []).filter((a) => a.decision === 'approve').map((a) => a.userId));
  return approvals.size >= (required >= 1 ? required : 1);
}

/** True when the record waits for a person at approval step `stepId`. */
function waitingAt(record: DurableRunRecord, stepId: string): boolean {
  return record.status === 'awaiting_approval' && record.steps[stepId]?.status === 'awaiting' && isApproval(record, stepId);
}

/**
 * A completed step's duration. An approval gate re-entered after a restart
 * kept its first waiting-since, which is earlier than the executor's own
 * start of the step; its duration is then the whole wait, not the time since
 * the restart. Every other step takes the executor's `durationMs`.
 */
function gateDuration(record: DurableRunRecord, stepId: string, p: { at?: unknown; durationMs?: unknown }): number | undefined {
  const own = p.durationMs as number | undefined;
  if (!isApproval(record, stepId) || typeof own !== 'number') return own;
  const since = Date.parse(record.steps[stepId]?.startedAt ?? '');
  const ended = Date.parse(String(p.at));
  return Number.isFinite(since) && Number.isFinite(ended) && since < ended - own ? ended - since : own;
}

/**
 * Fold one executor event into a run record. Pure: returns a new record and
 * leaves the input untouched. Unfolded event types, events for steps the
 * record does not track (the trigger, compiled fork/join bookkeeping),
 * duplicate approval replays, and a resume re-entering the gate the record
 * already waits at (`pipeline:run:resumed`, that gate's
 * `pipeline:step:started` and `pipeline:approval:requested`) return
 * `{changed: false}` with the input, so no frame is sent for them.
 *
 * `at` is the commit time (the record's `updatedAt`); step and run times come
 * from the event payload's own `at`.
 */
export function foldPipelineEvent(
  input: DurableRunRecord,
  eventType: string,
  payload: Record<string, unknown>,
  at: string,
  opts: FoldOptions = {},
): FoldResult {
  const unchanged: FoldResult = { record: input, changed: false };
  if (!FOLDED.has(eventType)) return unchanged;
  const stepId = typeof payload.stepId === 'string' ? payload.stepId : undefined;
  if (stepId && !input.steps[stepId] && eventType !== 'pipeline:run:checkpoint') return unchanged;
  const record = clone(input);
  const step = stepId ? record.steps[stepId] : undefined;
  const p = payload as Record<string, any>; // eslint-disable-line @typescript-eslint/no-explicit-any
  const change: RunChange = { eventType, ...(stepId ? { stepId } : {}) };
  const done = (): FoldResult => ({
    record,
    changed: true,
    change: commitRunChange(
      record,
      { ...change, ...(step ? { status: step.status } : {}) },
      at,
      opts,
    ),
  });
  switch (eventType) {
    case 'pipeline:run:started':
    case 'pipeline:run:resumed':
      // A run resumed while it waits for a person (boot recovery re-attaching
      // it) has not changed: its revision, updatedAt and log stay as they were.
      if (eventType === 'pipeline:run:resumed' && input.status === 'awaiting_approval') return unchanged;
      if (record.status !== 'awaiting_approval') record.status = 'running';
      return done();
    case 'pipeline:step:started':
      // The executor re-entering the gate the record already waits at (a
      // resume after a restart) is the same wait: the gate keeps its
      // waiting-since (`startedAt`) and the record does not change.
      if (waitingAt(input, stepId!)) return unchanged;
      // A re-executed step keeps its replay and host meta.
      delete step!.completedAt;
      delete step!.durationMs;
      delete step!.error;
      delete step!.code;
      delete step!.outputs;
      Object.assign(step!, { status: 'running', startedAt: p.at });
      return done();
    case 'pipeline:step:completed': {
      Object.assign(step!, { status: 'completed', completedAt: p.at, durationMs: gateDuration(record, stepId!, p) });
      const out = isObject(p.output) ? p.output : {};
      if (isApproval(record, stepId!)) {
        step!.outputs = {
          decision: out.decision,
          ...(out.comment !== undefined ? { comment: out.comment } : {}),
        };
        // The executor's copies carry no host fields: keep the ones approve()
        // recorded for the same person and decision.
        if (Array.isArray(out.approvals)) {
          const saved = step!.approvals ?? [];
          step!.approvals = clone(out.approvals as DurableApprovalRecord[]).map((a) => {
            const own = saved.find((r) => r.userId === a.userId && r.decision === a.decision);
            return own ? { ...own, ...a } : a;
          });
        }
      } else step!.outputs = clone(out[stepId!] ?? p.output ?? {});
      // Another step still waiting for a person keeps the run waiting (and approvable).
      if (record.status === 'awaiting_approval') record.status = runWaitStatus(record);
      return done();
    }
    case 'pipeline:step:failed': {
      const note = opts.failure ?? {};
      Object.assign(step!, {
        status: 'failed',
        completedAt: p.at,
        durationMs: p.durationMs,
        error: String(p.error || 'Step failed').slice(0, 2000),
        code: note.code || 'failed',
      });
      if (note.meta) step!.meta = { ...(step!.meta ?? {}), ...clone(note.meta) };
      return done();
    }
    case 'pipeline:approval:requested':
      // Asked again for a gate the record already waits at: the same wait.
      if (waitingAt(input, stepId!)) return unchanged;
      step!.status = 'awaiting';
      record.status = 'awaiting_approval';
      return done();
    case 'pipeline:approval:recorded': {
      if (p.reason === 'duplicate') return unchanged;
      const records = step!.approvals ?? [];
      if (!records.some((a) => a.userId === p.userId && a.decision === p.decision))
        step!.approvals = [
          ...records,
          {
            userId: p.userId,
            decision: p.decision,
            ...(p.comment !== undefined ? { comment: p.comment } : {}),
            at: p.at,
            // The executor records only after its authoriser passed.
            verified: true,
          },
        ];
      // The gate leaves the wait once decided: a rejection, a timeout's
      // decision or its quorum of approvals. Until then, and while any other
      // step waits for a person, the run stays `awaiting_approval`.
      record.status = runWaitStatus(record, gateDecided(record, stepId!, p) ? stepId : undefined);
      return done();
    }
    case 'pipeline:run:checkpoint': {
      const cp = slimCheckpoint(
        p as PipelineEventMap['pipeline:run:checkpoint'],
        opts.maxCheckpointBytes ?? DEFAULT_MAX_CHECKPOINT_BYTES,
        { checkpointContext: opts.checkpointContext },
      );
      if (!cp) return unchanged;
      record.checkpoint = cp;
      return done();
    }
    case 'pipeline:run:completed': {
      const failed = Object.entries(record.steps).find(([, s]) => s.status === 'failed');
      record.completedAt = p.at;
      if (failed) {
        // A failed branch with no join below it must not read as success.
        record.status = 'failed';
        record.error = {
          stepId: failed[0],
          message: failed[1].error ?? 'Step failed',
          ...(failed[1].code ? { code: failed[1].code } : {}),
        };
      } else {
        record.status = p.status || 'completed';
        record.error = null;
        record.rejection = p.rejection ? clone(p.rejection) : null;
      }
      return done();
    }
    case 'pipeline:run:failed': {
      const failedStep = p.error?.nodeId as string | undefined;
      const tracked = failedStep ? record.steps[failedStep] : undefined;
      record.status = 'failed';
      record.completedAt = p.at;
      record.error = {
        ...(tracked ? { stepId: failedStep } : {}),
        message: String(p.error?.message || 'Pipeline failed').slice(0, 2000),
        ...(tracked?.code ? { code: tracked.code } : {}),
      };
      return done();
    }
  }
  /* istanbul ignore next -- every FOLDED type is handled above */
  return unchanged;
}
