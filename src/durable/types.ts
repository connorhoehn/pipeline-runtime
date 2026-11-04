// Durable-run types: the persisted record of one pipeline run, its capped
// event log, and the audit page served from that log.
//
// A `DurableRunRecord` is folded from distributed-core `PipelineExecutor`
// events (see ./fold.ts). The record, not executor memory, is the truth: a
// restarted process resumes the run from `record.checkpoint`.

import type {
  ApprovalRecord,
  PipelineDefinition,
  ResumeJoinArrival,
  RunRejection,
  RunStatus,
  StepExecution,
  StepStatus,
} from 'distributed-core/applications/pipeline';

/**
 * distributed-core's `RunStatus` plus `interrupted`: the run was active when
 * its process stopped and could not be resumed automatically (no claim, a
 * resume that threw, or outside the recovery window). A person can resume it.
 */
export type DurableRunStatus = RunStatus | 'interrupted';

/** Statuses in which a run owns its executor (and, if keyed, its key). */
export const ACTIVE_RUN_STATUSES: readonly DurableRunStatus[] = [
  'pending',
  'running',
  'awaiting_approval',
  'paused_at_breakpoint',
];

/** Statuses `DurableRunner.resume()` continues from the checkpoint. */
export const RESUMABLE_RUN_STATUSES: readonly DurableRunStatus[] = ['failed', 'interrupted'];

/** True while the run owns an executor (see `ACTIVE_RUN_STATUSES`). */
export function isActiveRunStatus(status: DurableRunStatus): boolean {
  return ACTIVE_RUN_STATUSES.includes(status);
}

/**
 * An approval decision as the record keeps it. distributed-core's
 * `ApprovalRecord` plus any host fields given to `DurableRunner.approve()`
 * as `extra` (Studio passes a promotion `scope`). Host fields survive the
 * executor's own copy of the decision, which does not carry them.
 */
export type DurableApprovalRecord = ApprovalRecord & Record<string, unknown>;

/** One tracked step of a run. */
export interface DurableStepRecord {
  status: StepStatus;
  startedAt?: string;
  completedAt?: string;
  durationMs?: number;
  /** Failure text (at most 2000 characters). */
  error?: string;
  /** Machine-readable failure code; `'failed'` unless the handler gave one. */
  code?: string;
  /**
   * The step's output. For an ordinary step, `output[stepId]` when the
   * handler keyed its output by step id, else the output itself. For an
   * approval step, `{decision, comment?}`.
   */
  outputs?: unknown;
  approvals?: DurableApprovalRecord[];
  /** Times this step was reset by a re-run. */
  replay: number;
  /** Host data for this step (a failure's extra fields land here too). */
  meta?: Record<string, unknown>;
}

/** Step state inside a checkpoint: `StepExecution` without its input. */
export type CheckpointStep = Pick<
  StepExecution,
  'nodeId' | 'status' | 'startedAt' | 'completedAt' | 'durationMs' | 'output' | 'error' | 'sourceHandle' | 'approvals'
>;

/**
 * The slim, JSON-safe checkpoint kept on a record. Compatible with
 * `PipelineResumeState`: `resumeStateFromRecord` turns it back into one.
 */
export interface DurableCheckpoint {
  sequenceNumber: number;
  at?: string;
  currentStepIds: string[];
  completedStepCount: number;
  context?: Record<string, unknown>;
  steps: Record<string, CheckpointStep>;
  joinStates: Record<string, ResumeJoinArrival[]>;
  firedJoins: string[];
  /** Context step outputs replaced by `{truncated, size}` to fit the budget. */
  droppedContextStepKeys?: string[];
}

/** Where a run failed. */
export interface DurableRunError {
  stepId?: string;
  message: string;
  code?: string;
}

/** One line of a run's event log (newest last, capped; see `appendRunLog`). */
export interface RunLogEntry {
  /** The record's `runSeq` after the change this line describes. */
  seq: number;
  at: string;
  /** Executor event (`pipeline:step:failed`) or command (`pipeline.approve`). */
  eventType: string;
  stepId?: string;
  status?: string;
  /** Short human text (at most 500 characters). */
  message?: string;
  /** A small object of ids and counts; never a full output. */
  detail?: Record<string, unknown>;
  /** Who caused it: the commanding user, or `'executor'` when absent. */
  actor?: string;
}

/** The persisted record of one pipeline run. */
export interface DurableRunRecord {
  id: string;
  pipelineId: string;
  pipelineVersion?: number;
  status: DurableRunStatus;
  startedAt: string;
  updatedAt: string;
  completedAt?: string | null;
  error?: DurableRunError | null;
  rejection?: RunRejection | null;
  /** Times the run was re-run from a step. */
  replays: number;
  /** Bumped whenever a new executor takes the run (resume, rerun, recover). */
  epoch: number;
  /** Bumped on every change; frames carry it so clients can order them. */
  runSeq: number;
  /** Bumped on every change; commands may require an expected revision. */
  revision: number;
  /** The compiled definition this run executes, frozen at start. */
  definition: PipelineDefinition;
  steps: Record<string, DurableStepRecord>;
  checkpoint: DurableCheckpoint | null;
  triggerPayload?: Record<string, unknown>;
  triggeredBy?: { userId?: string; triggerType?: string };
  /** The process that last claimed the run. */
  owner?: string;
  log?: RunLogEntry[];
  /** Host data (Studio keeps `workId` and `projectId` here). */
  meta?: Record<string, unknown>;
}

/**
 * What changed, as the live frame and the log describe it. `runSeq` and
 * `at` are filled in when the change is committed.
 */
export interface RunChange {
  eventType: string;
  stepId?: string;
  status?: string;
}

/** A committed change. */
export interface CommittedChange extends RunChange {
  status: string;
  runSeq: number;
  at: string;
}

/**
 * The realtime frame for one committed change, as realtime-modules'
 * pipeline client and ui-components' EventStream consume it.
 */
export interface DurablePipelineFrame {
  type: 'pipeline:event';
  eventType: string;
  payload: {
    runId: string;
    stepId?: string;
    status: string;
    runSeq: number;
    at?: string;
    [meta: string]: unknown;
  };
  channel: string;
}

// ---------------------------------------------------------------------------
// Audit page — the shape ui-components' AuditPage reads
// (ui-components src/api/pipelineAudit.ts `AuditRow` / `AuditPage`, which
// mirror platform-api's `StoredAuditEvent`).
// ---------------------------------------------------------------------------

export interface DurableAuditRow {
  auditId: string;
  timestamp: string;
  action: string;
  actorUserId: string;
  pipelineId: string;
  runId?: string;
  decision?: 'approved' | 'rejected' | 'cancelled' | 'failed' | 'completed' | 'success' | 'error';
  outcome?: 'success' | 'error' | 'rejected';
  details?: Record<string, unknown>;
  trace?: Record<string, unknown>;
}

export interface DurableAuditPage {
  /** Newest first. */
  items: DurableAuditRow[];
  /** Pass back as `cursor` for the next (older) page. */
  nextCursor?: string;
}

export interface AuditQuery {
  /** ISO lower bound on the entry time (inclusive). */
  since?: string;
  /** ISO upper bound on the entry time (inclusive). */
  until?: string;
  /** Audit actions to keep, as an array or a comma-joined string. */
  actions?: string | string[];
  /** Page size, 1..1000; default 100. */
  limit?: number | string;
  /** A previous page's `nextCursor`. */
  cursor?: string;
}
