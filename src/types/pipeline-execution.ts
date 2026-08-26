// pipeline-runtime/src/types/pipeline-execution.ts
//
// Canonical pipeline execution model — shared ground truth across the
// pipeline tier (platform-api, event-catalog, gateway, and any future
// consumers).
//
// Field names are aligned with:
//   - distributed-core PipelineEventMap (pipeline:run:* / pipeline:step:*)
//   - DC PipelineRunSnapshot (the public API/persistence surface)
//   - event-catalog pipeline.ts / pipeline-p1.ts / pipeline-p2.ts schemas
//
// Relationship to DC types:
//   - `PipelineRunStatus` is a named alias for DC's `RunStatus` union.
//     DC owns the source; this mirrors it so consumers don't need a deep
//     DC import just for the string union.
//   - `PipelineStepStatus` mirrors DC's `StepStatus` the same way.
//   - `PipelineRun` is a higher-level TS interface aligned with the
//     PipelineRunSnapshot wire shape returned by PipelineBridge.getRun().
//     Use DC's `PipelineRunSnapshot` at system boundaries that cross
//     directly into distributed-core (e.g. PipelineBridge implementors);
//     use `PipelineRun` here for route-handler logic, tests, and
//     cross-package type-checking.
//
// Approval field names match event-catalog pipeline.ts:
//   runId / stepId / requestedAt / decidedAt / approverIds / approver / decision
// --- NOT pipelineRunId or approvers (the DC Approver[] node config shape).

// ---------------------------------------------------------------------------
// Status unions
// ---------------------------------------------------------------------------

/**
 * Canonical status union for a pipeline run.
 *
 * Mirrors `distributed-core`'s `RunStatus` (applications/pipeline/types.ts).
 * Update this when DC adds new statuses.
 *
 * - `pending`              — created, not yet dispatched to an executor
 * - `running`              — executor is actively processing steps
 * - `awaiting_approval`    — paused at an approval node
 * - `paused_at_breakpoint` — paused at a developer breakpoint
 * - `completed`            — run finished successfully
 * - `rejected`             — an approval gate on the run was rejected (by a
 *                            human, or by a `timeoutAction: 'reject'`). Terminal,
 *                            and deliberately distinct from `completed` so a
 *                            rejected run is never listed as a success.
 * - `failed`               — run reached a terminal error
 * - `cancelled`            — run was cancelled by a user or trigger
 * - `stuck`                — no heartbeat within stuckThresholdMs (StuckRunDetector)
 */
export type PipelineRunStatus =
  | 'pending'
  | 'running'
  | 'awaiting_approval'
  | 'paused_at_breakpoint'
  | 'completed'
  | 'rejected'
  | 'failed'
  | 'cancelled'
  | 'stuck';

/**
 * Every canonical run status, as a runtime value.
 *
 * Kept in lock-step with the `PipelineRunStatus` union above — the
 * `satisfies` clause makes TypeScript reject the array if a member is
 * misspelled, and the explicit union annotation makes it reject the array
 * if a status is *added* to the union but not listed here.
 */
export const PIPELINE_RUN_STATUSES: readonly PipelineRunStatus[] = [
  'pending',
  'running',
  'awaiting_approval',
  'paused_at_breakpoint',
  'completed',
  'rejected',
  'failed',
  'cancelled',
  'stuck',
] as const satisfies readonly PipelineRunStatus[];

/**
 * Run statuses that mean "this run will not change again".
 */
export const TERMINAL_RUN_STATUSES: readonly PipelineRunStatus[] = [
  'completed',
  'rejected',
  'failed',
  'cancelled',
] as const satisfies readonly PipelineRunStatus[];

/**
 * Legacy spellings that older writers persisted and that older readers still
 * compare against. Each maps onto its canonical `PipelineRunStatus`.
 *
 * These exist because platform-api's `runPersistence` historically wrote
 * `succeeded`/`canceled` into DynamoDB while the executor (and every UI
 * comparison site) used `completed`/`cancelled`. New writes are canonical;
 * this table exists so rows already in the table still read back correctly.
 * Do not add to it — it is a migration shim, not an extension point.
 */
export const LEGACY_RUN_STATUS_ALIASES: Readonly<Record<string, PipelineRunStatus>> = {
  succeeded: 'completed',
  done: 'completed',
  canceled: 'cancelled',
  'awaiting-approval': 'awaiting_approval',
};

/**
 * Canonicalise a run status read from storage or off the wire.
 *
 * Known legacy aliases are folded onto the canonical union. Values that are
 * already canonical pass through untouched. Anything else — including
 * deployment-specific lifecycle states that are not part of the shared union
 * (platform-api's `interrupted`, for example) — is returned unchanged rather
 * than being coerced or dropped, so this is safe to apply at any read
 * boundary without silently rewriting states this package doesn't model.
 */
export function normalizeRunStatus(raw: string): string {
  return LEGACY_RUN_STATUS_ALIASES[raw] ?? raw;
}

/**
 * True when `raw` (canonical or legacy spelling) is a terminal run status.
 * Use this instead of hand-rolled `['succeeded','failed','canceled']` arrays,
 * which only match one of the two vocabularies.
 */
export function isTerminalRunStatus(raw: string): boolean {
  return (TERMINAL_RUN_STATUSES as readonly string[]).includes(normalizeRunStatus(raw));
}

/**
 * Canonical status union for a single pipeline step execution.
 *
 * Mirrors `distributed-core`'s `StepStatus` (applications/pipeline/types.ts).
 *
 * - `pending`    — not yet started
 * - `running`    — actively executing
 * - `completed`  — finished successfully
 * - `failed`     — finished with an error (after retry exhaustion)
 * - `skipped`    — bypassed by a condition or cancellation
 * - `cancelled`  — interrupted mid-execution
 * - `awaiting`   — blocked on an external gate (approval, join, etc.)
 */
export type PipelineStepStatus =
  | 'pending'
  | 'running'
  | 'completed'
  | 'failed'
  | 'skipped'
  | 'cancelled'
  | 'awaiting';

// ---------------------------------------------------------------------------
// Core execution types
// ---------------------------------------------------------------------------

/**
 * Canonical pipeline run record — the public-facing shape for API responses,
 * route-handler logic, and cross-package type-checking.
 *
 * Aligned with `DCPipelineRunSnapshot` (which omits the distribution-internal
 * `ownerNodeId` / `currentStepIds` fields) and with the
 * `pipeline:run:started` event-catalog schema that carries `runId` + `pipelineId`.
 *
 * `runId` matches the `id` field of the internal DC `PipelineRun` — they
 * refer to the same value; the rename is intentional for event-bus clarity.
 */
export interface PipelineRun {
  runId: string;
  pipelineId: string;
  /** Bumped DC version of the PipelineDefinition that was used for this run. */
  pipelineVersion?: number;
  status: PipelineRunStatus;
  /** ISO-8601 timestamp; always present once the run is created. */
  startedAt: string;
  /** ISO-8601 timestamp; present once the run reaches a terminal status. */
  completedAt?: string;
  durationMs?: number;
  /** Structured error for `failed` runs; message from PipelineRunError. */
  errorMessage?: string;
  /** Arbitrary caller-supplied metadata (trigger payload, tags, etc.). */
  metadata?: Record<string, string>;
}

/**
 * Execution record for a single step within a pipeline run.
 *
 * Field names align with the DC `StepExecution` shape and event-catalog
 * `pipeline:step:started` / `:completed` / `:failed` / `:skipped` schemas.
 * `stepId` is the node identifier in the pipeline graph.
 */
export interface PipelineStep {
  stepId: string;
  runId: string;
  /** Human-readable label from the PipelineNode definition. */
  name?: string;
  status: PipelineStepStatus;
  /** ISO-8601 timestamp; present once the step enters `running`. */
  startedAt?: string;
  /** ISO-8601 timestamp; present once the step reaches a terminal status. */
  completedAt?: string;
  durationMs?: number;
  input?: unknown;
  output?: unknown;
  /** Error message for `failed` steps (after retry exhaustion). */
  errorMessage?: string;
}

/**
 * Accumulated execution context threaded through a pipeline run.
 *
 * Aligns with `pipeline:run:checkpoint` schema (`context` + `runId`)
 * and DC's `PipelineRun.context` / `PipelineRun.steps`.
 *
 * `stepResults` is a convenience projection of per-step outputs extracted
 * from the flat context; consumers that need the full step execution
 * records (with status, timestamps, LLM metadata) should use `PipelineStep[]`.
 */
export interface PipelineContext {
  runId: string;
  pipelineId: string;
  /** Accumulated key-value context passed between steps via template substitution. */
  variables: Record<string, unknown>;
  /** Output keyed by stepId; subset of `variables` for explicit step outputs. */
  stepResults: Record<string, unknown>;
}

/**
 * Terminal-state result snapshot of a completed/failed/cancelled pipeline run.
 *
 * Returned from PipelineBridge operations that await run completion.
 * Aligns with `pipeline:run:completed` and `pipeline:run:failed` event schemas.
 */
export interface PipelineResult {
  runId: string;
  status: PipelineRunStatus;
  /** Final output value of the last step in the run, if any. */
  output?: unknown;
  /** Human-readable error message for `failed` runs. */
  errorMessage?: string;
  /** ISO-8601 timestamp of the terminal event. */
  completedAt: string;
  durationMs?: number;
}

// ---------------------------------------------------------------------------
// Approval flow
// ---------------------------------------------------------------------------

/**
 * Approval request emitted when a pipeline run enters an approval node.
 *
 * Field names align with the event-catalog `pipeline.approval.requested`
 * declaration (pipeline.ts):
 *   `{ runId, stepId, approverIds, requestedAt }`
 *
 * `prompt` carries the optional `message` from `ApprovalNodeData`; renamed
 * to `prompt` here for clarity at the consumer boundary.
 */
export interface PipelineApprovalRequest {
  runId: string;
  stepId: string;
  /** ISO-8601 timestamp matching `requestedAt` in the event schema (stored as number epoch in DC; exposed as string at API boundary). */
  requestedAt: string;
  /** Approver user IDs or role references. Maps to `approverIds` in the event schema. */
  approverIds: string[];
  /** Optional message shown to approvers (from ApprovalNodeData.message). */
  prompt?: string;
  /** Milliseconds before the approval times out (from ApprovalNodeData.timeoutMs). */
  timeoutMs?: number;
}

/**
 * Approval decision recorded against a pending approval request.
 *
 * Field names align with the event-catalog `pipeline.approval.recorded`
 * declaration (pipeline.ts):
 *   `{ runId, stepId, approver, decision, comment, decidedAt }`
 */
export interface PipelineApprovalDecision {
  runId: string;
  stepId: string;
  /** `approve` or `reject` — matches DC `resolveApproval` decision strings. */
  decision: 'approve' | 'reject';
  /** ISO-8601 timestamp of the decision. */
  decidedAt: string;
  /** User ID or identifier of the approver. Matches `approver` in the event schema. */
  decidedBy?: string;
  /** Optional reviewer comment. */
  reason?: string;
}
