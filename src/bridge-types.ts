import type {
  PublicBusEvent,
  BusEvent as DCBusEvent,
  ApplicationModuleDashboardData,
} from 'distributed-core';
import type {
  ContextPatch,
  PatchResult,
  JsonPatchOperation,
  PipelineRunSnapshot as DCPipelineRunSnapshot,
  PendingApprovalRow as DCPendingApprovalRow,
  PipelineDefinition,
  PipelineResumeState,
  RunStatus,
} from 'distributed-core/applications/pipeline';
import type {
  QueueInspector,
  DeadLetterQueue,
} from 'distributed-core/messaging-queue';

export type { ContextPatch, PatchResult, JsonPatchOperation };

export interface PipelineRunSnapshot extends Omit<Partial<DCPipelineRunSnapshot>, 'status'> {
  runId: string;
  pipelineId?: string;
  /**
   * Widened to `string` so deployment-specific lifecycle states (platform-api's
   * `interrupted`, for example) can ride this shape without a union bump.
   *
   * That width is load-bearing but dangerous: it is why the runs *list* and
   * runs *detail* endpoints were once able to report `succeeded` and
   * `completed` for the same run with no type error. Any implementation
   * filling this field from storage MUST pass the stored value through
   * `normalizeRunStatus` first, so what leaves the bridge is canonical.
   */
  status?: string;
  [k: string]: unknown;
}

export interface BusEvent<T = unknown> extends Partial<PublicBusEvent<T>> {
  type: string;
  payload?: T;
  version?: number;
  at?: string;
  [k: string]: unknown;
}

export interface PipelineBridge {
  trigger?(args: {
    pipelineId: string;
    definition?: unknown;
    triggerPayload?: unknown;
    triggeredBy: { userId: string };
    breakpoints?: string[];
  }): Promise<{ runId: string }>;
  resolveBreakpoint?(
    runId: string,
    stepId: string,
    action?: 'continue' | 'step_over' | 'resume_all',
  ): void;
  /**
   * hub#2223: restart a previously-failed run from `fromNodeId` without
   * re-running its succeeded upstream steps. Delegates to
   * `PipelineModule.resumeFromStep`. Returns the terminal `PipelineRun`
   * snapshot after the resumed dispatch loop settles. Throws when the run
   * is unknown to this node (and no fallback state was supplied), or when
   * the run is not in a resumable state.
   *
   * 1.5.0 widened `options` with distributed-core 0.50's checkpoint fallback
   * (all optional): with no live executor holding the run (evicted, or the
   * process restarted), `definition` + `resumeState` are rewound and
   * continued on a fresh executor under the same runId.
   */
  resumeFromStep?(
    runId: string,
    fromNodeId: string,
    options?: {
      breakpoints?: string[];
      allowCompleted?: boolean;
      /**
       * Terminal statuses this call may rewind from, on both the live and
       * fallback paths. Replaces the default resumable set (`['failed']`,
       * or `['failed', 'completed']` with `allowCompleted`).
       */
      allowStatuses?: RunStatus[];
      /** Checkpoint fallback only (no live executor): the exact graph the run executed. */
      definition?: PipelineDefinition;
      /** Checkpoint fallback only (no live executor): checkpoint-derived state of the run. */
      resumeState?: PipelineResumeState;
      /** Checkpoint fallback only (no live executor): the run's recorded terminal status. */
      runStatus?: RunStatus;
      /** Checkpoint fallback only (no live executor): the fresh executor's `speedMultiplier`. */
      speedMultiplier?: number;
      /**
       * Keep approval decisions on rewound steps. Default `true` on the live
       * path, `false` on the checkpoint fallback (a re-run re-decides).
       */
      preserveApprovals?: boolean;
    },
  ): Promise<unknown>;
  /**
   * hub#2226: edit-and-continue. Apply a patch to the run's accumulated
   * context while the run is paused at `stepId`'s breakpoint. Returns the
   * `PatchResult` from the executor — pre/post snapshots and validator
   * outcome. When `validation.ok === false` the patch was NOT applied;
   * the route surfaces a 422 with the reason. Throws
   * `InvalidRunStateError` when the run isn't paused at `stepId`, and
   * `PatchValidationError` for malformed payloads (incl. `mode: 'jsonPatch'`
   * which is rejected in v1).
   */
  patchPausedContext?(
    runId: string,
    stepId: string,
    patch: ContextPatch,
    appliedBy?: string,
  ): Promise<PatchResult>;
  /**
   * hub#2226: revert a previously-applied paused-run patch. Only legal
   * while the run is still paused at the same `stepId` — once execution
   * resumes past `pausedAtNodeId` patches become permanent and this
   * throws `InvalidRunStateError`.
   */
  revertContextPatch?(
    runId: string,
    stepId: string,
    patchId: string,
  ): Promise<void>;
  getRun(runId: string): Promise<PipelineRunSnapshot | null> | PipelineRunSnapshot | null;
  getHistory(runId: string, fromVersion: number): Promise<BusEvent[]> | BusEvent[];
  resolveApproval(
    runId: string,
    stepId: string,
    userId: string,
    decision: 'approve' | 'reject',
    comment?: string,
  ): Promise<void> | void;
  listRuns?(
    pipelineId: string,
    opts: { limit: number; cursor?: string },
  ): Promise<{ runs: PipelineRunSnapshot[]; nextCursor?: string }>
    | { runs: PipelineRunSnapshot[]; nextCursor?: string };
  listActiveRuns?(): Promise<PipelineRunSnapshot[]> | PipelineRunSnapshot[];
  cancelRun?(runId: string, userId: string): Promise<void> | void;
  getPendingApprovals?(): Promise<PendingApprovalRow[]> | PendingApprovalRow[];
  getLastEventAt?(): number | null;
  getMetrics?(): Promise<PipelineBridgeMetrics> | PipelineBridgeMetrics;
  /**
   * Pass-through of `ApplicationModule.getDashboardData()` (distributed-core
   * `src/applications/types.ts:74`). Returns the module's own ready-to-render
   * dashboard payload — chart definitions, summary KPIs, and alerts — so the
   * frontend can render a uniform module-driven observability section instead
   * of hand-rolling the same shape from `getMetrics()`.
   */
  getDashboardData?(): Promise<ApplicationModuleDashboardData> | ApplicationModuleDashboardData;
  getInspector?(): QueueInspector<PipelineRunSnapshot>;
  getDLQ?(): DeadLetterQueue<DCBusEvent> | null;
}

export interface PipelineBridgeMetrics {
  runsStarted?: number;
  runsCompleted?: number;
  runsFailed?: number;
  runsActive?: number;
  runsAwaitingApproval?: number;
  avgDurationMs?: number;
  llmTokensIn?: number;
  llmTokensOut?: number;
  avgFirstTokenLatencyMs?: number;
  asOf?: string;
  [k: string]: unknown;
}

export type PendingApprovalRow = DCPendingApprovalRow;
