// @connorhoehn/pipeline-runtime — shared pipeline contract for the
// in-process pipeline tier.
//
// Two things live here:
//   - The `PipelineBridge` interface + canonical pipeline types, shared
//     as ground truth between platform-api and distributed-core.
//   - `wirePipelineBridge`, which constructs the bridge at startup from
//     a caller-supplied in-process bootstrap.
//
// The HTTP transport (HTTPPipelineBridge / createWorkerRouter) was
// removed in 0.5.0 after the `pipeline-worker` deployable was
// decommissioned 2026-05-19 and platform-api absorbed the runtime
// in-process. See CHANGELOG for the recovery path if a split returns.
//
// =====================================================================
// PUBLIC SURFACE — stability classification for v1.0
// =====================================================================
//
// STABLE (locked in for v1.0 — additive changes only):
//   - PipelineBridge (type)                 [bridge-types]
//   - PipelineBridgeMetrics (type)          [bridge-types]
//   - wirePipelineBridge (factory)          [wire-bridge]
//   - WirePipelineBridgeOptions             [wire-bridge]
//   - WirePipelineBridgeResult              [wire-bridge]
//   - InProcessBootstrap (type)             [wire-bridge]
//   - BridgeLogger (type)                   [wire-bridge]
//   - PipelineRun (type)                    [types/pipeline-execution]
//   - PipelineRunStatus (type)              [types/pipeline-execution]
//   - PipelineStep (type)                   [types/pipeline-execution]
//   - PipelineStepStatus (type)             [types/pipeline-execution]
//   - PipelineContext (type)                [types/pipeline-execution]
//   - PipelineResult (type)                 [types/pipeline-execution]
//   - PipelineApprovalRequest (type)        [types/pipeline-execution]
//   - PipelineApprovalDecision (type)       [types/pipeline-execution]
//
// INTERNAL (re-exported as a convenience; subject to change without major bump):
//   - BusEvent, PipelineRunSnapshot, JsonPatchOperation, ContextPatch,
//     PatchResult, PendingApprovalRow — re-exported from distributed-core
//     sub-paths.
//   - setPipelineBridge / getPipelineBridge — process-local singleton
//     accessor for legacy bootstrap shapes. New consumers should pass the
//     bridge explicitly. Will be removed in v2.

export * from './bridge-types';
export * from './wire-bridge';
export {
  type PipelineRun,
  type PipelineRunStatus,
  type PipelineStep,
  type PipelineStepStatus,
  type PipelineContext,
  type PipelineResult,
  type PipelineApprovalRequest,
  type PipelineApprovalDecision,
} from './types/pipeline-execution';
export { PipelineApprovalStateMachine } from './approval/PipelineApprovalStateMachine';
export type { ApprovalStore } from './approval/ApprovalStore';
export { InMemoryApprovalStore } from './approval/ApprovalStore';
