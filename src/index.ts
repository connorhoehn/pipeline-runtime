// @connorhoehn/pipeline-runtime — shared pipeline bridge wire.
//
// Two halves of the same wire:
//   - HTTPPipelineBridge (client) — platform-api uses this when remote-mode
//   - createWorkerRouter (server) — pipeline-worker mounts this to handle RPCs
// Plus the contract types (PipelineBridge interface) and a small env-var-
// gated selector (wirePipelineBridge) for in-process vs remote.
//
// Wire format: `POST /internal/pipeline/<methodName>` body `{args:[...]}`,
// response `{result}` or non-2xx `{error:{message}}`. Optional HMAC sig
// via @connorhoehn/service-runtime's signEnvelope / verifyEnvelope.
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
//   - PipelineRun (type)                    [types/pipeline-execution]
//   - PipelineRunStatus (type)              [types/pipeline-execution]
//   - PipelineStep (type)                   [types/pipeline-execution]
//   - PipelineStepStatus (type)             [types/pipeline-execution]
//   - PipelineContext (type)                [types/pipeline-execution]
//   - PipelineResult (type)                 [types/pipeline-execution]
//   - PipelineApprovalRequest (type)        [types/pipeline-execution]
//   - PipelineApprovalDecision (type)       [types/pipeline-execution]
//
// DEPRECATED since 0.3.3 — HTTP transport surface. The standalone
// `pipeline-worker` deployable was decommissioned 2026-05-19; no live
// consumer of this surface remains. Kept unbroken as an escape hatch
// for a future scale-driven split; planned removal in 0.4.0+:
//   - HTTPPipelineBridge (class)            [http-bridge]
//   - HTTPPipelineBridgeOptions             [http-bridge]
//   - BridgeRpcError (class)                [http-bridge]
//   - BridgeRetryOptions                    [http-bridge]
//   - BridgeRequestStartEvent               [http-bridge]
//   - BridgeRequestEndEvent                 [http-bridge]
//   - createWorkerRouter (factory)          [worker-router]
//   - WorkerRouterOptions                   [worker-router]
//   - WorkerRequestStartEvent               [worker-router]
//   - WorkerRequestEndEvent                 [worker-router]
//   - the 'remote' branch of wirePipelineBridge (env: PIPELINE_WORKER_URL)
//
// INTERNAL (re-exported as a convenience; subject to change without major bump):
//   - BusEvent, PipelineRunSnapshot, JsonPatchOperation, ContextPatch,
//     PatchResult, PendingApprovalRow — re-exported from distributed-core
//     sub-paths (Phase R2 complete).
//   - setPipelineBridge / getPipelineBridge — process-local singleton
//     accessor for legacy bootstrap shapes. New consumers should pass the
//     bridge explicitly. Will be removed in v2.

export * from './bridge-types';
export * from './http-bridge';
export * from './worker-router';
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
