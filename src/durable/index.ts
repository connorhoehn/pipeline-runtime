// @connorhoehn/pipeline-runtime/durable — durable pipeline runs.
//
// A reusable layer over distributed-core's PipelineExecutor: run records
// folded from executor events, run stores, resume / re-run state, boot
// recovery, the run log and its audit page, and DurableRunner, which ties
// them together. Added in 1.3.0 as a subpath so the locked root surface is
// unchanged. See README "Durable runs".

export * from './types';
export {
  FOLDED_EVENT_TYPES,
  DEFAULT_MAX_CHECKPOINT_BYTES,
  foldPipelineEvent,
  slimCheckpoint,
  type SlimCheckpointOptions,
  commitRunChange,
  runLogEntry,
  pipelineEventFrame,
  type FoldOptions,
  type FoldResult,
  type CommitChangeOptions,
  type DescribeChange,
} from './fold';
export {
  RUN_LOG_LIMIT,
  appendRunLog,
  trimRunLogs,
  type TrimRunLogsOptions,
  auditPageFromLog,
  auditAction,
  withoutLog,
  type AuditPageContext,
} from './log';
export { resumeStateFromRecord, rerunState, resumeFailedState, downstreamNodeIds } from './resume';
export {
  InMemoryRunStore,
  JsonFileRunStore,
  type RunStore,
  type RunFilter,
  type RunMutation,
  type TransactContext,
  type TransactResult,
  type MemoryRunStoreOptions,
  type JsonFileRunStoreOptions,
} from './store';
export {
  SqliteRunStore,
  SQLITE_RUN_SCHEMA,
  type SqliteRunStoreHandle,
  type SqliteRunStoreStatement,
  type SqliteRunStoreOptions,
} from './sqlite-store';
export {
  runStoreContract,
  sampleRunRecord,
  type RunStoreHarness,
  type RunStoreContractCase,
} from './store-contract';
export {
  recoverInterruptedRuns,
  markInterrupted,
  restoreGateWaits,
  GATE_WAIT_REPAIRED,
  type GateWaitRepair,
  type RestoredGateWait,
  type RecoverInterruptedRunsOptions,
  type RecoverInterruptedRunsResult,
  type UnrecoverableRunPolicy,
} from './recover';
export {
  DurableRunner,
  DurableCommandError,
  type DurableRunnerOptions,
  type DurableRunnerHooks,
  type DurableExecutorOptions,
  type DurableStepHandler,
  type DurableStepOutcome,
  type StartRunOptions,
  type CommandOptions,
  type ApproveOptions,
  type RerunOptions,
  type CommandResult,
} from './runner';
