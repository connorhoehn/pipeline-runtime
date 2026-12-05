// @connorhoehn/pipeline-runtime/local — heavy local jobs shared by separate
// processes on one machine: lanes of slots, a mutex per output key, FIFO
// admission behind measured gates, a hard deadline that kills the process
// group even when the submitter dies, durable records and events in one
// SQLite file (no daemon), and a pipeline step that runs a job. Added in 1.9.0.
// 1.9.1: wait reasons kept, gates see the queue, peak memory by the gate's
// measure, retention, a deadline that can mean dead, serialised admission
// with reservations, push wake-ups, a launch pid file. Needs Node >= 22.13
// (node:sqlite); importing it on an older Node throws a clear error.
// See README "Local jobs".

export * from './types';
export {
  LocalJobQueue,
  PRUNE_FLOOR_MS,
  killDueAt,
  type LocalJobQueueOptions,
  type LocalJobWaitOptions,
  type LocalLaneConfig,
} from './queue';
export { LocalJobDb, LOCAL_JOB_SCHEMA, LOCAL_JOBS_NODE } from './db';
export {
  processMemoryGate,
  freeDiskGate,
  parseTopMemory,
  DEFAULT_MEMORY_SETTLE_MS,
  type ProcessMemoryGateOptions,
  type FreeDiskGateOptions,
} from './gates';
export {
  memoryProbe,
  footprintProbe,
  rssProbe,
  defaultMemoryMeasure,
  groupBytes,
  parseTopProcesses,
  parsePsProcesses,
  type MemoryMeasure,
  type MemoryProbe,
  type MemoryReading,
  type ProcessMemory,
} from './memory';
export {
  launchedGroup,
  systemProcessTable,
  cachingProcessTable,
  identify,
  isAlive,
  ownsGroup,
  sameBoot,
  pidExists,
  type ProcessTable,
} from './proc';
export { localJobExitStatus, retryAllowed } from './transitions';
export { runSupervisor, DEFAULT_GRACE_MS, DEFAULT_OUTPUT_CAP_BYTES, type RunSupervisorOptions } from './supervisor';
export {
  localProcessStepHandler,
  specFromNode,
  jobStepOutput,
  LOCAL_PROCESS_STEP,
  type LocalProcessStepOptions,
} from './step';
