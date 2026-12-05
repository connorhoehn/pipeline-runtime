// Local jobs: records and options shared by the queue, the supervisor and the
// step handler. Every value here is JSON, because a record lives in a SQLite
// row that separate OS processes read and write.

/** A process named so that a reused pid, or a pid from an earlier boot, is never mistaken for it. */
export interface ProcessIdentity {
  pid: number;
  /** The start time the OS reports for the pid (`ps -o lstart=`). */
  startedAt: string;
  /** Boot time in seconds since the epoch (from `os.uptime()`); equal within a minute means the same boot. */
  boot: number;
}

/**
 * Where a job is.
 * - `waiting`: queued; its submitter (a live process) admits it.
 * - `starting`: admitted (holds its slot and key); its supervisor is starting.
 * - `running`: the child runs under a detached supervisor.
 * - `succeeded`, `failed` (non-zero exit or a signal), `timed-out` (killed at
 *   its deadline), `cancelled`, `interrupted` (its supervisor was lost: a
 *   crash, a reboot), `abandoned` (its submitter died while it waited),
 *   `expired` (it waited past its wait limit): final.
 */
export type LocalJobState =
  | 'waiting'
  | 'starting'
  | 'running'
  | 'succeeded'
  | 'failed'
  | 'timed-out'
  | 'cancelled'
  | 'interrupted'
  | 'abandoned'
  | 'expired';

export const LOCAL_JOB_ACTIVE_STATES: readonly LocalJobState[] = ['waiting', 'starting', 'running'];

export const isLocalJobFinal = (state: LocalJobState): boolean => !LOCAL_JOB_ACTIVE_STATES.includes(state);

/** Which failures get another attempt. Default: one attempt. */
export interface LocalJobRetry {
  /** Attempts in all, the first included. */
  maxAttempts: number;
  /** Wait before the next attempt. Default 0. */
  backoffMs?: number;
  /** Final states that are retried. Default `['interrupted']`. */
  on?: Array<'failed' | 'timed-out' | 'interrupted'>;
  /** With `'failed'` in `on`: only these exit codes. Default: any. */
  exitCodes?: number[];
}

/** What to run, where it queues, and its limits. */
export interface LocalJobSpec {
  /** The lane whose slots it takes (`render`, `light`). */
  lane: string;
  /** Output key: no two live jobs with the same key overlap. */
  key?: string;
  command: string;
  args?: string[];
  cwd?: string;
  /** Added to the submitter's environment. */
  env?: Record<string, string>;
  /** Hard limit on the run, from the child's start. At the limit the whole process group is killed. */
  deadlineMs: number;
  /** Time between SIGTERM and SIGKILL at the deadline (and on cancel). Default 5000 (`DEFAULT_GRACE_MS`). */
  graceMs?: number;
  /**
   * What the deadline means. `'term'` (default): SIGTERM at the deadline,
   * SIGKILL `graceMs` later, so a job that ignores TERM lives `graceMs` past
   * it. `'dead'`: SIGTERM `graceMs` (at most a tenth of `deadlineMs`) before
   * the deadline, SIGKILL at it, so the group is dead by the deadline. Added in 1.9.1.
   */
  deadlineMeans?: 'term' | 'dead';
  /**
   * What admitting this job reserves against the lane's resource gates, by
   * gate name, in the gate's own units (`{ 'memory:Blender': 3 * GB }`): the
   * next admission counts it until the gate's settling period ends or the job
   * is measured holding it. Unset: the gate's default. Added in 1.9.1.
   */
  reserve?: Record<string, number>;
  /** Give up waiting for admission after this long (in `waiting`, summed over attempts). Default: no limit. */
  waitLimitMs?: number;
  retry?: LocalJobRetry;
  /** For status lines: who and what (`"Mina rig: hand pose"`). */
  label?: string;
  meta?: Record<string, unknown>;
  /** Submit again with the same key: re-attach to a live or succeeded job instead of starting another. */
  idempotencyKey?: string;
  /** Bytes of each of stdout and stderr kept on disk. Default 16 MiB; the last 8 KiB are always kept in the record. */
  outputCapBytes?: number;
}

/** One admission gate's answer, kept on the job. */
export interface GateReading {
  ok: boolean;
  /** Why it is closed, for a person. */
  reason?: string;
  /** What it measured. */
  reading?: Record<string, unknown>;
}

export interface NamedGateReading extends GateReading {
  gate: string;
  at: number;
}

/** A job holding a slot, as a gate sees it. */
export interface LocalGateHolder {
  id: string;
  label?: string;
  key: string | null;
  state: LocalJobState;
  pid?: number;
  startedAt?: number;
}

/** The lane a gate is asked about, read in the admitting process just before the check. Added in 1.9.1. */
export interface LocalGateLaneView {
  name: string;
  slots: number;
  /** Jobs holding a slot (`starting` or `running`). */
  running: number;
  waiting: number;
  holders: LocalGateHolder[];
}

/** What a gate is given: a read-only view of the queue, no back-reference needed. */
export interface AdmissionGateContext {
  job: LocalJobRecord;
  /** The job's lane. */
  lane: LocalGateLaneView;
  /** Amount still reserved against this gate by jobs admitted within its settling period, in its units. */
  reserved: number;
  /** Who holds those reservations. */
  reservations: Array<{ jobId: string; label?: string; amount: number; until: number }>;
}

/** How admitting a job reserves room under a resource gate until the job has grown into it. */
export interface AdmissionGateReserve {
  /** The amount for a job (its `spec.reserve[gate.name]` comes first). Undefined or 0: nothing. */
  amount(job: LocalJobRecord): number | undefined;
  /** How long after admission the reservation counts. */
  settleMs: number;
  /** What the job is already measured to hold, in the gate's units; subtracted from its reservation. */
  measured?(job: LocalJobRecord): number | undefined;
}

/** A check made before a job takes a slot; a closed gate keeps the lane's head waiting. */
export interface AdmissionGate {
  name: string;
  check(ctx: AdmissionGateContext): Promise<GateReading>;
  /** Resource gates reserve room for each job they admit (1.9.1). */
  reserve?: AdmissionGateReserve;
}

/** A reservation a job holds against a gate since its admission. */
export interface LocalJobReservation {
  gate: string;
  amount: number;
  until: number;
}

export interface LocalJobOutput {
  stdoutPath: string;
  stderrPath: string;
  stdoutBytes: number;
  stderrBytes: number;
  /** Output past `outputCapBytes` was not written to the file (the tail is still kept). */
  truncated: boolean;
  stdoutTail: string;
  stderrTail: string;
}

/** The durable record of one job: every attempt, its holder, its result. */
export interface LocalJobRecord {
  id: string;
  /** Submission order; FIFO within a lane. A retry keeps its place. */
  seq: number;
  lane: string;
  key: string | null;
  state: LocalJobState;
  spec: LocalJobSpec;
  attempt: number;
  submitter: ProcessIdentity;
  supervisor?: ProcessIdentity;
  /** The child; it leads its own process group (`pgid === pid`). */
  child?: { pid: number; pgid: number; startedAt: string | null };
  submittedAt: number;
  admittedAt?: number;
  startedAt?: number;
  deadlineAt?: number;
  heartbeatAt?: number;
  /** A retry waits until then. */
  notBefore?: number;
  finishedAt?: number;
  /** The last attempt's run time. */
  durationMs?: number;
  /** Time spent in `waiting` before the current wait, summed. */
  waitedMs: number;
  /** Set while it waits: when this wait began. */
  waitingSince?: number;
  exitCode?: number | null;
  signal?: string | null;
  /**
   * The largest memory of the child's whole process group seen while it ran,
   * by `memoryMeasure` (the memory gate's measure; 1.9.1).
   */
  peakMemoryBytes?: number;
  memoryMeasure?: 'footprint' | 'rss';
  /** @deprecated 1.9.0's peak from `ps` RSS; kept on old records. Read `peakMemoryBytes`. */
  peakRssBytes?: number;
  /** Why it waits now. */
  waitReason?: string;
  /** The last reason it waited, kept after it stops waiting (an expired job says what it waited for; 1.9.1). */
  lastWaitReason?: string;
  /** What its admission reserved against resource gates (1.9.1). */
  reservations?: LocalJobReservation[];
  /**
   * Written by the supervisor before it starts the child: the file the child
   * writes its pid into first thing, so a supervisor lost before it records
   * the pid still leaves the group findable (1.9.1).
   */
  launch?: { pidFile: string; at: number };
  /** The readings it was admitted on. */
  gates?: NamedGateReading[];
  cancelRequested?: boolean;
  output?: LocalJobOutput;
  error?: string;
}

export type LocalJobEventType =
  | 'submitted'
  | 'waiting'
  | 'admitted'
  | 'started'
  | 'heartbeat'
  | 'finished'
  | 'retried'
  | 'reaped'
  | 'cancel-requested'
  | 'abandoned'
  | 'expired'
  | 'interrupted';

/** One line of the queue's log; `seq` orders every event across processes. */
export interface LocalJobEvent {
  seq: number;
  jobId: string;
  at: number;
  type: LocalJobEventType;
  detail?: Record<string, unknown>;
}

/** A job as a status line shows it. */
export interface LocalJobSummary {
  id: string;
  label?: string;
  key: string | null;
  state: LocalJobState;
  attempt: number;
  submitterPid: number;
  pid?: number;
  submittedAt: number;
  startedAt?: number;
  deadlineAt?: number;
  /** Running: time since start. Waiting: time since submission. */
  elapsedMs: number;
  waitReason?: string;
  /** Waiting: place in its lane, from 1. */
  position?: number;
  /** Median run time of earlier successful jobs with this key (else this lane). */
  estimateDurationMs?: number;
  /** Waiting: a rough start estimate from now. */
  estimateStartMs?: number;
  /** Running past its deadline plus grace: about to be reaped. */
  overdue?: boolean;
}

export interface LocalLaneStatus {
  lane: string;
  slots: number;
  running: LocalJobSummary[];
  waiting: LocalJobSummary[];
}

export interface LocalQueueStatus {
  at: number;
  lanes: LocalLaneStatus[];
}

export interface LocalJobHistoryFilter {
  lane?: string;
  key?: string;
  states?: LocalJobState[];
  /** Submitted at or after (ms). */
  since?: number;
  /** Default 50. */
  limit?: number;
}

/** How long finished jobs (rows, events, output folders) are kept. Added in 1.9.1. */
export interface LocalJobRetention {
  /** Delete finished jobs that ended longer ago than this. */
  maxAgeMs?: number;
  /** Keep at most this many finished jobs per lane (the newest). */
  keepPerLane?: number;
}

/** What one prune removed. */
export interface LocalPruneResult {
  jobs: string[];
  events: number;
  folders: number;
}

/** What one sweep did. */
export interface LocalSweepResult {
  abandoned: string[];
  interrupted: string[];
  retried: string[];
  /** Jobs whose process group was killed (dead supervisor or past the deadline). */
  reaped: string[];
}
