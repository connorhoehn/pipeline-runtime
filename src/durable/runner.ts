// DurableRunner: runs distributed-core PipelineExecutors against a RunStore.
//
// Every executor event is folded into the run's record through
// `store.transact` under a deterministic command id, so the record (not
// memory) is the truth and a restart resumes from the record's checkpoint.
// Ported from Studio's pipeline runner; host specifics (step handlers,
// command validation, approval scope semantics) stay in the host as hooks.

import { randomUUID } from 'node:crypto';
import {
  PipelineExecutor,
  type LLMClient,
  type PipelineDefinition,
  type PipelineExecutorOptions,
  type PipelineNode,
  type PipelineResumeState,
  type StepHandler,
  type StepHandlerHelpers,
  type StepOutcome,
} from 'distributed-core/applications/pipeline';
import {
  clone,
  commitRunChange,
  definitionNode,
  FOLDED_EVENT_TYPES,
  foldPipelineEvent,
  pipelineEventFrame,
  type DescribeChange,
} from './fold';
import {
  GATE_WAIT_REPAIRED,
  markInterrupted,
  recoverInterruptedRuns,
  restoreGateWaits,
  type RecoverInterruptedRunsResult,
  type UnrecoverableRunPolicy,
} from './recover';
import { appendRunLog, RUN_LOG_LIMIT } from './log';
import { downstreamNodeIds, rerunState, resumeFailedState, resumeStateFromRecord } from './resume';
import type { RunStore } from './store';
import {
  ACTIVE_RUN_STATUSES,
  RESUMABLE_RUN_STATUSES,
  type CommittedChange,
  type DurableCheckpoint,
  type DurablePipelineFrame,
  type DurableRunRecord,
  type DurableStepRecord,
  type RunChange,
} from './types';

/** A command the runner refused; `status` is the HTTP status it maps to. */
export class DurableCommandError extends Error {
  constructor(
    message: string,
    readonly status: number = 400,
    readonly code?: string,
  ) {
    super(message);
    this.name = 'DurableCommandError';
  }
}

/** A step outcome that may carry a failure code and extra fields for the record. */
export type DurableStepOutcome = StepOutcome & { code?: string; meta?: Record<string, unknown> };

/** A custom step handler whose outcome may carry `code` / `meta`. */
export interface DurableStepHandler {
  kind: string;
  execute(
    node: PipelineNode,
    context: Record<string, unknown>,
    helpers: StepHandlerHelpers,
  ): Promise<DurableStepOutcome>;
}

export interface DurableRunnerHooks {
  /** Refuse a start by throwing (policy checks). Runs before the record is written. */
  beforeStart?(opts: StartRunOptions): void | Promise<void>;
  /**
   * Offer a newer definition on resume. It replaces the frozen one only when
   * every completed step still exists with the same type and the
   * checkpoint's frontier still exists.
   */
  adoptDefinition?(
    record: DurableRunRecord,
  ):
    | { definition: PipelineDefinition; pipelineVersion?: number }
    | undefined
    | Promise<{ definition: PipelineDefinition; pipelineVersion?: number } | undefined>;
  /** After a cancel is recorded, once per step it cancelled (release host work). */
  onCancel?(record: DurableRunRecord, stepId: string, step: DurableStepRecord): void | Promise<void>;
  /** Extra log message/detail for a change. */
  describe?: DescribeChange;
  /** A fold the store refused; the executor keeps going. */
  onFoldError?(runId: string, eventType: string, error: Error): void;
}

export type DurableExecutorOptions = Omit<
  Partial<PipelineExecutorOptions>,
  | 'definition'
  | 'eventBus'
  | 'runId'
  | 'resumeFrom'
  | 'customStepHandlers'
  | 'llmClient'
  | 'ownerNodeId'
  | 'triggerPayload'
  | 'triggeredBy'
>;

export interface DurableRunnerOptions {
  store: RunStore;
  customStepHandlers?: Map<string, StepHandler | DurableStepHandler>;
  /** Default: a client that throws (no language-model steps). */
  llmClient?: LLMClient;
  /** This process; executors run as this node and recovery claims as it. */
  ownerNodeId: string;
  /** Live frames; a throwing emit is ignored (the record is already durable). */
  emit?: (frame: DurablePipelineFrame) => void;
  hooks?: DurableRunnerHooks;
  /** Passed to every executor. `checkpointEveryN` defaults to 1. */
  executorOptions?: DurableExecutorOptions;
  /** Actor for commands that name none (the default approver only with `allowDefaultApprover`). Default `'local'`. */
  actor?: string;
  /**
   * Let approve() fall back to `actor` (then the runner's actor) when the host
   * names no approver. Default `false`: approve() without an approver is
   * rejected. Meant for tests.
   */
  allowDefaultApprover?: boolean;
  /** A `meta` key: at most one active run per value (Start again returns it). */
  exclusiveBy?: string;
  /** Which definition nodes get a step record. Default: every node but the trigger. */
  trackStep?: (node: PipelineNode) => boolean;
  /** How long approve() waits for a resumed executor to reach the gate. Default 3000 ms. */
  approvalWaitMs?: number;
  /** Failure code for a custom handler that throws without `code`. Default `'refused'`. */
  handlerErrorCode?: string;
  /** Per-run log cap. Default 500. */
  logCap?: number;
  maxCheckpointBytes?: number;
  /**
   * Keep the accumulated `context` on stored checkpoints. Default `true`.
   * With `false`, checkpoints omit it (smaller records; the budget is
   * measured without it) and resume / re-run rebuild it from completed step
   * outputs. Leave it on if anything reads `checkpoint.context`.
   */
  checkpointContext?: boolean;
  /** Recovery window for `recover()`; see `recoverInterruptedRuns`. */
  recoveryWindowMs?: number;
  /** Default policy for runs `recover()` cannot claim; see `recoverInterruptedRuns`. Default `'skip'`. */
  onUnrecoverable?: UnrecoverableRunPolicy;
}

export interface StartRunOptions {
  definition: PipelineDefinition;
  /** Default `definition.id`. */
  pipelineId?: string;
  /** Default `definition.version`. */
  pipelineVersion?: number;
  triggerPayload?: Record<string, unknown>;
  triggeredBy?: { userId?: string; triggerType?: string };
  meta?: Record<string, unknown>;
  /** Default: a random UUID. Must suit the executor (`[A-Za-z0-9_-]{8,128}`). */
  runId?: string;
  commandId: string;
  actor?: string;
}

export interface CommandOptions {
  /** Default: a random UUID (not idempotent across retries). */
  commandId?: string;
  /** Refuse with 409 unless the record is at this revision. */
  expectedRevision?: number;
  actor?: string;
}

export interface ApproveOptions extends CommandOptions {
  comment?: string;
  /** The approver. Default: `actor`; required unless the runner sets `allowDefaultApprover`. */
  userId?: string;
  /** Host fields kept on the approval record (Studio: `{scope}`). */
  extra?: Record<string, unknown>;
}

export interface RerunOptions extends CommandOptions {
  /** Replay recorded decisions on rewound approval steps. Default false. */
  preserveApprovals?: boolean;
}

export interface CommandResult {
  runId: string;
  record: DurableRunRecord;
  /** The command id had already been applied. */
  duplicate: boolean;
  /** start(): an active run for the same key already existed and was returned. */
  resumed?: boolean;
}

interface Live {
  runId: string;
  epoch: number;
  seq: number;
  stepIds: Set<string>;
  notes: Map<string, { code?: string; meta?: Record<string, unknown> }>;
  stopped: boolean;
  executor: PipelineExecutor;
  done?: Promise<unknown>;
  error?: string;
  foldError?: string;
}

const FOLDED = new Set(FOLDED_EVENT_TYPES);
const noLlm: LLMClient = {
  provider: 'none',
  stream() {
    throw new Error('This pipeline runner has no language model client');
  },
};
const isActive = (r: Pick<DurableRunRecord, 'status'>) => ACTIVE_RUN_STATUSES.includes(r.status);
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** A rewound resume state as the record's slim checkpoint. */
function checkpointFromState(
  state: PipelineResumeState,
  prev: DurableCheckpoint | null,
  withContext = true,
): DurableCheckpoint {
  const steps: DurableCheckpoint['steps'] = {};
  for (const [id, s] of Object.entries(state.steps ?? {})) {
    const { input: _input, llm: _llm, agent: _agent, images: _images, ...rest } = s as typeof s & Record<string, unknown>;
    steps[id] = clone(rest) as DurableCheckpoint['steps'][string];
  }
  return {
    sequenceNumber: state.sequenceNumber ?? prev?.sequenceNumber ?? 0,
    ...(prev?.at ? { at: prev.at } : {}),
    currentStepIds: [...state.currentStepIds],
    completedStepCount: state.completedStepCount ?? prev?.completedStepCount ?? 0,
    ...(withContext ? { context: clone(state.context) } : {}),
    steps,
    joinStates: clone(state.joinStates ?? {}),
    firedJoins: [...(state.firedJoins ?? [])],
  };
}

export class DurableRunner {
  readonly store: RunStore;
  private readonly opts: DurableRunnerOptions;
  private readonly handlers = new Map<string, StepHandler>();
  private readonly live = new Map<string, Live>();
  private readonly tracked = new Set<Promise<unknown>>();
  private startChain: Promise<unknown> = Promise.resolve();
  private recovering?: Promise<RecoverInterruptedRunsResult>;
  private closed = false;

  constructor(opts: DurableRunnerOptions) {
    this.opts = opts;
    this.store = opts.store;
    for (const [kind, handler] of opts.customStepHandlers ?? []) {
      this.handlers.set(kind, {
        kind: handler.kind,
        // Tracked so close() waits for a step's in-flight writes.
        execute: (node, context, helpers) =>
          this.track(
            (async (): Promise<StepOutcome> => {
              const live = this.live.get(helpers.runId);
              if (!live || live.stopped || this.closed) return { status: 'cancelled' };
              try {
                const out = (await handler.execute(node, context, helpers)) as DurableStepOutcome;
                if (out?.status === 'failed' && (out.code || out.meta))
                  live.notes.set(helpers.stepId, { code: out.code, meta: out.meta });
                return out;
              } catch (error) {
                const e = error as Error & { code?: unknown };
                live.notes.set(helpers.stepId, {
                  code: typeof e.code === 'string' ? e.code : (this.opts.handlerErrorCode ?? 'refused'),
                });
                return { status: 'failed', error: e?.message ?? String(error), retry: false };
              }
            })(),
          ),
      });
    }
  }

  private get trackStep(): (node: PipelineNode) => boolean {
    return this.opts.trackStep ?? ((n: PipelineNode) => n.type !== 'trigger');
  }

  private get actor() {
    return this.opts.actor ?? 'local';
  }

  private track<T>(promise: Promise<T>): Promise<T> {
    this.tracked.add(promise);
    promise.finally(() => this.tracked.delete(promise)).catch(() => {});
    return promise;
  }

  private emit(record: DurableRunRecord, change: CommittedChange) {
    try {
      this.opts.emit?.(pipelineEventFrame(record, change));
    } catch {
      /* A frame is only a hint; the record is already durable. */
    }
  }

  private commitOpts(actor?: string) {
    return {
      logCap: this.opts.logCap,
      describe: this.opts.hooks?.describe,
      ...(actor ? { actor } : {}),
    };
  }

  /**
   * Change one run under `commandId`. `mutate` edits the record copy in place
   * and returns the change to log and broadcast, or nothing for no change.
   * Throws 404 for an unknown run and 409 for a revision mismatch.
   */
  async update(
    runId: string,
    commandId: string,
    mutate: (record: DurableRunRecord, at: string) => RunChange | void | Promise<RunChange | void>,
    opts: { expectedRevision?: number; actor?: string } = {},
  ): Promise<{ record: DurableRunRecord; duplicate: boolean; change?: CommittedChange }> {
    let change: CommittedChange | undefined;
    const res = await this.store.transact(runId, commandId, async (cur, { at }) => {
      if (!cur) throw new DurableCommandError('Pipeline run not found', 404);
      if (opts.expectedRevision !== undefined && cur.revision !== opts.expectedRevision)
        throw new DurableCommandError('This pipeline run changed. Reload its current state', 409, 'revision');
      const c = await mutate(cur, at);
      if (!c) return null;
      change = commitRunChange(cur, c, at, this.commitOpts(opts.actor));
      return cur;
    });
    if (!res.record) throw new DurableCommandError('Pipeline run not found', 404);
    if (change && !res.duplicate) this.emit(res.record, change);
    return { record: res.record, duplicate: res.duplicate, ...(change && !res.duplicate ? { change } : {}) };
  }

  private assertOpen() {
    if (this.closed) throw new DurableCommandError('The pipeline runner is stopping', 503, 'closed');
  }

  private async ready() {
    this.assertOpen();
    // Boot recovery first, so a command sees the resumed executors.
    await this.recovering?.catch(() => {});
  }

  get(runId: string) {
    return this.store.get(runId);
  }

  /** True while this runner has an executor for the run. */
  isLive(runId: string) {
    return this.live.has(runId);
  }

  /** The active run whose `meta[key]` equals `value`, if any. */
  async activeFor(key: string, value: unknown): Promise<DurableRunRecord | null> {
    const [first] = await this.store.list({ meta: { [key]: value }, statuses: ACTIVE_RUN_STATUSES });
    return first ?? null;
  }

  // ------------------------------------------------------------- commands

  /** Start a run. Idempotent by `commandId`; with `exclusiveBy`, one active run per key. */
  async start(opts: StartRunOptions): Promise<CommandResult> {
    await this.ready();
    const run = async (): Promise<CommandResult> => {
      const prior = await this.store.commandRun(opts.commandId);
      if (prior) {
        const record = await this.store.get(prior);
        if (record) return { runId: prior, record, duplicate: true };
      }
      const key = this.opts.exclusiveBy;
      if (key && opts.meta?.[key] !== undefined) {
        const active = await this.activeFor(key, opts.meta[key]);
        if (active) return { runId: active.id, record: active, duplicate: false, resumed: true };
      }
      await this.opts.hooks?.beforeStart?.(opts);
      this.assertOpen();
      const runId = opts.runId ?? randomUUID();
      const track = this.trackStep;
      let change: CommittedChange | undefined;
      const actor = opts.actor ?? this.actor;
      const res = await this.store.transact(runId, opts.commandId, (cur, { at }) => {
        if (cur) throw new DurableCommandError('A pipeline run with this id exists', 409, 'exists');
        const record: DurableRunRecord = {
          id: runId,
          pipelineId: opts.pipelineId ?? opts.definition.id,
          pipelineVersion: opts.pipelineVersion ?? opts.definition.version,
          status: 'pending',
          startedAt: at,
          updatedAt: at,
          completedAt: null,
          error: null,
          rejection: null,
          replays: 0,
          epoch: 1,
          runSeq: 0,
          revision: 0,
          owner: this.opts.ownerNodeId,
          definition: clone(opts.definition),
          steps: Object.fromEntries(
            opts.definition.nodes.filter(track).map((n) => [n.id, { status: 'pending', replay: 0 }]),
          ),
          checkpoint: null,
          ...(opts.triggerPayload ? { triggerPayload: clone(opts.triggerPayload) } : {}),
          triggeredBy: { userId: opts.triggeredBy?.userId ?? actor, triggerType: opts.triggeredBy?.triggerType ?? 'manual' },
          ...(opts.meta ? { meta: clone(opts.meta) } : {}),
        };
        change = commitRunChange(record, { eventType: 'pipeline.start' }, at, this.commitOpts(actor));
        return record;
      });
      if (res.duplicate) return { runId: res.record!.id, record: res.record!, duplicate: true };
      this.emit(res.record!, change!);
      this.launch(res.record!, 'run');
      return { runId, record: res.record!, duplicate: false };
    };
    // Starts are serialized so the one-active-run-per-key check holds.
    const next = this.startChain.then(run, run);
    this.startChain = next.catch(() => {});
    return next;
  }

  /** Continue a failed or interrupted run from its checkpoint (new epoch). */
  async resume(runId: string, opts: CommandOptions = {}): Promise<CommandResult> {
    await this.ready();
    const before = await this.store.get(runId);
    if (!before) throw new DurableCommandError('Pipeline run not found', 404);
    const offered = await this.opts.hooks?.adoptDefinition?.(before);
    const res = await this.update(
      runId,
      opts.commandId ?? randomUUID(),
      (rec) => {
        if (!RESUMABLE_RUN_STATUSES.includes(rec.status) || this.live.has(rec.id))
          throw new DurableCommandError('Only a failed or interrupted pipeline run can resume', 409, 'state');
        if (offered && rec.revision === before.revision) adopt(rec, offered, this.trackStep);
        // Retry failed steps even when they fell off the checkpoint's frontier.
        if (rec.status === 'failed' && rec.checkpoint) {
          const state = resumeFailedState(rec);
          for (const [id, s] of Object.entries(state.steps ?? {})) {
            const prev = rec.steps[id];
            if (s.status !== 'pending' || !prev || prev.status === 'pending') continue;
            rec.steps[id] = {
              status: 'pending',
              replay: prev.replay ?? 0,
              ...(prev.approvals ? { approvals: prev.approvals } : {}),
            };
          }
          rec.checkpoint = checkpointFromState(state, rec.checkpoint, this.opts.checkpointContext !== false);
        }
        Object.assign(rec, { status: 'running', error: null, completedAt: null, epoch: rec.epoch + 1 });
        return { eventType: 'pipeline.resume' };
      },
      { expectedRevision: opts.expectedRevision, actor: opts.actor ?? this.actor },
    );
    if (!res.duplicate) this.launch(res.record, 'resume');
    return { runId, record: res.record, duplicate: res.duplicate };
  }

  /** Re-run `stepId` and everything downstream of it on a finished run. */
  async rerun(runId: string, stepId: string, opts: RerunOptions = {}): Promise<CommandResult> {
    await this.ready();
    const res = await this.update(
      runId,
      opts.commandId ?? randomUUID(),
      (rec) => {
        if (isActive(rec) || this.live.has(rec.id))
          throw new DurableCommandError('Stop or finish the pipeline run before re-running a step', 409, 'state');
        if (!rec.steps[stepId] || !definitionNode(rec.definition, stepId))
          throw new DurableCommandError('Choose a step of this pipeline', 400, 'step');
        const state = rerunState(rec, stepId, { preserveApprovals: opts.preserveApprovals });
        for (const id of downstreamNodeIds(rec.definition, stepId)) {
          const prev = rec.steps[id];
          if (!prev) continue;
          rec.steps[id] = {
            status: 'pending',
            replay: (prev.replay ?? 0) + 1,
            ...(opts.preserveApprovals && prev.approvals ? { approvals: prev.approvals } : {}),
          };
        }
        rec.checkpoint = checkpointFromState(state, rec.checkpoint, this.opts.checkpointContext !== false);
        Object.assign(rec, {
          status: 'running',
          error: null,
          rejection: null,
          completedAt: null,
          replays: rec.replays + 1,
          epoch: rec.epoch + 1,
        });
        return { eventType: 'pipeline.rerun', stepId };
      },
      { expectedRevision: opts.expectedRevision, actor: opts.actor ?? this.actor },
    );
    if (!res.duplicate) this.launch(res.record, 'resume');
    return { runId, record: res.record, duplicate: res.duplicate };
  }

  /**
   * Cancel an active run. The executor is disposed first (its own cancel
   * events are not folded); the command writes the outcome in one change.
   */
  async cancel(runId: string, opts: CommandOptions = {}): Promise<CommandResult> {
    await this.ready();
    const before = await this.store.get(runId);
    if (!before) throw new DurableCommandError('Pipeline run not found', 404);
    const live = this.live.get(runId);
    if (live && isActive(before)) this.stop(live);
    const res = await this.update(
      runId,
      opts.commandId ?? randomUUID(),
      (rec, at) => {
        if (!isActive(rec)) throw new DurableCommandError('This pipeline run is already finished', 409, 'state');
        for (const s of Object.values(rec.steps)) {
          if (s.status === 'running' || s.status === 'awaiting') {
            s.status = 'cancelled';
            s.completedAt = at;
            if (s.startedAt) s.durationMs = Date.parse(at) - Date.parse(s.startedAt);
          } else if (s.status === 'pending') s.status = 'skipped';
        }
        Object.assign(rec, { status: 'cancelled', completedAt: at });
        return { eventType: 'pipeline:run:cancelled' };
      },
      { expectedRevision: opts.expectedRevision, actor: opts.actor ?? this.actor },
    );
    if (!res.duplicate && this.opts.hooks?.onCancel)
      for (const [stepId, s] of Object.entries(res.record.steps))
        if (s.status === 'cancelled')
          await Promise.resolve(this.opts.hooks.onCancel(res.record, stepId, s)).catch(() => {});
    return { runId, record: res.record, duplicate: res.duplicate };
  }

  /**
   * Record a decision on an approval step and resolve it on the executor.
   * After a restart the resumed executor reaches the gate shortly; approve()
   * waits up to `approvalWaitMs` for it.
   */
  async approve(
    runId: string,
    stepId: string,
    decision: 'approve' | 'reject',
    opts: ApproveOptions = {},
  ): Promise<CommandResult> {
    await this.ready();
    if (decision !== 'approve' && decision !== 'reject')
      throw new DurableCommandError('Choose approve or reject', 400, 'decision');
    const before = await this.store.get(runId);
    if (!before) throw new DurableCommandError('Pipeline run not found', 404);
    const node = definitionNode(before.definition, stepId);
    if (!before.steps[stepId] || (node?.type !== 'approval' && node?.data?.type !== 'approval'))
      throw new DurableCommandError('Choose the approval step of this pipeline', 400, 'step');
    const waiting = () => {
      const live = this.live.get(runId);
      return !!live && !live.stopped && live.executor.getPendingApprovals().some((p) => p.stepId === stepId);
    };
    const deadline = Date.now() + (this.opts.approvalWaitMs ?? 3000);
    while (isActive(before) && !waiting() && Date.now() < deadline && !this.closed) await sleep(20);
    const live = this.live.get(runId);
    const userId = opts.userId ?? opts.actor ?? (this.opts.allowDefaultApprover ? this.actor : undefined);
    if (!userId) throw new DurableCommandError('Name the approver', 400, 'approver');
    // Authorise before anything is written: a refused decision leaves no trace.
    const authorize = this.opts.executorOptions?.authorizeApproval;
    if (authorize && !(await authorize(runId, stepId, userId)))
      throw new DurableCommandError('This person may not decide this step', 403, 'unauthorized');
    const res = await this.update(
      runId,
      opts.commandId ?? randomUUID(),
      (rec, at) => {
        const step = rec.steps[stepId];
        if (rec.status !== 'awaiting_approval' || step.status !== 'awaiting' || !waiting())
          throw new DurableCommandError('This step is not waiting for a decision', 409, 'state');
        step.approvals = [
          ...(step.approvals ?? []),
          {
            ...(opts.extra ? clone(opts.extra) : {}),
            userId,
            decision,
            ...(opts.comment ? { comment: opts.comment } : {}),
            at,
            // Only decisions saved here (after authorisation) are replayed on resume.
            verified: true,
          },
        ];
        return { eventType: 'pipeline.approve', stepId, status: step.status };
      },
      { expectedRevision: opts.expectedRevision, actor: userId },
    );
    if (!res.duplicate) await live!.executor.resolveApproval(runId, stepId, userId, decision, opts.comment || undefined);
    return { runId, record: res.record, duplicate: res.duplicate };
  }

  // ------------------------------------------------------------- executor

  private launch(record: DurableRunRecord, mode: 'run' | 'resume'): Live {
    const live = {
      runId: record.id,
      epoch: record.epoch,
      seq: 0,
      stepIds: new Set(Object.keys(record.steps)),
      notes: new Map(),
      stopped: false,
    } as Omit<Live, 'executor'> as Live;
    live.executor = new PipelineExecutor({
      checkpointEveryN: 1,
      ...(this.opts.executorOptions ?? {}),
      definition: record.definition,
      ownerNodeId: this.opts.ownerNodeId,
      llmClient: this.opts.llmClient ?? noLlm,
      eventBus: {
        publish: (type: string, payload: Record<string, unknown>) => this.fold(live, type, payload),
      } as unknown as PipelineExecutorOptions['eventBus'],
      ...(this.handlers.size ? { customStepHandlers: this.handlers } : {}),
      ...(record.triggerPayload ? { triggerPayload: clone(record.triggerPayload) } : {}),
      ...(record.triggeredBy ? { triggeredBy: record.triggeredBy } : {}),
      ...(mode === 'run' ? { runId: record.id } : { resumeFrom: resumeStateFromRecord(record) }),
    });
    this.live.set(record.id, live);
    const done = (mode === 'run' ? live.executor.run() : live.executor.resume())
      .catch((error: Error) => {
        live.error = error.message;
      })
      .finally(() => {
        if (this.live.get(record.id) === live) this.live.delete(record.id);
        live.stopped = true;
        live.executor.dispose();
      });
    live.done = done;
    return live;
  }

  /** Stop an executor without recording anything, and forget it. */
  private stop(live: Live) {
    live.stopped = true;
    if (this.live.get(live.runId) === live) this.live.delete(live.runId);
    live.executor.dispose();
  }

  /** The executor's event bus: fold one event into the record. */
  private async fold(live: Live, type: string, payload: Record<string, unknown>): Promise<void> {
    if (live.stopped || this.closed || !FOLDED.has(type)) return;
    const stepId = typeof payload.stepId === 'string' ? payload.stepId : undefined;
    if (stepId && !live.stepIds.has(stepId) && type !== 'pipeline:run:checkpoint') return;
    const commandId = `pipeline:${live.runId}:${live.epoch}:${++live.seq}`;
    let change: CommittedChange | undefined;
    const failure = type === 'pipeline:step:failed' && stepId ? live.notes.get(stepId) : undefined;
    try {
      const res = await this.track(
        this.store.transact(live.runId, commandId, (cur, { at }) => {
          // A stale executor (the run moved to a newer epoch) changes nothing.
          if (!cur || cur.epoch !== live.epoch) return null;
          const out = foldPipelineEvent(cur, type, payload, at, {
            ...this.commitOpts(),
            ...(failure ? { failure } : {}),
            maxCheckpointBytes: this.opts.maxCheckpointBytes,
            checkpointContext: this.opts.checkpointContext,
          });
          if (!out.changed) return null;
          change = out.change;
          return out.record;
        }),
      );
      if (failure) live.notes.delete(stepId!);
      if (change && !res.duplicate && res.record) this.emit(res.record, change);
    } catch (error) {
      // The store refused the change; keep the executor going and keep the
      // reason so a failed fold is visible rather than silent.
      live.foldError = (error as Error).message;
      this.opts.hooks?.onFoldError?.(live.runId, type, error as Error);
    }
  }

  // ------------------------------------------------------------- lifecycle

  /**
   * Put back what boot recovery before 1.8.0 re-stamped on a waiting run
   * (`restoreGateWaits`): each gate's waiting-since and the run's
   * `updatedAt`. The repair is one log line (`pipeline:run:repaired`, naming
   * each gate, the restored time and its evidence) and one revision; it sends
   * no frame. Mutates and returns `rec`.
   */
  private restoreGateWaits(rec: DurableRunRecord, at: string): DurableRunRecord {
    const repair = restoreGateWaits(rec);
    if (!repair) return rec;
    for (const g of repair.gates) rec.steps[g.stepId].startedAt = g.since;
    rec.revision++;
    rec.runSeq++;
    const gates = repair.gates.map((g) => `${g.stepId} since ${g.since}${g.evidence === 'trimmed-log' ? ' (oldest line left)' : ''}`);
    appendRunLog(
      rec,
      {
        seq: rec.runSeq,
        at,
        eventType: GATE_WAIT_REPAIRED,
        status: rec.status,
        message: (gates.length
          ? `Waiting since restored from this run's log: ${gates.join('; ')}. Earlier restarts had re-stamped it`
          : `Last change restored from this run's log: ${repair.updatedAt}. Earlier restarts had re-stamped it`
        ).slice(0, 500),
        detail: {
          gates: repair.gates.map((g) => ({ stepId: g.stepId, was: g.was ?? null, since: g.since, evidence: g.evidence })),
          ...(repair.updatedAt ? { updatedAt: { was: rec.updatedAt, since: repair.updatedAt } } : {}),
        },
      },
      this.opts.logCap ?? RUN_LOG_LIMIT,
    );
    // The run last changed when its gate began waiting (or later, by a real change), not at a restart.
    rec.updatedAt = repair.updatedAt ?? rec.updatedAt;
    return rec;
  }

  /** Resume every active run in the store (boot). */
  recover(opts: { onUnrecoverable?: UnrecoverableRunPolicy } = {}): Promise<RecoverInterruptedRunsResult> {
    this.assertOpen();
    const owner = this.opts.ownerNodeId;
    this.recovering = recoverInterruptedRuns({
      store: this.store,
      owner,
      window: this.opts.recoveryWindowMs,
      onUnrecoverable: opts.onUnrecoverable ?? this.opts.onUnrecoverable,
      skip: (r) => this.live.has(r.id),
      claim: async (r) => {
        let change: CommittedChange | undefined;
        const res = await this.store.transact(r.id, `pipeline:${r.id}:epoch:${r.epoch + 1}`, (rec, { at }) => {
          if (!rec || rec.epoch !== r.epoch || !isActive(rec)) return null;
          rec.epoch++;
          rec.owner = owner;
          // A run waiting for a person is re-attached, not changed: its
          // revision, updatedAt, log and the gate's waiting-since stay as they
          // were and no frame is sent (the resumed executor's re-entry of the
          // gate folds to no change too). A record re-stamped by an earlier
          // version is restored from its own log, once.
          if (rec.status === 'awaiting_approval') return this.restoreGateWaits(rec, at);
          if (rec.status === 'pending') rec.status = 'running';
          change = commitRunChange(rec, { eventType: 'pipeline:run:recovered' }, at, this.commitOpts());
          return rec;
        });
        if (!res.changed || res.duplicate || !res.record) return null;
        if (change) this.emit(res.record, change);
        return res.record;
      },
      launch: (r) => {
        if (this.closed) throw new Error('The pipeline runner is stopping');
        this.launch(r, 'resume');
      },
      interrupt: async (r, reason) => {
        const res = await markInterrupted(this.store, r, reason, this.commitOpts());
        if (res.changed && res.record && !res.duplicate)
          this.emit(res.record, {
            eventType: 'pipeline:run:interrupted',
            status: res.record.status,
            runSeq: res.record.runSeq,
            at: res.record.updatedAt,
          });
      },
    });
    return this.recovering;
  }

  /**
   * Stop executing without recording an outcome: records stay exactly as
   * after a crash, and the next `recover()` resumes them. Disposes every
   * executor (clearing its timers) and waits for in-flight folds and step
   * handlers (handlers should honour `helpers.abortSignal`, which fires).
   */
  async close(): Promise<void> {
    await this.recovering?.catch(() => {});
    this.closed = true;
    for (const live of [...this.live.values()]) this.stop(live);
    while (this.tracked.size) await Promise.allSettled([...this.tracked]);
  }
}

/** Replace a record's definition with a newer one when its finished work still fits. */
function adopt(
  rec: DurableRunRecord,
  next: { definition: PipelineDefinition; pipelineVersion?: number },
  track: (node: PipelineNode) => boolean,
) {
  const version = next.pipelineVersion ?? next.definition.version;
  if (next.definition.id !== rec.definition.id || !(version > (rec.pipelineVersion ?? 0))) return;
  const nodes = new Map(next.definition.nodes.map((n) => [n.id, n]));
  const sameType = (id: string) => {
    const a = definitionNode(rec.definition, id);
    const b = nodes.get(id);
    return !!a && !!b && a.type === b.type && a.data?.type === b.data?.type;
  };
  const done = Object.entries(rec.steps).filter(([, s]) => s.status === 'completed');
  if (!done.every(([id]) => sameType(id)) || !(rec.checkpoint?.currentStepIds ?? []).every((id) => nodes.has(id)))
    return;
  rec.definition = clone(next.definition);
  rec.pipelineVersion = version;
  rec.steps = Object.fromEntries(
    next.definition.nodes
      .filter(track)
      .map((n) => [n.id, rec.steps[n.id] ?? { status: 'pending', replay: 0 }]),
  );
  if (rec.checkpoint)
    rec.checkpoint.steps = Object.fromEntries(Object.entries(rec.checkpoint.steps).filter(([id]) => nodes.has(id)));
}
