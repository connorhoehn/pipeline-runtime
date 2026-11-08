// Resume and re-run state, rebuilt from a durable record.

import {
  rewindResumeState,
  type PipelineDefinition,
  type PipelineResumeState,
  type StepExecution,
} from 'distributed-core/applications/pipeline';
import { clone } from './fold';
import type { DurableRunRecord } from './types';

/** Every node reachable from `fromNodeId` over the definition's edges, itself included. */
export function downstreamNodeIds(
  definition: Pick<PipelineDefinition, 'edges'>,
  fromNodeId: string,
): Set<string> {
  const out = new Set([fromNodeId]);
  const queue = [fromNodeId];
  while (queue.length) {
    const id = queue.shift()!;
    for (const e of definition.edges)
      if (e.source === id && !out.has(e.target)) {
        out.add(e.target);
        queue.push(e.target);
      }
  }
  return out;
}

/**
 * Context rebuilt from completed steps' outputs, the way the executor
 * accumulates it (`context.steps[id] = output`, object outputs merged at the
 * top level). Used when a checkpoint carries no context.
 */
function contextFromSteps(
  definition: Pick<PipelineDefinition, 'nodes'>,
  steps: Record<string, Partial<StepExecution>>,
): Record<string, unknown> {
  const context: Record<string, unknown> & { steps: Record<string, unknown> } = { steps: {} };
  for (const n of definition.nodes) {
    const s = steps[n.id];
    if (s?.status !== 'completed') continue;
    context.steps[n.id] = s.output;
    if (s.output && typeof s.output === 'object' && !Array.isArray(s.output)) Object.assign(context, s.output);
  }
  return context;
}

const triggerNodeId = (definition: Pick<PipelineDefinition, 'nodes'>): string =>
  definition.nodes.find((n) => n.type === 'trigger')?.id ?? 'trigger';

/**
 * `PipelineResumeState` for a record: its checkpoint plus the approval
 * decisions saved on its steps. A decision saved by `approve()` survives
 * even when the executor stopped before checkpointing it; the approval step
 * re-seeds from it. Only decisions marked `verified: true` (written after
 * authorisation) are replayed; any other saved decision is dropped. A record with no checkpoint resumes from its trigger.
 */
export function resumeStateFromRecord(record: DurableRunRecord): PipelineResumeState {
  const cp = record.checkpoint;
  const steps = clone((cp?.steps ?? {}) as Record<string, StepExecution>);
  for (const [id, s] of Object.entries(record.steps))
    if (s.approvals?.length && steps[id]?.status !== 'completed') {
      const prior = steps[id] ?? ({ nodeId: id, status: 'pending' } as StepExecution);
      const merged = [...(prior.approvals ?? [])];
      for (const a of s.approvals)
        if (a.verified === true && !merged.some((m) => m.userId === a.userId && m.decision === a.decision))
          merged.push({
            userId: a.userId,
            decision: a.decision,
            ...(a.comment !== undefined ? { comment: a.comment } : {}),
            at: a.at,
          });
      steps[id] = { ...prior, approvals: merged };
    }
  return {
    runId: record.id,
    context: cp?.context ? clone(cp.context) : contextFromSteps(record.definition, steps),
    currentStepIds: cp ? [...cp.currentStepIds] : [triggerNodeId(record.definition)],
    steps,
    joinStates: clone(cp?.joinStates ?? {}),
    firedJoins: [...(cp?.firedJoins ?? [])],
    completedStepCount: cp?.completedStepCount ?? 0,
    sequenceNumber: cp?.sequenceNumber ?? 0,
    startedAt: record.startedAt,
    triggeredBy: {
      ...(record.triggeredBy?.userId ? { userId: record.triggeredBy.userId } : {}),
      triggerType: record.triggeredBy?.triggerType ?? 'manual',
      payload: clone(record.triggerPayload ?? {}),
    },
    replayAttempts: record.replays,
  };
}

/**
 * Resume state that re-runs `stepId` and everything downstream of it, via
 * distributed-core's `rewindResumeState` — which keeps join arrivals from
 * branches that are not re-run (rebuilding them for a join that already
 * fired), so a re-run below a fork/join does not wait forever.
 *
 * Approvals are re-decided unless `preserveApprovals` is set. Throws when
 * `stepId` is not a node of the record's definition.
 */
export function rerunState(
  record: DurableRunRecord,
  stepId: string,
  opts: { preserveApprovals?: boolean } = {},
): PipelineResumeState {
  return rewindResumeState(record.definition, resumeStateFromRecord(record), stepId, {
    preserveApprovals: opts.preserveApprovals ?? false,
  });
}

/**
 * Resume state for a failed run that retries its failed steps.
 *
 * A failed step can drop off the checkpoint's frontier: under a fork, its
 * siblings keep running and checkpointing after it fails, and the last
 * checkpoint before the run settles may list only them. Resuming from that
 * checkpoint as-is never retries the failed step, and an `all` join below the
 * fork waits for an arrival that never comes.
 *
 * So every failed step of the definition that is not a join, has no `error`
 * edge (an error route handled it) and is not itself below another failed
 * step is rewound with distributed-core's `rewindResumeState`: it and its
 * downstream reset to pending, and joins below it keep (or have rebuilt) the
 * arrivals of completed sibling branches. The frontier is the failed steps
 * plus the checkpoint's own frontier entries that were not reset. Approvals
 * are kept, and the replay counter is left as it was, since a resume is not
 * a re-run. A record with no failed step gets {@link resumeStateFromRecord}.
 */
export function resumeFailedState(record: DurableRunRecord): PipelineResumeState {
  const base = resumeStateFromRecord(record);
  const def = record.definition;
  const errorRouted = new Set(def.edges.filter((e) => e.sourceHandle === 'error').map((e) => e.source));
  const failed = def.nodes
    .filter((n) => n.data.type !== 'join' && !errorRouted.has(n.id) && base.steps?.[n.id]?.status === 'failed')
    .map((n) => n.id);
  if (!failed.length) return base;
  const below = new Map(failed.map((id) => [id, downstreamNodeIds(def, id)]));
  const roots = failed.filter((id) => !failed.some((other) => other !== id && below.get(other)!.has(id)));
  let state = base;
  const reset = new Set<string>();
  for (const id of roots) {
    state = rewindResumeState(def, state, id, { preserveApprovals: true });
    for (const d of below.get(id)!) reset.add(d);
  }
  const baseOf = (stepId: string) => stepId.split(':')[0];
  const kept = base.currentStepIds.filter((id) => !reset.has(baseOf(id)));
  return {
    ...state,
    currentStepIds: [...roots, ...kept.filter((id) => !roots.includes(id))],
    replayAttempts: base.replayAttempts,
  };
}
