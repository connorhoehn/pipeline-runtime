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
