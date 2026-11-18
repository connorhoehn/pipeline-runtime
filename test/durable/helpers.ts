// Shared fixtures for the durable-run tests: small definitions and a poller.

import type { PipelineDefinition, PipelineEdge, PipelineNode, StepHandler } from 'distributed-core/applications/pipeline';
import type { DurableRunRecord, RunStore } from '../../src/durable';

const at = '2026-01-01T00:00:00.000Z';
const pos = { x: 0, y: 0 };

export const trigger: PipelineNode = {
  id: 'trigger',
  type: 'trigger',
  position: pos,
  data: { type: 'trigger', triggerType: 'manual' },
};
export const work = (id: string): PipelineNode =>
  ({ id, type: 'test:work', position: pos, data: { type: 'test:work' } }) as unknown as PipelineNode;
export const gate = (id: string): PipelineNode => ({
  id,
  type: 'approval',
  position: pos,
  data: { type: 'approval', approvers: [{ type: 'user', value: 'local' }], requiredCount: 1, message: id },
});
export const edge = (source: string, target: string, sourceHandle = 'out', targetHandle = 'in'): PipelineEdge => ({
  id: `e-${source}-${target}`,
  source,
  sourceHandle,
  target,
  targetHandle,
});

export function definition(id: string, nodes: PipelineNode[], edges: PipelineEdge[]): PipelineDefinition {
  return {
    id,
    name: id,
    version: 1,
    status: 'published',
    nodes,
    edges,
    createdAt: at,
    updatedAt: at,
    createdBy: 'test',
  };
}

/** trigger → a → gate → b */
export const approvalPipeline = () =>
  definition(
    'approval-pipeline',
    [trigger, work('a'), gate('gate'), work('b')],
    [edge('trigger', 'a'), edge('a', 'gate'), edge('gate', 'b', 'approved')],
  );

/**
 * trigger → fork → (gate | side) → join(all) → after: a step that finishes
 * while a person decides. `required` is the gate's quorum.
 */
export const gateBesidePipeline = (required = 1) =>
  definition(
    'gate-beside-pipeline',
    [
      trigger,
      { id: 'fork', type: 'fork', position: pos, data: { type: 'fork', branchCount: 2 } },
      { ...gate('gate'), data: { ...gate('gate').data, requiredCount: required } } as PipelineNode,
      work('side'),
      { id: 'join', type: 'join', position: pos, data: { type: 'join', mode: 'all', mergeStrategy: 'deep-merge' } },
      work('after'),
    ],
    [
      edge('trigger', 'fork'),
      edge('fork', 'gate', 'branch-0'),
      edge('fork', 'side', 'branch-1'),
      edge('gate', 'join', 'approved', 'in-0'),
      edge('side', 'join', 'out', 'in-1'),
      edge('join', 'after'),
    ],
  );

/** trigger → a → flaky → b */
export const linearPipeline = () =>
  definition(
    'linear-pipeline',
    [trigger, work('a'), work('flaky'), work('b')],
    [edge('trigger', 'a'), edge('a', 'flaky'), edge('flaky', 'b')],
  );

/** trigger → fork → (left | right) → join(all) → after */
export const forkJoinPipeline = () =>
  definition(
    'fork-join-pipeline',
    [
      trigger,
      { id: 'fork', type: 'fork', position: pos, data: { type: 'fork', branchCount: 2 } },
      work('left'),
      work('right'),
      { id: 'join', type: 'join', position: pos, data: { type: 'join', mode: 'all', mergeStrategy: 'deep-merge' } },
      work('after'),
    ],
    [
      edge('trigger', 'fork'),
      edge('fork', 'left', 'branch-0'),
      edge('fork', 'right', 'branch-1'),
      edge('left', 'join', 'out', 'in-0'),
      edge('right', 'join', 'out', 'in-1'),
      edge('join', 'after'),
    ],
  );

/**
 * A `test:work` handler that counts calls per step. `behaviour[stepId]` may
 * return a custom outcome for a given call number.
 */
export function workHandler(
  behaviour: Record<string, (call: number, signal: AbortSignal) => Promise<unknown> | unknown> = {},
) {
  const calls: Record<string, number> = {};
  const handler: StepHandler = {
    kind: 'test:work',
    async execute(node, _context, helpers) {
      const n = (calls[node.id] = (calls[node.id] ?? 0) + 1);
      const custom = behaviour[node.id];
      if (custom) {
        const out = await custom(n, helpers.abortSignal);
        if (out) return out as Awaited<ReturnType<StepHandler['execute']>>;
      }
      return { status: 'completed', output: { [node.id]: { call: n } } };
    },
  };
  return { calls, handlers: new Map([['test:work', handler]]) };
}

/** Poll the store until `pred(record)` holds. */
export async function waitFor(
  store: RunStore,
  runId: string,
  pred: (r: DurableRunRecord) => boolean,
  timeoutMs = 5000,
): Promise<DurableRunRecord> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const r = await store.get(runId);
    if (r && pred(r)) return r;
    if (Date.now() > deadline)
      throw new Error(`timed out waiting on ${runId}: ${r ? `${r.status} ${JSON.stringify(r.steps)}` : 'missing'}`);
    await new Promise((res) => setTimeout(res, 10));
  }
}

export const settled = (r: DurableRunRecord) => !['pending', 'running', 'awaiting_approval'].includes(r.status);
