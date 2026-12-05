// A pipeline step whose work is a local job: register it with DurableRunner
// and a chain (solve → render → board) runs each heavy step through the
// queue's lanes, keys, gates and deadlines. The job is idempotent by run and
// step, so a run resumed after a crash re-attaches to its job if it is still
// running, or takes its result if it succeeded, instead of starting it again.

import type { PipelineNode } from 'distributed-core/applications/pipeline';
import type { DurableStepHandler, DurableStepOutcome } from '../durable/runner';
import type { LocalJobQueue } from './queue';
import type { LocalJobRecord, LocalJobSpec } from './types';

export const LOCAL_PROCESS_STEP = 'local:process';

export interface LocalProcessStepOptions {
  /** The step kind (`node.data.type`). Default `'local:process'`. */
  kind?: string;
  /**
   * The job for a node. Default: the node's data, which carries
   * `LocalJobSpec` fields (`lane`, `key`, `command`, `args`, `deadlineMs`, ...).
   */
  spec?: (node: PipelineNode, context: Record<string, unknown>) => LocalJobSpec;
  /** Live output of the job. */
  onOutput?: (stepId: string, stream: 'stdout' | 'stderr', chunk: string) => void;
}

const SPEC_FIELDS = [
  'lane',
  'key',
  'command',
  'args',
  'cwd',
  'env',
  'deadlineMs',
  'graceMs',
  'waitLimitMs',
  'retry',
  'label',
  'meta',
  'outputCapBytes',
] as const;

/** The node's data as a job spec. */
export function specFromNode(node: PipelineNode): LocalJobSpec {
  const data = (node.data ?? {}) as unknown as Record<string, unknown>;
  const spec: Record<string, unknown> = {};
  for (const f of SPEC_FIELDS) if (data[f] !== undefined) spec[f] = data[f];
  return spec as unknown as LocalJobSpec;
}

/** What a step's output carries from its job. */
export function jobStepOutput(job: LocalJobRecord) {
  return {
    jobId: job.id,
    state: job.state,
    attempt: job.attempt,
    exitCode: job.exitCode ?? null,
    signal: job.signal ?? null,
    durationMs: job.durationMs ?? null,
    peakRssBytes: job.peakRssBytes ?? null,
    stdoutTail: job.output?.stdoutTail ?? '',
    stderrTail: job.output?.stderrTail ?? '',
  };
}

export function localProcessStepHandler(queue: LocalJobQueue, opts: LocalProcessStepOptions = {}): DurableStepHandler {
  const kind = opts.kind ?? LOCAL_PROCESS_STEP;
  return {
    kind,
    async execute(node, context, helpers): Promise<DurableStepOutcome> {
      const base = opts.spec ? opts.spec(node, context) : specFromNode(node);
      const spec: LocalJobSpec = {
        ...base,
        idempotencyKey: base.idempotencyKey ?? `${helpers.runId}:${helpers.stepId}`,
        meta: { ...(base.meta ?? {}), runId: helpers.runId, stepId: helpers.stepId },
      };
      const submitted = queue.submit(spec);
      const job = await queue.wait(submitted.id, {
        signal: helpers.abortSignal,
        ...(opts.onOutput ? { onOutput: (s, c) => opts.onOutput!(helpers.stepId, s, c) } : {}),
      });
      const output = jobStepOutput(job);
      if (job.state === 'succeeded') return { status: 'completed', output };
      if (job.state === 'cancelled' && helpers.isCancelled()) return { status: 'cancelled' };
      return {
        status: 'failed',
        error: job.error ?? `${spec.command} ended ${job.state}${job.exitCode != null ? ` (exit ${job.exitCode})` : ''}`,
        code: `local-job:${job.state}`,
        meta: output,
      };
    },
  };
}
