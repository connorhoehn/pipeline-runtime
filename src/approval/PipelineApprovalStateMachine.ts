// pipeline-runtime/src/approval/PipelineApprovalStateMachine.ts
//
// In-process approval lifecycle manager for pipeline runs that pause at
// approval nodes.
//
// State transitions:
//   running → awaiting_approval  (via requestApproval)
//   awaiting_approval → running  (via recordDecision 'approve')
//   awaiting_approval → failed   (via recordDecision 'reject')
//   awaiting_approval → failed   (via checkTimeouts when expired)
//
// This class is intentionally in-process with no persistence.
// Callers are responsible for persisting state changes (e.g. via ApprovalStore).

import type {
  PipelineApprovalRequest,
  PipelineApprovalDecision,
} from '../types/pipeline-execution';

type StoredRequest = PipelineApprovalRequest & { expiresAt?: number };

function makeKey(runId: string, stepId: string): string {
  return `${runId}:${stepId}`;
}

/**
 * Manages approval lifecycle for pipeline runs that pause at approval nodes.
 *
 * State transitions:
 *   running → awaiting_approval  (via requestApproval)
 *   awaiting_approval → running  (via recordDecision 'approve')
 *   awaiting_approval → failed   (via recordDecision 'reject')
 *   awaiting_approval → failed   (via checkTimeouts when expired)
 */
export class PipelineApprovalStateMachine {
  /** Pending approvals keyed by `${runId}:${stepId}`. */
  private readonly pending = new Map<string, StoredRequest>();

  /**
   * Register a new approval request.
   * Throws if one already exists for the same run+step.
   */
  requestApproval(request: PipelineApprovalRequest): void {
    const key = makeKey(request.runId, request.stepId);
    if (this.pending.has(key)) {
      throw new Error(
        `Approval already pending for run "${request.runId}" step "${request.stepId}"`,
      );
    }
    const stored: StoredRequest = { ...request };
    if (request.timeoutMs != null) {
      const requestedAtMs = new Date(request.requestedAt).getTime();
      stored.expiresAt = requestedAtMs + request.timeoutMs;
    }
    this.pending.set(key, stored);
  }

  /**
   * Record an approval decision.
   * Returns the new run status: `'running'` for approve, `'failed'` for reject.
   * Throws if no pending approval is found for the given run+step.
   */
  recordDecision(decision: PipelineApprovalDecision): 'running' | 'failed' {
    const key = makeKey(decision.runId, decision.stepId);
    if (!this.pending.has(key)) {
      throw new Error(
        `No pending approval found for run "${decision.runId}" step "${decision.stepId}"`,
      );
    }
    this.pending.delete(key);
    return decision.decision === 'approve' ? 'running' : 'failed';
  }

  /**
   * Returns all pending approval requests for a given run.
   */
  getPendingApprovals(runId: string): PipelineApprovalRequest[] {
    const results: PipelineApprovalRequest[] = [];
    for (const stored of this.pending.values()) {
      if (stored.runId === runId) {
        // Return the public shape without the internal expiresAt field.
        const { expiresAt: _expiresAt, ...request } = stored;
        results.push(request);
      }
    }
    return results;
  }

  /**
   * Returns true if there is a pending approval for the given run+step.
   */
  isApprovalPending(runId: string, stepId: string): boolean {
    return this.pending.has(makeKey(runId, stepId));
  }

  /**
   * Sweep for timed-out approvals. Returns the list of expired requests
   * (caller should mark those runs as failed and persist the change).
   *
   * Removes expired approvals from the internal pending map.
   * Call periodically (e.g. every 30 s).
   *
   * @param nowMs - Current epoch milliseconds; defaults to Date.now().
   */
  checkTimeouts(nowMs: number = Date.now()): PipelineApprovalRequest[] {
    const expired: PipelineApprovalRequest[] = [];
    for (const [key, stored] of this.pending) {
      if (stored.expiresAt != null && nowMs >= stored.expiresAt) {
        const { expiresAt: _expiresAt, ...request } = stored;
        expired.push(request);
        this.pending.delete(key);
      }
    }
    return expired;
  }

  /**
   * Cancel all pending approvals for a run (e.g. on run cancellation).
   * Returns the cancelled requests. No-op for unknown run IDs.
   */
  cancelRun(runId: string): PipelineApprovalRequest[] {
    const cancelled: PipelineApprovalRequest[] = [];
    for (const [key, stored] of this.pending) {
      if (stored.runId === runId) {
        const { expiresAt: _expiresAt, ...request } = stored;
        cancelled.push(request);
        this.pending.delete(key);
      }
    }
    return cancelled;
  }
}
