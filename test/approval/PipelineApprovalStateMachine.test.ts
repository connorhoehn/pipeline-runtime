// test/approval/PipelineApprovalStateMachine.test.ts

import { PipelineApprovalStateMachine } from '../../src/approval/PipelineApprovalStateMachine';
import type {
  PipelineApprovalRequest,
  PipelineApprovalDecision,
} from '../../src/types/pipeline-execution';

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

function makeRequest(
  overrides: Partial<PipelineApprovalRequest> = {},
): PipelineApprovalRequest {
  return {
    runId: 'run-1',
    stepId: 'step-approval',
    requestedAt: new Date(1_000_000).toISOString(),
    approverIds: ['user-alice'],
    ...overrides,
  };
}

function makeDecision(
  overrides: Partial<PipelineApprovalDecision> = {},
): PipelineApprovalDecision {
  return {
    runId: 'run-1',
    stepId: 'step-approval',
    decision: 'approve',
    decidedAt: new Date(2_000_000).toISOString(),
    ...overrides,
  };
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

describe('PipelineApprovalStateMachine', () => {
  let sm: PipelineApprovalStateMachine;

  beforeEach(() => {
    sm = new PipelineApprovalStateMachine();
  });

  // 1. requestApproval — stores pending approval
  it('stores a pending approval after requestApproval', () => {
    const req = makeRequest();
    sm.requestApproval(req);
    expect(sm.isApprovalPending(req.runId, req.stepId)).toBe(true);
  });

  // 2. requestApproval — throws if duplicate (same runId+stepId)
  it('throws when requesting a duplicate approval for the same run+step', () => {
    const req = makeRequest();
    sm.requestApproval(req);
    expect(() => sm.requestApproval(req)).toThrow(
      /Approval already pending for run "run-1" step "step-approval"/,
    );
  });

  // 3. isApprovalPending — true after request, false after decision
  it('isApprovalPending is true after request and false after decision', () => {
    const req = makeRequest();
    sm.requestApproval(req);
    expect(sm.isApprovalPending(req.runId, req.stepId)).toBe(true);

    sm.recordDecision(makeDecision());
    expect(sm.isApprovalPending(req.runId, req.stepId)).toBe(false);
  });

  // 4. getPendingApprovals — returns all pending for a run
  it('getPendingApprovals returns all pending approvals for a run', () => {
    sm.requestApproval(makeRequest({ stepId: 'step-a' }));
    sm.requestApproval(makeRequest({ stepId: 'step-b' }));

    const pending = sm.getPendingApprovals('run-1');
    expect(pending).toHaveLength(2);
    expect(pending.map((p) => p.stepId).sort()).toEqual(['step-a', 'step-b']);
  });

  // 5. recordDecision 'approve' → returns 'running', clears pending
  it("recordDecision 'approve' returns 'running' and clears the pending approval", () => {
    sm.requestApproval(makeRequest());
    const result = sm.recordDecision(makeDecision({ decision: 'approve' }));
    expect(result).toBe('running');
    expect(sm.isApprovalPending('run-1', 'step-approval')).toBe(false);
  });

  // 6. recordDecision 'reject' → returns 'failed', clears pending
  it("recordDecision 'reject' returns 'failed' and clears the pending approval", () => {
    sm.requestApproval(makeRequest());
    const result = sm.recordDecision(makeDecision({ decision: 'reject' }));
    expect(result).toBe('failed');
    expect(sm.isApprovalPending('run-1', 'step-approval')).toBe(false);
  });

  // 7. recordDecision — throws if no pending approval
  it('recordDecision throws when no pending approval exists', () => {
    expect(() => sm.recordDecision(makeDecision())).toThrow(
      /No pending approval found for run "run-1" step "step-approval"/,
    );
  });

  // 8. checkTimeouts — returns expired requests (mock nowMs)
  it('checkTimeouts returns requests whose timeout has elapsed', () => {
    // requestedAt epoch = 1_000_000ms; timeoutMs = 5_000 → expiresAt = 1_005_000ms
    sm.requestApproval(
      makeRequest({
        requestedAt: new Date(1_000_000).toISOString(),
        timeoutMs: 5_000,
      }),
    );

    // nowMs > expiresAt → should be expired
    const expired = sm.checkTimeouts(1_010_000);
    expect(expired).toHaveLength(1);
    expect(expired[0].stepId).toBe('step-approval');
  });

  // 9. checkTimeouts — does NOT return non-expired requests
  it('checkTimeouts does not return requests that have not yet timed out', () => {
    sm.requestApproval(
      makeRequest({
        requestedAt: new Date(1_000_000).toISOString(),
        timeoutMs: 60_000,
      }),
    );

    // nowMs < expiresAt
    const expired = sm.checkTimeouts(1_010_000);
    expect(expired).toHaveLength(0);
  });

  // 10. checkTimeouts — clears expired approvals from pending map
  it('checkTimeouts removes expired approvals from the pending map', () => {
    sm.requestApproval(
      makeRequest({
        requestedAt: new Date(1_000_000).toISOString(),
        timeoutMs: 5_000,
      }),
    );

    sm.checkTimeouts(1_010_000);
    expect(sm.isApprovalPending('run-1', 'step-approval')).toBe(false);
  });

  // 11. cancelRun — returns and removes all pending for run
  it('cancelRun returns and removes all pending approvals for the run', () => {
    sm.requestApproval(makeRequest({ stepId: 'step-a' }));
    sm.requestApproval(makeRequest({ stepId: 'step-b' }));

    const cancelled = sm.cancelRun('run-1');
    expect(cancelled).toHaveLength(2);
    expect(sm.getPendingApprovals('run-1')).toHaveLength(0);
  });

  // 12. cancelRun — no-op for unknown runId
  it('cancelRun is a no-op and returns an empty array for an unknown run', () => {
    const result = sm.cancelRun('no-such-run');
    expect(result).toEqual([]);
  });

  // 13. Multiple runs independent — decisions on run A don't affect run B
  it('decisions on one run do not affect pending approvals on another run', () => {
    sm.requestApproval(makeRequest({ runId: 'run-A', stepId: 'step-1' }));
    sm.requestApproval(makeRequest({ runId: 'run-B', stepId: 'step-1' }));

    // Approve run-A's step
    sm.recordDecision(
      makeDecision({ runId: 'run-A', stepId: 'step-1', decision: 'approve' }),
    );

    // run-B should still have its approval pending
    expect(sm.isApprovalPending('run-A', 'step-1')).toBe(false);
    expect(sm.isApprovalPending('run-B', 'step-1')).toBe(true);
    expect(sm.getPendingApprovals('run-B')).toHaveLength(1);
  });

  // 14. getPendingApprovals excludes internal expiresAt field
  it('getPendingApprovals does not expose the internal expiresAt field', () => {
    sm.requestApproval(
      makeRequest({
        requestedAt: new Date(1_000_000).toISOString(),
        timeoutMs: 30_000,
      }),
    );
    const [req] = sm.getPendingApprovals('run-1');
    expect(req).not.toHaveProperty('expiresAt');
  });

  // 15. checkTimeouts does not expire requests with no timeoutMs
  it('checkTimeouts never expires requests that have no timeoutMs set', () => {
    // No timeoutMs on the request
    sm.requestApproval(makeRequest());
    const expired = sm.checkTimeouts(Number.MAX_SAFE_INTEGER);
    expect(expired).toHaveLength(0);
    expect(sm.isApprovalPending('run-1', 'step-approval')).toBe(true);
  });
});
