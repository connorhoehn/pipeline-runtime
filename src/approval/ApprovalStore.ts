// pipeline-runtime/src/approval/ApprovalStore.ts
//
// Persistence contract for pipeline approval requests.
// Implement for DDB/Redis-backed storage; use InMemoryApprovalStore for tests
// and local dev.

import type { PipelineApprovalRequest } from '../types/pipeline-execution';

/**
 * Persistence contract for approval requests.
 * Implement for DDB/Redis-backed storage.
 */
export interface ApprovalStore {
  /** Persist a new (or updated) approval request. */
  save(request: PipelineApprovalRequest): Promise<void>;

  /** Retrieve a specific pending approval, or null if not found. */
  find(runId: string, stepId: string): Promise<PipelineApprovalRequest | null>;

  /** List all pending approval requests for a run. */
  listPending(runId: string): Promise<PipelineApprovalRequest[]>;

  /** Remove a specific approval request (after decision or cancellation). */
  delete(runId: string, stepId: string): Promise<void>;
}

/**
 * In-memory implementation of ApprovalStore — for tests and local dev.
 * Not safe for multi-process or multi-node use.
 */
export class InMemoryApprovalStore implements ApprovalStore {
  private readonly store = new Map<string, PipelineApprovalRequest>();

  private key(runId: string, stepId: string): string {
    return `${runId}:${stepId}`;
  }

  async save(request: PipelineApprovalRequest): Promise<void> {
    this.store.set(this.key(request.runId, request.stepId), { ...request });
  }

  async find(
    runId: string,
    stepId: string,
  ): Promise<PipelineApprovalRequest | null> {
    return this.store.get(this.key(runId, stepId)) ?? null;
  }

  async listPending(runId: string): Promise<PipelineApprovalRequest[]> {
    const results: PipelineApprovalRequest[] = [];
    for (const request of this.store.values()) {
      if (request.runId === runId) {
        results.push({ ...request });
      }
    }
    return results;
  }

  async delete(runId: string, stepId: string): Promise<void> {
    this.store.delete(this.key(runId, stepId));
  }
}
