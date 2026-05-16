// E2e contract test: real pipeline-worker runtime ↔ HTTPPipelineBridge.
//
// Spins a real PipelineModule (in-memory cluster, no TCP/Raft) via
// @connorhoehn/pipeline-worker's `start()`, then exercises the full
// HTTP wire through HTTPPipelineBridge. This validates the request/response
// shape end-to-end without mocks on either side.
//
// The bootstrap takes up to a few seconds, hence the generous timeout.

import { start } from '@connorhoehn/pipeline-worker';
import { HTTPPipelineBridge } from '../src/http-bridge';
import type { BridgeRequestEndEvent } from '../src/http-bridge';

// 30 s — real Cluster + PipelineModule startup dominates
const TEST_TIMEOUT = 30_000;

describe('e2e contract: pipeline-worker ↔ HTTPPipelineBridge', () => {
  it(
    'trigger creates a run; getRun returns a snapshot with the same runId',
    async () => {
      const handle = await start({ port: 0, env: {} });
      const workerUrl = `http://127.0.0.1:${handle.port}`;

      try {
        const endEvents: BridgeRequestEndEvent[] = [];
        const client = new HTTPPipelineBridge({
          workerBaseUrl: workerUrl,
          onRequestEnd: (e) => endEvents.push(e),
        });

        const minimalDefinition = {
          id: 'e2e-test-pipeline',
          name: 'E2E Contract Test Pipeline',
          version: 1,
          status: 'published' as const,
          nodes: [],
          edges: [],
          createdAt: new Date().toISOString(),
          updatedAt: new Date().toISOString(),
          createdBy: 'test-user',
        };

        const triggered = await client.trigger({
          pipelineId: 'e2e-test-pipeline',
          definition: minimalDefinition,
          triggeredBy: { userId: 'test-user' },
        });

        expect(triggered).toHaveProperty('runId');
        expect(typeof triggered.runId).toBe('string');
        expect(triggered.runId.length).toBeGreaterThan(0);

        const snapshot = await client.getRun(triggered.runId);
        expect(snapshot).not.toBeNull();
        expect(snapshot!.runId).toBe(triggered.runId);

        // Both RPCs should have landed 200s on the wire
        expect(endEvents).toHaveLength(2);
        expect(endEvents[0]?.status).toBe(200);
        expect(endEvents[1]?.status).toBe(200);
      } finally {
        await handle.close();
      }
    },
    TEST_TIMEOUT,
  );

  it(
    'getRun returns null for an unknown runId',
    async () => {
      const handle = await start({ port: 0, env: {} });
      const workerUrl = `http://127.0.0.1:${handle.port}`;

      try {
        const client = new HTTPPipelineBridge({ workerBaseUrl: workerUrl });
        const snapshot = await client.getRun('run-does-not-exist');
        expect(snapshot).toBeNull();
      } finally {
        await handle.close();
      }
    },
    TEST_TIMEOUT,
  );
});
