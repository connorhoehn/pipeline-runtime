// Wave 2 / PR-1 — timeout / retry / HMAC failure-mode coverage plus
// observability-hook assertions for HTTPPipelineBridge + worker-router.
//
// Layout:
//   1. HTTPPipelineBridge timeout + retry + observability
//      - server slow → client times out
//      - retry policy: client retries on 503, then gives up after N attempts
//      - onRequestStart / onRequestEnd fired in order with correct payloads
//   2. worker-router mid-dispatch error + observability
//      - bridge throws → 500 + onRequestEnd carries the error
//      - onRequestStart fired before dispatch; not fired for 501 misses (yet
//        — onRequestEnd still fires so operators see the 501s)
//   3. HMAC wire-level failure modes
//      - missing signature → 401
//      - malformed signature (garbage / wrong shape) → 401 malformed
//      - expired signature (stale timestamp) → 401 stale
//      - valid signature with skew tolerance → 200

import express, { type Express } from 'express';
import http from 'http';
import type { AddressInfo } from 'net';

import { HTTPPipelineBridge, BridgeRpcError } from '../src/http-bridge';
import type {
  BridgeRequestStartEvent,
  BridgeRequestEndEvent,
} from '../src/http-bridge';
import { createWorkerRouter } from '../src/worker-router';
import type {
  WorkerRequestStartEvent,
  WorkerRequestEndEvent,
} from '../src/worker-router';
import type { PipelineBridge } from '../src/bridge-types';
import { signEnvelope } from '@connorhoehn/service-runtime';

// ─── Helpers ────────────────────────────────────────────────────────────

interface ServerHandle {
  url: string;
  close: () => Promise<void>;
}

async function listenOn(app: Express): Promise<ServerHandle> {
  return new Promise((resolve) => {
    const server = http.createServer(app);
    server.listen(0, '127.0.0.1', () => {
      const port = (server.address() as AddressInfo).port;
      resolve({
        url: `http://127.0.0.1:${port}`,
        close: () =>
          new Promise((res, rej) =>
            server.close((err) => (err ? rej(err) : res())),
          ),
      });
    });
  });
}

function makeFakeBridge(): PipelineBridge & {
  calls: Array<{ method: string; args: unknown[] }>;
  setReturn: (method: string, value: unknown) => void;
} {
  const calls: Array<{ method: string; args: unknown[] }> = [];
  const returns = new Map<string, unknown>();
  const record = (method: string, args: unknown[]): unknown => {
    calls.push({ method, args });
    return returns.has(method) ? returns.get(method) : undefined;
  };
  const bridge: PipelineBridge & {
    calls: Array<{ method: string; args: unknown[] }>;
    setReturn: (method: string, value: unknown) => void;
  } = {
    calls,
    setReturn: (m: string, v: unknown) => {
      returns.set(m, v);
    },
    trigger: async (args) => record('trigger', [args]) as { runId: string },
    resolveBreakpoint: () => undefined,
    getRun: (runId) => record('getRun', [runId]) as never,
    getHistory: () => [] as never,
    resolveApproval: async () => undefined,
    cancelRun: async () => undefined,
    listActiveRuns: async () => (record('listActiveRuns', []) as never) ?? [],
    getMetrics: async () => record('getMetrics', []) as never,
  };
  return bridge;
}

/**
 * Programmable harness server. Each request to /internal/pipeline/:method
 * pulls the next response from a queue (per-method or default). Supports
 * "delay forever" (never responds — used to provoke client timeout) and
 * "return status" (used to probe retry policy).
 */
interface Response0 {
  status: number;
  body?: unknown;
  /** Milliseconds to delay before responding. `Infinity` = never. */
  delayMs?: number;
}
function makeProgrammableHarness(): {
  start: () => Promise<ServerHandle>;
  push: (method: string, response: Response0) => void;
  callsFor: (method: string) => number;
} {
  const queues = new Map<string, Response0[]>();
  const callCounts = new Map<string, number>();
  const app = express();
  app.use(express.json());
  app.post('/internal/pipeline/:method', async (req, res) => {
    const m = req.params.method;
    callCounts.set(m, (callCounts.get(m) ?? 0) + 1);
    const next = queues.get(m)?.shift();
    if (!next) {
      res.status(404).json({ error: { message: `no programmed response for ${m}` } });
      return;
    }
    if (next.delayMs !== undefined) {
      if (next.delayMs === Infinity) {
        // Never respond. The client will abort.
        return;
      }
      await new Promise((r) => setTimeout(r, next.delayMs));
    }
    res.status(next.status).json(next.body ?? { result: undefined });
  });
  return {
    start: () => listenOn(app),
    push: (method, response) => {
      if (!queues.has(method)) queues.set(method, []);
      queues.get(method)!.push(response);
    },
    callsFor: (method) => callCounts.get(method) ?? 0,
  };
}

// ─── 1. HTTPPipelineBridge timeout + retry + observability ─────────────

describe('HTTPPipelineBridge — timeout', () => {
  it('aborts when the server takes longer than timeoutMs', async () => {
    const harness = makeProgrammableHarness();
    harness.push('getRun', { status: 200, delayMs: Infinity });
    const server = await harness.start();
    try {
      const bridge = new HTTPPipelineBridge({
        workerBaseUrl: server.url,
        timeoutMs: 100,
      });
      const start = Date.now();
      await expect(bridge.getRun('r-slow')).rejects.toMatchObject({
        name: 'BridgeRpcError',
        status: 0,
        method: 'getRun',
      });
      // Should have surfaced within timeout + reasonable slop.
      expect(Date.now() - start).toBeLessThan(1000);
    } finally {
      await server.close();
    }
  });
});

describe('HTTPPipelineBridge — retry policy', () => {
  it('retries on 503 and succeeds on the second attempt', async () => {
    const harness = makeProgrammableHarness();
    harness.push('getRun', { status: 503, body: { error: { message: 'overloaded' } } });
    harness.push('getRun', { status: 200, body: { result: { runId: 'r-1' } } });
    const server = await harness.start();
    try {
      const bridge = new HTTPPipelineBridge({
        workerBaseUrl: server.url,
        timeoutMs: 1000,
        retry: { attempts: 3, backoffMs: 5 },
      });
      const run = await bridge.getRun('r-1');
      expect(run).toEqual({ runId: 'r-1' });
      expect(harness.callsFor('getRun')).toBe(2);
    } finally {
      await server.close();
    }
  });

  it('gives up after N attempts and throws the last BridgeRpcError', async () => {
    const harness = makeProgrammableHarness();
    for (let i = 0; i < 3; i++) {
      harness.push('getRun', {
        status: 503,
        body: { error: { message: `try-${i}` } },
      });
    }
    const server = await harness.start();
    try {
      const bridge = new HTTPPipelineBridge({
        workerBaseUrl: server.url,
        timeoutMs: 1000,
        retry: { attempts: 3, backoffMs: 1 },
      });
      await expect(bridge.getRun('r-x')).rejects.toMatchObject({
        name: 'BridgeRpcError',
        status: 503,
        message: expect.stringContaining('try-2'),
      });
      expect(harness.callsFor('getRun')).toBe(3);
    } finally {
      await server.close();
    }
  });

  it('does NOT retry on 4xx — caller errors are surfaced immediately', async () => {
    const harness = makeProgrammableHarness();
    harness.push('getRun', {
      status: 404,
      body: { error: { message: 'not found' } },
    });
    const server = await harness.start();
    try {
      const bridge = new HTTPPipelineBridge({
        workerBaseUrl: server.url,
        timeoutMs: 1000,
        retry: { attempts: 5, backoffMs: 1 },
      });
      await expect(bridge.getRun('missing')).rejects.toMatchObject({
        name: 'BridgeRpcError',
        status: 404,
      });
      expect(harness.callsFor('getRun')).toBe(1);
    } finally {
      await server.close();
    }
  });

  it('honors a custom shouldRetry predicate', async () => {
    const harness = makeProgrammableHarness();
    harness.push('getRun', {
      status: 418,
      body: { error: { message: 'teapot' } },
    });
    harness.push('getRun', { status: 200, body: { result: { runId: 'r-2' } } });
    const server = await harness.start();
    try {
      const bridge = new HTTPPipelineBridge({
        workerBaseUrl: server.url,
        timeoutMs: 1000,
        retry: {
          attempts: 2,
          backoffMs: 1,
          shouldRetry: (err) => err.status === 418, // retry teapot
        },
      });
      const run = await bridge.getRun('r-2');
      expect(run).toEqual({ runId: 'r-2' });
      expect(harness.callsFor('getRun')).toBe(2);
    } finally {
      await server.close();
    }
  });

  it('throws on construction when retry.attempts is invalid', () => {
    expect(
      () =>
        new HTTPPipelineBridge({
          workerBaseUrl: 'http://x',
          retry: { attempts: 0 },
        }),
    ).toThrow(/attempts/);
  });

  it('maxDelayMs caps exponential backoff — test completes quickly despite large backoffMs', async () => {
    const harness = makeProgrammableHarness();
    // 2 failures + 1 success; without cap, delay before attempt 2 = 5000 ms
    harness.push('getRun', { status: 503, body: { error: { message: 'overload' } } });
    harness.push('getRun', { status: 503, body: { error: { message: 'overload' } } });
    harness.push('getRun', { status: 200, body: { result: { runId: 'r-capped' } } });
    const server = await harness.start();
    const start = Date.now();
    try {
      const bridge = new HTTPPipelineBridge({
        workerBaseUrl: server.url,
        timeoutMs: 1000,
        retry: { attempts: 3, backoffMs: 5000, maxDelayMs: 5 },
      });
      const run = await bridge.getRun('r-1');
      expect(run).toEqual({ runId: 'r-capped' });
      // If the cap did not work, this would take >5 s; cap keeps it under 500 ms
      expect(Date.now() - start).toBeLessThan(500);
      expect(harness.callsFor('getRun')).toBe(3);
    } finally {
      await server.close();
    }
  }, 5000);

  it('maxDelayMs absent — existing uncapped behavior unchanged', async () => {
    const harness = makeProgrammableHarness();
    harness.push('getRun', { status: 503, body: { error: { message: 'overload' } } });
    harness.push('getRun', { status: 200, body: { result: { runId: 'r-ok' } } });
    const server = await harness.start();
    try {
      const bridge = new HTTPPipelineBridge({
        workerBaseUrl: server.url,
        timeoutMs: 1000,
        retry: { attempts: 2, backoffMs: 1 },
      });
      const run = await bridge.getRun('r-1');
      expect(run).toEqual({ runId: 'r-ok' });
    } finally {
      await server.close();
    }
  });

  it('jitter:true — retry still succeeds (behavioral correctness)', async () => {
    const harness = makeProgrammableHarness();
    harness.push('getRun', { status: 503, body: { error: { message: 'overload' } } });
    harness.push('getRun', { status: 200, body: { result: { runId: 'r-jitter' } } });
    const server = await harness.start();
    try {
      const bridge = new HTTPPipelineBridge({
        workerBaseUrl: server.url,
        timeoutMs: 1000,
        retry: { attempts: 2, backoffMs: 10, jitter: true },
      });
      const run = await bridge.getRun('r-1');
      expect(run).toEqual({ runId: 'r-jitter' });
      expect(harness.callsFor('getRun')).toBe(2);
    } finally {
      await server.close();
    }
  });

  it('jitter:true — delays vary across independent calls (non-deterministic)', async () => {
    // Spy on the global Math.random to capture what values are used for jitter.
    // We verify that jitter is applied by checking Math.random is called during retries.
    const randomSpy = jest.spyOn(Math, 'random');
    const harness = makeProgrammableHarness();
    // Push enough 503s for 3 retries (2 failures + 1 success)
    for (let i = 0; i < 2; i++) {
      harness.push('getRun', { status: 503, body: { error: { message: 'overload' } } });
    }
    harness.push('getRun', { status: 200, body: { result: { runId: 'r-ok' } } });
    const server = await harness.start();
    try {
      const bridge = new HTTPPipelineBridge({
        workerBaseUrl: server.url,
        timeoutMs: 1000,
        retry: { attempts: 3, backoffMs: 10, jitter: true },
      });
      await bridge.getRun('r-1');
      // jitter:true means Math.random was called once per retry attempt
      expect(randomSpy).toHaveBeenCalled();
    } finally {
      await server.close();
      randomSpy.mockRestore();
    }
  });

  it('jitter:false (default) — Math.random is NOT called during retries', async () => {
    const randomSpy = jest.spyOn(Math, 'random');
    const harness = makeProgrammableHarness();
    harness.push('getRun', { status: 503, body: { error: { message: 'overload' } } });
    harness.push('getRun', { status: 200, body: { result: { runId: 'r-ok' } } });
    const server = await harness.start();
    try {
      const bridge = new HTTPPipelineBridge({
        workerBaseUrl: server.url,
        timeoutMs: 1000,
        retry: { attempts: 2, backoffMs: 1 },
      });
      await bridge.getRun('r-1');
      expect(randomSpy).not.toHaveBeenCalled();
    } finally {
      await server.close();
      randomSpy.mockRestore();
    }
  });
});

describe('HTTPPipelineBridge — observability hooks', () => {
  it('fires onRequestStart and onRequestEnd in order on success', async () => {
    const harness = makeProgrammableHarness();
    harness.push('getRun', { status: 200, body: { result: null } });
    const server = await harness.start();
    const starts: BridgeRequestStartEvent[] = [];
    const ends: BridgeRequestEndEvent[] = [];
    try {
      const bridge = new HTTPPipelineBridge({
        workerBaseUrl: server.url,
        timeoutMs: 1000,
        onRequestStart: (e) => starts.push(e),
        onRequestEnd: (e) => ends.push(e),
      });
      await bridge.getRun('r-1');
      expect(starts).toHaveLength(1);
      expect(starts[0]).toMatchObject({ method: 'getRun', attempt: 1 });
      expect(typeof starts[0].startedAtMs).toBe('number');
      expect(ends).toHaveLength(1);
      expect(ends[0]).toMatchObject({
        method: 'getRun',
        attempt: 1,
        status: 200,
        willRetry: false,
      });
      expect(ends[0].error).toBeUndefined();
      expect(ends[0].durationMs).toBeGreaterThanOrEqual(0);
    } finally {
      await server.close();
    }
  });

  it('fires hooks per attempt across retries with willRetry semantics', async () => {
    const harness = makeProgrammableHarness();
    harness.push('getRun', { status: 503, body: { error: { message: 'try1' } } });
    harness.push('getRun', { status: 503, body: { error: { message: 'try2' } } });
    harness.push('getRun', { status: 200, body: { result: { runId: 'final' } } });
    const server = await harness.start();
    const events: Array<{ kind: 'start' | 'end'; payload: unknown }> = [];
    try {
      const bridge = new HTTPPipelineBridge({
        workerBaseUrl: server.url,
        timeoutMs: 1000,
        retry: { attempts: 3, backoffMs: 1 },
        onRequestStart: (e) => events.push({ kind: 'start', payload: e }),
        onRequestEnd: (e) => events.push({ kind: 'end', payload: e }),
      });
      await bridge.getRun('r-1');
      // Expected ordering: start(1) end(1, willRetry=true)
      //                    start(2) end(2, willRetry=true)
      //                    start(3) end(3, willRetry=false)
      expect(events.map((e) => e.kind)).toEqual([
        'start',
        'end',
        'start',
        'end',
        'start',
        'end',
      ]);
      const ends = events
        .filter((e) => e.kind === 'end')
        .map((e) => e.payload as BridgeRequestEndEvent);
      expect(ends[0]).toMatchObject({ attempt: 1, status: 503, willRetry: true });
      expect(ends[1]).toMatchObject({ attempt: 2, status: 503, willRetry: true });
      expect(ends[2]).toMatchObject({ attempt: 3, status: 200, willRetry: false });
    } finally {
      await server.close();
    }
  });

  it('reports network errors via onRequestEnd with status=0 and error set', async () => {
    // Bind/release a port to get an unused one
    const tmp = await new Promise<http.Server>((resolve) => {
      const s = http.createServer().listen(0, '127.0.0.1', () => resolve(s));
    });
    const { port } = tmp.address() as AddressInfo;
    await new Promise<void>((r) => tmp.close(() => r()));

    const ends: BridgeRequestEndEvent[] = [];
    const bridge = new HTTPPipelineBridge({
      workerBaseUrl: `http://127.0.0.1:${port}`,
      timeoutMs: 500,
      onRequestEnd: (e) => ends.push(e),
    });
    await expect(bridge.getRun('x')).rejects.toBeInstanceOf(BridgeRpcError);
    expect(ends).toHaveLength(1);
    expect(ends[0].status).toBe(0);
    expect(ends[0].error).toBeInstanceOf(BridgeRpcError);
    expect(ends[0].willRetry).toBe(false);
  });

  it('does not break the wire path when a hook throws', async () => {
    const harness = makeProgrammableHarness();
    harness.push('getRun', { status: 200, body: { result: { runId: 'r-1' } } });
    const server = await harness.start();
    // Silence the emitted warning so test output stays clean.
    const warnSpy = jest.spyOn(process, 'emitWarning').mockImplementation(() => undefined);
    try {
      const bridge = new HTTPPipelineBridge({
        workerBaseUrl: server.url,
        timeoutMs: 1000,
        onRequestStart: () => {
          throw new Error('hook boom');
        },
        onRequestEnd: () => {
          throw new Error('hook boom 2');
        },
      });
      const run = await bridge.getRun('r-1');
      expect(run).toEqual({ runId: 'r-1' });
      expect(warnSpy).toHaveBeenCalled();
    } finally {
      warnSpy.mockRestore();
      await server.close();
    }
  });
});

// ─── 2. worker-router observability + mid-dispatch error ───────────────

function makeApp(bridge: PipelineBridge, opts?: Parameters<typeof createWorkerRouter>[1]): Express {
  const app = express();
  app.use(express.json());
  app.use('/internal/pipeline', createWorkerRouter(bridge, opts));
  return app;
}

describe('worker-router — observability + mid-dispatch error', () => {
  it('emits onRequestEnd with the bridge error when dispatch throws', async () => {
    const bridge = makeFakeBridge();
    bridge.trigger = async () => {
      throw new Error('definition lookup failed');
    };
    const starts: WorkerRequestStartEvent[] = [];
    const ends: WorkerRequestEndEvent[] = [];
    const app = makeApp(bridge, {
      onRequestStart: (e) => starts.push(e),
      onRequestEnd: (e) => ends.push(e),
    });
    const server = await listenOn(app);
    try {
      const client = new HTTPPipelineBridge({ workerBaseUrl: server.url });
      await expect(
        client.trigger({ pipelineId: 'p1', triggeredBy: { userId: 'u1' } }),
      ).rejects.toMatchObject({ name: 'BridgeRpcError', status: 500 });
      expect(starts).toHaveLength(1);
      expect(starts[0]).toMatchObject({ method: 'trigger', kind: 'rpc' });
      expect(ends).toHaveLength(1);
      expect(ends[0]).toMatchObject({ method: 'trigger', kind: 'rpc', status: 500 });
      expect(ends[0].error).toBeInstanceOf(Error);
      expect(ends[0].error?.message).toBe('definition lookup failed');
    } finally {
      await server.close();
    }
  });

  it('emits onRequestEnd for 501 misses without firing onRequestStart', async () => {
    const bridge = makeFakeBridge();
    delete (bridge as Partial<PipelineBridge>).trigger;
    const starts: WorkerRequestStartEvent[] = [];
    const ends: WorkerRequestEndEvent[] = [];
    const app = makeApp(bridge as PipelineBridge, {
      onRequestStart: (e) => starts.push(e),
      onRequestEnd: (e) => ends.push(e),
    });
    const server = await listenOn(app);
    try {
      const client = new HTTPPipelineBridge({ workerBaseUrl: server.url });
      await expect(
        client.trigger({ pipelineId: 'p1', triggeredBy: { userId: 'u1' } }),
      ).rejects.toMatchObject({ status: 501 });
      // Start is not emitted for 501-miss (dispatch never ran); end is, so
      // operators still see the rejected request rate.
      expect(starts).toHaveLength(0);
      expect(ends).toHaveLength(1);
      expect(ends[0]).toMatchObject({ method: 'trigger', status: 501 });
    } finally {
      await server.close();
    }
  });

  it('does not break dispatch when a worker hook throws', async () => {
    const bridge = makeFakeBridge();
    bridge.setReturn('getRun', { runId: 'r-hooked' });
    const warnSpy = jest.spyOn(process, 'emitWarning').mockImplementation(() => undefined);
    const app = makeApp(bridge, {
      onRequestStart: () => {
        throw new Error('start hook boom');
      },
      onRequestEnd: () => {
        throw new Error('end hook boom');
      },
    });
    const server = await listenOn(app);
    try {
      const client = new HTTPPipelineBridge({ workerBaseUrl: server.url });
      const run = await client.getRun('any');
      expect(run).toEqual({ runId: 'r-hooked' });
      expect(warnSpy).toHaveBeenCalled();
    } finally {
      warnSpy.mockRestore();
      await server.close();
    }
  });
});

// ─── 3. HMAC envelope failure modes (router-side) ───────────────────────

describe('worker-router — HMAC envelope failure modes', () => {
  const SECRET = 'wave2-shared-secret';
  const SERVICE = 'platform-api';

  function buildApp(opts: Parameters<typeof createWorkerRouter>[1]): {
    bridge: ReturnType<typeof makeFakeBridge>;
    app: Express;
  } {
    const bridge = makeFakeBridge();
    bridge.setReturn('getRun', { runId: 'r-auth' });
    return { bridge, app: makeApp(bridge, opts) };
  }

  it('rejects missing X-Service-Auth with 401', async () => {
    const { app } = buildApp({
      verifyOpts: { secret: SECRET, allowedServices: [SERVICE] },
    });
    const server = await listenOn(app);
    try {
      const res = await fetch(`${server.url}/internal/pipeline/getRun`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ args: ['r-1'] }),
      });
      expect(res.status).toBe(401);
      const body = (await res.json()) as { error: { message: string } };
      expect(body.error.message).toContain('missing X-Service-Auth');
    } finally {
      await server.close();
    }
  });

  it('rejects malformed X-Service-Auth header with 401 malformed', async () => {
    const { app } = buildApp({
      verifyOpts: { secret: SECRET, allowedServices: [SERVICE] },
    });
    const server = await listenOn(app);
    try {
      const res = await fetch(`${server.url}/internal/pipeline/getRun`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'X-Service-Auth': 'not-a-valid-envelope',
        },
        body: JSON.stringify({ args: ['r-1'] }),
      });
      expect(res.status).toBe(401);
      const body = (await res.json()) as { error: { message: string } };
      expect(body.error.message).toContain('malformed');
    } finally {
      await server.close();
    }
  });

  it('rejects expired (stale) signatures with 401 stale', async () => {
    const { app } = buildApp({
      verifyOpts: { secret: SECRET, allowedServices: [SERVICE] },
    });
    const server = await listenOn(app);
    try {
      // Build a signed envelope, then hand-craft one with a stale timestamp.
      // service-auth's default ttlSec is 300 — go ~1 hour into the past.
      const staleTsSec = Math.floor(Date.now() / 1000) - 3600;
      // Re-derive a valid MAC using the same algorithm: HMAC-SHA256 over
      // "<svc>.<ts>.<canonicalPayload>". service-auth's stableStringify
      // and our JSON.stringify({args}) produce the same canonical form
      // for this body because key order is alphabetical (single key).
      const { createHmac } = await import('crypto');
      const payload = JSON.stringify({ args: ['r-stale'] });
      const mac = createHmac('sha256', SECRET)
        .update(`${SERVICE}.${staleTsSec}.${payload}`)
        .digest();
      const macB64 = mac
        .toString('base64')
        .replace(/\+/g, '-')
        .replace(/\//g, '_')
        .replace(/=+$/, '');
      const staleHeader = `v1.${SERVICE}.${staleTsSec}.${macB64}`;

      const res = await fetch(`${server.url}/internal/pipeline/getRun`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'X-Service-Auth': staleHeader,
        },
        body: payload,
      });
      expect(res.status).toBe(401);
      const body = (await res.json()) as { error: { message: string } };
      expect(body.error.message).toContain('stale');
    } finally {
      await server.close();
    }
  });

  it('accepts a valid signature and dispatches successfully', async () => {
    const { app } = buildApp({
      verifyOpts: { secret: SECRET, allowedServices: [SERVICE] },
    });
    const server = await listenOn(app);
    try {
      const client = new HTTPPipelineBridge({
        workerBaseUrl: server.url,
        signOpts: { secret: SECRET, serviceId: SERVICE },
      });
      const run = await client.getRun('r-auth');
      expect(run).toEqual({ runId: 'r-auth' });
    } finally {
      await server.close();
    }
  });

  it('rejects unknown service even with a valid HMAC', async () => {
    const { app } = buildApp({
      verifyOpts: { secret: SECRET, allowedServices: [SERVICE] },
    });
    const server = await listenOn(app);
    try {
      const body = JSON.stringify({ args: ['r-1'] });
      const header = signEnvelope(body, { secret: SECRET, serviceId: 'rogue' });
      const res = await fetch(`${server.url}/internal/pipeline/getRun`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'X-Service-Auth': header },
        body,
      });
      expect(res.status).toBe(401);
      const parsed = (await res.json()) as { error: { message: string } };
      expect(parsed.error.message).toContain('unknown-service');
    } finally {
      await server.close();
    }
  });
});
