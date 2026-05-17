// Phase M4.2a — round-trip integration tests for the worker-router.
//
// Two layers:
//   1. Direct supertest against the router with a fake bridge — proves
//      the wire format on the server side.
//   2. End-to-end HTTPPipelineBridge → Express server → worker-router
//      → fake bridge → response → client. Proves the FULL bridge wire
//      works for every routed method.

import express, { type Express } from 'express';
import http from 'http';
import type { AddressInfo } from 'net';

import { createWorkerRouter } from '../src/worker-router';
import { HTTPPipelineBridge } from '../src/http-bridge';
import type { PipelineBridge } from '../src/bridge-types';
import { signEnvelope } from '@connorhoehn/service-runtime';

// Tiny supertest-shaped helper so the existing `request(app).post(...)` calls
// below stay readable. Spins up the express app on an ephemeral port for the
// duration of a single request — fine for unit-test latency.
async function send(
  app: Express,
  path: string,
  body: unknown,
  headers: Record<string, string> = {},
): Promise<{ status: number; body: any }> {
  const { url, close } = await listenOn(app);
  try {
    const res = await fetch(`${url}${path}`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', ...headers },
      body: JSON.stringify(body),
    });
    let parsed: any = {};
    const text = await res.text();
    if (text) {
      try {
        parsed = JSON.parse(text);
      } catch {
        parsed = text;
      }
    }
    return { status: res.status, body: parsed };
  } finally {
    await close();
  }
}
const request = (app: Express) => ({
  post: (path: string) => ({
    send: (body: unknown) => send(app, path, body),
    set: (header: string, value: string) => ({
      send: (body: unknown) => send(app, path, body, { [header]: value }),
    }),
  }),
});

// ─── Fake bridge ──────────────────────────────────────────────────────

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

  const inspector = {
    paginatePending: async (opts: unknown) => record('inspector.paginatePending', [opts]),
    peekPending: async (opts: unknown) => record('inspector.peekPending', [opts]),
    listInflight: async (opts: unknown) => record('inspector.listInflight', [opts]),
    findStuckLeases: async (opts: unknown) => record('inspector.findStuckLeases', [opts]),
    summarizeQueue: async (opts: unknown) => record('inspector.summarizeQueue', [opts]),
    aggregateFailures: async (opts: unknown) => record('inspector.aggregateFailures', [opts]),
  };

  const bridge: PipelineBridge & {
    calls: Array<{ method: string; args: unknown[] }>;
    setReturn: (method: string, value: unknown) => void;
  } = {
    calls,
    setReturn: (m, v) => returns.set(m, v),
    trigger: async (args) => record('trigger', [args]) as { runId: string },
    resolveBreakpoint: (runId, stepId, action) => {
      record('resolveBreakpoint', [runId, stepId, action]);
    },
    resumeFromStep: async (runId, fromNodeId, opts) =>
      record('resumeFromStep', [runId, fromNodeId, opts]),
    patchPausedContext: async (runId, stepId, patch, appliedBy) =>
      record('patchPausedContext', [runId, stepId, patch, appliedBy]) as never,
    revertContextPatch: async (runId, stepId, patchId) => {
      record('revertContextPatch', [runId, stepId, patchId]);
    },
    getRun: (runId) => record('getRun', [runId]) as never,
    getHistory: (runId, fromVersion) => record('getHistory', [runId, fromVersion]) as never,
    resolveApproval: async (runId, stepId, userId, decision, comment) => {
      record('resolveApproval', [runId, stepId, userId, decision, comment]);
    },
    listRuns: async (pipelineId, opts) => record('listRuns', [pipelineId, opts]) as never,
    listActiveRuns: async () => (record('listActiveRuns', []) as never) ?? [],
    cancelRun: async (runId, userId) => {
      record('cancelRun', [runId, userId]);
    },
    getPendingApprovals: async () => (record('getPendingApprovals', []) as never) ?? [],
    getLastEventAt: () => record('getLastEventAt', []) as number | null,
    getMetrics: async () => record('getMetrics', []) as never,
    getDashboardData: async () => record('getDashboardData', []) as never,
    getInspector: () => inspector as never,
  };
  return bridge;
}

// ─── App / server helpers ────────────────────────────────────────────

function makeApp(bridge: PipelineBridge, opts?: Parameters<typeof createWorkerRouter>[1]): Express {
  const app = express();
  app.use(express.json());
  app.use('/internal/pipeline', createWorkerRouter(bridge, opts));
  return app;
}

async function listenOn(app: Express): Promise<{ url: string; close: () => Promise<void> }> {
  return new Promise((resolve) => {
    const server = http.createServer(app);
    server.listen(0, () => {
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

// ─── Layer 1: direct supertest against the router ────────────────────

describe('createWorkerRouter — direct dispatch', () => {
  it('routes trigger and returns the bridge result wrapped in {result}', async () => {
    const bridge = makeFakeBridge();
    bridge.setReturn('trigger', { runId: 'r-123' });
    const app = makeApp(bridge);

    const res = await request(app)
      .post('/internal/pipeline/trigger')
      .send({ args: [{ pipelineId: 'p1', triggeredBy: { userId: 'u1' } }] });

    expect(res.status).toBe(200);
    expect(res.body).toEqual({ result: { runId: 'r-123' } });
    expect(bridge.calls).toHaveLength(1);
    expect(bridge.calls[0]).toEqual({
      method: 'trigger',
      args: [{ pipelineId: 'p1', triggeredBy: { userId: 'u1' } }],
    });
  });

  it('returns {result: null} for getRun miss', async () => {
    const bridge = makeFakeBridge();
    bridge.setReturn('getRun', null);
    const app = makeApp(bridge);

    const res = await request(app)
      .post('/internal/pipeline/getRun')
      .send({ args: ['unknown-run'] });

    expect(res.status).toBe(200);
    expect(res.body).toEqual({ result: null });
  });

  it('serializes void-returning methods as {result: undefined}', async () => {
    const bridge = makeFakeBridge();
    const app = makeApp(bridge);

    const res = await request(app)
      .post('/internal/pipeline/cancelRun')
      .send({ args: ['r1', 'u1'] });

    expect(res.status).toBe(200);
    // JSON elides undefined values; client side parses {} as result=undefined.
    expect(res.body).toEqual({});
  });

  it('returns 500 with {error:{message}} when bridge throws', async () => {
    const bridge = makeFakeBridge();
    bridge.trigger = async () => {
      throw new Error('pipeline def not found');
    };
    const app = makeApp(bridge);

    const res = await request(app)
      .post('/internal/pipeline/trigger')
      .send({ args: [{ pipelineId: 'missing', triggeredBy: { userId: 'u1' } }] });

    expect(res.status).toBe(500);
    expect(res.body).toEqual({ error: { message: 'pipeline def not found' } });
  });

  it('returns 501 when the bridge does not implement an optional method', async () => {
    const bridge = makeFakeBridge();
    // Remove an optional method
    delete (bridge as Partial<PipelineBridge>).trigger;
    const app = makeApp(bridge as PipelineBridge);

    const res = await request(app)
      .post('/internal/pipeline/trigger')
      .send({ args: [{}] });

    expect(res.status).toBe(501);
    expect(res.body.error.message).toContain('does not implement trigger');
  });

  it('handles empty args array', async () => {
    const bridge = makeFakeBridge();
    bridge.setReturn('listActiveRuns', []);
    const app = makeApp(bridge);

    const res = await request(app)
      .post('/internal/pipeline/listActiveRuns')
      .send({});

    expect(res.status).toBe(200);
    expect(res.body).toEqual({ result: [] });
  });

  it('routes inspector verbs through getInspector()', async () => {
    const bridge = makeFakeBridge();
    const app = makeApp(bridge);

    const res = await request(app)
      .post('/internal/pipeline/inspector.paginatePending')
      .send({ args: [{ limit: 10 }] });

    expect(res.status).toBe(200);
    expect(bridge.calls.some((c) => c.method === 'inspector.paginatePending')).toBe(true);
  });

  it('returns 501 for inspector verbs when getInspector is absent', async () => {
    const bridge = makeFakeBridge();
    delete (bridge as Partial<PipelineBridge>).getInspector;
    const app = makeApp(bridge as PipelineBridge);

    const res = await request(app)
      .post('/internal/pipeline/inspector.paginatePending')
      .send({ args: [{}] });

    expect(res.status).toBe(501);
  });
});

// ─── Layer 2: end-to-end HTTPPipelineBridge ↔ worker-router ───────────

describe('worker-router ↔ HTTPPipelineBridge end-to-end', () => {
  it('trigger round-trips through HTTP', async () => {
    const bridge = makeFakeBridge();
    bridge.setReturn('trigger', { runId: 'r-e2e' });
    const { url, close } = await listenOn(makeApp(bridge));
    try {
      const client = new HTTPPipelineBridge({ workerBaseUrl: url });
      const result = await client.trigger({
        pipelineId: 'p1',
        triggeredBy: { userId: 'u1' },
      });
      expect(result).toEqual({ runId: 'r-e2e' });
      expect(bridge.calls[0].method).toBe('trigger');
    } finally {
      await close();
    }
  });

  it('getRun round-trips with null result', async () => {
    const bridge = makeFakeBridge();
    bridge.setReturn('getRun', null);
    const { url, close } = await listenOn(makeApp(bridge));
    try {
      const client = new HTTPPipelineBridge({ workerBaseUrl: url });
      const result = await client.getRun('missing');
      expect(result).toBeNull();
    } finally {
      await close();
    }
  });

  it('getMetrics round-trips a complex object', async () => {
    const bridge = makeFakeBridge();
    bridge.setReturn('getMetrics', { runsStarted: 7, runsActive: 2 });
    const { url, close } = await listenOn(makeApp(bridge));
    try {
      const client = new HTTPPipelineBridge({ workerBaseUrl: url });
      const result = await client.getMetrics();
      expect(result).toEqual({ runsStarted: 7, runsActive: 2 });
    } finally {
      await close();
    }
  });

  it('bridge errors surface as BridgeRpcError on the client', async () => {
    const bridge = makeFakeBridge();
    bridge.trigger = async () => {
      throw new Error('boom');
    };
    const { url, close } = await listenOn(makeApp(bridge));
    try {
      const client = new HTTPPipelineBridge({ workerBaseUrl: url });
      await expect(
        client.trigger({ pipelineId: 'p1', triggeredBy: { userId: 'u1' } }),
      ).rejects.toMatchObject({ name: 'BridgeRpcError', status: 500 });
    } finally {
      await close();
    }
  });
});

// ─── Layer 3a: startup secret guard (wave 10 adoption) ──────────────

describe('worker-router verifyOpts.secret startup guard', () => {
  const bridge = makeFakeBridge();

  it('throws when secret is an empty string', () => {
    expect(() =>
      createWorkerRouter(bridge, {
        verifyOpts: { secret: '', allowedServices: ['platform-api'] },
      }),
    ).toThrow(/empty secret/);
  });

  it('throws when secret is whitespace-only', () => {
    expect(() =>
      createWorkerRouter(bridge, {
        verifyOpts: { secret: '   \t\n', allowedServices: ['platform-api'] },
      }),
    ).toThrow(/empty secret/);
  });

  it('throws when secret is an empty array', () => {
    expect(() =>
      createWorkerRouter(bridge, {
        verifyOpts: { secret: [], allowedServices: ['platform-api'] },
      }),
    ).toThrow(/empty secret/);
  });

  it('throws when secret is an array of only empty / whitespace strings', () => {
    expect(() =>
      createWorkerRouter(bridge, {
        verifyOpts: {
          secret: ['', '  ', '\n'],
          allowedServices: ['platform-api'],
        },
      }),
    ).toThrow(/empty secret/);
  });

  it('accepts a string secret', () => {
    expect(() =>
      createWorkerRouter(bridge, {
        verifyOpts: { secret: 'ok', allowedServices: ['platform-api'] },
      }),
    ).not.toThrow();
  });

  it('accepts an array where at least one entry is non-empty', () => {
    expect(() =>
      createWorkerRouter(bridge, {
        verifyOpts: {
          secret: ['', 'usable-secret'],
          allowedServices: ['platform-api'],
        },
      }),
    ).not.toThrow();
  });

  it('does not throw when verifyOpts is omitted (dev mode)', () => {
    expect(() => createWorkerRouter(bridge, {})).not.toThrow();
  });
});

// ─── Layer 3: auth middleware ────────────────────────────────────────

describe('worker-router auth middleware', () => {
  const verifyOpts = {
    secret: 'shared-secret',
    allowedServices: ['platform-api'],
  };

  it('accepts a correctly-signed request', async () => {
    const bridge = makeFakeBridge();
    bridge.setReturn('trigger', { runId: 'r-signed' });
    const app = makeApp(bridge, { verifyOpts });
    const { url, close } = await listenOn(app);
    try {
      const client = new HTTPPipelineBridge({
        workerBaseUrl: url,
        signOpts: { secret: 'shared-secret', serviceId: 'platform-api' },
      });
      const result = await client.trigger({
        pipelineId: 'p1',
        triggeredBy: { userId: 'u1' },
      });
      expect(result).toEqual({ runId: 'r-signed' });
    } finally {
      await close();
    }
  });

  it('rejects missing X-Service-Auth with 401', async () => {
    const bridge = makeFakeBridge();
    const app = makeApp(bridge, { verifyOpts });

    const res = await request(app)
      .post('/internal/pipeline/trigger')
      .send({ args: [{ pipelineId: 'p1', triggeredBy: { userId: 'u1' } }] });

    expect(res.status).toBe(401);
    expect(res.body.error.message).toContain('missing X-Service-Auth');
  });

  it('rejects bad signature with 401', async () => {
    const bridge = makeFakeBridge();
    const app = makeApp(bridge, { verifyOpts });

    const body = { args: [{ pipelineId: 'p1', triggeredBy: { userId: 'u1' } }] };
    // Sign with a wrong secret
    const badHeader = signEnvelope(JSON.stringify(body), {
      secret: 'WRONG',
      serviceId: 'platform-api',
    });

    const res = await request(app)
      .post('/internal/pipeline/trigger')
      .set('X-Service-Auth', badHeader)
      .send(body);

    expect(res.status).toBe(401);
    expect(res.body.error.message).toContain('auth:');
  });

  it('rejects unknown service with 401', async () => {
    const bridge = makeFakeBridge();
    const app = makeApp(bridge, { verifyOpts });

    const body = { args: [{ pipelineId: 'p1', triggeredBy: { userId: 'u1' } }] };
    const wrongServiceHeader = signEnvelope(JSON.stringify(body), {
      secret: 'shared-secret',
      serviceId: 'rogue-service',
    });

    const res = await request(app)
      .post('/internal/pipeline/trigger')
      .set('X-Service-Auth', wrongServiceHeader)
      .send(body);

    expect(res.status).toBe(401);
  });
});

// ─── Layer 4: X-Request-Id propagation ──────────────────────────────

describe('worker-router X-Request-Id propagation', () => {
  it('echoes X-Request-Id response header when the request carries one', async () => {
    const bridge = makeFakeBridge();
    bridge.setReturn('trigger', { runId: 'r-rid' });
    const { url, close } = await listenOn(makeApp(bridge));
    try {
      const res = await fetch(`${url}/internal/pipeline/trigger`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'X-Request-Id': 'req-abc-123' },
        body: JSON.stringify({ args: [{ pipelineId: 'p1', triggeredBy: { userId: 'u1' } }] }),
      });
      expect(res.headers.get('x-request-id')).toBe('req-abc-123');
    } finally {
      await close();
    }
  });

  it('does not set X-Request-Id response header when the request omits it', async () => {
    const bridge = makeFakeBridge();
    bridge.setReturn('trigger', { runId: 'r-no-rid' });
    const { url, close } = await listenOn(makeApp(bridge));
    try {
      const res = await fetch(`${url}/internal/pipeline/trigger`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ args: [{ pipelineId: 'p1', triggeredBy: { userId: 'u1' } }] }),
      });
      expect(res.headers.get('x-request-id')).toBeNull();
    } finally {
      await close();
    }
  });

  it('includes requestId in onRequestStart and onRequestEnd hook events', async () => {
    const bridge = makeFakeBridge();
    bridge.setReturn('getRun', { runId: 'r-1' });
    const startEvents: import('../src/worker-router').WorkerRequestStartEvent[] = [];
    const endEvents: import('../src/worker-router').WorkerRequestEndEvent[] = [];
    const { url, close } = await listenOn(
      makeApp(bridge, {
        onRequestStart: (e) => startEvents.push(e),
        onRequestEnd: (e) => endEvents.push(e),
      }),
    );
    try {
      await fetch(`${url}/internal/pipeline/getRun`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'X-Request-Id': 'trace-xyz' },
        body: JSON.stringify({ args: ['r-1'] }),
      });
      expect(startEvents[0]?.requestId).toBe('trace-xyz');
      expect(endEvents[0]?.requestId).toBe('trace-xyz');
    } finally {
      await close();
    }
  });

  it('requestId is undefined in hook events when header is absent', async () => {
    const bridge = makeFakeBridge();
    bridge.setReturn('getRun', null);
    const endEvents: import('../src/worker-router').WorkerRequestEndEvent[] = [];
    const { url, close } = await listenOn(
      makeApp(bridge, { onRequestEnd: (e) => endEvents.push(e) }),
    );
    try {
      await fetch(`${url}/internal/pipeline/getRun`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ args: ['r-1'] }),
      });
      expect(endEvents[0]?.requestId).toBeUndefined();
    } finally {
      await close();
    }
  });

  it('echoes X-Request-Id on inspector verbs', async () => {
    const bridge = makeFakeBridge();
    const { url, close } = await listenOn(makeApp(bridge));
    try {
      const res = await fetch(`${url}/internal/pipeline/inspector.paginatePending`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'X-Request-Id': 'insp-req-1' },
        body: JSON.stringify({ args: [{ limit: 5 }] }),
      });
      expect(res.headers.get('x-request-id')).toBe('insp-req-1');
    } finally {
      await close();
    }
  });
});

// ─── Layer 5: per-RPC timeout ────────────────────────────────────────

describe('worker-router per-RPC timeout', () => {
  it('responds 504 when the bridge call exceeds timeoutMs', async () => {
    const bridge = makeFakeBridge();
    // Bridge that never resolves
    bridge.trigger = () => new Promise(() => {});
    const app = makeApp(bridge, { timeoutMs: 50 });

    const res = await request(app)
      .post('/internal/pipeline/trigger')
      .send({ args: [{ pipelineId: 'p1', triggeredBy: { userId: 'u1' } }] });

    expect(res.status).toBe(504);
    expect(res.body.error.message).toMatch(/timed out/i);
  }, 5000);

  it('responds 200 when the bridge call resolves within timeoutMs', async () => {
    const bridge = makeFakeBridge();
    bridge.setReturn('trigger', { runId: 'r-fast' });
    const app = makeApp(bridge, { timeoutMs: 2000 });

    const res = await request(app)
      .post('/internal/pipeline/trigger')
      .send({ args: [{ pipelineId: 'p1', triggeredBy: { userId: 'u1' } }] });

    expect(res.status).toBe(200);
    expect(res.body).toEqual({ result: { runId: 'r-fast' } });
  });

  it('does not time out when timeoutMs is omitted', async () => {
    // A bridge that resolves after a short delay but within any reasonable test timeout
    const bridge = makeFakeBridge();
    bridge.getRun = () => new Promise((resolve) => setTimeout(() => resolve(null as never), 80));
    const app = makeApp(bridge); // no timeoutMs

    const res = await request(app)
      .post('/internal/pipeline/getRun')
      .send({ args: ['r-slow'] });

    expect(res.status).toBe(200);
  }, 5000);

  it('fires onRequestEnd with status 504 and an Error on timeout', async () => {
    const bridge = makeFakeBridge();
    bridge.trigger = () => new Promise(() => {});
    const endEvents: import('../src/worker-router').WorkerRequestEndEvent[] = [];
    const app = makeApp(bridge, {
      timeoutMs: 50,
      onRequestEnd: (e) => endEvents.push(e),
    });

    await request(app)
      .post('/internal/pipeline/trigger')
      .send({ args: [{ pipelineId: 'p1', triggeredBy: { userId: 'u1' } }] });

    expect(endEvents[0]?.status).toBe(504);
    expect(endEvents[0]?.error).toBeInstanceOf(Error);
    expect(endEvents[0]?.error?.message).toMatch(/timed out/i);
  }, 5000);
});

// ─── Layer 6: structured pino logging ────────────────────────────────

function makeMockLogger() {
  const calls: Array<{ level: string; fields: Record<string, unknown>; msg: string }> = [];
  const make = (level: string) =>
    (fields: Record<string, unknown>, msg: string) => calls.push({ level, fields, msg });
  return {
    debug: make('debug'),
    info: make('info'),
    warn: make('warn'),
    error: make('error'),
    calls,
  };
}

describe('createWorkerRouter — structured logging', () => {
  it('emits debug at start and info on successful RPC', async () => {
    const bridge = makeFakeBridge();
    bridge.setReturn('trigger', { runId: 'r-log1' });
    const log = makeMockLogger();
    const app = makeApp(bridge, { log: log as never });

    const res = await request(app)
      .post('/internal/pipeline/trigger')
      .send({ args: [{ pipelineId: 'p1', triggeredBy: { userId: 'u1' } }] });

    expect(res.status).toBe(200);
    const debugCall = log.calls.find((c) => c.level === 'debug' && c.msg === 'rpc start');
    expect(debugCall).toBeDefined();
    expect(debugCall?.fields.method).toBe('trigger');
    const infoCall = log.calls.find((c) => c.level === 'info' && c.msg === 'rpc ok');
    expect(infoCall).toBeDefined();
    expect(infoCall?.fields.status).toBe(200);
  });

  it('emits warn on bridge error (500)', async () => {
    const bridge = makeFakeBridge();
    bridge.trigger = async () => {
      throw new Error('executor exploded');
    };
    const log = makeMockLogger();
    const app = makeApp(bridge, { log: log as never });

    const res = await request(app)
      .post('/internal/pipeline/trigger')
      .send({ args: [{ pipelineId: 'p1', triggeredBy: { userId: 'u1' } }] });

    expect(res.status).toBe(500);
    const warnCall = log.calls.find((c) => c.level === 'warn' && c.msg === 'rpc error');
    expect(warnCall).toBeDefined();
    expect(warnCall?.fields.status).toBe(500);
    expect(warnCall?.fields.err).toMatch(/executor exploded/);
  });

  it('emits warn on timeout (504)', async () => {
    const bridge = makeFakeBridge();
    bridge.trigger = () => new Promise(() => {});
    const log = makeMockLogger();
    const app = makeApp(bridge, { log: log as never, timeoutMs: 50 });

    const res = await request(app)
      .post('/internal/pipeline/trigger')
      .send({ args: [{ pipelineId: 'p1', triggeredBy: { userId: 'u1' } }] });

    expect(res.status).toBe(504);
    const warnCall = log.calls.find((c) => c.level === 'warn');
    expect(warnCall).toBeDefined();
    expect(warnCall?.fields.status).toBe(504);
  }, 5000);

  it('does not crash when no logger is supplied', async () => {
    const bridge = makeFakeBridge();
    bridge.setReturn('trigger', { runId: 'r-nolog' });
    const app = makeApp(bridge); // no log option

    const res = await request(app)
      .post('/internal/pipeline/trigger')
      .send({ args: [{ pipelineId: 'p1', triggeredBy: { userId: 'u1' } }] });

    expect(res.status).toBe(200);
  });
});

// ─── Layer 7: getDLQ presence route ───────────────────────────────────────

describe('createWorkerRouter — getDLQ route', () => {
  it('returns { result: null } when bridge has no getDLQ method', async () => {
    const bridge = makeFakeBridge();
    const app = makeApp(bridge);

    const res = await request(app)
      .post('/internal/pipeline/getDLQ')
      .send({});

    expect(res.status).toBe(200);
    expect(res.body.result).toBeNull();
  });

  it('returns { result: null } when bridge.getDLQ() returns null', async () => {
    const bridge = makeFakeBridge();
    (bridge as any).getDLQ = jest.fn(() => null);
    const app = makeApp(bridge);

    const res = await request(app)
      .post('/internal/pipeline/getDLQ')
      .send({});

    expect(res.status).toBe(200);
    expect(res.body.result).toBeNull();
  });

  it('returns { result: {} } when bridge.getDLQ() returns a DLQ object', async () => {
    const bridge = makeFakeBridge();
    const fakeDlq = { list: jest.fn(), redrive: jest.fn() };
    (bridge as any).getDLQ = jest.fn(() => fakeDlq);
    const app = makeApp(bridge);

    const res = await request(app)
      .post('/internal/pipeline/getDLQ')
      .send({});

    expect(res.status).toBe(200);
    expect(res.body.result).toEqual({});
  });

  it('returns 500 and fires onRequestEnd with error when getDLQ throws', async () => {
    const bridge = makeFakeBridge();
    (bridge as any).getDLQ = jest.fn(() => { throw new Error('dlq exploded'); });
    const endEvents: import('../src/worker-router').WorkerRequestEndEvent[] = [];
    const app = makeApp(bridge, { onRequestEnd: (e) => endEvents.push(e) });

    const res = await request(app)
      .post('/internal/pipeline/getDLQ')
      .send({});

    expect(res.status).toBe(500);
    expect(res.body.error.message).toBe('dlq exploded');
    expect(endEvents[0]?.status).toBe(500);
    expect(endEvents[0]?.error).toBeInstanceOf(Error);
  });
});

describe('createWorkerRouter — remaining DISPATCH-table coverage', () => {
  it('routes resolveBreakpoint (void) → 200 {}', async () => {
    const bridge = makeFakeBridge();
    const app = makeApp(bridge);
    const res = await request(app).post('/internal/pipeline/resolveBreakpoint')
      .send({ args: ['run-1', 'step-1', 'continue'] });
    expect(res.status).toBe(200);
    expect(bridge.calls[0]?.method).toBe('resolveBreakpoint');
  });

  it('routes resumeFromStep → 200 with result', async () => {
    const bridge = makeFakeBridge();
    bridge.setReturn('resumeFromStep', { runId: 'r-done' });
    const app = makeApp(bridge);
    const res = await request(app).post('/internal/pipeline/resumeFromStep')
      .send({ args: ['run-1', 'node-1', {}] });
    expect(res.status).toBe(200);
    expect(res.body.result.runId).toBe('r-done');
  });

  it('routes patchPausedContext → 200 with PatchResult', async () => {
    const bridge = makeFakeBridge();
    const patchResult = { patchId: 'p1', before: {}, after: { x: 1 }, validation: { ok: true } };
    bridge.setReturn('patchPausedContext', patchResult);
    const app = makeApp(bridge);
    const res = await request(app).post('/internal/pipeline/patchPausedContext')
      .send({ args: ['run-1', 'step-1', { mode: 'merge', values: { x: 1 } }] });
    expect(res.status).toBe(200);
    expect(res.body.result.patchId).toBe('p1');
  });

  it('routes revertContextPatch (void) → 200 {}', async () => {
    const bridge = makeFakeBridge();
    const app = makeApp(bridge);
    const res = await request(app).post('/internal/pipeline/revertContextPatch')
      .send({ args: ['run-1', 'step-1', 'p1'] });
    expect(res.status).toBe(200);
    expect(bridge.calls[0]?.method).toBe('revertContextPatch');
  });

  it('routes getHistory → 200 with event array', async () => {
    const bridge = makeFakeBridge();
    bridge.setReturn('getHistory', [{ type: 'run.started' }]);
    const app = makeApp(bridge);
    const res = await request(app).post('/internal/pipeline/getHistory')
      .send({ args: ['run-1', 0] });
    expect(res.status).toBe(200);
    expect(res.body.result).toHaveLength(1);
  });

  it('routes resolveApproval (void) → 200 {}', async () => {
    const bridge = makeFakeBridge();
    const app = makeApp(bridge);
    const res = await request(app).post('/internal/pipeline/resolveApproval')
      .send({ args: ['run-1', 'step-1', 'user-1', 'approve'] });
    expect(res.status).toBe(200);
    expect(bridge.calls[0]?.method).toBe('resolveApproval');
  });

  it('routes listRuns → 200 with runs array', async () => {
    const bridge = makeFakeBridge();
    bridge.setReturn('listRuns', { runs: [{ runId: 'r-1' }] });
    const app = makeApp(bridge);
    const res = await request(app).post('/internal/pipeline/listRuns')
      .send({ args: ['p1', { limit: 10 }] });
    expect(res.status).toBe(200);
    expect(res.body.result.runs).toHaveLength(1);
  });

  it('routes getPendingApprovals → 200 with array', async () => {
    const bridge = makeFakeBridge();
    bridge.setReturn('getPendingApprovals', [{ stepId: 's1' }]);
    const app = makeApp(bridge);
    const res = await request(app).post('/internal/pipeline/getPendingApprovals')
      .send({ args: [] });
    expect(res.status).toBe(200);
    expect(res.body.result).toHaveLength(1);
  });

  it('routes getLastEventAt → 200 with timestamp', async () => {
    const bridge = makeFakeBridge();
    bridge.setReturn('getLastEventAt', 1716000000000);
    const app = makeApp(bridge);
    const res = await request(app).post('/internal/pipeline/getLastEventAt')
      .send({ args: [] });
    expect(res.status).toBe(200);
    expect(res.body.result).toBe(1716000000000);
  });

  it('routes getDashboardData → 200 with dashboard payload', async () => {
    const bridge = makeFakeBridge();
    bridge.setReturn('getDashboardData', { charts: [], kpis: {} });
    const app = makeApp(bridge);
    const res = await request(app).post('/internal/pipeline/getDashboardData')
      .send({ args: [] });
    expect(res.status).toBe(200);
    expect(res.body.result).toEqual({ charts: [], kpis: {} });
  });
});

describe('createWorkerRouter — inspector branch coverage', () => {
  it('returns 501 when the requested inspector verb is not a function on the inspector object', async () => {
    const bridge = makeFakeBridge();
    (bridge as any).getInspector = () => ({ paginatePending: 'not-a-function' });
    const app = makeApp(bridge);

    const res = await request(app)
      .post('/internal/pipeline/inspector.paginatePending')
      .send({ args: [{}] });

    expect(res.status).toBe(501);
    expect(res.body.error.message).toContain('inspector does not implement paginatePending');
  });

  it('returns 500 and fires onRequestEnd with error when inspector verb throws', async () => {
    const bridge = makeFakeBridge();
    (bridge as any).getInspector = () => ({
      paginatePending: () => { throw new Error('inspector exploded'); },
    });
    const endEvents: import('../src/worker-router').WorkerRequestEndEvent[] = [];
    const app = makeApp(bridge, { onRequestEnd: (e) => endEvents.push(e) });

    const res = await request(app)
      .post('/internal/pipeline/inspector.paginatePending')
      .send({ args: [{}] });

    expect(res.status).toBe(500);
    expect(res.body.error.message).toBe('inspector exploded');
    expect(endEvents[0]?.status).toBe(500);
    expect(endEvents[0]?.error).toBeInstanceOf(Error);
  });
});

// ─── Layer 9: remaining branch coverage — non-Error throws + hook safety ──────

describe('createWorkerRouter — non-Error throws and hook-throw safety', () => {
  it('returns 500 with stringified message when DISPATCH bridge method throws a non-Error', async () => {
    const bridge = makeFakeBridge();
    bridge.trigger = async () => { throw 'string-error-from-trigger'; };
    const app = makeApp(bridge);
    const res = await request(app)
      .post('/internal/pipeline/trigger')
      .send({ args: [{ pipelineId: 'p1', triggeredBy: { userId: 'u1' } }] });
    expect(res.status).toBe(500);
    expect(res.body.error.message).toBe('string-error-from-trigger');
  });

  it('echoes X-Request-Id on getDLQ when request carries the header', async () => {
    const { url, close } = await listenOn(makeApp(makeFakeBridge()));
    try {
      const res = await fetch(`${url}/internal/pipeline/getDLQ`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'X-Request-Id': 'dlq-req-999' },
        body: JSON.stringify({}),
      });
      expect(res.status).toBe(200);
      expect(res.headers.get('x-request-id')).toBe('dlq-req-999');
    } finally {
      await close();
    }
  });

  it('returns 504 when getDLQ times out', async () => {
    const bridge = makeFakeBridge();
    (bridge as any).getDLQ = () => new Promise(() => {});
    const app = makeApp(bridge, { timeoutMs: 50 });
    const res = await request(app).post('/internal/pipeline/getDLQ').send({});
    expect(res.status).toBe(504);
  }, 5000);

  it('returns 500 with stringified message when getDLQ throws a non-Error value', async () => {
    const bridge = makeFakeBridge();
    (bridge as any).getDLQ = () => { throw 'dlq-string-error'; };
    const app = makeApp(bridge);
    const res = await request(app).post('/internal/pipeline/getDLQ').send({});
    expect(res.status).toBe(500);
    expect(res.body.error.message).toBe('dlq-string-error');
  });

  it('returns 504 when inspector verb times out', async () => {
    const bridge = makeFakeBridge();
    (bridge as any).getInspector = () => ({ paginatePending: () => new Promise(() => {}) });
    const app = makeApp(bridge, { timeoutMs: 50 });
    const res = await request(app)
      .post('/internal/pipeline/inspector.paginatePending')
      .send({ args: [{}] });
    expect(res.status).toBe(504);
  }, 5000);

  it('returns 500 with stringified message when inspector verb throws a non-Error value', async () => {
    const bridge = makeFakeBridge();
    (bridge as any).getInspector = () => ({
      paginatePending: () => { throw 'inspector-string-error'; },
    });
    const app = makeApp(bridge);
    const res = await request(app)
      .post('/internal/pipeline/inspector.paginatePending')
      .send({ args: [{}] });
    expect(res.status).toBe(500);
    expect(res.body.error.message).toBe('inspector-string-error');
  });

  it('swallows non-Error thrown by onRequestStart and still serves the RPC', async () => {
    const bridge = makeFakeBridge();
    bridge.setReturn('trigger', { runId: 'r-hook-safe' });
    const app = makeApp(bridge, {
      onRequestStart: () => { throw 'start-hook-non-error'; },
    });
    const res = await request(app)
      .post('/internal/pipeline/trigger')
      .send({ args: [{ pipelineId: 'p1', triggeredBy: { userId: 'u1' } }] });
    expect(res.status).toBe(200);
    expect(res.body.result.runId).toBe('r-hook-safe');
  });

  it('swallows non-Error thrown by onRequestEnd and still returns the RPC result', async () => {
    const bridge = makeFakeBridge();
    bridge.setReturn('trigger', { runId: 'r-end-hook-safe' });
    const app = makeApp(bridge, {
      onRequestEnd: () => { throw 'end-hook-non-error'; },
    });
    const res = await request(app)
      .post('/internal/pipeline/trigger')
      .send({ args: [{ pipelineId: 'p1', triggeredBy: { userId: 'u1' } }] });
    expect(res.status).toBe(200);
    expect(res.body.result.runId).toBe('r-end-hook-safe');
  });
});
