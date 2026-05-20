// platform-api/src/pipeline/worker-router.ts
//
// Phase M4.2a — the handler half of the bridge wire. Mounts an Express
// Router that exposes every easy PipelineBridge method as
// `POST /internal/pipeline/<methodName>` using the same `{args}` /
// `{result}` JSON envelope that HTTPPipelineBridge (the client side)
// produces.
//
// Lives in platform-api today so the round-trip is end-to-end testable
// against the local in-process bridge. When the pipeline-worker sibling
// repo materializes (Phase M4.2b), it imports this module and mounts the
// returned Router on its Express app. The bridge object passed in is the
// SAME shape platform-api uses today — no schema rewrite.
//
// PipelineBridge methods are almost all optional in the interface
// (`trigger?`, `cancelRun?`, etc.). At request time we check that the
// method exists on the concrete bridge before calling; absent methods
// surface as 501 Not Implemented rather than a 500-on-undefined-call. The
// in-process bridge from createBridge.ts implements every method we
// route here, so 501 is reserved for misconfiguration / stub bridges.
//
// What's covered: the 15 request/response methods plus 6 inspector
// sub-routes, and a getDLQ presence route (returns null when not wired,
// {} when wired — the DeadLetterQueue object is not serializable over HTTP;
// use dedicated dlq.* routes when redrive/list operations are needed).
//
// What's NOT covered: PublicBusEvent fan-out (pipeline.run.reassigned
// etc.). The worker will publish those to event-catalog directly.

import { Router, type Request, type Response, type NextFunction } from 'express';
import type { PipelineBridge } from './bridge-types';
import { verifyEnvelope, SERVICE_AUTH_HEADER } from '@connorhoehn/service-runtime';
import type { Logger } from '@connorhoehn/service-runtime';

/**
 * Observability event emitted by {@link createWorkerRouter} at the start
 * of every inbound RPC dispatch. Fires AFTER auth verification — failed
 * 401s do not invoke this hook (use `onAuthFailure` for that surface, or
 * standard Express middleware below the router).
 *
 * @stable — part of the v1.0 public surface.
 */
export interface WorkerRequestStartEvent {
  method: string;
  /**
   * `'rpc'` for top-level method dispatch (trigger, getRun, ...);
   * `'inspector'` for inspector.* verbs.
   */
  kind: 'rpc' | 'inspector';
  startedAtMs: number;
  /** Value of the inbound `X-Request-Id` header, when present. */
  requestId?: string;
}

/**
 * Observability event emitted at the end of every inbound RPC dispatch.
 * Fires regardless of outcome (success, 5xx from bridge throw, 501
 * unimplemented). The HTTP status reflects what the router wrote to the
 * client.
 *
 * @stable — part of the v1.0 public surface.
 */
export interface WorkerRequestEndEvent {
  method: string;
  kind: 'rpc' | 'inspector';
  durationMs: number;
  status: number;
  error?: Error;
  /** Value of the inbound `X-Request-Id` header, when present. */
  requestId?: string;
}

export interface WorkerRouterOptions {
  /**
   * Optional HMAC verification. When set, every request must carry a valid
   * `X-Service-Auth` header signed over the canonicalized body. Unsigned
   * requests are rejected with 401. When omitted, the router runs in
   * dev-mode (no auth) — production deployments MUST configure this.
   */
  verifyOpts?: {
    secret: string | string[];
    allowedServices: string[];
    toleranceSec?: number;
  };
  /**
   * Optional pino logger. When supplied, the router emits a `debug` line at
   * RPC start, an `info` line on success, and a `warn` line on error or
   * timeout. Log fields: `method`, `kind`, `requestId` (when present),
   * `durationMs`, `status`.
   */
  log?: Logger;
  /**
   * Observability hook fired at the start of every dispatched RPC (after
   * auth passes). Errors thrown by the callback are swallowed via
   * `process.emitWarning` so observability cannot corrupt the response.
   *
   * @stable — additive opt-in.
   */
  onRequestStart?: (event: WorkerRequestStartEvent) => void;
  /**
   * Observability hook fired at the end of every dispatched RPC.
   *
   * @stable — additive opt-in.
   */
  onRequestEnd?: (event: WorkerRequestEndEvent) => void;
  /**
   * Per-RPC deadline in milliseconds. When set, any bridge call that does not
   * resolve within this window is aborted with a 504 response and a
   * `TimeoutError`. When omitted (default), no timeout is applied.
   *
   * Recommended production value: 30_000 (30 s).
   *
   * @stable — additive opt-in.
   */
  timeoutMs?: number;
}

interface RpcRequestBody {
  args?: unknown[];
}

// Dispatch table — maps method-name on the wire to a function that pulls
// the bridge method and invokes it with the parsed args. The function is
// allowed to throw — the route wrapper turns thrown errors into 500s.
// Each entry expresses its own arg-shape contract via the args[] index
// destructuring; this is type-loose by necessity because the wire is
// JSON. The route wrapper guarantees the bridge method exists before
// dispatch.
type Dispatcher = (bridge: PipelineBridge, args: unknown[]) => Promise<unknown>;

const DISPATCH: Record<string, { method: keyof PipelineBridge; call: Dispatcher }> = {
  trigger: {
    method: 'trigger',
    call: async (b, args) => b.trigger!(args[0] as Parameters<NonNullable<PipelineBridge['trigger']>>[0]),
  },
  resolveBreakpoint: {
    method: 'resolveBreakpoint',
    call: async (b, args) => {
      b.resolveBreakpoint!(
        args[0] as string,
        args[1] as string,
        args[2] as 'continue' | 'step_over' | 'resume_all' | undefined,
      );
      return undefined;
    },
  },
  resumeFromStep: {
    method: 'resumeFromStep',
    call: async (b, args) =>
      b.resumeFromStep!(
        args[0] as string,
        args[1] as string,
        args[2] as Parameters<NonNullable<PipelineBridge['resumeFromStep']>>[2],
      ),
  },
  patchPausedContext: {
    method: 'patchPausedContext',
    call: async (b, args) =>
      b.patchPausedContext!(
        args[0] as string,
        args[1] as string,
        args[2] as Parameters<NonNullable<PipelineBridge['patchPausedContext']>>[2],
        args[3] as string | undefined,
      ),
  },
  revertContextPatch: {
    method: 'revertContextPatch',
    call: async (b, args) => {
      await b.revertContextPatch!(args[0] as string, args[1] as string, args[2] as string);
      return undefined;
    },
  },
  getRun: {
    method: 'getRun',
    call: async (b, args) => b.getRun(args[0] as string),
  },
  getHistory: {
    method: 'getHistory',
    call: async (b, args) => b.getHistory(args[0] as string, args[1] as number),
  },
  resolveApproval: {
    method: 'resolveApproval',
    call: async (b, args) => {
      await b.resolveApproval(
        args[0] as string,
        args[1] as string,
        args[2] as string,
        args[3] as 'approve' | 'reject',
        args[4] as string | undefined,
      );
      return undefined;
    },
  },
  listRuns: {
    method: 'listRuns',
    call: async (b, args) =>
      b.listRuns!(args[0] as string, args[1] as { limit: number; cursor?: string }),
  },
  listActiveRuns: {
    method: 'listActiveRuns',
    call: async (b) => b.listActiveRuns!(),
  },
  cancelRun: {
    method: 'cancelRun',
    call: async (b, args) => {
      await b.cancelRun!(args[0] as string, args[1] as string);
      return undefined;
    },
  },
  getPendingApprovals: {
    method: 'getPendingApprovals',
    call: async (b) => b.getPendingApprovals!(),
  },
  getLastEventAt: {
    method: 'getLastEventAt',
    call: async (b) => b.getLastEventAt!(),
  },
  getMetrics: {
    method: 'getMetrics',
    call: async (b) => b.getMetrics!(),
  },
  getDashboardData: {
    method: 'getDashboardData',
    call: async (b) => b.getDashboardData!(),
  },
};

// Inspector verbs — same dispatch shape but routes through getInspector().
const INSPECTOR_VERBS = [
  'paginatePending',
  'peekPending',
  'listInflight',
  'findStuckLeases',
  'summarizeQueue',
  'aggregateFailures',
] as const;

/**
 * Construct the worker Router. The bridge is invoked per-request — no
 * caching. Errors thrown by bridge methods land as 500 with
 * `{error: {message}}`; client side maps these to `BridgeRpcError`.
 *
 * @deprecated since 0.3.3 — the standalone `pipeline-worker` deployable
 *   was decommissioned 2026-05-19. This factory was the server-side
 *   half of the HTTP wire; no consumer mounts it today. Kept as an
 *   unbroken escape hatch for a future scale-driven split; planned
 *   removal in a future major (0.4.0+). New code should embed
 *   pipeline-runtime in-process via `wirePipelineBridge` instead.
 */
export function createWorkerRouter(
  bridge: PipelineBridge,
  opts: WorkerRouterOptions = {},
): Router {
  const router = Router();
  const log = opts.log;
  const onStart = opts.onRequestStart;
  const onEnd = opts.onRequestEnd;
  const timeoutMs = opts.timeoutMs;

  if (opts.verifyOpts) {
    assertVerifyOptsValid(opts.verifyOpts);
    router.use(authMiddleware(opts.verifyOpts, log));
  }

  // Easy methods
  for (const [methodName, entry] of Object.entries(DISPATCH)) {
    router.post(`/${methodName}`, async (req: Request, res: Response) => {
      const startedAtMs = Date.now();
      const requestId = req.get('X-Request-Id') || undefined;
      if (requestId) res.setHeader('X-Request-Id', requestId);
      if (typeof bridge[entry.method] !== 'function') {
        const status = 501;
        res.status(status).json({
          error: { message: `bridge does not implement ${methodName}` },
        });
        emitWorkerEnd(onEnd, methodName, 'rpc', startedAtMs, status, undefined, requestId, log);
        return;
      }
      log?.debug({ method: methodName, kind: 'rpc', requestId }, 'rpc start');
      safeInvokeWorker(onStart, { method: methodName, kind: 'rpc', startedAtMs, requestId });
      const args = parseArgs(req);
      try {
        const result = await raceWithTimeout(entry.call(bridge, args), timeoutMs);
        res.json({ result });
        emitWorkerEnd(onEnd, methodName, 'rpc', startedAtMs, 200, undefined, requestId, log);
      } catch (err) {
        const status = err instanceof TimeoutError ? 504 : 500;
        const message = err instanceof Error ? err.message : String(err);
        res.status(status).json({ error: { message } });
        emitWorkerEnd(onEnd, methodName, 'rpc', startedAtMs, status, err, requestId, log);
      }
    });
  }

  // getDLQ presence route — bridge.getDLQ() optional; absent or null → { result: null }
  router.post('/getDLQ', async (req: Request, res: Response) => {
    const startedAtMs = Date.now();
    const requestId = req.get('X-Request-Id') || undefined;
    if (requestId) res.setHeader('X-Request-Id', requestId);
    log?.debug({ method: 'getDLQ', kind: 'rpc', requestId }, 'rpc start');
    safeInvokeWorker(onStart, { method: 'getDLQ', kind: 'rpc', startedAtMs, requestId });
    try {
      const dlq =
        typeof bridge.getDLQ === 'function'
          ? await raceWithTimeout(Promise.resolve(bridge.getDLQ()), timeoutMs)
          : null;
      // DeadLetterQueue is an object with methods — not serializable. Return
      // null (not wired) or {} (wired, client checks presence).
      res.json({ result: dlq === null || dlq === undefined ? null : {} });
      emitWorkerEnd(onEnd, 'getDLQ', 'rpc', startedAtMs, 200, undefined, requestId, log);
    } catch (err) {
      const status = err instanceof TimeoutError ? 504 : 500;
      const message = err instanceof Error ? err.message : String(err);
      res.status(status).json({ error: { message } });
      emitWorkerEnd(onEnd, 'getDLQ', 'rpc', startedAtMs, status, err, requestId, log);
    }
  });

  // Inspector sub-routes — bridge.getInspector() optional; absent → 501
  for (const verb of INSPECTOR_VERBS) {
    const methodName = `inspector.${verb}`;
    router.post(`/${methodName}`, async (req: Request, res: Response) => {
      const startedAtMs = Date.now();
      const requestId = req.get('X-Request-Id') || undefined;
      if (requestId) res.setHeader('X-Request-Id', requestId);
      if (typeof bridge.getInspector !== 'function') {
        const status = 501;
        res.status(status).json({
          error: { message: `bridge does not implement getInspector` },
        });
        emitWorkerEnd(onEnd, methodName, 'inspector', startedAtMs, status, undefined, requestId, log);
        return;
      }
      const inspector = bridge.getInspector() as unknown as Record<
        string,
        ((arg: unknown) => unknown) | undefined
      >;
      const fn = inspector?.[verb];
      if (typeof fn !== 'function') {
        const status = 501;
        res.status(status).json({
          error: { message: `inspector does not implement ${verb}` },
        });
        emitWorkerEnd(onEnd, methodName, 'inspector', startedAtMs, status, undefined, requestId, log);
        return;
      }
      log?.debug({ method: methodName, kind: 'inspector', requestId }, 'rpc start');
      safeInvokeWorker(onStart, { method: methodName, kind: 'inspector', startedAtMs, requestId });
      const args = parseArgs(req);
      try {
        const result = await raceWithTimeout(fn(args[0]) as Promise<unknown>, timeoutMs);
        res.json({ result });
        emitWorkerEnd(onEnd, methodName, 'inspector', startedAtMs, 200, undefined, requestId, log);
      } catch (err) {
        const status = err instanceof TimeoutError ? 504 : 500;
        const message = err instanceof Error ? err.message : String(err);
        res.status(status).json({ error: { message } });
        emitWorkerEnd(onEnd, methodName, 'inspector', startedAtMs, status, err, requestId, log);
      }
    });
  }

  return router;
}

class TimeoutError extends Error {
  constructor(ms: number) {
    super(`bridge RPC timed out after ${ms}ms`);
    this.name = 'TimeoutError';
  }
}

function raceWithTimeout<T>(promise: Promise<T>, ms: number | undefined): Promise<T> {
  if (ms === undefined) return promise;
  return Promise.race([
    promise,
    new Promise<never>((_, reject) =>
      setTimeout(() => reject(new TimeoutError(ms)), ms).unref(),
    ),
  ]);
}

function safeInvokeWorker(
  cb: ((event: WorkerRequestStartEvent) => void) | undefined,
  event: WorkerRequestStartEvent,
): void {
  if (!cb) return;
  try {
    cb(event);
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    try {
      process.emitWarning(
        `worker-router onRequestStart hook threw: ${msg}`,
        'PipelineRuntimeObservabilityWarning',
      );
    } catch {
      /* unrecoverable */
    }
  }
}

function emitWorkerEnd(
  cb: ((event: WorkerRequestEndEvent) => void) | undefined,
  method: string,
  kind: 'rpc' | 'inspector',
  startedAtMs: number,
  status: number,
  err: unknown,
  requestId?: string,
  log?: Logger,
): void {
  const durationMs = Date.now() - startedAtMs;
  const logFields = { method, kind, requestId, durationMs, status };
  if (status >= 400) {
    const errMsg = err instanceof Error ? err.message : undefined;
    log?.warn({ ...logFields, err: errMsg }, 'rpc error');
  } else {
    log?.info(logFields, 'rpc ok');
  }
  if (!cb) return;
  const event: WorkerRequestEndEvent = {
    method,
    kind,
    durationMs,
    status,
    error: err instanceof Error ? err : undefined,
    ...(requestId !== undefined ? { requestId } : {}),
  };
  try {
    cb(event);
  } catch (cbErr) {
    const msg = cbErr instanceof Error ? cbErr.message : String(cbErr);
    try {
      process.emitWarning(
        `worker-router onRequestEnd hook threw: ${msg}`,
        'PipelineRuntimeObservabilityWarning',
      );
    } catch {
      /* unrecoverable */
    }
  }
}

function parseArgs(req: Request): unknown[] {
  const body = req.body as RpcRequestBody | undefined;
  return Array.isArray(body?.args) ? body.args : [];
}

/**
 * Wave 10 adoption (mirrors service-runtime v0.1.24's verifyEnvelope guard
 * at the wiring boundary). Throws at `createWorkerRouter` time so operators
 * see a loud configuration error at server boot instead of every inbound
 * request failing with a confusing 500 from a thrown verifyEnvelope.
 *
 * Rejects: missing / empty-string / whitespace-only secret, empty array,
 * or an array whose entries are all empty / whitespace-only strings.
 */
function assertVerifyOptsValid(
  verifyOpts: NonNullable<WorkerRouterOptions['verifyOpts']>,
): void {
  const candidates = Array.isArray(verifyOpts.secret)
    ? verifyOpts.secret
    : [verifyOpts.secret];
  const hasUsableSecret =
    candidates.length > 0 &&
    candidates.some((s) => typeof s === 'string' && s.trim().length > 0);
  if (!hasUsableSecret) {
    throw new Error(
      'createWorkerRouter: verifyOpts.secret must be a non-empty string ' +
        '(or an array containing at least one non-empty, non-whitespace string). ' +
        'Refusing to wire HMAC verification with an empty secret.',
    );
  }
}

/**
 * Service-auth verification middleware. Re-serializes the request body
 * via the canonical form HTTPPipelineBridge uses on the client side
 * (`JSON.stringify({args})`) and verifies the X-Service-Auth header
 * against it. Mismatched / stale / missing headers → 401.
 */
function authMiddleware(
  verifyOpts: NonNullable<WorkerRouterOptions['verifyOpts']>,
  log?: Logger,
): (req: Request, res: Response, next: NextFunction) => void {
  return (req, res, next) => {
    const header = req.get(SERVICE_AUTH_HEADER);
    if (!header) {
      res.status(401).json({ error: { message: `missing ${SERVICE_AUTH_HEADER} header` } });
      return;
    }
    const canonicalBody = JSON.stringify({ args: parseArgs(req) });
    const verdict = verifyEnvelope(header, {
      ...verifyOpts,
      payload: canonicalBody,
    });
    if (!verdict.ok) {
      log?.warn(
        { reason: verdict.reason, path: req.path },
        'pipeline worker-router rejected request — auth verification failed',
      );
      res.status(401).json({ error: { message: `auth: ${verdict.reason}` } });
      return;
    }
    next();
  };
}
