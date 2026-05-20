// platform-api/src/pipeline/http-bridge.ts
//
// SPIKE (M4 Block 1) — HTTPPipelineBridge: proof that platform-api's
// PipelineBridge interface can be satisfied by forwarding to a remote
// pipeline-worker over HTTP. This file demonstrates the wire format and
// per-method shape; it is NOT wired into setPipelineBridge anywhere. The
// goal is to confirm interface-satisfiability, not to ship a transport.
//
// =====================================================================
// METHOD-BY-METHOD ASSESSMENT (HTTP-FRIENDLINESS)
// =====================================================================
//
// EASY — pure request/response, JSON in / JSON out, no streaming:
//   trigger              → POST /internal/pipeline/trigger
//   resolveBreakpoint    → POST /internal/pipeline/resolveBreakpoint
//   resumeFromStep       → POST /internal/pipeline/resumeFromStep
//   patchPausedContext   → POST /internal/pipeline/patchPausedContext
//   revertContextPatch   → POST /internal/pipeline/revertContextPatch
//   getRun               → POST /internal/pipeline/getRun
//   resolveApproval      → POST /internal/pipeline/resolveApproval
//   listRuns             → POST /internal/pipeline/listRuns
//   listActiveRuns       → POST /internal/pipeline/listActiveRuns
//   cancelRun            → POST /internal/pipeline/cancelRun
//   getPendingApprovals  → POST /internal/pipeline/getPendingApprovals
//   getMetrics           → POST /internal/pipeline/getMetrics
//   getDashboardData     → POST /internal/pipeline/getDashboardData
//   getLastEventAt       → POST /internal/pipeline/getLastEventAt
//   getHistory           → POST /internal/pipeline/getHistory
//                          NOTE: technically a paged read (fromVersion cursor).
//                          History payloads stay small (hundreds of events,
//                          not millions) so plain JSON is fine for v1; if a
//                          replay tool ever wants whole runs at once, switch
//                          this endpoint to NDJSON streaming. Spike keeps it
//                          easy.
//
// AWKWARD — synchronous interfaces over a non-RPC seam. Each needs a
// transport-shape decision before M4.2 wires up the worker for real:
//
//   getInspector(): QueueInspector<PipelineRunSnapshot>
//     The inspector is a stateful object with methods like
//     paginatePending() / findStuckLeases() — caller expects a live handle,
//     not a snapshot. Sketch: implement a *proxy* QueueInspector whose
//     methods each map to one HTTP call against the worker's inspector
//     surface (POST /internal/pipeline/inspector/<methodName>). The bridge
//     can synthesise the proxy once and cache it; per-call latency is the
//     only cost. Alternate transport: push QueueSummary as a periodic
//     `inspector.snapshot` event over the durable bus and let platform-api
//     subscribe — turns N inspector RPCs into one fan-out subscription.
//
//   getDLQ(): DeadLetterQueue<DCBusEvent> | null
//     Same story as inspector — stateful handle with put/list/redrive/purge
//     verbs. Sketch: HTTP proxy with one endpoint per DLQ verb. Redrive in
//     particular is a long-running operation (could touch many entries);
//     consider returning a job-id and polling, or moving DLQ control-plane
//     over event-catalog instead of synchronous HTTP entirely.
//
// LIVE-EVENTS GAPS — methods the interface DOESN'T expose today but a
// remote worker setup will eventually need:
//
//   * `pipeline.run.reassigned` and other PublicBusEvent fan-out. Today
//     gateway-side bridges subscribe to module.getEventBus(). When the
//     worker is remote there is no in-process bus, so platform-api will
//     need either a server-sent-events / WebSocket tail of the worker's
//     bus, or (preferred) consumption from a durable transport
//     (event-catalog → SQS). The HTTP bridge does NOT cover this surface;
//     it's intentionally out of scope for the request/response spike.
//
// =====================================================================
//
// WIRE PROTOCOL (v1, spike-only — not a stable contract):
//   POST ${workerBaseUrl}/internal/pipeline/<methodName>
//   Content-Type: application/json
//   X-Service-Auth: <signEnvelope output>   (when signOpts provided)
//   Body: { args: [...] } where args is the positional argument list of
//   the source method. Worker decodes positionally.
//
// Response shape (worker side, spike convention):
//   200 → { result: <JSON-serialised return value> }
//   4xx / 5xx → { error: { code?, message } }
// On non-200, the bridge throws BridgeRpcError carrying status + body.

import { signEnvelope, SERVICE_AUTH_HEADER } from '@connorhoehn/service-runtime';
import type {
  PipelineBridge,
  PipelineBridgeMetrics,
  PipelineRunSnapshot,
  PendingApprovalRow,
  BusEvent,
  ContextPatch,
  PatchResult,
} from './bridge-types';
import type {
  ApplicationModuleDashboardData,
  BusEvent as DCBusEvent,
} from 'distributed-core';
import type {
  QueueInspector,
  DeadLetterQueue,
} from 'distributed-core/messaging-queue';

/**
 * Error thrown when a remote pipeline-worker call fails (non-2xx response,
 * network failure, timeout/abort). Carries enough info that routes can map
 * to an HTTP status without re-parsing the wire body.
 */
export class BridgeRpcError extends Error {
  public readonly status: number;
  public readonly method: string;
  public readonly cause?: unknown;
  public readonly body?: unknown;

  constructor(
    method: string,
    status: number,
    message: string,
    opts: { cause?: unknown; body?: unknown } = {},
  ) {
    super(`HTTPPipelineBridge.${method} failed (${status}): ${message}`);
    this.name = 'BridgeRpcError';
    this.status = status;
    this.method = method;
    if (opts.cause !== undefined) this.cause = opts.cause;
    if (opts.body !== undefined) this.body = opts.body;
  }

  /** Enables structured loggers (pino, JSON.stringify) to capture full error detail. */
  toJSON(): object {
    return { name: this.name, message: this.message, status: this.status, method: this.method, body: this.body };
  }
}

/**
 * Observability event emitted at the start of every outbound RPC.
 *
 * The `attempt` field is 1-indexed; when `retry` is configured, retries
 * emit additional `onRequestStart` calls with `attempt > 1`. Consumers
 * can use `(method, attempt)` as a span/metric key.
 *
 * @stable — part of the v1.0 public surface.
 */
export interface BridgeRequestStartEvent {
  method: string;
  attempt: number;
  startedAtMs: number;
  /** Correlation ID stamped on the outbound request as `X-Request-Id`. Present only when `requestIdFactory` is configured. */
  requestId?: string;
}

/**
 * Observability event emitted at the end of every outbound RPC, whether
 * the call succeeded, failed, or was the final retry. When `error` is
 * set, the call did NOT succeed on this attempt; if `willRetry` is true,
 * another `onRequestStart` will fire shortly. The final attempt always
 * fires `onRequestEnd` with `willRetry: false`.
 *
 * @stable — part of the v1.0 public surface.
 */
export interface BridgeRequestEndEvent {
  method: string;
  attempt: number;
  durationMs: number;
  /** HTTP status when known (200, 404, 500). 0 for network/timeout. Undefined when no response was attempted. */
  status?: number;
  error?: BridgeRpcError;
  /** True when the bridge will issue another attempt for this logical call. */
  willRetry: boolean;
  /**
   * True when retries were fully consumed — the call failed on the final
   * configured attempt. Absent for single-attempt failures, early bail on
   * non-retryable errors, or successful calls.
   */
  retriesExhausted?: boolean;
  /** Correlation ID stamped on the outbound request as `X-Request-Id`. Present only when `requestIdFactory` is configured. */
  requestId?: string;
}

/**
 * Optional retry policy for {@link HTTPPipelineBridge}. Disabled by
 * default. When enabled, the bridge retries on network/timeout errors
 * and on 502/503/504 responses. 4xx (including 401/404/422) is never
 * retried — those are caller errors.
 *
 * @stable — part of the v1.0 public surface (additive, opt-in).
 */
export interface BridgeRetryOptions {
  /** Total attempts including the first call. Must be >= 1. Default 1 (no retry). */
  attempts: number;
  /** Base backoff in milliseconds; doubled on each attempt. Default 50ms. */
  backoffMs?: number;
  /**
   * Maximum per-attempt backoff in milliseconds. Clamps the exponential
   * growth so that high `attempts` counts don't create unexpectedly long
   * waits. When omitted, backoff grows unboundedly.
   *
   * Example: `{ attempts: 10, backoffMs: 50, maxDelayMs: 1000 }` — after
   * attempt 4 the delay saturates at 1 000 ms instead of continuing to
   * double past 800 ms.
   */
  maxDelayMs?: number;
  /**
   * When `true`, applies full jitter to each retry delay:
   * `delay = Math.random() * clampedDelay` instead of the deterministic
   * `clampedDelay`. Spreads retry attempts across replicas to prevent
   * thundering-herd storms when many clients hit the same transient error.
   * Default `false` (deterministic backoff).
   */
  jitter?: boolean;
  /**
   * Override the default retry predicate. Receives the error and returns
   * true to retry, false to give up immediately. Defaults to retrying on
   * network/timeout (status 0) and 5xx where status ∈ {502, 503, 504}.
   */
  shouldRetry?: (err: BridgeRpcError) => boolean;
}

export interface HTTPPipelineBridgeOptions {
  /** Base URL of the remote pipeline-worker, e.g. `http://pipeline-worker:8088`. */
  workerBaseUrl: string;
  /** Override the global `fetch` (handy for tests / undici injection). */
  fetch?: typeof fetch;
  /** Per-request timeout (default 5000ms). */
  timeoutMs?: number;
  /**
   * Optional HMAC signing. When provided, every request carries an
   * `X-Service-Auth` header signed over the canonicalised body.
   * The worker side verifies via lib/service-auth#verifyEnvelope.
   */
  signOpts?: {
    secret: string;
    serviceId: string;
  };
  /**
   * Optional retry policy. When omitted, the bridge issues a single
   * attempt and surfaces errors immediately.
   *
   * @stable — additive opt-in.
   */
  retry?: BridgeRetryOptions;
  /**
   * Optional factory called once per logical RPC call (before any retry) to
   * produce a correlation ID. The returned value is stamped on every outbound
   * fetch attempt as `X-Request-Id` and surfaced in `BridgeRequestStartEvent`
   * and `BridgeRequestEndEvent` as `requestId`. Useful for end-to-end tracing
   * when paired with `createWorkerRouter`'s `X-Request-Id` echo.
   *
   * Example: `requestIdFactory: () => crypto.randomUUID()`
   *
   * @stable — additive opt-in.
   */
  requestIdFactory?: () => string;
  /**
   * Observability hook fired when an outbound RPC begins. Errors thrown
   * by the callback are swallowed and logged via `process.emitWarning`
   * — observability MUST NOT break the wire path. Consumers can wire
   * this to OpenTelemetry / prom-client / structured logging.
   *
   * @stable — additive opt-in.
   */
  onRequestStart?: (event: BridgeRequestStartEvent) => void;
  /**
   * Observability hook fired when an outbound RPC ends (success or
   * failure). Errors thrown by the callback are swallowed and reported
   * via `process.emitWarning`.
   *
   * @stable — additive opt-in.
   */
  onRequestEnd?: (event: BridgeRequestEndEvent) => void;
}

/** Default backoff (ms) for {@link BridgeRetryOptions} when caller omits it. */
const DEFAULT_BACKOFF_MS = 50;

/** Default retry predicate — see {@link BridgeRetryOptions.shouldRetry}. */
function defaultShouldRetry(err: BridgeRpcError): boolean {
  // Network / timeout — status 0 — always retryable.
  if (err.status === 0) return true;
  // Server errors that indicate transient overload / restart.
  return err.status === 502 || err.status === 503 || err.status === 504;
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function safeInvoke<E>(
  cb: ((event: E) => void) | undefined,
  event: E,
  hookName: string,
): void {
  if (!cb) return;
  try {
    cb(event);
  } catch (err) {
    // Observability callbacks MUST NOT impact the wire path. Surface via
    // process.emitWarning so the caller sees it without us throwing.
    const msg = err instanceof Error ? err.message : String(err);
    try {
      process.emitWarning(
        `HTTPPipelineBridge ${hookName} hook threw: ${msg}`,
        'PipelineRuntimeObservabilityWarning',
      );
    } catch {
      // emitWarning itself failing is unrecoverable; do nothing.
    }
  }
}

/**
 * HTTPPipelineBridge — implements every method of `PipelineBridge` by
 * forwarding to a remote pipeline-worker over plain HTTP/JSON.
 *
 * Construction is cheap: no I/O happens until a method is called. The class
 * carries no per-instance state beyond config, so a single instance can be
 * shared across the platform-api process.
 *
 * @deprecated since 0.3.3 — the standalone `pipeline-worker` deployable
 *   was decommissioned 2026-05-19 (platform-api absorbed the pipeline
 *   runtime in-process). No live consumer remains. Kept as an unbroken
 *   escape hatch for a future scale-driven split; planned removal in a
 *   future major (0.4.0+). New code should use `wirePipelineBridge` with
 *   `inProcessBootstrap` only.
 */
export class HTTPPipelineBridge implements PipelineBridge {
  private readonly workerBaseUrl: string;
  private readonly fetchImpl: typeof fetch;
  private readonly timeoutMs: number;
  private readonly signOpts: HTTPPipelineBridgeOptions['signOpts'];
  private readonly retryAttempts: number;
  private readonly retryBackoffMs: number;
  private readonly retryMaxDelayMs: number;
  private readonly retryJitter: boolean;
  private readonly shouldRetry: (err: BridgeRpcError) => boolean;
  private readonly requestIdFactory?: () => string;
  private readonly onRequestStart?: (e: BridgeRequestStartEvent) => void;
  private readonly onRequestEnd?: (e: BridgeRequestEndEvent) => void;
  // Inspector / DLQ proxies are stateful handles; we cache so callers that
  // hold a reference observe the same object. Lazily constructed.
  private inspectorProxy: QueueInspector<PipelineRunSnapshot> | null = null;

  constructor(opts: HTTPPipelineBridgeOptions) {
    if (!opts || typeof opts.workerBaseUrl !== 'string' || !opts.workerBaseUrl) {
      throw new Error('HTTPPipelineBridge: workerBaseUrl is required');
    }
    // Strip trailing slash so URL joins stay predictable.
    this.workerBaseUrl = opts.workerBaseUrl.replace(/\/+$/, '');
    this.fetchImpl = opts.fetch ?? globalThis.fetch;
    if (typeof this.fetchImpl !== 'function') {
      throw new Error(
        'HTTPPipelineBridge: no fetch implementation available (Node 18+ or pass opts.fetch)',
      );
    }
    this.timeoutMs = opts.timeoutMs ?? 5000;
    this.signOpts = opts.signOpts;

    const retry = opts.retry;
    if (retry && (!Number.isInteger(retry.attempts) || retry.attempts < 1)) {
      throw new Error('HTTPPipelineBridge: retry.attempts must be a positive integer');
    }
    this.retryAttempts = retry?.attempts ?? 1;
    this.retryBackoffMs = retry?.backoffMs ?? DEFAULT_BACKOFF_MS;
    this.retryMaxDelayMs = retry?.maxDelayMs ?? Infinity;
    this.retryJitter = retry?.jitter ?? false;
    this.shouldRetry = retry?.shouldRetry ?? defaultShouldRetry;

    this.requestIdFactory = opts.requestIdFactory;
    this.onRequestStart = opts.onRequestStart;
    this.onRequestEnd = opts.onRequestEnd;
  }

  // -------------------------------------------------------------------
  // Core RPC plumbing
  // -------------------------------------------------------------------

  /**
   * POSTs `{ args }` to `/internal/pipeline/<methodName>` and returns the
   * `result` field of the worker's JSON response. Non-2xx, network errors,
   * and timeouts are all surfaced as `BridgeRpcError`. When `retry` is
   * configured, transient failures (network / timeout / 502/503/504) are
   * retried up to `retry.attempts` times with exponential backoff.
   *
   * Generic over R only — we don't validate at runtime per the spike spec;
   * caller-cast is acceptable for proof-of-interface work.
   */
  private async rpc<R>(method: string, args: unknown[]): Promise<R> {
    const requestId = this.requestIdFactory?.();
    let lastError: BridgeRpcError | null = null;
    for (let attempt = 1; attempt <= this.retryAttempts; attempt++) {
      try {
        return await this.rpcOnce<R>(method, args, attempt, requestId);
      } catch (err) {
        if (!(err instanceof BridgeRpcError)) throw err;
        lastError = err;
        const exhausted = attempt >= this.retryAttempts;
        if (exhausted || !this.shouldRetry(err)) {
          throw err;
        }
        // Exponential backoff capped by maxDelayMs; optionally jittered.
        const base = Math.min(
          this.retryBackoffMs * Math.pow(2, attempt - 1),
          this.retryMaxDelayMs,
        );
        const delay = this.retryJitter ? Math.random() * base : base;
        await sleep(delay);
      }
    }
    // Unreachable — the loop either returns or throws — but TS needs it.
    /* istanbul ignore next */
    throw lastError ?? new BridgeRpcError(method, 0, 'unreachable retry loop');
  }

  /**
   * Single-attempt RPC. Emits onRequestStart/onRequestEnd at the wire
   * boundary; never throws synchronously past the hook layer (errors
   * always become BridgeRpcError).
   */
  private async rpcOnce<R>(method: string, args: unknown[], attempt: number, requestId?: string): Promise<R> {
    const url = `${this.workerBaseUrl}/internal/pipeline/${method}`;
    const body = JSON.stringify({ args });
    const headers: Record<string, string> = {
      'Content-Type': 'application/json',
    };
    if (this.signOpts) {
      headers[SERVICE_AUTH_HEADER] = signEnvelope(body, this.signOpts);
    }
    if (requestId) {
      headers['X-Request-Id'] = requestId;
    }

    const startedAtMs = Date.now();
    safeInvoke(this.onRequestStart, { method, attempt, startedAtMs, requestId }, 'onRequestStart');

    let response: Response;
    try {
      response = await this.fetchImpl(url, {
        method: 'POST',
        headers,
        body,
        signal: AbortSignal.timeout(this.timeoutMs),
      });
    } catch (err) {
      // AbortError (from AbortSignal.timeout) and network errors both land
      // here. Preserve the original error name so callers can distinguish
      // timeout from connection refused.
      const cause = err as Error;
      const name = cause?.name ?? 'Error';
      const msg = cause?.message ?? String(err);
      const wrapped = new BridgeRpcError(method, 0, `${name}: ${msg}`, { cause });
      this.emitEnd(method, attempt, startedAtMs, 0, wrapped, requestId);
      throw wrapped;
    }

    if (!response.ok) {
      let parsed: unknown;
      try {
        parsed = await response.json();
      } catch {
        parsed = undefined;
      }
      const msg =
        parsed && typeof parsed === 'object' && 'error' in parsed
          ? (((parsed as { error?: { message?: string } }).error?.message) ?? response.statusText)
          : response.statusText;
      const wrapped = new BridgeRpcError(method, response.status, msg, { body: parsed });
      this.emitEnd(method, attempt, startedAtMs, response.status, wrapped, requestId);
      throw wrapped;
    }

    let parsed: unknown;
    try {
      parsed = await response.json();
    } catch (err) {
      const wrapped = new BridgeRpcError(method, response.status, 'invalid JSON in response', {
        cause: err,
      });
      this.emitEnd(method, attempt, startedAtMs, response.status, wrapped, requestId);
      throw wrapped;
    }
    this.emitEnd(method, attempt, startedAtMs, response.status, undefined, requestId);
    // The wire format wraps the return value in `{ result }`. `undefined`
    // returns (void methods) round-trip as missing-key, which `as R` casts
    // to `undefined` — fine for the spike.
    return (parsed as { result?: R }).result as R;
  }

  private emitEnd(
    method: string,
    attempt: number,
    startedAtMs: number,
    status: number | undefined,
    error: BridgeRpcError | undefined,
    requestId?: string,
  ): void {
    if (!this.onRequestEnd) return;
    const exhausted = attempt >= this.retryAttempts;
    const willRetry = !!error && !exhausted && this.shouldRetry(error);
    const retriesExhausted = !!error && exhausted && this.retryAttempts > 1;
    safeInvoke(
      this.onRequestEnd,
      {
        method,
        attempt,
        durationMs: Date.now() - startedAtMs,
        status,
        error,
        willRetry,
        ...(retriesExhausted ? { retriesExhausted } : {}),
        ...(requestId !== undefined ? { requestId } : {}),
      },
      'onRequestEnd',
    );
  }

  // -------------------------------------------------------------------
  // PipelineBridge surface
  // -------------------------------------------------------------------

  async trigger(args: {
    pipelineId: string;
    definition?: unknown;
    triggerPayload?: unknown;
    triggeredBy: { userId: string };
    breakpoints?: string[];
  }): Promise<{ runId: string }> {
    return this.rpc<{ runId: string }>('trigger', [args]);
  }

  // Per the interface this is sync `void`. We fire-and-await internally so
  // failures still surface to callers via the returned promise being
  // observed by `void` patterns — matching how createBridge.ts handles it.
  async resolveBreakpoint(
    runId: string,
    stepId: string,
    action: 'continue' | 'step_over' | 'resume_all' = 'continue',
  ): Promise<void> {
    await this.rpc<void>('resolveBreakpoint', [runId, stepId, action]);
  }

  async resumeFromStep(
    runId: string,
    fromNodeId: string,
    options?: { breakpoints?: string[]; allowCompleted?: boolean },
  ): Promise<unknown> {
    return this.rpc<unknown>('resumeFromStep', [runId, fromNodeId, options]);
  }

  async patchPausedContext(
    runId: string,
    stepId: string,
    patch: ContextPatch,
    appliedBy?: string,
  ): Promise<PatchResult> {
    return this.rpc<PatchResult>('patchPausedContext', [runId, stepId, patch, appliedBy]);
  }

  async revertContextPatch(
    runId: string,
    stepId: string,
    patchId: string,
  ): Promise<void> {
    await this.rpc<void>('revertContextPatch', [runId, stepId, patchId]);
  }

  async getRun(runId: string): Promise<PipelineRunSnapshot | null> {
    return this.rpc<PipelineRunSnapshot | null>('getRun', [runId]);
  }

  async getHistory(runId: string, fromVersion: number): Promise<BusEvent[]> {
    return this.rpc<BusEvent[]>('getHistory', [runId, fromVersion]);
  }

  async resolveApproval(
    runId: string,
    stepId: string,
    userId: string,
    decision: 'approve' | 'reject',
    comment?: string,
  ): Promise<void> {
    await this.rpc<void>('resolveApproval', [runId, stepId, userId, decision, comment]);
  }

  async listRuns(
    pipelineId: string,
    opts: { limit: number; cursor?: string },
  ): Promise<{ runs: PipelineRunSnapshot[]; nextCursor?: string }> {
    return this.rpc<{ runs: PipelineRunSnapshot[]; nextCursor?: string }>('listRuns', [
      pipelineId,
      opts,
    ]);
  }

  async listActiveRuns(): Promise<PipelineRunSnapshot[]> {
    return this.rpc<PipelineRunSnapshot[]>('listActiveRuns', []);
  }

  async cancelRun(runId: string, userId: string): Promise<void> {
    await this.rpc<void>('cancelRun', [runId, userId]);
  }

  async getPendingApprovals(): Promise<PendingApprovalRow[]> {
    return this.rpc<PendingApprovalRow[]>('getPendingApprovals', []);
  }

  // PipelineBridge declares this as `number | null` (sync). We expose an
  // async variant here because the value lives on the remote worker; the
  // interface allows sync returns but doesn't forbid async (TS structural
  // typing accepts `Promise<number | null>` for a method typed
  // `(): number | null` only via the union in some bridge methods — this
  // one is strict). Callers of this remote bridge must therefore treat
  // getLastEventAt as awaitable. Documented here so the eventual
  // setPipelineBridge wire-in either bumps the interface or wraps with a
  // cache.
  //
  // We satisfy the interface signature via a cast at the route boundary
  // (createBridge / setPipelineBridge wire-in is the responsibility of a
  // future, non-spike PR).
  async getLastEventAtAsync(): Promise<number | null> {
    return this.rpc<number | null>('getLastEventAt', []);
  }
  // Sync stub to satisfy the interface — returns `null` (caller should
  // prefer getLastEventAtAsync for the real value). Documented above.
  getLastEventAt(): number | null {
    return null;
  }

  async getMetrics(): Promise<PipelineBridgeMetrics> {
    return this.rpc<PipelineBridgeMetrics>('getMetrics', []);
  }

  async getDashboardData(): Promise<ApplicationModuleDashboardData> {
    return this.rpc<ApplicationModuleDashboardData>('getDashboardData', []);
  }

  /**
   * Inspector proxy — see the awkward-methods note at the top of this file.
   * Returns a stateful handle whose methods each translate to a single HTTP
   * call against the worker's inspector surface. Spike implements just
   * enough of the QueueInspector contract to demonstrate the pattern; the
   * full surface is left for the production wire-in.
   */
  getInspector(): QueueInspector<PipelineRunSnapshot> {
    if (this.inspectorProxy) return this.inspectorProxy;
    const rpc = this.rpc.bind(this);
    // Cast through unknown — real impl will need every QueueInspector
    // method; for the spike we just prove the shape is reachable.
    this.inspectorProxy = {
      paginatePending: (opts: unknown) =>
        rpc('inspector.paginatePending', [opts]),
      peekPending: (opts: unknown) => rpc('inspector.peekPending', [opts]),
      listInflight: (opts: unknown) => rpc('inspector.listInflight', [opts]),
      findStuckLeases: (opts: unknown) =>
        rpc('inspector.findStuckLeases', [opts]),
      summarizeQueue: (opts: unknown) =>
        rpc('inspector.summarizeQueue', [opts]),
      aggregateFailures: (opts: unknown) =>
        rpc('inspector.aggregateFailures', [opts]),
    } as unknown as QueueInspector<PipelineRunSnapshot>;
    return this.inspectorProxy;
  }

  /**
   * DLQ proxy — same awkward-shape note as `getInspector`. Returns `null`
   * to mean "no DLQ wired"; once the worker is real, this becomes another
   * proxy handle whose verbs map to per-method HTTP calls. Spike returns
   * `null` so routes that null-check the DLQ (every existing call site)
   * still behave correctly.
   */
  getDLQ(): DeadLetterQueue<DCBusEvent> | null {
    return null;
  }
}
