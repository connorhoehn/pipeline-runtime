# @connorhoehn/pipeline-runtime

Shared pipeline bridge wire — the contract platform-api and pipeline-worker
both implement (one as client, one as server).

## Surface

| Export | Used by | Role |
|---|---|---|
| `PipelineBridge` (type) | both | The 16-method interface routes call |
| `HTTPPipelineBridge` | platform-api | Client — forwards method calls over HTTP |
| `createWorkerRouter` | pipeline-worker | Server — Express Router exposing `POST /internal/pipeline/<method>` |
| `wirePipelineBridge` | both | Env-var selector between remote (HTTPPipelineBridge) and in-process (caller's bootstrap) |
| `BridgeRpcError` | both | Typed error from HTTPPipelineBridge for non-2xx / network / timeout |

## Wire format

```
POST <workerBaseUrl>/internal/pipeline/<methodName>
Content-Type: application/json
X-Service-Auth: v1.<svc>.<ts>.<base64url-hmac>   (optional)

{ "args": [...] }
```

Success: `{ "result": <value> }` with 200.
Error: non-2xx with `{ "error": { "message": "..." } }`.

Optional HMAC signing via `@connorhoehn/service-runtime`'s
`signEnvelope` / `verifyEnvelope`. When `verifyOpts` is configured on
`createWorkerRouter`, the middleware verifies the `X-Service-Auth`
header on every request.

## wirePipelineBridge

```ts
const wiring = wirePipelineBridge({
  log: pinoLogger,
  inProcessBootstrap: async () => {
    // Caller-specific. Construct the in-process bridge however you like.
    const module = await bootstrapPipeline({ ... });
    return { bridge: createBridge(module, ...), shutdown: module.stop };
  },
});

const bridge = await wiring.ready;
// register `bridge` with route layer
```

Env vars (read from `process.env` unless `env:` is provided):
- `PIPELINE_WORKER_URL` — enables remote mode when set
- `PIPELINE_WORKER_SECRET` — enables HMAC signing
- `PIPELINE_WORKER_SERVICE_ID` — service-id claim (default `platform-api`)
- `PIPELINE_WORKER_TIMEOUT_MS` — per-RPC timeout (default 5000ms)

## Adopters

| Service | Role | M4.3c status |
|---|---|---|
| platform-api | HTTPPipelineBridge (client when remote-mode) | migrating |
| pipeline-worker | createWorkerRouter (server) | wiring |

## Observability hooks

Both `HTTPPipelineBridge` and `createWorkerRouter` accept optional
`onRequestStart` / `onRequestEnd` callbacks. Consumers can wire these
to OpenTelemetry, prom-client, or any other observability stack without
this package taking a hard dep on instrumentation.

Client side (`HTTPPipelineBridge`):

```ts
const bridge = new HTTPPipelineBridge({
  workerBaseUrl,
  onRequestStart: ({ method, attempt }) => meter.startSpan(`${method}#${attempt}`),
  onRequestEnd: ({ method, attempt, durationMs, status, error, willRetry }) => {
    meter.endSpan({ method, attempt, durationMs, status, error });
  },
});
```

Server side (`createWorkerRouter`):

```ts
const router = createWorkerRouter(bridge, {
  onRequestStart: ({ method, kind }) => log.debug({ method, kind }, 'rpc.start'),
  onRequestEnd: ({ method, status, durationMs, error }) => {
    metrics.observe({ method, status, durationMs });
    if (error) log.error({ method, error }, 'rpc.failed');
  },
});
```

Hook errors are swallowed via `process.emitWarning` — observability
MUST NOT corrupt the wire path.

## Retry policy

`HTTPPipelineBridge` accepts an optional
`retry: { attempts, backoffMs?, shouldRetry? }`. Disabled by default.
When enabled, the bridge retries on network / timeout (status 0) and on
502/503/504 with exponential backoff. 4xx is never retried — those are
caller errors.

## Versioning

Pre-1.0. Consumers pin specifically (no `^` ranges) until 1.0.

### v1.0 stable surface (locked, additive changes only)

- `PipelineBridge`, `PipelineBridgeMetrics` (types)
- `HTTPPipelineBridge`, `HTTPPipelineBridgeOptions`, `BridgeRpcError`
- `BridgeRetryOptions`, `BridgeRequestStartEvent`, `BridgeRequestEndEvent`
- `createWorkerRouter`, `WorkerRouterOptions`
- `WorkerRequestStartEvent`, `WorkerRequestEndEvent`
- `wirePipelineBridge`, `WirePipelineBridgeOptions`,
  `WirePipelineBridgeResult`, `InProcessBootstrap`

### Internal (subject to change without a major bump)

- Local mirror of `BusEvent`, `PipelineRunSnapshot`, `JsonPatchOperation`,
  `ContextPatch`, `PatchResult`, `PendingApprovalRow` — will switch to
  direct re-export from distributed-core once the pin advances.
- `setPipelineBridge` / `getPipelineBridge` — process-local singleton
  accessor for legacy bootstrap shapes; slated for removal in v2.
