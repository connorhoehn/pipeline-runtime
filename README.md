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

## Versioning

Pre-1.0. Consumers pin specifically (no `^` ranges) until 1.0.
