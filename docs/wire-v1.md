# Pipeline-Runtime Wire Protocol — v1

> Authoritative spec for the HTTP wire used between `platform-api` (client)
> and `pipeline-worker` (server). Consumers outside the Node.js ecosystem
> can implement either side using this document alone.
>
> Status: **STABLE** — all shapes in this document are locked for the v1.0
> release of `@connorhoehn/pipeline-runtime`. Additive changes (new
> optional fields) are allowed without a version bump. Removing or
> renaming a field requires advancing to `wire-v2`.

---

## Transport

All bridge methods are exposed as HTTP POSTs on a single base URL.

```
POST {workerBaseUrl}/internal/pipeline/{methodName}
Content-Type: application/json
```

The `{workerBaseUrl}` is supplied by the client (e.g. `http://pipeline-worker:8088`).
`{methodName}` matches the `PipelineBridge` method name exactly (camelCase).

---

## Request envelope

Every call uses the same envelope regardless of method:

```json
{ "args": [ arg0, arg1, ... ] }
```

- `args` is an array of positional arguments, in the same order as the
  TypeScript method signature.
- Methods with no arguments send `{ "args": [] }` (or omit `args` — the
  server treats a missing/null `args` as an empty array).
- Arguments are plain JSON — no enveloping of individual args.

### Example — `trigger`

TypeScript signature:
```ts
trigger(args: {
  pipelineId: string;
  definition?: PipelineDefinition;
  triggerPayload?: unknown;
  triggeredBy: { userId: string };
  breakpoints?: string[];
}): Promise<{ runId: string }>
```

Wire request:
```json
{
  "args": [{
    "pipelineId": "my-pipeline",
    "triggeredBy": { "userId": "u-abc" }
  }]
}
```

### Example — `getRun`

TypeScript signature: `getRun(runId: string): Promise<PipelineRunSnapshot | null>`

Wire request:
```json
{ "args": ["run-xyz"] }
```

---

## Response envelope — success

HTTP 200 with:
```json
{ "result": <returnValue> }
```

`result` is the method's return value serialized as JSON. For methods
that return `void`, `result` is `null`. For methods that return `null`
(e.g. `getRun` when the run doesn't exist), `result` is also `null`.

### Example — `trigger` success

```json
{ "result": { "runId": "run-abc123" } }
```

### Example — `getRun` not found

HTTP 200:
```json
{ "result": null }
```

---

## Response envelope — error

Non-2xx with:
```json
{ "error": { "message": "human-readable description" } }
```

| Status | Meaning |
|--------|---------|
| `400`  | Malformed request (missing required field, invalid enum, etc.) |
| `401`  | HMAC verification failed (when signing is enabled) |
| `422`  | Validation error in bridge logic (e.g. patch applied to non-paused run) |
| `500`  | Unhandled exception in bridge method |
| `501`  | Method not implemented on this bridge (optional method absent) |
| `504`  | Bridge call exceeded `timeoutMs` deadline |

The `message` field is free-form text. Clients must not parse it
programmatically — use the HTTP status to branch logic.

---

## Authentication (optional)

When `PIPELINE_WORKER_SECRET` is set, the client stamps every request
with an HMAC envelope header:

```
X-Service-Auth: v1.<serviceId>.<unixTimestampSeconds>.<base64url-hmac-sha256>
```

- `serviceId` — caller identity (default `platform-api`, overridable via
  `PIPELINE_WORKER_SERVICE_ID`).
- `unixTimestampSeconds` — seconds since Unix epoch (UTC).
- `hmac-sha256` — HMAC-SHA256 over `v1.<serviceId>.<timestamp>` using the
  shared secret.

The server verifies the signature and rejects with 401 if:
- The header is absent (when `verifyOpts` is configured).
- The HMAC does not verify.
- The timestamp is outside the clock-skew tolerance window (default ±30 s).
- The `serviceId` is not in the `allowedServices` list.

HMAC is implemented via `@connorhoehn/service-runtime`'s
`signEnvelope` / `verifyEnvelope`. The shared secret is rotatable —
`verifyOpts.secret` accepts a string array; verification succeeds if any
secret matches.

---

## Distributed tracing (optional)

The client may stamp an idempotency / trace correlation header:

```
X-Request-Id: <opaque string>
```

When present, the server:
1. Echoes it on the response (`X-Request-Id: <same value>`).
2. Surfaces it in `WorkerRequestStartEvent.requestId` and
   `WorkerRequestEndEvent.requestId` for the `onRequestEnd` hook.

The client generates request IDs via `HTTPPipelineBridgeOptions.requestIdFactory`.
The same ID is reused across retries for the same logical call.

---

## Method reference

All 16 `PipelineBridge` methods plus the getDLQ presence route and 6 inspector
sub-routes.

### Top-level methods (POST /internal/pipeline/{method})

| Method | Args (positional) | Returns |
|--------|------------------|---------|
| `trigger` | `{ pipelineId, definition?, triggerPayload?, triggeredBy, breakpoints? }` | `{ runId: string }` |
| `getRun` | `runId: string` | `PipelineRunSnapshot \| null` |
| `getHistory` | `runId: string, fromVersion: number` | `BusEvent[]` |
| `resolveApproval` | `runId, stepId, userId, decision, comment?` | `void` |
| `resolveBreakpoint` | `runId, stepId, action?` | `void` |
| `resumeFromStep` | `runId, fromNodeId, options?` | `unknown` |
| `patchPausedContext` | `runId, stepId, patch: ContextPatch, appliedBy?` | `PatchResult` |
| `revertContextPatch` | `runId, stepId, patchId` | `void` |
| `listRuns` | `pipelineId, { limit, cursor? }` | `{ runs, nextCursor? }` |
| `listActiveRuns` | _(none)_ | `PipelineRunSnapshot[]` |
| `cancelRun` | `runId, userId` | `void` |
| `getPendingApprovals` | _(none)_ | `PendingApprovalRow[]` |
| `getLastEventAt` | _(none)_ | `number \| null` |
| `getMetrics` | _(none)_ | `PipelineBridgeMetrics` |
| `getDashboardData` | _(none)_ | `ApplicationModuleDashboardData` |
| `getDLQ` | _(none)_ | `null` (not wired) or `{}` (wired) |

### Inspector sub-routes (POST /internal/pipeline/inspector.{verb})

The inspector is a stateful `QueueInspector<PipelineRunSnapshot>` vended
by the bridge. Each verb maps to one HTTP call. Args are passed as a
single positional argument:

```json
{ "args": [{ ...verbOptions }] }
```

| Verb | First arg type |
|------|---------------|
| `paginatePending` | `PaginatePendingOptions` |
| `peekPending` | `ListPendingOptions` |
| `listInflight` | `ListInflightOptions` |
| `findStuckLeases` | `FindStuckLeasesOptions` |
| `summarizeQueue` | `SummarizeQueueArgs` |
| `aggregateFailures` | `AggregateFailuresOptions` |

When `bridge.getInspector` is absent, all inspector routes return 501.

---

## Retry semantics (client side)

`HTTPPipelineBridge` retries on:
- Network / connection errors (status 0)
- `502 Bad Gateway`, `503 Service Unavailable`, `504 Gateway Timeout`

Never retried:
- `4xx` status codes (caller error — retrying won't help)
- `500 Internal Server Error` (server error — retrying might cause duplication)

Backoff: exponential (`backoffMs * 2^(attempt-1)`), capped at `maxDelayMs`
when set. With `jitter: true`, applies full jitter (`Math.random() * delay`)
to spread retry storms.

The `BridgeRequestEndEvent.retriesExhausted` flag is set to `true` when
all configured retry attempts are exhausted before a success. Absent on
success or single-attempt failures.

---

## Schema evolution rules

1. **Additive only within a wire version.** New optional fields in request
   or response objects may be added without bumping the wire version.
2. **No field removal or rename** within v1 — that requires a `wire-v2`
   spec and a major version bump of this package.
3. **`args` array length is fixed** per method. Adding a new optional
   trailing argument is additive (server ignores extra args it doesn't
   understand; client omits args beyond what the server version supports).
4. **Status codes are stable.** New status codes may be added; existing
   ones will not be reused with a different meaning.
5. **HMAC scheme is stable.** The `v1.` prefix in `X-Service-Auth` is the
   version tag; future signing algorithms use a different prefix.
