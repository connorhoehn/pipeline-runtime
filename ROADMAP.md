# pipeline-runtime Roadmap

> Authoritative source. Written 2026-05-16 as part of the M4 platform bootstrap.
> pipeline-runtime is the **wire library** for the M4 platform milestone — the
> future split of the in-process pipeline executor (today embedded in `platform-api`)
> into a standalone `pipeline-worker` deployable.

## Charter (one paragraph)

pipeline-runtime owns the `PipelineBridge` interface (16 methods: trigger,
run lifecycle, approvals, paused-context patches, inspector, DLQ, dashboard)
plus the two halves of the wire that implement it. The library solves one
problem: both `platform-api` (the M4 owner side) and the future `pipeline-worker`
(the M4 extracted-runtime side) must speak the same RPC wire without coupling
directly to each other. This package is that wire. It is small, stable, and
dependency-light by design — today's in-process path and tomorrow's extracted
runtime share call sites.

## Platform milestone context

```
M1: event-catalog    — cross-service event declaration & validation   [landed]
M2: message-queue    — durable SQS-style backbone                     [in flight]
M3: gateway split    — edge-gateway + realtime-fanout                  [queued]
M4: pipeline-worker  — extract in-process executor into standalone     [this repo's target]
```

pipeline-runtime gates M4. `platform-api` imports it today for remote-mode
readiness; `pipeline-worker` will import it to mount the server side of the
wire. Until M4 ships, this library is pre-production but actively used.

## Version baseline — v0.1.0 (wave8-a, 2026-05-??)

First tagged release. Ships the complete wire:

- ✅ `PipelineBridge` interface — 16-method contract
- ✅ `HTTPPipelineBridge` — client half; serializes args, POSTs `/internal/pipeline/<method>`, returns `result` or throws `BridgeRpcError`
- ✅ `createWorkerRouter` — server half; Express `Router` mounting all 16 methods against an in-process bridge
- ✅ `wirePipelineBridge` — env-var-gated selector; `PIPELINE_WORKER_URL` → HTTP client, else → in-process bootstrap callback
- ✅ HMAC signing via `service-runtime`'s `signEnvelope` / `verifyEnvelope`
- ✅ `onRequestStart` / `onRequestEnd` observability hooks on both client and server
- ✅ `BridgeRpcError` with HTTP status passthrough
- ✅ Retry policy (`BridgeRetryOptions`) on client
- ✅ 4 test suites, 75 tests (http-bridge, worker-router, wire-bridge, observability & failure modes)
- ✅ ESLint v9 + vitest-ban rule
- ✅ TypeScript ~5.6.3 strict mode
- ✅ `distributed-core` pinned to v0.19.4; `service-runtime` pinned to v0.1.1

## Wave history (post-v0.1.0)

| Wave | Commit | Change |
|------|--------|--------|
| wave9-a | `1941ed9` | Bump distributed-core to v0.19.2 |
| wave9-c | `92870d9` | Import `SERVICE_AUTH_HEADER` from service-runtime |
| wave10-c | `cddb481` | Bump distributed-core to v0.19.3 |
| wave10-d | `866291d` | Pin service-runtime to `#v0.1.1` (replace wildcard) |
| wave11-b | `5b292a0` | Standardize TypeScript to `~5.6.3` |
| wave11-e | `dd85860` | Install ESLint v9 + vitest-ban rule |
| wave13-c | `e3089f7` | Bump distributed-core to v0.19.4 |
| wave14-a | `dc60cce` | Add agent context bootstrap files (CLAUDE.md, ROADMAP.md, CONSTITUTION.md) |
| wave14-b | `8ede29c` | worker-router: propagate X-Request-Id for distributed tracing |
| wave14-c | `1980772` | worker-router: configurable per-RPC timeout middleware |
| wave14-d | `d39a6ea` | http-bridge: add retriesExhausted flag to BridgeRequestEndEvent |
| wave14-e | `984e3df` | bridge-types: mark setPipelineBridge/getPipelineBridge @deprecated |
| wave14-f | `8d374f8` | worker-router: structured pino logging for RPC dispatch |
| wave14-g | `ac3a8d7` | http-bridge: client-side X-Request-Id stamping via requestIdFactory |
| wave14-h | `729dd0e` | docs: update ROADMAP + CONSTITUTION for wave14 |
| wave14-i | `44cb13c` | http-bridge: add BridgeRpcError.toJSON() for structured logger compatibility |
| wave14-j | `6a54d0e` | http-bridge: add maxDelayMs cap to BridgeRetryOptions backoff |
| wave14-k | `7908618` | docs: backlog cleanup after wave14-i/j |
| wave14-l | `b52c4ef` | http-bridge: add jitter option to BridgeRetryOptions |
| wave14-m | `3826ce7` | test: composite wave14 smoke test (wire-bridge) |

Current HEAD: `3826ce7`

## Near-term queue (pre-v1.0)

### Phase R1: Agent context bootstrap ✅
- [x] CLAUDE.md — architecture summary, deps, dev commands, conventions
- [x] ROADMAP.md — this file
- [x] .agent/CONSTITUTION.md — agent north star + self-driven backlog

### Phase R2: Bridge-types graduate (blocked)
Mirror types in `src/bridge-types.ts` (`ContextPatch`, `PatchResult`,
`JsonPatchOperation`) exist because the pinned `distributed-core` tag
(v0.19.4) doesn't yet re-export them. Once `distributed-core` tags a release
that re-exports them, switch to direct imports and delete the local mirrors.
This is a chore with no public API change — consumers see no diff.

**Acceptance:** `src/bridge-types.ts` contains only types sourced from
`distributed-core` (or is deleted); local mirrors removed; tests still pass.
**Blocked:** waiting for distributed-core pin to advance past v0.19.4.

### Phase R3: Singleton accessors removal (v2 prep) ✅
`setPipelineBridge` / `getPipelineBridge` deprecated with `@deprecated` JSDoc
(commit 984e3df). Handoffs sent to platform-api and pipeline-worker.
Removal itself is a v2 item.

### Phase R4: Hardening toward v1.0 stable ✅
- [x] Retry exhaustion event — `retriesExhausted?: boolean` on `BridgeRequestEndEvent` (commit d39a6ea)
- [x] Worker-router timeout middleware — `timeoutMs?: number` on `WorkerRouterOptions` (commit 1980772)
- [x] Worker-router request-id propagation — `X-Request-Id` echo + `requestId` in hook events (commit 8ede29c)
- [x] Structured logging on the worker side — pino `debug`/`info`/`warn` in dispatch loops (commit 8d374f8)

### Phase R4+: Beyond-roadmap additions (wave14)
- [x] `HTTPPipelineBridgeOptions.requestIdFactory` — client-side `X-Request-Id` stamping + `requestId` in client hook events (commit ac3a8d7)

## Blocked / deferred

- **`pipeline-worker` wiring** — `pipeline-worker` hasn't landed yet; the
  server side of this library is untested end-to-end. Unblocked when `pipeline-worker`
  is bootstrapped and begins importing `createWorkerRouter`.
- **Cross-region / multi-worker** — not on the roadmap. Single-region,
  single-worker-process model until the platform scales past current capacity.

## v1.0 definition of done

- All STABLE exports locked (no signature changes without a major bump).
- `platform-api` consuming `HTTPPipelineBridge` in production-path (not just
  a flag-gated code path).
- `pipeline-worker` consuming `createWorkerRouter` in its bootstrap.
- 100% branch coverage on the wire (client + server + selector).
- Phase R2 and R3 complete (no local mirrors, no singleton accessors).
- Handoffs sent to all consumers on any STABLE-surface change.
