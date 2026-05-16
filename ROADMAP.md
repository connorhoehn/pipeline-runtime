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

Current HEAD: `e3089f7`

## Near-term queue (pre-v1.0)

### Phase R1: Agent context bootstrap (current)
- [x] CLAUDE.md — architecture summary, deps, dev commands, conventions
- [ ] ROADMAP.md — this file
- [ ] .agent/CONSTITUTION.md — agent north star + self-driven backlog

### Phase R2: Bridge-types graduate
Mirror types in `src/bridge-types.ts` (`ContextPatch`, `PatchResult`,
`JsonPatchOperation`) exist because the pinned `distributed-core` tag
(v0.19.4) doesn't yet re-export them. Once `distributed-core` tags a release
that re-exports them, switch to direct imports and delete the local mirrors.
This is a chore with no public API change — consumers see no diff.

**Acceptance:** `src/bridge-types.ts` contains only types sourced from
`distributed-core` (or is deleted); local mirrors removed; tests still pass.

### Phase R3: Singleton accessors removal (v2 prep)
`setPipelineBridge` / `getPipelineBridge` are legacy process-local singleton
accessors marked INTERNAL. Slated for removal in v2. Pre-removal: audit
`platform-api` and `pipeline-worker` for any remaining usages; issue handoffs
to migrate callers to explicit bridge passing before the v2 tag.

**Acceptance:** both consumers confirmed off the singletons; deprecation
notice in next minor bump.

### Phase R4: Hardening toward v1.0 stable
- Retry exhaustion event (emit on final failure, not just each attempt)
- Worker-router timeout middleware (configurable, defaults to 30 s per RPC)
- Worker-router request-id propagation (read `X-Request-Id`, pass to underlying bridge call, include in response and log)
- Structured logging on the worker side (pino logger required by `WorkerRouterOptions`)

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
