# pipeline-runtime Roadmap

> Authoritative source. Written 2026-05-16 as part of the M4 platform bootstrap;
> rewritten 2026-08-16 after M4 was abandoned.
> pipeline-runtime is the **shared pipeline contract** for the in-process
> pipeline tier — the `PipelineBridge` interface, the canonical pipeline types,
> and the startup wiring that constructs the bridge.

## Charter (one paragraph)

pipeline-runtime owns the `PipelineBridge` interface (trigger, run lifecycle,
approvals, paused-context patches, inspector, DLQ, dashboard), the canonical
`PipelineRun` / `PipelineStep` / `PipelineContext` / `PipelineResult` types,
and `wirePipelineBridge`. It solves one problem: `platform-api`'s route layer
and `distributed-core`'s executor need a single agreed shape to pass pipeline
state through, owned by neither of them. It is small, stable, and
dependency-light by design — one peer dependency, no transport, no service.

## Platform milestone context

```
M1: event-catalog    — cross-service event declaration & validation   [landed]
M2: message-queue    — durable SQS-style backbone                     [in flight]
M3: gateway split    — edge-gateway + realtime-fanout                  [queued]
M4: pipeline-worker  — extract in-process executor into standalone     [ABANDONED]
```

**M4 was abandoned.** The `pipeline-worker` deployable was decommissioned
2026-05-19 (`websocket-gateway` commit `7676f4a`) and `platform-api` absorbed
the pipeline runtime in-process via `wirePipelineBridge({inProcessBootstrap})`.
This package no longer gates a milestone; it is a live contract library with
one consumer. The HTTP transport built for M4 was removed in 0.5.0 and is
recoverable from git history at tag `v0.4.0`.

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
| wave14-n | `ebafa12` | docs: final wave14 backlog sync |
| wave15-a | `f9b547b` | docs: add CHANGELOG.md (v0.1.0 + v0.2.0 release notes) |
| wave15-b | `6e3ce2d` | chore: bump DC peer v0.19.4→v0.19.7; version 0.2.0 |
| wave15-c | `4702535` | fix: update DC imports to sub-paths for v0.19.7 compat; retag v0.2.0 |
| wave15-d | `2b1af98` | chore: bump service-runtime peer v0.1.1→v0.1.6 |
| wave15-e | `4962221` | docs: graduate mirror types to STABLE classification |
| wave15-f | `d2072c0` | test: add e2e contract test (pipeline-worker in-process ↔ HTTPPipelineBridge) |
| wave15-g | `6a56748` | feat: add getDLQ presence route to worker-router |
| wave15-h | `f7088ae` | docs: add docs/wire-v1.md versioned wire format spec |
| wave15-i | `3688879` | chore: bump version to 0.2.1; tag v0.2.1 |
| wave16-a | `54b411d` | docs: v0.2.1 backlog sync — CHANGELOG, ROADMAP, CONSTITUTION |
| wave16-b | `6f05bc3` | test: fill branch coverage gaps — error paths + optional branches |
| wave16-c | `8eb5df4` | test: cover remaining DISPATCH lambdas + inspector proxy methods |
| wave17-a | `c027563` | test: cover remaining ternary branches + hook-throw catch paths |
| wave17-b | `21093a9` | test+docs: close 3 remaining http-bridge.ts branch gaps + wave17 doc sync |
| wave18-a | `d8e05e9` | feat: Phase R2 complete — remove ContextPatch/PatchResult/JsonPatchOperation local mirrors; re-export from DC |
| wave18-b | `819ec52` | docs: update ROADMAP with wave18-a SHA |
| wave18-c | `cb718bf` | docs: wave18 backlog sync — fix stale CONSTITUTION mirror note + ROADMAP HEAD |
| wave19-a | `aab6a62` | chore: bump service-runtime peer pin v0.1.6 → v0.1.14; migrate Logger imports; v0.2.3 |
| wave19-b | `711dfec` | docs: wave19-a doc sync — ROADMAP + CONSTITUTION for v0.2.3 |
| wave19-c | `3b6a68a` | docs(CLAUDE.md): fix stale deps section — v0.1.14 pin + Phase R2 complete note |
| wave20-a | `d5890ef` | chore: bump DC peer pin v0.19.7 → v0.20.0; drop circular file:../pipeline-worker dev-link; v0.3.0 |
| wave20-b | `4b28570` | chore: bump service-runtime peer v0.1.14 → v0.1.18; v0.3.1 |
| wave20-c | `17b05bb` | docs(constitution): refresh current-phase — v0.3.1, sr v0.1.18, dc v0.20.0 |
| wave21-a | `9f9e665` | feat(worker-router): startup secret guard + bump service-runtime v0.1.18 → v0.1.24; v0.3.2 |
| wave21-b | `f2f3c16` | docs: wave21-a SHA fixup + wave20-b/c catch-up |
| wave22-a | `9f9da86` | release: v0.3.3 — deprecate HTTP transport surface (pipeline-worker decommissioned) |
| wave22-b | `156d2a0` | fix(deps): bump distributed-core v0.20.0 → v0.31.0 |
| wave22-c | `83b71d5` | feat(types): canonical PipelineRun/Step/Context/Result types |
| wave22-d | `3ea278f` | feat(approval): PipelineApprovalStateMachine + ApprovalStore |
| wave22-e | `b334478` | release: v0.4.0 — approval state machine |
| wave22-f | `ed9e4ee` | chore(deps): bump service-runtime v0.1.24 → v0.2.0 |
| wave22-g | `ac56ee9` | chore(deps): pin reconcile — DC v0.37.0, SR v0.2.4 |
| wave22-h | `6237e17` | chore(deps): pin reconcile #2 — DC v0.37.2 (broke the lockfile; fixed in wave23-a) |
| wave23-a | `f0be496` | **feat!: v0.5.0 — remove HTTP transport, drop 3 of 4 peers, repair lockfile** |
| wave23-b | `3978dec` | chore(deps): bump distributed-core v0.37.2 → v0.41.0 |
| wave23-c | `c9da627` | **feat!: v0.6.0 — remove the zero-consumer approval state machine** |
| wave23-d | `009f7fa` | docs: correct the service-runtime fix version + record consumer repoint |
| wave24-a | `a755b98` | **feat!: v1.0.0 — remove the singleton, lock the surface, repair coverage** |

## Dormancy note

No commits between **2026-05-22** and **2026-08-16** (~3 months). During that
window the ecosystem moved: `distributed-core` advanced v0.37.2 → v0.41.0,
`service-runtime` v0.2.4 → v0.3.1 (with a subpath-convention change in v0.3.0),
and `platform-api` continued shipping through 2026-06-13. Waves 22-f through
22-h were committed but **never tagged**, so `platform-api` — pinned at
`v0.4.0` — could not reach them.

## Near-term queue (pre-v1.0)

### Phase R1: Agent context bootstrap ✅
- [x] CLAUDE.md — architecture summary, deps, dev commands, conventions
- [x] ROADMAP.md — this file
- [x] .agent/CONSTITUTION.md — agent north star + self-driven backlog

### Phase R2: Bridge-types graduate ✅
`ContextPatch`, `PatchResult`, and `JsonPatchOperation` were local mirrors in
`src/bridge-types.ts`. In wave18-a these mirrors were removed; the types are
now imported directly from `distributed-core/applications/pipeline` (which
re-exports them via `export * from './types'`). All three types remain STABLE
public exports of `pipeline-runtime` — the import path for consumers is
unchanged. Shipped as v0.2.2.

### Phase R3: Singleton accessors removal (v2 prep) ✅
`setPipelineBridge` / `getPipelineBridge` deprecated with `@deprecated` JSDoc
(commit 984e3df). Handoffs sent to platform-api and pipeline-worker.
Removal itself is a v2 item.

### Phase R4: Hardening toward v1.0 stable ✅
- [x] Retry exhaustion event — `retriesExhausted?: boolean` on `BridgeRequestEndEvent` (commit d39a6ea)
- [x] Worker-router timeout middleware — `timeoutMs?: number` on `WorkerRouterOptions` (commit 1980772)
- [x] Worker-router request-id propagation — `X-Request-Id` echo + `requestId` in hook events (commit 8ede29c)
- [x] Structured logging on the worker side — pino `debug`/`info`/`warn` in dispatch loops (commit 8d374f8)

### Phase R5: wave15 additions ✅
- [x] CHANGELOG.md in Keep-a-Changelog format (commit f9b547b)
- [x] DC peer pin v0.19.4 → v0.19.7 + sub-path import fix (commits 6e3ce2d, 4702535)
- [x] service-runtime peer pin v0.1.1 → v0.1.6 (commit 2b1af98)
- [x] v0.2.0 tag pushed on origin (commit 4702535)
- [x] Mirror types reclassified STABLE (commit 4962221)
- [x] E2e contract test — real pipeline-worker ↔ HTTPPipelineBridge (commit d2072c0)
- [x] getDLQ presence route on worker-router (commit 6a56748)
- [x] docs/wire-v1.md versioned wire spec (commit f7088ae)
- [x] v0.2.1 tag pushed on origin (commit 3688879)

### Phase R7: Lock the surface (v1.0.0) ✅
- [x] Remove the zero-consumer `setPipelineBridge` / `getPipelineBridge` singleton
- [x] Add `test/public-surface.test.ts` — asserts the export list directly
- [x] Repair coverage collection (ts-jest node10 resolution vs DC exports map)
- [x] 100% statement / branch / function / line coverage
- [x] `npm run build` cleans `dist/` so removed code cannot ship

### Phase R6: Shrink to the consumed surface (v0.5.0) ✅
- [x] Remove `http-bridge.ts` + `worker-router.ts` and their tests (3,925 LOC total)
- [x] Remove the remote branch of `wirePipelineBridge` and the `PIPELINE_WORKER_*` env vars
- [x] Remove `docs/wire-v1.md`
- [x] Drop `express`, `pino`, `@connorhoehn/service-runtime` peers
- [x] Add `BridgeLogger` structural logger to replace service-runtime's `Logger`
- [x] Repair the lockfile (`npm ci` was failing on both drift and a damaged node)
- [x] Advance the `distributed-core` pin v0.37.2 → v0.41.0 (wave23-b)
- [x] Remove the zero-consumer approval state machine (wave23-c, v0.6.0)

## Open work

Priority-ranked. Items 1–2 are the dig-out; 3–4 are the follow-through.

1. ~~**Tag v0.5.0 and repoint `platform-api`.**~~ ✅ wave23/wave24 — v0.5.0,
   v0.6.0, and v1.0.0 are tagged and pushed. The peer conflict is resolved:
   this package dropped the `service-runtime` peer entirely and moved DC to
   v0.41.0, which is also what platform-api now runs.

   **One loose end, needs the operator.** The platform-api edit (pin →
   `#v1.0.0`) is verified but left **uncommitted**: that repo had concurrent
   in-flight work from another session (event-catalog bump, DC bump,
   `postinstall` removal, service-runtime → v0.3.3) sitting in the same
   files, so committing would have swept up someone else's changes. Verified
   against a captured baseline — 27 typecheck errors before and after, zero
   new; 1,060 of 1,062 pipeline tests pass, and the 2 failures
   (`failureDetectorBridge`, `registerVisionHandlers`) reference no
   pipeline-runtime symbol and come from the DC v0.41.0 convergence.

2. ~~**Decide the fate of `PipelineApprovalStateMachine`.**~~ ✅ wave23-c —
   removed in 0.6.0 as a zero-consumer duplicate of DC's
   `PipelineApprovalManager`. The approval *types* were kept.

3. ~~**Advance the `distributed-core` pin to v0.41.0.**~~ ✅ wave23-b.
   Clean bump, no call-site changes. **Follow-on:** platform-api pins DC at
   `b4c936fb`, 17 commits behind v0.41.0 — it should advance too so both sides
   agree. Bundle this with the v0.5.0 repoint in item 1.

4. ~~**Report the `service-runtime` v0.2.4 `file:` bug upstream.**~~ ✅ Resolved
   2026-08-16 — no upstream work was needed. The bug (`"distributed-core":
   "file:../distributed-core"` shipped as a real dependency, unresolvable for
   any git consumer) affects **v0.2.4 and v0.3.0 only**; it was already fixed
   in **v0.3.1** (`8090af3`, 2026-06-06). The real action was consumer-side:
   `platform-api` was pinned to the broken v0.2.4 and could not `npm install`
   at all. Moved to v0.3.2. Never pin service-runtime v0.2.4 or v0.3.0.

## Blocked / deferred

- **Cross-region / multi-worker** — not on the roadmap. Single-region,
  single-process model.
- **Re-splitting the executor** — M4 is abandoned. If it ever returns, the
  transport is recoverable from tag `v0.4.0` rather than rewritten.

## v1.0 definition of done — MET (2026-08-16, wave24-a)

- All STABLE exports locked (no signature changes without a major bump). ✅
  Enforced by `test/public-surface.test.ts`, not just by convention.
- `platform-api` consuming a tagged release that matches its own peer pins.
  ✅ verified; commit pending operator (see Open work #1).
- Approval-surface question resolved. ✅ wave23-c
- Phase R2 complete (no local mirrors). ✅ wave18-a
- Phase R3 complete (no singleton accessors). ✅ wave24-a
- Phase R6 complete (surface shrunk to what is consumed). ✅ wave23-a
- Phase R7 complete (surface locked, 100% coverage). ✅ wave24-a
- Consumers notified on any STABLE-surface change. ✅ The 0.5.0 → 1.0.0
  upgrade was delivered directly: `platform-api` is pinned to `#v1.0.0`,
  installed, and green (its `382fb5a`).

  No hub record exists, and none is expected — **agent-hub was retired
  2026-08-16** (see the retirement note in `CLAUDE.md` / `CONSTITUTION.md`).
  Notification now means updating the consumer and saying so here, not filing
  a hub handoff.

## Post-1.0

The package is done in the sense that matters: it is 465 lines, one peer, one
consumer, and a locked surface. Future work should be reactive, not invented —
peer-pin advances, and additive changes when `platform-api` genuinely needs a
new shape. **Do not grow this package speculatively;** the 0.4.0 approval
state machine is the cautionary tale.

### 1.3.0 — `/durable` subpath (2026-11-04)

Consumer-driven (Studio now, platform-api next; plan in ai-3d-storymaker
`docs/studio-ux/11-shared-pipeline-stack.md`): durable run records, `RunStore`
(in-memory + JSON file + contract suite), the event fold, resume / re-run
state on DC 0.50.0 `rewindResumeState`, boot recovery and `DurableRunner`.
Follow-ups: Studio adapter onto its work ledger; platform-api
`RunRecordRepository` over DynamoDB running `runStoreContract`. The DC 0.50.0
dispose-during-approval-emit hang was fixed upstream in DC 0.50.1 (1.3.1).


### 1.5.0 — resumeFromStep fallback options, checkpointContext, trimRunLogs (2026-11-04)

Additive. The root `PipelineBridge.resumeFromStep` options type now carries
distributed-core 0.50's checkpoint-fallback fields (`allowStatuses`,
`definition`, `resumeState`, `runStatus`, `speedMultiplier`,
`preserveApprovals`). `/durable` gains `checkpointContext` (opt-in `false`)
and `trimRunLogs`. Package declared MIT.

**Handoff → platform-api:** bump the pipeline-runtime pin to `v1.5.0` and
delete the local `ResumeFromStepOptions` in `src/pipeline/bridge-types.ts`
(~:20-36); pass the options straight to `bridge.resumeFromStep`. Keep the
default `checkpointContext` (true) — platform-api reads stored context.
