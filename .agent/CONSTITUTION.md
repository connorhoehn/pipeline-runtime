# Constitution: pipeline-runtime

> A living document. Edit deliberately; explain the reason in commit messages.
> Workers re-read this on every `/clear` between tasks. It is the north star
> when no task has been dispatched and self-driven work needs to be chosen.

## Mission

Be the shared wire library for the M4 platform milestone. Own the
`PipelineBridge` interface, the HTTP client that serializes across it, the
Express router that hosts the server side, and the env-var-gated selector
that picks between them. Keep the surface small, stable, and free of
unnecessary dependencies so that both `platform-api` (the owner-side today)
and `pipeline-worker` (the extracted-runtime, once it ships) can depend on
this package without dragging in runtime complexity.

## Scope

**This project IS:**
- A TypeScript library (`@connorhoehn/pipeline-runtime`).
- The owner of the `PipelineBridge` interface and its wire contract
  (`POST /internal/pipeline/<methodName>`).
- The source of `HTTPPipelineBridge` (client) and `createWorkerRouter` (server).
- The source of `wirePipelineBridge`, the env-var selector.
- The keeper of HMAC signing integration via `service-runtime`.
- The keeper of observability hooks (`onRequestStart`, `onRequestEnd`).

**This project IS NOT:**
- A runtime service. There is nothing to run; it is a library.
- The owner of in-process bridge implementations (PipelineExecutor, Raft SM).
  Those live in `distributed-core`; the worker side wraps them.
- A schema registry or event catalog. Cross-service event declarations belong
  to `event-catalog`.
- A job queue or scheduler. Execution logic stays in `pipeline-worker` once
  that split lands.
- A multi-tenant or multi-region system. Single-platform model throughout.

## Cross-platform position

```
platform-api  ──uses──► HTTPPipelineBridge (client)   ┐
                                                        │ pipeline-runtime owns the wire
pipeline-worker ──uses──► createWorkerRouter (server)  ┘

distributed-core ──────► PipelineExecutor / Raft SM (server-side impl, NOT owned here)
```

`distributed-core` never depends on this package. This package takes
`distributed-core` types as peer deps only.

## Consumers (cross-repo contracts owned here)

| Consumer | What they import | Status |
|---|---|---|
| `platform-api` | `wirePipelineBridge`, `HTTPPipelineBridge`, `BridgeRpcError` | Migrating |
| `pipeline-worker` | `createWorkerRouter`, `WorkerRouterOptions` | Not yet bootstrapped |

Any change to a STABLE export **requires a handoff** to each of the above
agents. Breaking changes require a blocker first.

## Stability classification

**STABLE (locked for v1.0 — additive changes only):**
`PipelineBridge`, `PipelineBridgeMetrics`, `HTTPPipelineBridge`,
`HTTPPipelineBridgeOptions`, `BridgeRpcError`, `BridgeRetryOptions`,
`BridgeRequestStartEvent`, `BridgeRequestEndEvent`, `createWorkerRouter`,
`WorkerRouterOptions`, `WorkerRequestStartEvent`, `WorkerRequestEndEvent`,
`wirePipelineBridge`, `WirePipelineBridgeOptions`, `WirePipelineBridgeResult`,
`InProcessBootstrap`, `ContextPatch`, `PatchResult`, `JsonPatchOperation`,
`BusEvent`, `PipelineRunSnapshot`, `PendingApprovalRow`.

Note: `ContextPatch`, `PatchResult`, `JsonPatchOperation`, `BusEvent`,
`PipelineRunSnapshot`, and `PendingApprovalRow` are currently re-declared as
local mirrors in `src/bridge-types.ts` because `distributed-core` v0.19.7 has
not yet re-exported them from its main index. Once the DC pin advances to a
release that re-exports them, switch to direct imports (Phase R2). The local
mirror shapes are STABLE — pipeline-worker and platform-api may import and
depend on them.

**INTERNAL (subject to change without major bump):**
- `setPipelineBridge`, `getPipelineBridge` — singleton accessors, slated for
  removal in v2.

## Principles (non-negotiable)

1. **No runtime deps beyond peers.** This is a wire library. Do not add
   `dependencies` in package.json. All consumers supply express, pino,
   distributed-core, and service-runtime themselves.
2. **Additive over breaking.** New fields on options types land with
   `?` and defaults. Removing a STABLE field requires a major bump and a
   blocker first.
3. **Tests for everything exported.** A change to any export without a
   corresponding test case is incomplete. 100% branch coverage target on
   the wire path.
4. **Handoffs on every STABLE-surface change.** Send one handoff per
   consuming agent immediately after committing — not after the next
   release, not in a batch.
5. **Linear history.** Commit to local `main`; push once tests are green.
   No PRs; no lingering branches; no force-push.
6. **Version on every release-worthy change.** Bump `package.json` version;
   include the new version in `mark_task_done` summaries so consumers can pin.

## Anti-goals

- **Don't add business logic.** Method routing and serialization only. Any
  execution logic lives in `distributed-core` or `pipeline-worker`.
- **Don't add observability libraries.** Pino + the hook points
  (`onRequestStart` / `onRequestEnd`) are the contract. Let consumers wire
  OpenTelemetry or prom-client themselves.
- **Don't couple to express internals.** `createWorkerRouter` returns an
  express `Router`; it must work with any express v4 app without requiring
  specific middleware ordering.
- **Don't ship the singleton singletons forward.** `setPipelineBridge` /
  `getPipelineBridge` exist for legacy bootstrap shapes. New consumers must
  pass the bridge explicitly. Don't add new callers.

## Current phase

**Phase R5 complete (wave15).** v0.2.1 tagged and pushed. CHANGELOG added,
DC peer bumped to v0.19.7, service-runtime peer bumped to v0.1.6, mirror
types reclassified STABLE, e2e contract test added, getDLQ presence route
added, wire-v1.md spec written. Library is at v0.2.1 with 135 tests across
5 suites. Phase R2 (bridge-types mirror graduation) is blocked on
`distributed-core` re-exporting the mirror types (DC #145).

See `ROADMAP.md` for the full wave history and phase status.

## Daily cap

**30** self-driven tasks per 24 h UTC period. The operator may override via
`/Users/connorhoehn/.agent-hub/.budget-pipeline-runtime`.

## Self-driven backlog (priority-ranked)

When the dispatched queue is empty AND no unread handoffs are open, draw from
these. Each item must satisfy the "Good-enhancement criteria" below.

**Completed (wave14 — do not re-file):**
- ~~Worker-router request-id propagation~~ ✅ commit 8ede29c
- ~~Worker-router timeout middleware~~ ✅ commit 1980772
- ~~Retry exhaustion event~~ ✅ commit d39a6ea
- ~~Audit and document singleton-accessor removal path~~ ✅ commit 984e3df
- ~~Structured pino logging for worker-router dispatch~~ ✅ commit 8d374f8
- ~~HTTPPipelineBridge requestIdFactory (client-side X-Request-Id)~~ ✅ commit ac3a8d7

**Open:**

1. **Graduate bridge-types mirrors** (~30 LOC change). `ContextPatch`,
   `PatchResult`, `JsonPatchOperation` live as local mirrors in
   `src/bridge-types.ts` because the pinned `distributed-core` tag (v0.19.4)
   doesn't yet re-export them. Once the pin advances to a release that does,
   switch to direct imports and remove the duplicates. This is a prerequisite
   for a clean v1.0 surface.
   **BLOCKED:** waiting for distributed-core to tag a release that re-exports
   these types. Check `node_modules/distributed-core/dist/index.d.ts` for
   `ContextPatch` export before filing; if present, proceed.

**Completed (wave14, continued):**
- ~~BridgeRpcError.toJSON()~~ ✅ commit 44cb13c (hub#124)
- ~~BridgeRetryOptions.maxDelayMs backoff cap~~ ✅ commit 6a54d0e (hub#132)
- ~~wire-bridge unwired/bootstrap-failure coverage~~ ✅ already covered in test/wire-bridge.test.ts

**Scratched:**
- ~~onModeSelected hook on wirePipelineBridge~~ — REDUNDANT. `WirePipelineBridgeResult.mode`
  is already synchronous; consumers can read it directly without a callback.

**Remaining open work:**

2. *(Renumbered)* **Graduate bridge-types mirrors (blocked — see item 1 above).**

**Completed (wave14, continued):**
- ~~BridgeRetryOptions.jitter for thundering-herd prevention~~ ✅ commit b52c4ef (hub#135)
- ~~Wire-bridge composite wave14 smoke test~~ ✅ commit 3826ce7 (hub#154)

**Completed (wave15):**
- ~~CHANGELOG.md~~ ✅ commit f9b547b (hub#157)
- ~~v0.2.0 tag + push~~ ✅ commit 4702535 (hub#155)
- ~~DC peer bump v0.19.4→v0.19.7 + sub-path import fix~~ ✅ commits 6e3ce2d, 4702535 (hub#156)
- ~~service-runtime peer bump v0.1.1→v0.1.6~~ ✅ commit 2b1af98 (handoff#48)
- ~~Reclassify mirror types as STABLE~~ ✅ commit 4962221 (hub#160)
- ~~Handoff to pipeline-worker re: v0.2.0~~ ✅ handoff#55 (hub#163)
- ~~E2e contract test (pipeline-worker in-process)~~ ✅ commit d2072c0 (hub#159)
- ~~getDLQ presence route on worker-router~~ ✅ commit 6a56748 (handoff#59)
- ~~wire-v1.md versioned wire spec~~ ✅ commit f7088ae (hub#165)

**Remaining open work:**

1. **Graduate bridge-types mirrors (blocked on DC #145).**
   Check `node_modules/distributed-core/dist/index.d.ts` or sub-paths for
   `ContextPatch` export before proceeding. If present in DC, remove local
   mirrors and switch to direct imports (Phase R2).

   No other self-driven candidates identified after wave15. Next session
   should re-read this file and check consumer feedback or operator requests
   for new backlog items aligned with the v1.0 DoD.

## Good-enhancement criteria

An item earns a self-driven task if it satisfies **all four**:

- **Scope**: touches only this repo (no cross-repo code changes required).
- **Size**: ≤150 LOC (code + tests). Larger → raise a blocker for operator
  scope review.
- **Tests**: every new branch or exported symbol has a test.
- **Value**: addresses a principle above OR reduces surface area before v1.0.

## User-facing framing guidance

For `mark_task_done` summaries: the "user" here is the **consuming application
developer** (today: whoever wires `platform-api` or `pipeline-worker` to this
library). User-impact sentences read like:

- "Consumer apps can now ___ without ___."
- "Consumers no longer need to ___ manually."
- "platform-api and pipeline-worker can now share ___ without ___."

Avoid: module names, LOC counts, SHA references in the first sentence. Those
belong in the technical detail section.
