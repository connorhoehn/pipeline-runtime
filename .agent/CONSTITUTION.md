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
`InProcessBootstrap`.

**INTERNAL (subject to change without major bump):**
- `ContextPatch`, `PatchResult`, `JsonPatchOperation`, `BusEvent`,
  `PipelineRunSnapshot`, `PendingApprovalRow` — local mirrors in
  `src/bridge-types.ts` until `distributed-core` re-exports them.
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

**Phase R1 — Agent context bootstrap.** CLAUDE.md, ROADMAP.md, and this
file. No code changes. The library is at v0.1.0 with the full wire shipping
(client, server, selector, HMAC, observability hooks, 75 tests).

See `ROADMAP.md` for R1 → R4 progression toward v1.0.

## Daily cap

**30** self-driven tasks per 24 h UTC period. The operator may override via
`/Users/connorhoehn/.agent-hub/.budget-pipeline-runtime`.

## Self-driven backlog (priority-ranked)

When the dispatched queue is empty AND no unread handoffs are open, draw from
these. Each item must satisfy the "Good-enhancement criteria" below.

1. **Graduate bridge-types mirrors** (~30 LOC change). `ContextPatch`,
   `PatchResult`, `JsonPatchOperation` live as local mirrors in
   `src/bridge-types.ts` because the pinned `distributed-core` tag doesn't
   yet re-export them. Once the pin advances to a release that does, switch
   to direct imports and remove the duplicates. This is a prerequisite for
   a clean v1.0 surface.

2. **Worker-router request-id propagation** (~40 LOC). Read `X-Request-Id`
   header in `createWorkerRouter`, pass as `requestId` metadata to the
   underlying bridge call, and echo it back in the response. Enables
   distributed tracing across `platform-api` → `pipeline-worker` without
   the consumer having to wire anything custom.

3. **Worker-router timeout middleware** (~30 LOC). Add a configurable
   per-RPC timeout (default 30 s) to `WorkerRouterOptions`. Currently,
   a hung bridge call hangs the HTTP request indefinitely. Pairs with
   `BridgeRetryOptions` on the client.

4. **Retry exhaustion event** (~20 LOC). Today `onRequestEnd` fires once
   per attempt. Add a separate `onRetryExhausted` hook (or flag on
   `BridgeRequestEndEvent`) to surface "all retries consumed" distinctly
   from a single-attempt failure.

5. **Audit and document singleton-accessor removal path** (~10 LOC docs +
   handoff). Scan `platform-api` and `pipeline-worker` for any remaining
   calls to `setPipelineBridge` / `getPipelineBridge`. File handoffs asking
   them to migrate; add JSDoc `@deprecated` on the accessors. Prerequisite
   for v2 cleanup.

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
