# Constitution: pipeline-runtime

## agent-hub retired (2026-08-16)

This repo was previously coordinated through `agent-hub`. That system was
retired on 2026-08-16: the server is gone, the MCP registration removed, and
`~/.agent-hub` (task database, handoffs, blockers) deleted. Do not look for
hub tasks, do not attempt to register/heartbeat, and do not call
`mcp__agent-hub__*` tools — they no longer exist. `hub#<id>` references in
docs and commit history are historical breadcrumbs, not live tickets.
Current state and open work live in this repo (constitution/roadmap/CHANGELOG).

> A living document. Edit deliberately; explain the reason in commit messages.
> Workers re-read this on every `/clear` between tasks. It is the north star
> when no task has been dispatched and self-driven work needs to be chosen.

## Mission

Be the shared pipeline contract for the in-process pipeline tier. Own the
`PipelineBridge` interface, the canonical pipeline types, and the startup
wiring that constructs the bridge. Keep the surface small, stable, and free
of unnecessary dependencies so `platform-api` can depend on this package
without dragging in runtime complexity.

**The M4 milestone this package was founded to serve is dead.** The
`pipeline-worker` deployable was decommissioned 2026-05-19; platform-api
absorbed the runtime in-process. The HTTP transport was removed in 0.5.0.
Do not rebuild it speculatively — if a split ever returns, recover it from
git history at tag `v0.4.0`.

## Scope

**This project IS:**
- A TypeScript library (`@connorhoehn/pipeline-runtime`).
- The owner of the `PipelineBridge` interface.
- The owner of the canonical pipeline types (`PipelineRun`, `PipelineStep`,
  `PipelineContext`, `PipelineResult`, and the approval request/decision shapes).
- The source of `wirePipelineBridge`, the startup wiring.
- The source of the `/durable` subpath (1.3.0): durable run records, run
  stores and `DurableRunner` over distributed-core's executor — a deliberate,
  owner-requested exception to "types and wiring only", shared by Studio and
  platform-api. It stays a subpath; the root surface does not grow from it.

**This project IS NOT:**
- A runtime service. There is nothing to run; it is a library.
- A transport. There is no wire, no router, no client. Removed in 0.5.0.
- The owner of in-process bridge implementations (PipelineExecutor,
  PipelineApprovalManager, Raft SM). Those live in `distributed-core`;
  platform-api's bootstrap wraps them.
- A schema registry or event catalog. Cross-service event declarations belong
  to `event-catalog`.
- A job queue or scheduler.
- A multi-tenant or multi-region system. Single-platform model throughout.

## Cross-platform position

```
platform-api ──uses──► PipelineBridge + canonical types + wirePipelineBridge
                       (this package: the agreed shape, owned by neither side)
                 │
                 └────► PipelineExecutor / PipelineApprovalManager / Raft SM
                        (distributed-core — the implementation, NOT owned here)
```

`distributed-core` never depends on this package. This package takes
`distributed-core` types as a peer dep only.

## Consumers (cross-repo contracts owned here)

| Consumer | What they import | Status |
|---|---|---|
| `platform-api` | `wirePipelineBridge`, `PipelineBridge`, `PipelineRunStatus`, `PipelineStepStatus` | Live — the only consumer |

Any change to a STABLE export **requires a handoff** to `platform-api`.
Breaking changes require a blocker first.

## Stability classification

**STABLE (locked for v1.0 — additive changes only):**
`PipelineBridge`, `PipelineBridgeMetrics`, `wirePipelineBridge`,
`WirePipelineBridgeOptions`, `WirePipelineBridgeResult`, `InProcessBootstrap`,
`BridgeLogger`, `PipelineRun`, `PipelineRunStatus`, `PipelineStep`,
`PipelineStepStatus`, `PipelineContext`, `PipelineResult`,
`PipelineApprovalRequest`, `PipelineApprovalDecision`.

**INTERNAL (subject to change without major bump):**
- `ContextPatch`, `PatchResult`, `JsonPatchOperation`, `BusEvent`,
  `PipelineRunSnapshot`, `PendingApprovalRow` — convenience re-exports from
  `distributed-core` sub-paths. No local mirrors remain in
  `src/bridge-types.ts` (Phase R2, wave18-a).

**The surface is LOCKED as of 1.0.0.** `test/public-surface.test.ts` asserts
the export list. If it fails you have either regressed the surface or made a
deliberate change that owes a version bump and a CHANGELOG entry — do not
"fix" the test to match the code without deciding which of those it is.

**REMOVED — do not reintroduce:**
- `HTTPPipelineBridge`, `createWorkerRouter`, `BridgeRpcError` and the rest of
  the HTTP transport (0.5.0) — built for the abandoned M4 split. Recover from
  tag `v0.4.0` if a split ever returns; do not rewrite.
- `PipelineApprovalStateMachine`, `ApprovalStore`, `InMemoryApprovalStore`
  (0.6.0) — zero-consumer duplicate of DC's `PipelineApprovalManager`.
  Approval lifecycle is execution logic and belongs to `distributed-core`.
- `setPipelineBridge`, `getPipelineBridge` (1.0.0) — zero-consumer singleton.
  `platform-api` declares its own copy and never imported this one.

## Principles (non-negotiable)

1. **No runtime deps beyond peers.** This is a contract library. Do not add
   `dependencies` in package.json. There is exactly one peer —
   `distributed-core` — and adding a second requires a deliberate case.
   Logging is accepted structurally via `BridgeLogger`, not via a dep.
2. **Additive over breaking.** New fields on options types land with
   `?` and defaults. Removing a STABLE field requires a major bump and a
   blocker first.
3. **Tests for everything exported.** A change to any export without a
   corresponding test case is incomplete. Full branch coverage on
   `wire-bridge.ts`, the only executable code left in the package.
4. **Handoffs on every STABLE-surface change.** Send one handoff per
   consuming agent immediately after committing — not after the next
   release, not in a batch.
5. **Linear history.** Commit to local `main`; push once tests are green.
   No PRs; no lingering branches; no force-push.
6. **Version on every release-worthy change.** Bump `package.json` version
   AND tag it. v0.4.0 shipped three follow-up commits that were never tagged,
   so the only consumer could not reach them for three months — a version
   bump without a tag is a no-op for consumers.
7. **Post-1.0 semver is binding.** Removing or changing the signature of a
   STABLE export requires a major bump. Additions are minors.

## Anti-goals

- **Don't add business logic.** Types and wiring only at the root. Execution
  logic — including approval lifecycle — lives in `distributed-core`; the
  `/durable` subpath only persists and replays what DC's executor does.
- **Don't add observability libraries.** The `BridgeLogger` structural
  interface is the contract. Let consumers wire pino, OpenTelemetry, or
  prom-client themselves.
- **Don't rebuild the transport.** Removed in 0.5.0 after two waves of
  carrying it with zero consumers. If a split returns, recover it from tag
  `v0.4.0`.
- **Don't build ahead of a caller.** The 0.4.0 approval state machine was
  written with no consumer and duplicated logic distributed-core already
  owned. Ship a surface when something needs it, not before.
- **Don't ship the singletons forward.** `setPipelineBridge` /
  `getPipelineBridge` exist for legacy bootstrap shapes. New consumers must
  pass the bridge explicitly. Don't add new callers.

## Current phase

**v1.0.0 shipped (wave24-a). Surface locked.**

The repo went quiet 2026-05-22 → 2026-08-16. On resuming, the docs were three
versions stale and still described the dead M4 mission, `npm ci` was broken,
and three commits sat past the `v0.4.0` tag unreleased where the only consumer
could not reach them.

Waves 23–24 shrank the package to what is actually consumed and then locked
it. v0.5.0 removed the HTTP transport (3,925 LOC) and the `express`, `pino`,
and `service-runtime` peers, and repaired the lockfile. v0.6.0 removed the
zero-consumer approval state machine. v1.0.0 removed the singleton accessors,
pinned the export list with `test/public-surface.test.ts`, and repaired
coverage collection.

Final shape: 465 lines, one peer (`distributed-core` v0.41.0), one consumer
(`platform-api`), 13 tests, 100% coverage on statements/branches/functions/
lines. Typecheck, lint, build, and `npm ci` all clean.

**This package is done.** Work on it reactively — peer-pin advances, and
additive changes when `platform-api` needs a new shape. Do not grow it
speculatively. See `ROADMAP.md` → "Post-1.0".

## Daily cap

No longer enforced. The cap (30 self-driven tasks / 24 h) was an agent-hub
mechanism, and the override file lived at `~/.agent-hub/.budget-*`, which
was deleted with the rest of the hub on 2026-08-16. Pace is set by the
operator directly now.

## Self-driven backlog (priority-ranked)

There is no dispatched queue or handoff inbox any more (agent-hub retired).
Draw from these only when the operator asks for self-directed work. Each item must satisfy the "Good-enhancement criteria" below.

**Completed (wave14 — do not re-file):**
- ~~Worker-router request-id propagation~~ ✅ commit 8ede29c
- ~~Worker-router timeout middleware~~ ✅ commit 1980772
- ~~Retry exhaustion event~~ ✅ commit d39a6ea
- ~~Audit and document singleton-accessor removal path~~ ✅ commit 984e3df
- ~~Structured pino logging for worker-router dispatch~~ ✅ commit 8d374f8
- ~~HTTPPipelineBridge requestIdFactory (client-side X-Request-Id)~~ ✅ commit ac3a8d7

**Completed (wave18-a):**
- ~~Graduate bridge-types mirrors~~ ✅ commit d8e05e9 (hub#166) — `ContextPatch`, `PatchResult`, `JsonPatchOperation` local mirrors removed; now imported directly from `distributed-core/applications/pipeline`.

**Completed (wave14, continued):**
- ~~BridgeRpcError.toJSON()~~ ✅ commit 44cb13c (hub#124)
- ~~BridgeRetryOptions.maxDelayMs backoff cap~~ ✅ commit 6a54d0e (hub#132)
- ~~wire-bridge unwired/bootstrap-failure coverage~~ ✅ already covered in test/wire-bridge.test.ts

**Scratched:**
- ~~onModeSelected hook on wirePipelineBridge~~ — REDUNDANT. `WirePipelineBridgeResult.mode`
  is already synchronous; consumers can read it directly without a callback.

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

**Completed (wave23-a, v0.5.0):**
- ~~Remove the HTTP transport surface~~ ✅ 3,925 LOC across source, tests, spec
- ~~Drop `express` / `pino` / `service-runtime` peers~~ ✅
- ~~Repair the broken lockfile~~ ✅ `npm ci` restored
- ~~Rewrite the docs off the dead M4 mission~~ ✅ README, ROADMAP, CONSTITUTION, CLAUDE.md
- ~~Advance the `distributed-core` pin v0.37.2 → v0.41.0~~ ✅ wave23-b, clean bump
- ~~Remove the zero-consumer approval state machine~~ ✅ wave23-c (v0.6.0)

**Remaining open work:**

See `ROADMAP.md` → "Open work" for the ranked list with full rationale:

1. Tag v0.5.0 and repoint `platform-api` (resolves a live peer conflict).
   Bundle in advancing platform-api's own DC pin to v0.41.0.
2. Report the `service-runtime` v0.2.4 `file:../distributed-core` bug upstream.

Both items touch other repos and need operator sign-off before acting.

## Good-enhancement criteria

An item earns a self-driven task if it satisfies **all four**:

- **Scope**: touches only this repo (no cross-repo code changes required).
- **Size**: ≤150 LOC (code + tests). Larger → raise a blocker for operator
  scope review.
- **Tests**: every new branch or exported symbol has a test.
- **Value**: addresses a principle above OR reduces surface area before v1.0.

## User-facing framing guidance

When writing a change summary (commit message, CHANGELOG entry, or a note to
the operator — `mark_task_done` was an agent-hub tool and is gone): the "user"
here is the **consuming application developer** (today: whoever wires
`platform-api` to this library). User-impact sentences read like:

- "Consumer apps can now ___ without ___."
- "Consumers no longer need to ___ manually."
- "platform-api can now share ___ with distributed-core without ___."

Avoid: module names, LOC counts, SHA references in the first sentence. Those
belong in the technical detail section.
