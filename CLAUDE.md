# pipeline-runtime — agent context

Shared pipeline contract for the in-process pipeline tier. Owns the
`PipelineBridge` interface and the canonical pipeline types that
`platform-api` and `distributed-core` both speak, plus `wirePipelineBridge`,
the startup wiring that constructs the bridge.

**Read `.agent/CONSTITUTION.md` first** — agent's north star and backlog
priorities. Read `ROADMAP.md` for what's shipped and queued toward v1.0.

## Architecture in one paragraph

This is a types-and-wiring library with no transport and no service to
run. It exports the `PipelineBridge` interface (trigger / run lifecycle /
approvals / paused-context patches / inspector / DLQ / dashboard), the
canonical `PipelineRun` / `PipelineStep` / `PipelineContext` /
`PipelineResult` types, and `wirePipelineBridge(opts)` — which invokes the
caller's `inProcessBootstrap` callback to construct a bridge from whatever
local plumbing the host has (DC `PipelineModule`, repositories, etc. —
that's app code, so it stays in the consumer) and returns `{mode, ready,
shutdown}`. Logging is accepted structurally via the `BridgeLogger`
interface so this package depends on no logging library.

## Platform position

The M4 milestone — extracting the pipeline executor into a standalone
`pipeline-worker` deployable — **was abandoned**. The worker was
decommissioned 2026-05-19 and `platform-api` absorbed the pipeline runtime
in-process. The HTTP transport this package carried for that split
(`HTTPPipelineBridge` / `createWorkerRouter`) was removed in 0.5.0; it is
recoverable from git history at tag `v0.4.0` if a scale-driven split ever
returns.

What remains is a shared contract between two in-process neighbours:

| Consumer | What they import | Status |
|---|---|---|
| `platform-api` | `wirePipelineBridge`, `PipelineBridge`, `PipelineRunStatus`, `PipelineStepStatus` | Live |
| Studio (`ai-3d-storymaker`) | `/durable` (`DurableRunner`, `RunStore`, …) | Adopting 1.3.x (vendored tarball) |

## `/durable` subpath (1.3.0)

`src/durable/` is a separate entry point (`package.json` `exports["./durable"]`,
plus `typesVersions` for node10 resolvers). It is the one place this package
carries execution-adjacent logic: run records folded from executor events,
run stores, resume / re-run state, boot recovery and `DurableRunner`. It was
added deliberately (plan: ai-3d-storymaker `docs/studio-ux/11-shared-pipeline-stack.md`)
so Studio and platform-api share one implementation. Keep host specifics
(step handlers, command whitelists, approval scope meaning, ledgers) out of it.
Its export list is asserted by `test/durable/public-surface.test.ts`; additions
are minors, removals majors, same as the root. It must not be re-exported from
the root.

`distributed-core` never depends on this package — it owns the in-process
bridge implementations (`PipelineExecutor`, `PipelineApprovalManager`,
Raft SM) that platform-api's bootstrap wraps.

## Workflow conventions

- **Solo project, no PRs.** Stage, commit on local `main` directly.
  Push to `origin/main` once tests are green so consumers can pin.
- **No destructive ops without explicit ask.** No resets, no force-push,
  no cloud apply.
- **TypeScript strict mode.** Jest is the test runner (Vitest banned
  via ESLint rule — see `eslint.config.mjs`).
- **Post-1.0 versioning.** The STABLE surface is locked: signature changes
  and removals need a major bump; additions are minors. Consumers may use
  `^1.0.0`. Bump the version on every release-worthy change.
- **Tag every release.** `v0.4.0` shipped with three follow-up commits
  that were never tagged, so the only consumer could not reach them.
  Bumping the version without tagging is a no-op for consumers.

## Local dev

```bash
npm install
npm run build       # tsc → dist/
npm test            # jest, 9 suites, 103 tests (root 100% covered; /durable ~99% lines)
npm run typecheck   # tsc --noEmit
npm run lint        # eslint on src/ + test/
```

No service to run — this is a library.

## Dependencies

One peer dependency; nothing is bundled.

- **`distributed-core`** — pinned to `#eea5c874766dea15b8b1f58b969af991b289a42c`
  (v0.50.1), as both peer and dev dependency (full SHA, `github:` spec). Do
  **not** pin v0.42.0: it shipped stale JavaScript and is inert (see CHANGELOG
  1.0.2). `/durable` needs ≥ v0.50.0 (`PipelineExecutor.dispose()`,
  `rewindResumeState`). Imports via sub-paths: `PipelineRunSnapshot`/`PendingApprovalRow`/`ContextPatch`/
  `PatchResult`/`JsonPatchOperation` from
  `distributed-core/applications/pipeline`; `QueueInspector`/
  `DeadLetterQueue` from `distributed-core/messaging-queue`;
  `BusEvent`/`ApplicationModuleDashboardData` from the main index.

`express`, `pino`, and `@connorhoehn/service-runtime` were dropped as
peers in 0.5.0 — all three were only reachable through the removed HTTP
transport.

**Known upstream hazard:** `service-runtime` v0.2.4 ships
`"distributed-core": "file:../distributed-core"` as a real dependency — a
machine-local path that breaks `npm ci` for any consumer installing it
from git. **Fixed in service-runtime v0.3.1** (`8090af3`, 2026-06-06), which
replaced it with a github pin. This package no longer depends on
service-runtime at all; `platform-api` was moved v0.2.4 → v0.3.2 on
2026-08-16. Do not pin any consumer to service-runtime v0.2.4 or v0.3.0.

## Public surface — stability classification

**STABLE (locked for v1.0, additive changes only):** `PipelineBridge`,
`PipelineBridgeMetrics`, `wirePipelineBridge`, `WirePipelineBridgeOptions`,
`WirePipelineBridgeResult`, `InProcessBootstrap`, `BridgeLogger`,
`PipelineRun`, `PipelineRunStatus`, `PipelineStep`, `PipelineStepStatus`,
`PipelineContext`, `PipelineResult`, `PipelineApprovalRequest`,
`PipelineApprovalDecision`.

**INTERNAL (subject to change without major bump):** `BusEvent`,
`PipelineRunSnapshot`, `ContextPatch`, `PatchResult`, `JsonPatchOperation`,
`PendingApprovalRow` (convenience re-exports from distributed-core).

The surface is **locked as of 1.0.0**. `test/public-surface.test.ts` asserts
the export list; if it fails, either you regressed the surface or you owe a
version bump and a CHANGELOG entry.

Approval *lifecycle* logic is not here and should not come back:
`PipelineApprovalStateMachine` / `ApprovalStore` were removed in 0.6.0 as a
zero-consumer duplicate of DC's `PipelineApprovalManager`. The approval
*types* stay — they name the data crossing `PipelineBridge.resolveApproval()`.

Any change to a STABLE export ships with a handoff to `platform-api`.
Breaking changes require a blocker first.

## agent-hub retired (2026-08-16)

This repo was previously coordinated through `agent-hub`. That system was
retired on 2026-08-16: the server is gone, the MCP registration removed, and
`~/.agent-hub` (task database, handoffs, blockers) deleted. Do not look for
hub tasks, do not attempt to register/heartbeat, and do not call
`mcp__agent-hub__*` tools — they no longer exist. `hub#<id>` references in
docs and commit history are historical breadcrumbs, not live tickets.
Current state and open work live in this repo (constitution/roadmap/CHANGELOG).