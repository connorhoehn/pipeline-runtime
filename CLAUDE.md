# pipeline-runtime — agent context

Shared pipeline-bridge wire. Owns the `PipelineBridge` interface that
`platform-api` and `pipeline-worker` both implement — one as client
(remote-mode), one as server. The library half of the M4 platform
milestone: enables today's in-process execution and tomorrow's
extracted-runtime split without changing call sites.

**Read `.agent/CONSTITUTION.md` first** — agent's north star and
backlog priorities. Read `ROADMAP.md` for what's shipped and queued
toward v1.0.

## Architecture in one paragraph

The library exports a single interface (`PipelineBridge`, 16 methods
covering trigger / run lifecycle / approvals / paused-context patches /
inspector / DLQ / dashboard) plus two halves of the wire that implement
it. `HTTPPipelineBridge` is the client: each method serializes its
args, POSTs `/internal/pipeline/<methodName>` against
`PIPELINE_WORKER_URL`, and returns the JSON `result` (or throws
`BridgeRpcError`). `createWorkerRouter` is the server: an Express
`Router` that mounts those same paths, invokes the underlying
in-process bridge (the executor host's bootstrap), and serializes
the response. `wirePipelineBridge(opts)` is the env-var-gated
selector — if `PIPELINE_WORKER_URL` is set it builds the HTTP client;
otherwise it invokes the caller's `inProcessBootstrap` callback to
construct an in-process bridge from whatever local plumbing the host
has (DC `PipelineModule`, repositories, etc. — that's app code, so it
stays in the consumer). Optional HMAC signing via
`@connorhoehn/service-runtime`'s `signEnvelope` / `verifyEnvelope`
protects the wire when shared with the public internet. Optional
`onRequestStart` / `onRequestEnd` hooks let the consumer attach
OpenTelemetry, prom-client, or any other observability stack
without this package taking a hard dep on instrumentation.

## Platform position

pipeline-runtime is the **wire library for the M4 platform milestone**
— the future split of the in-process pipeline executor (today embedded
in `platform-api`) into a standalone `pipeline-worker` deployable.
Both halves of that split depend on this package:

| Consumer | Role | Status |
|---|---|---|
| `platform-api` | Imports `HTTPPipelineBridge` for remote-mode; today still defaults to in-process via `wirePipelineBridge`'s fallback. | Migrating |
| `pipeline-worker` | Imports `createWorkerRouter` to host the server side of the wire. | Wiring |

`distributed-core` never depends on this package — it owns the
in-process bridge implementations (PipelineExecutor, Raft SM) that
the worker side wraps.

## Workflow conventions

- **Solo project, no PRs.** Stage, commit on local `main` directly.
  Push to `origin/main` once tests are green so consumers can pin.
- **No destructive ops without explicit ask.** No resets, no force-push,
  no cloud apply.
- **TypeScript strict mode.** Jest is the test runner (Vitest banned
  via ESLint rule — see `eslint.config.mjs`).
- **Pre-1.0 pinning.** Consumers pin specifically (no `^` ranges)
  until 1.0. Bump the package version on every release-worthy change.

## Local dev

```bash
npm install
npm run build       # tsc → dist/
npm test            # jest, 4 suites, 75 tests today
npm run typecheck   # tsc --noEmit
npm run lint        # eslint on src/ + test/
```

No service to run — this is a library.

## Dependencies

All transitively-used types come from peer dependencies; nothing is
bundled. Peers:

- **`distributed-core`** — currently `github:connorhoehn/distributed-core#v0.20.0`.
  Imports via sub-paths: `PipelineRunSnapshot`/`PendingApprovalRow` from
  `distributed-core/applications/pipeline`; `QueueInspector`/`DeadLetterQueue`
  from `distributed-core/messaging-queue`; `BusEvent`/`ApplicationModuleDashboardData`
  from the main index. `ContextPatch`, `PatchResult`, `JsonPatchOperation` are also
  imported directly from `distributed-core/applications/pipeline` (Phase R2 complete,
  wave18-a — no local mirrors remain in `src/bridge-types.ts`).
- **`@connorhoehn/service-runtime`** — pinned to `#v0.1.24`. Source of
  `signEnvelope` / `verifyEnvelope` for HMAC, `SERVICE_AUTH_HEADER` constant
  (`X-Service-Auth`), and the re-exported `Logger` type (used in worker-router and
  wire-bridge — avoids direct pino type import). As of v0.1.24, `verifyEnvelope`
  throws on missing/empty/whitespace secret; `createWorkerRouter` mirrors this
  at wiring time so misconfiguration surfaces at server-boot rather than per
  request.
- **`express`** — `^4.0.0`. `createWorkerRouter` returns an Express
  `Router`.
- **`pino`** — `^9.0.0`. Loggers passed in by the consumer.

## Public surface — stability classification

**STABLE (locked for v1.0, additive changes only):** `PipelineBridge`,
`PipelineBridgeMetrics`, `HTTPPipelineBridge`,
`HTTPPipelineBridgeOptions`, `BridgeRpcError`, `BridgeRetryOptions`,
`BridgeRequestStartEvent`, `BridgeRequestEndEvent`,
`createWorkerRouter`, `WorkerRouterOptions`,
`WorkerRequestStartEvent`, `WorkerRequestEndEvent`,
`wirePipelineBridge`, `WirePipelineBridgeOptions`,
`WirePipelineBridgeResult`, `InProcessBootstrap`,
`ContextPatch`, `PatchResult`, `JsonPatchOperation`,
`BusEvent`, `PipelineRunSnapshot`, `PendingApprovalRow`.

**INTERNAL (subject to change without major bump):**
`setPipelineBridge` / `getPipelineBridge` legacy singleton accessors
(slated for removal in v2).

Any change to a STABLE export ships with a handoff to each consuming
agent (`platform-api`, `pipeline-worker`). Breaking changes require a
blocker first.

## Hub coordination

Registered with `agent-hub` as the agent named `pipeline-runtime`
(role `pipeline-runtime`). Open tasks at `agent-hub status tasks` or
the dashboard at http://127.0.0.1:8765/.
