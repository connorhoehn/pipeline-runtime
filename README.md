# @connorhoehn/pipeline-runtime

Shared pipeline contract for the in-process pipeline tier. Owns the
`PipelineBridge` interface and the canonical pipeline types that
`platform-api` and `distributed-core` both speak, plus the startup
wiring that constructs the bridge.

This is a types-and-wiring library. There is no service to run, and no
transport: the pipeline executor runs in-process inside `platform-api`.

## Surface

| Export | Role |
|---|---|
| `PipelineBridge` (type) | The interface platform-api's route layer calls |
| `PipelineBridgeMetrics` (type) | Metrics shape returned by `getMetrics()` |
| `wirePipelineBridge` | Constructs the bridge from a caller-supplied bootstrap |
| `BridgeLogger` (type) | Minimal structural logger (a pino `Logger` satisfies it) |
| `PipelineRun`, `PipelineStep`, `PipelineContext`, `PipelineResult`, … | Canonical pipeline types |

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

const bridge = await wiring.ready;  // PipelineBridge | null
// register `bridge` with your route layer
await wiring.shutdown();            // idempotent
```

`wiring.mode` is `'in-process'` when a bootstrap was supplied and
`'unwired'` when it was not. A bootstrap that throws is logged and
resolves `ready` to `null` rather than throwing — the caller decides
whether an unwired bridge is fatal.

## Dependencies

One peer: `distributed-core`, for the pipeline and messaging-queue types
the `PipelineBridge` interface references. No express, no pino, no
service-runtime — logging is accepted structurally via `BridgeLogger`.

## Versioning

Pre-1.0. Consumers pin specifically (no `^` ranges) until 1.0.

### v1.0 stable surface (locked, additive changes only)

- `PipelineBridge`, `PipelineBridgeMetrics` (types)
- `wirePipelineBridge`, `WirePipelineBridgeOptions`,
  `WirePipelineBridgeResult`, `InProcessBootstrap`, `BridgeLogger`
- `PipelineRun`, `PipelineRunStatus`, `PipelineStep`, `PipelineStepStatus`,
  `PipelineContext`, `PipelineResult`, `PipelineApprovalRequest`,
  `PipelineApprovalDecision`

### Internal (subject to change without a major bump)

- `BusEvent`, `PipelineRunSnapshot`, `JsonPatchOperation`, `ContextPatch`,
  `PatchResult`, `PendingApprovalRow` — re-exported from distributed-core
  sub-paths as a consumer convenience.
- `setPipelineBridge` / `getPipelineBridge` — process-local singleton
  accessor for legacy bootstrap shapes; slated for removal in v2.

## History

The HTTP transport (`HTTPPipelineBridge`, `createWorkerRouter`) was
removed in 0.5.0. It existed to support the M4 split of the pipeline
executor into a standalone `pipeline-worker` deployable; that worker was
decommissioned 2026-05-19 and platform-api absorbed the runtime
in-process. The transport, its tests, and the `docs/wire-v1.md` wire
spec are recoverable from git history at tag `v0.4.0`.
