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

## Durable runs (`@connorhoehn/pipeline-runtime/durable`, 1.3.0)

A reusable durable-run layer over distributed-core's `PipelineExecutor`,
in its own subpath so the locked root surface is unchanged. Every executor
event is folded into a run record through `store.transact` under a
deterministic command id, so the record — not executor memory — is the truth,
and a restarted process resumes the run from the record's checkpoint.

```ts
import {
  DurableRunner,
  JsonFileRunStore,
  auditPageFromLog,
} from '@connorhoehn/pipeline-runtime/durable';

const store = await JsonFileRunStore.open('/var/lib/app/runs.json');
const runner = new DurableRunner({
  store,
  ownerNodeId: 'studio',
  customStepHandlers,                 // Map<kind, StepHandler>; outcomes may add {code, meta}
  emit: (frame) => realtime.publish(frame.channel, frame),
  exclusiveBy: 'workId',              // one active run per meta.workId
  hooks: { beforeStart, onCancel, adoptDefinition, describe },
});
await runner.recover();               // resume what the last process left active
// Runs another process claimed are skipped by default; pass
// onUnrecoverable: 'interrupt' (runner option or recover() argument, 1.4.0)
// to mark them `interrupted` instead, so the UI can offer Resume.

const { runId } = await runner.start({ definition, meta: { workId }, commandId });
await runner.approve(runId, 'review', 'approve', { comment, extra: { scope } });
await runner.rerun(runId, 'render');  // after a restart too; fork/join safe
await runner.cancel(runId);
const page = auditPageFromLog(await store.get(runId), { limit: 50 });
await runner.close();                 // dispose executors, record no outcome
```

| Export | Role |
|---|---|
| `DurableRunRecord`, `DurableStepRecord`, `DurableCheckpoint`, `RunLogEntry` | The persisted run (DC `RunStatus` + `interrupted`), its slim checkpoint and its capped log |
| `RunStore`, `InMemoryRunStore`, `JsonFileRunStore` | Record storage: `transact` idempotent by command id, `claim` compare-and-set on `epoch`. The file store is single-writer (pid lock file) and replaces its file atomically |
| `runStoreContract(factory)` | Contract suite for your own store: returns `{name, run}` cases — `for (const c of runStoreContract(make)) it(c.name, c.run)` |
| `foldPipelineEvent(record, type, payload, at, opts?)` | Pure fold of one executor event → `{record, changed, change?}`; checkpoints slimmed by `slimCheckpoint` (`checkpointContext: false` omits their `context`; resume rebuilds it from step outputs) |
| `resumeStateFromRecord(record)`, `rerunState(record, stepId)` | `PipelineResumeState` for resume, and for re-run via DC's `rewindResumeState` |
| `appendRunLog`, `auditPageFromLog`, `withoutLog` | The capped log and ui-components' `AuditPage` (`{items, nextCursor?}`, newest first) |
| `trimRunLogs(records, total, {keep?, isActive?})` | Pure cap on log lines across many runs (one-file stores): oldest lines of idle runs go first, then other active runs, then `keep` |
| `recoverInterruptedRuns({store, launch, now?, window?, onUnrecoverable?})` | Claim and relaunch active runs at boot; windowed-out and unlaunchable runs become `interrupted`. Lost claims are skipped (`'skip'`, default) or marked `interrupted` (`'interrupt'`) |
| `DurableRunner` | `start` / `resume` / `rerun` / `cancel` / `approve` / `update` / `recover` / `close` |

Frames are `{type: 'pipeline:event', eventType, payload: {...meta, runId,
stepId?, status, runSeq, at}, channel: 'pipeline:run:<id>'}` with a
monotonically increasing `runSeq` per run — the shape realtime-modules'
pipeline client and ui-components' EventStream consume. Command errors are
`DurableCommandError` with an HTTP-style `status` (400 / 404 / 409 / 503).

Host specifics stay in the host: step handlers, command validation, approval
scope semantics (passed through as `extra`), and any ledger adapter behind
`RunStore`.

## Dependencies

One peer: `distributed-core` (v0.50.1, `eea5c874`), for the pipeline and
messaging-queue types the `PipelineBridge` interface references and, from
`/durable`, the executor itself. No express, no pino, no
service-runtime — logging is accepted structurally via `BridgeLogger`.

## Versioning

**1.0 — the surface below is locked.** Removing or changing the signature of
any STABLE export requires a major bump; additive changes ship as minors.
Consumers can use a caret range (`^1.0.0`); the pre-1.0 exact-tag pinning
rule no longer applies.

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

## History

This package was built as the wire for the **M4 milestone** — splitting the
pipeline executor out of `platform-api` into a standalone `pipeline-worker`
deployable. That worker was decommissioned 2026-05-19 and platform-api
absorbed the runtime in-process, which left most of the package serving
nobody. Reaching 1.0 was largely a matter of deleting it:

| Version | Removed | Recover at |
|---|---|---|
| 0.5.0 | HTTP transport (`HTTPPipelineBridge`, `createWorkerRouter`), `docs/wire-v1.md`, and the `express` / `pino` / `service-runtime` peers | `v0.4.0` |
| 0.6.0 | `PipelineApprovalStateMachine` + `ApprovalStore` — duplicated distributed-core's `PipelineApprovalManager` | `v0.5.0` |
| 1.0.0 | `setPipelineBridge` / `getPipelineBridge` singleton | `v0.6.0` |

Nothing above had a consumer at the time it was removed. If a scale-driven
split is ever needed again, the transport is recoverable from the tag above
rather than needing a rewrite.

## License

MIT — see [LICENSE](LICENSE).
