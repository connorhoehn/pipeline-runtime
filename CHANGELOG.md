# Changelog

All notable changes to `@connorhoehn/pipeline-runtime` are documented here.

Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
Versions follow [Semantic Versioning](https://semver.org/).

---

## [Unreleased]

## [1.9.1] — 2026-11-25

Gaps in `/local` found by its first user (the hand-built kit's Blender queue,
which ran every heavy job through 1.9.0 from 11:11 today). The job file's
schema is unchanged (`local-jobs-sqlite@1`): a 1.9.0 file opens as it is, and
1.9.0 and 1.9.1 processes can share one file while a machine moves over.

Built on a side branch from 1.8.1; merged to `main` on 2026-12-05 on top of
1.8.2, so 1.9.0 and 1.9.1 as tagged also carry the distributed-core 0.52.0 pin.

### Added
- `lastWaitReason` on the job record: the last reason it waited, kept after it
  stops waiting. An expired job's error says it too: `never ran: waited 1800 s
  (limit 1800 s) waiting for lane render: 2 of 2 slots busy (A, B)`. The
  slots-busy reason now names the holders.
- Gates get a context: `check({ job, lane, reserved, reservations })`, where
  `lane` is a read-only view (name, slots, running and waiting counts,
  holders with id, label, key, state and pid). A gate no longer needs a
  reference to the queue. A gate that ignores the argument still works.
- Memory probes (`memoryProbe`, `footprintProbe`, `rssProbe`,
  `parseTopProcesses`, `parsePsProcesses`, `groupBytes`): one measure shared by
  `processMemoryGate` (`probe` option) and the supervisor's sampling (the
  queue's `memoryProbe` option, passed to the supervisor). The record's new
  `peakMemoryBytes` and `memoryMeasure` are the whole process group's peak by
  the gate's measure (`footprint` from macOS `top` by default there, `rss`
  from `ps` elsewhere or when `top` fails), sampled over the job's life
  (`supervisor.memorySampleMs`, default 5 s for `footprint`). A reading still
  in flight when the child exits is added just after the job settles, without
  holding its slot. A job shorter than about half a second records no peak
  under `footprint` (it ends before `top` reads it).
- Retention: `retention: { maxAgeMs, keepPerLane }` on `open` and
  `queue.prune(policy?)`: finished rows, their events and their output
  folders (and any output folder whose row is gone). Never a waiting or
  running job, never one that ended in the last ten minutes
  (`PRUNE_FLOOR_MS`), idempotent, safe from several processes at once.
- `deadlineMeans: 'dead'` on a spec: SIGTERM `graceMs` (at most a tenth of
  `deadlineMs`, so a short job is not stopped at its start) before the deadline and
  SIGKILL at it, so the group is dead by the deadline. The default stays
  `'term'` (SIGTERM at the deadline, SIGKILL `graceMs` later; `graceMs`
  default 5000 ms). The supervisor now kills on timers, not on its next tick.
  `killDueAt(job)` says when the group must be gone; the sweep and
  `status().overdue` use it.
- Serialised admission and reservations: admission takes a lease row in
  `lj_meta` from reading the gates to recording the admission (one at a time
  across processes; a dead holder's lease is taken over, and it expires after
  `admissionLeaseMs`, default 30 s). A gate with a `reserve`
  (`processMemoryGate({ reserveBytes, settleMs })`, default settle 60 s) makes
  each admission reserve room: the job's `spec.reserve[gateName]` hint, else
  the gate's default, less what the job is already measured to hold, until
  the settling period ends. The next admission counts it (`ctx.reserved`), so
  two jobs admitted in the same instant can no longer both pass a memory gate.
- Push: every committed state change (not heartbeats) touches
  `<file>.notify`; waiters and `watch()` wake on it through `fs.watch`, with
  polling kept as the fallback (`push: false` to turn it off). Measured in the
  tests: a waiter polling every 1.5 s is admitted about 960 ms after the slot
  frees without push and about 1 ms after with it.
- A launch pid file: the supervisor records `launch: { pidFile, at }` before it
  spawns, and starts the child through `/bin/sh -c 'echo $$ > pidfile && exec
  "$@"'`, so the child's pid (its group's leader) is on disk before the
  command runs. A sweep that finds a `starting` job whose supervisor is gone
  kills that group (trusted only when the pid's start time matches the file's,
  in the same boot) instead of leaving it untracked. A command that is not
  found or not executable is still reported as `cannot run`. (The other
  suggested route, a token in the child's environment found by `ps -E`, does
  not work on macOS: `ps` shows no environment for other processes.)
- `LOCAL_JOBS_NODE` (`>=22.13.0`) and a clear error when `/local` is imported
  on a Node without `node:sqlite`.

### Node versions (no `engines` field)
`/local` needs `node:sqlite` without a flag: Node 22.13 or later on the 22
line, 23.4 on 23, any 24 or later (tested here on 22.22.3, which prints
SQLite's ExperimentalWarning, and on 25.9.0). The package has no `engines`
field today and the root, `/durable` and `/compile` entries do not need
`node:sqlite`; an `engines` field is package-wide, so `>=22.13` would make npm
warn (or, with `engine-strict`, refuse) every consumer of the root entry on an
older Node for a subpath it never loads. So there is no `engines` field:
`/local` checks at import and throws `@connorhoehn/pipeline-runtime/local
needs node:sqlite (Node >=22.13.0); this is Node vX`, and the README says the
same.

### Changed
- `processMemoryGate` reads through a probe; its reading adds
  `reservedBytes` and `measure`. `parseTopMemory` also reads
  `pid,pgrp,command,mem` output.
- `peakRssBytes` is deprecated: 1.9.0 records keep it, 1.9.1 writes
  `peakMemoryBytes`.
- `ProcessTable.groupRss` is no longer used by the supervisor (kept in the
  interface).

## [1.9.0] — 2026-11-25

### Added

- **`/local`: local jobs shared by separate processes on one machine.**
  `LocalJobQueue` keeps jobs in one SQLite file (`node:sqlite`, WAL, one
  `BEGIN IMMEDIATE` transaction per change; no daemon) and gives named lanes
  of N slots, a mutex per output key, FIFO admission within a lane in which a
  waiter blocked on its own key holds nobody up, admission gates read before a
  job takes a slot, a wait limit, cancellation, retry by final state and exit
  code, and records of every job with a cross-process event log, `status()`,
  `history()` and `watch()`. An admitted job runs under a detached
  supervisor (`dist/local/supervisor-main.js`, its own session) that puts the
  command in its own process group, writes stdout and stderr under a size cap
  with tails in the record, heartbeats with the group's peak resident memory,
  and kills the whole group at the deadline (SIGTERM, then SIGKILL after the
  grace), also when the submitter has died. Holders are named by pid, start
  time and boot: a waiter whose submitter died is abandoned, and a job whose
  supervisor died, or that runs past its deadline, has its group reaped by
  whichever participant sees it first (never a group whose pid was reused).
  `open()` sweeps what a crash or reboot left.
- `processMemoryGate` (the real footprint of named processes from macOS
  `top`) and `freeDiskGate` (`fs.statfs`), with `parseTopMemory`.
- `localProcessStepHandler`: a `DurableRunner` step kind (`local:process`)
  whose work is a local job, idempotent by run and step, so a resumed run
  re-attaches to its job instead of starting it again.
- `localJobExitStatus`: a record as a shell exit status (the command's own,
  124 at the deadline, 75 when it never ran, 130 when cancelled).

## [1.8.2] — 2026-12-01

### Changed
- The distributed-core peer and dev pin moves from 0.51.2 to 0.52.0 (db7d7299). `test/durable/sqlite-store.test.ts` imports `distributed-core/persistence/sqlite`, which only 0.52.0 ships, so `main` compiles its whole suite again. No runtime code change.

## [1.8.1] — 2026-11-18

### Fixed

- A run waiting for a person stays approvable while other steps finish. The
  fold put a run back to `running` whenever a step completed, and on every
  recorded decision, even while an approval step beside it still waited; a run
  that is not `awaiting_approval` cannot be approved, so the gate was stranded.
  Now a live run is `awaiting_approval` while any step is `awaiting`, and
  `running` only when none is. A recorded decision ends its gate's wait only
  when it settles the gate (a rejection, the timeout's decision, or the gate's
  `requiredCount` of approvals), so a gate short of its quorum keeps the run
  waiting too.

## [1.8.0] — 2026-11-18

### Fixed

- **`/durable`: a run waiting for a person survives a restart unchanged.**
  `DurableRunner.recover()` used to commit the claim (`pipeline:run:recovered`)
  and fold the resumed executor's `pipeline:run:resumed` and the gate's
  `pipeline:step:started` and `pipeline:approval:requested`, so every restart
  re-stamped the gate's `startedAt` (its waiting-since) and the run's
  `updatedAt`, bumped its revision four times, logged four lines and sent four
  frames. Now the claim of an `awaiting_approval` run moves only its `epoch`
  and `owner`, and `foldPipelineEvent` treats a resume re-entering the gate
  the record already waits at as no change (no line, no frame). A gate
  completed after such a re-entry lasts its whole wait (`durationMs` from its
  kept `startedAt`). A run resumed by a person from `interrupted` still starts
  its gate again. A `recoveryWindowMs` now counts a waiting run's idle time
  from its last real change, not from the last restart.

### Added

- **`/durable`: `restoreGateWaits(record)`** reads a record re-stamped by an
  earlier version back from its own log: each waiting gate's `startedAt` from
  the line that opened its current wait (re-entries after a restart are the
  same wait; `evidence: 'trimmed-log'` when the log lost those lines and the
  oldest one left is used), and the run's `updatedAt` from its last change
  that was not a re-attachment. `recover()` applies it once while claiming a
  waiting run, as one revision and one `pipeline:run:repaired` log line
  (`GATE_WAIT_REPAIRED`) naming each gate, the time restored and its
  evidence, with no frame.

## [1.7.1] — 2026-11-11

### Changed

- The 1.6.0 and 1.7.0 work (compile-time fan-out with `expandEach`, `SqliteRunStore`) is on `main`. No code differs from 1.7.0; the package metadata now carries the repository's current owner, so this build has its own number.

## [1.7.0] — 2026-11-08

### Added

- **`/durable`: `SqliteRunStore`** — a `RunStore` over an open SQLite handle,
  next to `JsonFileRunStore`. `new SqliteRunStore(handle, { now? })` takes a
  distributed-core `SqliteHandle` (`openSqlite` from
  `distributed-core/persistence/sqlite`, 0.52.0+), typed structurally as
  `SqliteRunStoreHandle`, so this package depends only on that shape. Rows live
  in `run_records`, `run_commands` and `run_meta` (schema
  `SQLITE_RUN_SCHEMA`), beside the graph store's `graph_` tables in the same
  file. `transact` and `claim` write through `handle.transaction`: called
  while the host has a transaction open on that handle, they join it (under a
  savepoint), so a run transition and the host's graph writes commit or roll
  back together; otherwise each write is its own transaction. Every command id
  is kept (no `commandLimit`). A read-only handle reads and refuses writes.
  `close()` stops the store and leaves the handle to its owner. Passes
  `runStoreContract`, including the reopen case. Also exported:
  `SQLITE_RUN_SCHEMA` and the types `SqliteRunStoreHandle`,
  `SqliteRunStoreStatement`, `SqliteRunStoreOptions`.

### Notes

- The `distributed-core` peer and dev pin are unchanged. `SqliteRunStore`
  needs a distributed-core 0.52.0+ handle at runtime only when a host uses it.
  Its tests import `distributed-core/persistence/sqlite`; until 0.52.0 is the
  dev pin, run them after
  `npm install --no-save <path-to>/distributed-core-0.52.0.tgz`.

## [1.6.0] — 2026-11-07

### Added

- **`/compile` subpath: `expandEach(definition, inputs)`** — pure compile-time
  fan-out. A node with `data.each: '<input>'` becomes
  `<node>-each-fork → <node>[<itemId>] … → <node>-each-join`
  (join `mode: 'all'`, `mergeStrategy: 'deep-merge'`). Children keep the
  node's type and data (minus `each`) and carry
  `data.fanOut: {input, nodeId, itemId, index, count, item}`; the fork and
  join carry `data.fanOut: {input, nodeIds, itemIds}`. Consecutive marked
  nodes over the same input expand as one chain per item under one fork and
  join. **Zero items** keep the fork and join, wired straight to each other
  (`branch-0 → in-0`), so the run passes through. Ids are deterministic; an
  item keeps its child ids when other items change. Refused with
  `FanOutError` (`code`): missing input, a non-list or non-object item,
  invalid (`FAN_OUT_ITEM_ID`: 1–64 of `[A-Za-z0-9_-]`, leading letter/digit)
  or duplicate item ids, marking a trigger/fork/join/condition node, `error`
  edges or more than one outgoing handle on a marked node, and generated ids
  that already exist. Also exported: `validateFanOutItems`, `fanOutChildId`,
  `parseFanOutChildId`, `fanOutForkId`, `fanOutJoinId`, and the types
  `FanOutItem`, `FanOutInputs`, `FanOutChildInfo`, `FanOutGroupInfo`,
  `FanOutErrorCode`.
- **`/durable`: `resumeFailedState(record)`** — resume state that retries a
  failed run's failed steps via `rewindResumeState` (approvals kept, replay
  counter unchanged).

### Fixed

- **`DurableRunner.resume()` below a fork.** A failed branch step could fall
  off the checkpoint frontier while its siblings kept running, so resume
  never retried it and the run failed again (an `all` join waited on an
  arrival that never came). Resume of a `failed` run now rewinds each failed
  step: it and its downstream reset to pending (in the checkpoint and on
  `record.steps`, replay number unchanged), and joins keep the arrivals of
  completed siblings. Siblings do not re-run.

## [1.5.3] — 2026-11-07

- Bump distributed-core to 0.51.2 (peer and dev pin). No code changes needed.

## [1.5.2] — 2026-11-07

### Changed

- Bump distributed-core (peer and dev pin) to 0.51.1. No source changes needed.

## [1.5.1] — 2026-11-07

### Security

- **`DurableRunner.approve()` authorises before it persists.** When
  `executorOptions.authorizeApproval` is set it now runs first; a refused
  decision (403, code `unauthorized`) writes nothing. Decisions saved by
  `approve()` carry `verified: true`, and resume replays only verified
  decisions, so an unauthorised approval left in a store no longer completes
  the gate after a restart. Records saved by 1.5.0 or earlier lack the mark
  and are no longer replayed from `steps[*].approvals` (a checkpoint's own
  approvals are unaffected).
- **No default approver.** `approve()` with no `userId`/`actor` is rejected
  (400, code `approver`) instead of recording `'local'`. Set the new
  `allowDefaultApprover: true` runner option for the old behaviour (tests).

---

## [1.5.0] — 2026-11-04

### Added

- **`PipelineBridge.resumeFromStep` options** (root, STABLE, additive): the
  inline options type gains distributed-core 0.50's checkpoint-fallback
  fields, all optional — `allowStatuses?: RunStatus[]`,
  `definition?: PipelineDefinition`, `resumeState?: PipelineResumeState`,
  `runStatus?: RunStatus`, `speedMultiplier?: number`,
  `preserveApprovals?: boolean` (DC types, type-only imports). `definition`,
  `resumeState`, `runStatus` and `speedMultiplier` apply only when no live
  executor holds the run; `preserveApprovals` defaults `true` on the live
  path and `false` on the fallback. No new export. platform-api can delete
  its local `ResumeFromStepOptions`.
- **`/durable`: `checkpointContext?: boolean`** (default `true`) on
  `DurableRunnerOptions` and `FoldOptions`, and a third `slimCheckpoint`
  argument `{checkpointContext?}` (type `SlimCheckpointOptions`). With
  `false`, stored checkpoints omit `context` (including the rewound
  checkpoint written by `rerun()`) and the checkpoint budget is measured
  after omission; resume / re-run rebuild the context from completed step
  outputs, as they already did for a checkpoint without one. Opt-in only.
- **`/durable`: `trimRunLogs(records, total, {keep?, isActive?})`** — pure;
  caps the total log lines across many runs, dropping oldest lines from idle
  runs other than `keep` first, then other active runs, then `keep`. Returns
  a new array (trimmed runs shallow-copied). Ported from Studio's
  `trimLedgerLogs`. Type `TrimRunLogsOptions`. Not part of `runStoreContract`.
- **License:** MIT (`LICENSE`, `"license": "MIT"`, shipped in `files`).

---

## [1.4.0] — 2026-11-04

### Added

- **`onUnrecoverable?: 'skip' | 'interrupt'`** on `recoverInterruptedRuns`
  options, `DurableRunnerOptions` and `DurableRunner.recover({onUnrecoverable})`
  (the argument overrides the runner option), plus the exported type
  `UnrecoverableRunPolicy`. With `'interrupt'`, a run whose claim is lost is
  re-read and, if still active, marked `interrupted` via `markInterrupted`
  (reason `Could not resume after restart: Pipeline run moved`); its id is
  listed in both `claimLost` and `interrupted`, and `DurableRunner` emits the
  usual `pipeline:run:interrupted` frame and log entry. Default `'skip'` keeps
  1.3.x behaviour (platform-api). Runs whose launch throws (e.g. missing
  definition) are interrupted in both modes, as before. Lets Studio drop its
  own claim-lost loop.

## [1.3.1] — 2026-11-04

### Changed

- **`distributed-core` peer pin → v0.50.1** (`eea5c874`): the executor's
  `run()`/`resume()` now settles when `dispose()` lands while it is awaiting
  the `pipeline:approval:requested` publish. This closes the known upstream
  issue noted in 1.3.0. `DurableRunner` behaviour is unchanged (it still does
  not wait on executor promises); the regression tests stay.

## [1.3.0] — 2026-11-04

### Added

- **`@connorhoehn/pipeline-runtime/durable`** — a new subpath with a reusable
  durable-run layer over distributed-core's `PipelineExecutor`, generalised
  from Studio's hand-rolled runner and platform-api's run persistence. The
  root STABLE surface is unchanged (asserted by `test/public-surface.test.ts`);
  the subpath has its own export assertion in
  `test/durable/public-surface.test.ts`.
  - Types: `DurableRunRecord` (DC `RunStatus` + `interrupted`, `epoch`,
    `runSeq`, `revision`, `replays`, frozen `definition`, per-step records,
    slim `checkpoint`, host `meta`), `RunLogEntry`, `DurablePipelineFrame`,
    and `DurableAuditRow` / `DurableAuditPage` (ui-components' `AuditPage`).
  - `RunStore` (`get`, `list`, `listByStatus`, `transact` idempotent by
    command id, `commandRun`, `claim` compare-and-set on epoch) with
    `InMemoryRunStore`, `JsonFileRunStore` (single writer via a pid lock
    file, atomic temp-file + fsync + rename) and `runStoreContract()`, a
    framework-agnostic contract suite (returns `{name, run}` cases).
  - `foldPipelineEvent` (pure; Studio's folded event set, platform-api's
    checkpoint slimming via `slimCheckpoint`), `commitRunChange`,
    `pipelineEventFrame`, `runLogEntry`.
  - `resumeStateFromRecord`, `rerunState` (wraps DC 0.50.0
    `rewindResumeState`, fixing the join-arrival bug in Studio's hand-edited
    re-run checkpoint), `downstreamNodeIds`.
  - `appendRunLog`, `auditPageFromLog`, `withoutLog`.
  - `recoverInterruptedRuns`, `markInterrupted`.
  - `DurableRunner` — `start` / `resume` / `rerun` / `cancel` / `approve`
    (waits briefly for a resumed executor to reach the gate) / `update` /
    `recover` / `close`, emitting `pipeline:event` frames on
    `pipeline:run:<id>` with a per-run monotonic `runSeq`. Uses
    `PipelineExecutor.dispose()` instead of `cancel()` to release timers.
- `package.json` `exports` map (`.`, `./durable`, `./package.json`) and
  `typesVersions` for node10-resolution consumers. `main`/`types` unchanged.

### Changed

- **`distributed-core` peer pin → v0.50.0** (`9149cb76`): executor
  `dispose()`, no timers after settlement, `rewindResumeState`,
  `resumeFromStep` checkpoint fallback, injectable `actionDedupStore`. The
  lockfile shrinks because DC 0.49.0 moved OpenTelemetry/gRPC out of its
  hard dependencies.

---

## [1.2.1] — 2026-08-25

### Changed

- `distributed-core` peer pin → `7fae4d5b` (a run keeps its triggering `userId`).

---

## [1.2.0] — 2026-08-25

### Added

- Terminal **`rejected`** run status in `PipelineRunStatus`,
  `PIPELINE_RUN_STATUSES` and `TERMINAL_RUN_STATUSES`, mirroring
  distributed-core `723c9d35` (a rejected approval gate no longer settles the
  run `completed`). `distributed-core` peer pin → `723c9d35`.

---

## [1.1.4] — 2026-08-25

### Changed

- `distributed-core` peer pin → `3f363a47` (`create-section-item` action,
  `actionApiHeaders`).

---

## [1.1.3] — 2026-08-24

### Changed

- `distributed-core` peer pin → `30d17718` (DC-25 durable resume).

---

## [1.1.2] — 2026-08-24

### Changed

- `distributed-core` peer pin → `0b4fd10e` (`retryPolicy` honoured on action
  nodes).

---

## [1.1.1] — 2026-08-24

### Changed

- `distributed-core` peer pin → `b0d1de7` (unsupported condition expressions
  fail the step instead of a coin flip; step inputs no longer alias one
  context). Unblocked platform-api, which could not adopt a newer DC past the
  old SHA-pinned peer.

---

## [1.1.0] — 2026-08-23

### Added

- **Canonical run-status vocabulary** — `PIPELINE_RUN_STATUSES`,
  `TERMINAL_RUN_STATUSES`, `LEGACY_RUN_STATUS_ALIASES`, `normalizeRunStatus()`
  and `isTerminalRunStatus()`, exported from the package root.

  These are the first *runtime* values this package has shipped alongside
  `wirePipelineBridge`; the STABLE-surface assertion in
  `test/public-surface.test.ts` was updated to match.

  **Why here:** platform-api's `runPersistence` wrote `succeeded`/`canceled`
  into DynamoDB while distributed-core's `PipelineExecutor` and every frontend
  comparison site used `completed`/`cancelled`. The runs *list* endpoint (which
  reads DynamoDB) and the runs *detail* endpoint (which reads the live
  executor) therefore reported two different statuses for the same run, and the
  UI's status filter silently dropped every run it could not recognise. Both
  sides of that split already depend on this package, and `PipelineRunStatus`
  already lived here — so the spelling, the legacy alias table, and the
  folding function belong here too rather than being duplicated as string
  literals in each consumer.

  `normalizeRunStatus` passes unrecognised values through unchanged, so
  deployment-specific lifecycle states this package does not model
  (platform-api's `interrupted`) survive a read boundary intact.

### Changed

- **`PipelineRunSnapshot['status']` documented, not narrowed.** The field stays
  `string` so deployments can carry their own lifecycle states, but the doc
  comment now records that this width is what allowed the two vocabularies to
  coexist without a type error, and requires implementations to apply
  `normalizeRunStatus` when filling the field from storage.

---

## [1.0.2] — 2026-08-18

### Changed

- **`distributed-core` peer pin v0.42.0 → v0.42.1** (`b6f38f57`). v0.42.0 was
  **inert** and should not be consumed: distributed-core commits `dist/` and
  guards its `prepare` with `test -f dist/index.js || npm run build`, so a
  committed-but-stale `dist/` short-circuits the build and is never
  regenerated. Its `dist/` had not been rebuilt since 2026-06-13, so the
  v0.42.0 tag shipped v0.41.0-era JavaScript under a `0.42.0` version string —
  consumers got a version bump and nothing else. v0.42.1 rebuilds it (and
  carries a `SwimFailureDetector` source fix).

  No call-site changes here: this package imports only types from
  distributed-core, so the stale JavaScript never affected it. The pin is
  advanced so consumers aren't pointed at a release documented as inert.
  Typecheck, build, tests, lint, and `npm ci` all clean against v0.42.1.

### Note

This package is structurally immune to the bug that produced v0.42.0: `dist/`
is gitignored rather than committed, `prepare` runs `npm run build`
unconditionally, and since 1.0.0 that build is `rm -rf dist && tsc`.

---

## [1.0.1] — 2026-08-17

Entry added retroactively in 1.0.2; the release shipped without one.

### Changed

- **`distributed-core` peer pin v0.41.0 → v0.42.0** (`6d980ce5`) — SWIM
  failure detection on by default. Superseded within a day by v0.42.1; see
  above. Consumers should skip this pin and take 1.0.2.

---

## [1.0.0] — 2026-08-16

**The surface is locked.** From here, removing or changing the signature of
any STABLE export requires a major bump. Additive changes ship as minors.

Reaching 1.0 was mostly a matter of deleting things. Over 0.5.0–1.0.0 the
package went from four peer dependencies to one and from 5,125 lines to 465,
because the milestone it was built for (the M4 executor split) was abandoned
and most of the surface had no consumer. What is left is the part that was
always load-bearing: the shape `platform-api` and `distributed-core` agree on.

### Removed

- **`setPipelineBridge` / `getPipelineBridge`.** Deprecated since 0.3.3 and
  slated for "v2", but there was nothing left to wait for: the process-local
  singleton had no consumer. `platform-api` declares its own copy in
  `src/pipeline/bridge-types.ts` and never imported this one. Pass the bridge
  explicitly, or use `wirePipelineBridge`. Recoverable at tag `v0.6.0`.

### Added

- **`test/public-surface.test.ts`** — asserts the export list directly. For a
  contract library the export list *is* the product, so it is now pinned by a
  test rather than left to drift: the runtime surface must be exactly
  `['wirePipelineBridge']`, every STABLE type must remain importable from the
  barrel, and the surfaces removed in 0.5.0/0.6.0/1.0.0 must stay gone. A
  failure is either a regression or a deliberate change owing a version bump.
- A regression test that a **pino-shaped logger still satisfies `BridgeLogger`**,
  pinning the 0.5.0 structural-logger swap against the only consumer's usage.

### Fixed

- **Coverage collection was silently broken.** `jest --coverage` could not
  instrument `src/bridge-types.ts`, reporting TS2307 on
  `distributed-core/applications/pipeline` and `.../messaging-queue` — while
  `npm run typecheck` resolved both fine. Cause: ts-jest compiles with
  `module: commonjs`, which drops TypeScript to node10 resolution; node10
  ignores `exports` maps, and those DC sub-paths exist *only* in the exports
  map with no matching directory on disk. Fixed with a `tsconfig.jest.json`
  carrying an explicit `paths` fallback, so type checking stays real instead of
  being switched off. Coverage is now **100% of statements, branches,
  functions, and lines**.

### Internal

- `npm run build` now cleans `dist/` first. `files: ["dist/**/*"]` publishes
  whatever is in the directory, and `tsc` does not remove output for deleted
  sources — stale `dist/approval/*.js` survived the 0.6.0 removal locally.
- Jest's `ts-jest` config moved off the deprecated `globals` block to the
  `transform` form, silencing the warning printed on every run.

### Notes for consumers

`platform-api` is unaffected — it never imported the singleton. Pinning
guidance changes: now that this is 1.0, consumers can use a caret range
(`^1.0.0`) instead of pinning an exact tag.

---

## [0.6.0] — 2026-08-16

Breaking. Pre-1.0 minor bumps may break when flagged; this one does.

### Removed

- **`PipelineApprovalStateMachine`, `ApprovalStore`, `InMemoryApprovalStore`** (shipped in 0.4.0, never consumed). Three reasons to cut rather than keep:
  - **No consumer.** A search across every sibling project found zero call sites. platform-api's `/api/approvals` route is unrelated — it is a decisions-renderer log backed by `approvalRepo`, not pipeline approvals.
  - **Duplicates the owner.** `distributed-core/applications/pipeline/PipelineApprovalManager` is the wired implementation `PipelineExecutor` actually uses, and it handles strictly more: multi-approver quorum (`approvers` / `requiredCount`), real timers, and a per-step async lock chain. This package's version was a single-approver reimplementation with a caller-driven `checkTimeouts()` sweep.
  - **Violates this package's own charter.** The Constitution assigns execution logic to `distributed-core` ("Don't add business logic"). Approval lifecycle is execution logic.

  Recoverable from git history at tag `v0.5.0`.

### Kept

- **`PipelineApprovalRequest` / `PipelineApprovalDecision` types.** Pure type declarations aligned with the event-catalog `pipeline.approval.requested` / `pipeline.approval.recorded` schemas. They describe the shape crossing `PipelineBridge.resolveApproval()`, which remains part of the interface. Removing the lifecycle logic does not remove the need to name its data.

### Notes for consumers

No impact on `platform-api` — it never imported the removed surface.

---

## [0.5.0] — 2026-08-16

Breaking. Pre-1.0 minor bumps may break when flagged; this one does.

### Removed

- **The HTTP transport surface, deprecated since 0.3.3.** It existed to serve the M4 split of the pipeline executor into a standalone `pipeline-worker` deployable. That worker was decommissioned 2026-05-19 and `platform-api` absorbed the runtime in-process; the surface has had no consumer since. A repo-wide search across all sibling projects confirmed zero call sites before removal.
  - `HTTPPipelineBridge`, `HTTPPipelineBridgeOptions`, `BridgeRpcError`, `BridgeRetryOptions`, `BridgeRequestStartEvent`, `BridgeRequestEndEvent` (`src/http-bridge.ts`, 670 LOC).
  - `createWorkerRouter`, `WorkerRouterOptions`, `WorkerRequestStartEvent`, `WorkerRequestEndEvent` (`src/worker-router.ts`, 508 LOC).
  - The remote branch of `wirePipelineBridge` and its four `PIPELINE_WORKER_*` env vars.
  - `docs/wire-v1.md`, and 2,747 LOC of transport tests.
  - Everything above is recoverable from git history at tag `v0.4.0` if a scale-driven split ever returns.

- **Three of four peer dependencies.** `express` and `pino` were only reachable through the removed transport. `@connorhoehn/service-runtime` was only still needed for `signEnvelope` / `verifyEnvelope` / `SERVICE_AUTH_HEADER` (transport-only) and a single `Logger` type import. `distributed-core` remains the only peer.

### Changed — dependencies

- **`distributed-core` peer pin v0.37.2 → v0.41.0** (`edcf6912`). No call-site changes required: v0.38.0's zero-consumer prune (diagnostics, persistence/backup, geographic, gateway state/pubsub, the `./testing` and `./dist/*` subpaths) and v0.39.0's demotion of MNS-private surface to `./persistence` + `./cluster/raft` subpaths touch none of the three surfaces this package imports (root, `applications/pipeline`, `messaging-queue`). Typecheck, build, tests, and lint all clean against v0.41.0.

### Added

- **`BridgeLogger`** — a minimal structural logger interface (`info` / `error`) replacing the `Logger` type previously imported from service-runtime. A pino `Logger` satisfies it, so consumers pass the same object as before with no call-site change.

### Changed

- **`WirePipelineBridgeResult.mode`** narrowed from `'remote' | 'in-process' | 'unwired'` to `'in-process' | 'unwired'`.
- **`WirePipelineBridgeOptions.env`** removed — it existed only to override the `PIPELINE_WORKER_*` lookups.
- **`WirePipelineBridgeOptions.log`** is now typed `BridgeLogger` instead of service-runtime's `Logger`.

### Fixed

- **`npm ci` was broken.** Two causes, both now resolved. The lockfile had drifted out of sync with `package.json` (lock at distributed-core 0.37.0, manifest at 0.37.2 — introduced by `6237e17`, which edited the manifest without regenerating the lock). Separately, the lockfile was structurally damaged: `service-runtime` v0.2.4 ships `"distributed-core": "file:../distributed-core"` as a real dependency, a machine-local path that produces an unresolvable link node (`Cannot destructure property 'package' of 'node.target'`) for any consumer installing it from git. Dropping the service-runtime peer removes the damaged node; the lockfile was regenerated from clean.

### Notes for consumers

`platform-api` is the only consumer. It imports `wirePipelineBridge`, `PipelineBridge`, `PipelineRunStatus`, and `PipelineStepStatus` — none of which changed shape. The upgrade from the currently-pinned `v0.4.0` requires no code change unless `env:` was being passed to `wirePipelineBridge` (it is not).

**Recommended alongside this upgrade:** advance platform-api's own `distributed-core` pin from `b4c936fb` to v0.41.0 (`edcf6912`) so both sides agree. platform-api is 17 commits behind on an ad-hoc integration SHA; v0.41.0 is the convergence release cut specifically to end that drift.

**Upstream caveat:** `service-runtime` v0.2.4 and v0.3.0 carry the `file:../distributed-core` bug described above. It was fixed in **v0.3.1** (`8090af3`, 2026-06-06). Consumers must pin v0.3.1 or later; `platform-api` was moved v0.2.4 → v0.3.2 on 2026-08-16.

---

## [0.4.0] — 2026-05-21

### Added

- **`PipelineApprovalStateMachine` + `ApprovalStore` / `InMemoryApprovalStore`** — in-process approval lifecycle management.
- **Canonical pipeline types** (`PipelineRun`, `PipelineStep`, `PipelineContext`, `PipelineResult`, and the approval request/decision shapes) as shared ground truth across the pipeline tier.

### Note added 2026-08-16

The approval state machine has no consumer in any sibling project, and duplicates `PipelineApprovalManager` in `distributed-core/applications/pipeline`, which is the wired implementation used by `PipelineExecutor` (and which additionally handles multi-approver quorum, real timers, and a per-step async lock chain). Removed in 0.6.0. The canonical types **are** consumed and were kept — `platform-api` imports `PipelineRunStatus` and `PipelineStepStatus`.

---

## [0.3.3] — 2026-05-19

### Deprecated

- **HTTP transport surface marked `@deprecated`.** The standalone `pipeline-worker` deployable was decommissioned 2026-05-19 (`websocket-gateway` commit `7676f4a`); platform-api had already absorbed the pipeline runtime in-process via `wirePipelineBridge({inProcessBootstrap})`. No live consumer of the HTTP wire remains. Marked for planned removal in `0.4.0+`:
  - `HTTPPipelineBridge`, `HTTPPipelineBridgeOptions`, `BridgeRpcError`, `BridgeRetryOptions`, `BridgeRequestStartEvent`, `BridgeRequestEndEvent` (in `http-bridge`).
  - `createWorkerRouter`, `WorkerRouterOptions`, `WorkerRequestStartEvent`, `WorkerRequestEndEvent` (in `worker-router`).
  - The `remote` branch of `wirePipelineBridge` (env: `PIPELINE_WORKER_URL`) — selector kept; the remote-mode code path is what's deprecated.
- Surface is fully functional — kept as an unbroken escape hatch in case a future scale-driven split is ever required. No breaking changes; tests + behavior unchanged.

### Internal

- Stability classification block in `src/index.ts` split into STABLE + DEPRECATED sections to reflect the surface change. Test count unchanged (155 pass / 2 skipped).

---

## [0.3.2] — 2026-05-17

### Added

- **`createWorkerRouter` startup secret guard (wave 10 adoption).** When `verifyOpts` is supplied with a missing, empty-string, whitespace-only, empty-array, or all-empty-array `secret`, `createWorkerRouter` now throws synchronously at wiring time with a clear, named error. Previously this misconfiguration silently produced a predictable MAC and surfaced as 401-on-every-request (or, after service-runtime v0.1.24, as a 500 from a thrown `verifyEnvelope` mid-request). Operators now see the configuration error at server boot.

### Internal

- Bumped `@connorhoehn/service-runtime` peer pin v0.1.18 → v0.1.24. Picks up the wave 10 `verifyEnvelope` empty-secret guard; the new `createWorkerRouter` startup check mirrors the same contract at this package's wiring boundary so consumers (`platform-api`, `pipeline-worker`) don't have to discover the failure mid-request.
- Test count 148 → 155 (added 7 startup-guard tests). 100% branch coverage maintained on `worker-router.ts`, `http-bridge.ts`, and `wire-bridge.ts`.

---

## [0.3.1] — 2026-05-17

### Internal

- Bumped `@connorhoehn/service-runtime` peer pin v0.1.14 → v0.1.18. Picks up defensive guards in v0.1.15-v0.1.18: `signEnvelope` and `makeHealthHandler` now throw on empty-or-whitespace `secret`/`version`, and `stableStringify` raises a clear `Error` on circular references instead of `RangeError: Maximum call stack size exceeded`. No call-site changes required — pipeline-runtime's wire layer never feeds empty secrets or self-referential objects to these helpers, and the new behavior surfaces misconfiguration earlier for consumers.

---

## [0.3.0] — 2026-05-16

### Changed

- **Bumped `distributed-core` peer pin v0.19.7 → v0.20.0.** v0.20.0 is breaking — it removes the hyphen-form `ClusterEvents` compatibility bridge (only canonical `member:joined` / `lifecycle:started` colon-form names emit now). pipeline-runtime does not subscribe to cluster events, so no call-site changes were required; the bump is propagated to consumers via the peer pin.
- **Wildcard re-export removal in `distributed-core/src/index.ts` (v0.20.0).** All imports in this package were already on subpath-specific (`distributed-core/applications/pipeline`, `distributed-core/messaging-queue`) or explicitly-named root surfaces, so no symbol-resolution changes were required.

### Removed

- **`@connorhoehn/pipeline-worker` removed from `devDependencies`.** The `file:../pipeline-worker` link created a localhost-only circular dev coupling (pipeline-worker → pipeline-runtime via github tarball; pipeline-runtime → pipeline-worker via filesystem). `test/e2e-contract.test.ts` now resolves `@connorhoehn/pipeline-worker` dynamically and `describe.skip`s when the module is absent, so the suite stays green without it. To exercise the e2e path locally, install pipeline-worker as a one-shot (`npm install ../pipeline-worker --no-save`) or via a workspace setup.

---

## [0.2.3] — 2026-05-16

### Internal

- Bumped `@connorhoehn/service-runtime` peer pin v0.1.6 → v0.1.14. Picks up two service-auth bug fixes: `signEnvelope` now rejects serviceId strings containing dots (v0.1.7), and `canonicalise` now throws on non-plain objects instead of silently producing wrong signatures (v0.1.8). No call-site changes.
- Migrated `import type { Logger } from 'pino'` → `import type { Logger } from '@connorhoehn/service-runtime'` in `src/worker-router.ts` and `src/wire-bridge.ts`. Reduces direct pino coupling in source; type shape is identical (service-runtime re-exports pino's Logger).

---

## [0.2.2] — 2026-05-16

### Changed

- **Phase R2 complete** — `ContextPatch`, `PatchResult`, and `JsonPatchOperation` are now re-exported directly from `distributed-core/applications/pipeline` instead of being declared as local mirror types. Consumers who import these types from `@connorhoehn/pipeline-runtime` see no breaking change; shapes are identical.

### Internal

- Removed the local mirror block (~20 LOC) from `src/bridge-types.ts`. No behavior change; 150 tests continue to pass.

---

## [0.2.1] — 2026-05-16

### Added

- **`POST /internal/pipeline/getDLQ`** — new presence route on `createWorkerRouter`. Returns `{ result: null }` when the bridge has no DLQ wired, and `{ result: {} }` when a `DeadLetterQueue` object is returned. Never returns 501; the DLQ object is not serializable over HTTP so the route conveys presence only.

- **E2e contract test** (`test/e2e-contract.test.ts`) — spins a real `@connorhoehn/pipeline-worker` in-process and round-trips `trigger()` / `getRun()` through `HTTPPipelineBridge`. Satisfies the v1.0 DoD requirement for end-to-end bridge coverage.

- **`docs/wire-v1.md`** — versioned JSON wire format specification. Covers transport, request/response envelopes, all 16 bridge methods + inspector sub-routes + getDLQ route, error status codes, HMAC auth header format, X-Request-Id tracing, retry semantics, and schema evolution rules.

### Internal

- Bumped `distributed-core` peer pin v0.19.4 → v0.19.7. Picks up ESM/Jest dynamic-import compat fix, connections `closed`-event ordering, and `JsonSchemaValidator` array-validation fix. Sub-path imports updated: `PipelineRunSnapshot`/`PendingApprovalRow` now imported from `distributed-core/applications/pipeline`; `QueueInspector`/`DeadLetterQueue` from `distributed-core/messaging-queue`.
- Bumped `@connorhoehn/service-runtime` peer pin v0.1.1 → v0.1.6. Picks up `HealthCheckResult.degraded` (v0.1.2) and `computeSignatureHex` export (v0.1.3). No call-site changes.
- Reclassified `ContextPatch`, `PatchResult`, `JsonPatchOperation`, `BusEvent`, `PipelineRunSnapshot`, `PendingApprovalRow` from INTERNAL to STABLE. `pipeline-worker` imports these types; marking them INTERNAL was incorrect.
- Added `jest.config.js` `maxWorkers` / `workerIdleMemoryLimit` guards.
- Test suite grown from 106 to 111 tests across 5 suites.

---

## [0.2.0] — 2026-05-16

Nine features and one deprecation shipped since v0.1.0 (wave14).

### Added

- **`WorkerRouterOptions.timeoutMs`** — configurable per-RPC deadline (ms). When set, any bridge call that does not resolve within the window is aborted with a `504` response and a `TimeoutError`. `onRequestEnd` receives `status=504` and the error. Omitting preserves the previous no-timeout behavior. (commit `1980772`)

- **`WorkerRequestStartEvent.requestId` / `WorkerRequestEndEvent.requestId`** — `createWorkerRouter` now reads the inbound `X-Request-Id` header (when present), echoes it in the response, and surfaces it in both hook events. Enables distributed trace correlation across `platform-api` → `pipeline-worker` without custom middleware. (commit `8ede29c`)

- **Structured pino logging in `createWorkerRouter`** — when `WorkerRouterOptions.log` (pino `Logger`) is supplied, the router emits `debug` at RPC start, `info` on 200, and `warn` on error/timeout. Fields: `method`, `kind`, `requestId`, `durationMs`, `status`. Previously `log` was wired only to the auth middleware. (commit `8d374f8`)

- **`BridgeRequestEndEvent.retriesExhausted`** — boolean flag set to `true` on `onRequestEnd` when all configured retries were consumed before a success. Distinguishes "retry budget exhausted" from "non-retryable error on attempt 1" without the consumer having to inspect `attempt` counts. Absent on success or single-attempt failures. (commit `d39a6ea`)

- **`HTTPPipelineBridgeOptions.requestIdFactory`** — optional `() => string` factory called once per logical RPC call (before any retry). The returned value is stamped as `X-Request-Id` on every outbound fetch attempt and surfaced as `requestId` in `BridgeRequestStartEvent` and `BridgeRequestEndEvent`. Completes the end-to-end tracing loop with the worker-router echo. (commit `ac3a8d7`)

- **`BridgeRpcError.toJSON()`** — structured loggers (`pino`, `winston`, `JSON.stringify`) now capture the full error shape: `{ name, message, status, method, body }`. Previously `JSON.stringify(err)` produced `{}` because `Error` subclasses have no enumerable own properties. (commit `44cb13c`)

- **`BridgeRetryOptions.maxDelayMs`** — clamps the exponential backoff ceiling. Without a cap, `{ attempts: 10, backoffMs: 50 }` yields up to 12.8 s before the final retry. With `maxDelayMs: 2000` the delay saturates at 2 s. Omitting preserves existing uncapped behavior. (commit `6a54d0e`)

- **`BridgeRetryOptions.jitter`** — when `true`, applies full jitter: `delay = Math.random() * clampedBaseDelay`. Spreads retry storms across replicas so a recovering pipeline-worker is not hit by all clients simultaneously. Default `false` (deterministic backoff). Composes with `maxDelayMs`. (commit `b52c4ef`)

### Deprecated

- **`setPipelineBridge` / `getPipelineBridge`** — both singleton accessors are now marked `@deprecated` via JSDoc. IDEs and TypeScript builds will surface deprecation warnings on call sites. Migration: use `wirePipelineBridge()` or pass the bridge explicitly to your route handlers. Removal is scheduled for v2. (commit `984e3df`)

### Internal

- Bumped `distributed-core` peer from v0.19.1 → v0.19.4 (waves 9-a, 10-c, 13-c).
- Pinned `@connorhoehn/service-runtime` to `#v0.1.1` (replaced wildcard).
- Standardized TypeScript to `~5.6.3`.
- Installed ESLint v9 + vitest-ban rule (prevents accidental `it.only` / `describe.only` in CI).
- Test suite grown from 75 to 106 tests across 4 suites.

---

## [0.1.0] — 2026-05-?? (wave8-a baseline)

Initial release. Ships the complete wire between `platform-api` and `pipeline-worker`.

### Added

- **`PipelineBridge`** interface — 16-method contract covering `trigger`, run lifecycle, approvals, paused-context patches, inspector, DLQ, dashboard, and metrics.
- **`HTTPPipelineBridge`** — client half; serializes args to `{ args: [...] }`, POSTs `/internal/pipeline/<method>`, returns `result` or throws `BridgeRpcError`.
- **`createWorkerRouter`** — server half; Express `Router` mounting all 16 `PipelineBridge` methods plus 6 `QueueInspector` sub-routes at `/internal/pipeline/`.
- **`wirePipelineBridge`** — env-var-gated selector: `PIPELINE_WORKER_URL` set → HTTP client; unset → caller's `inProcessBootstrap` callback; neither → `mode: 'unwired'`.
- **HMAC signing** via `@connorhoehn/service-runtime`'s `signEnvelope` / `verifyEnvelope`. Opt-in via `signOpts` / `verifyOpts`.
- **`onRequestStart` / `onRequestEnd` hooks** on both `HTTPPipelineBridge` and `createWorkerRouter`. Consumers attach OpenTelemetry, prom-client, or structured logging without this package taking a hard dep on instrumentation.
- **`BridgeRpcError`** — typed error with `.status`, `.method`, and optional `.body`. Thrown on any non-2xx response, network error, or timeout.
- **`BridgeRetryOptions`** — opt-in retry policy: `attempts`, `backoffMs`, `shouldRetry` predicate. Retries on network/timeout and `502`/`503`/`504`; never on `4xx`.
- **`setPipelineBridge` / `getPipelineBridge`** — legacy singleton accessors for in-place migration. New consumers should use `wirePipelineBridge` instead.

[Unreleased]: https://github.com/connorhoehn/pipeline-runtime/compare/v0.3.0...HEAD
[0.3.0]: https://github.com/connorhoehn/pipeline-runtime/compare/v0.2.3...v0.3.0
[0.2.3]: https://github.com/connorhoehn/pipeline-runtime/compare/v0.2.2...v0.2.3
[0.2.2]: https://github.com/connorhoehn/pipeline-runtime/compare/v0.2.1...v0.2.2
[0.2.1]: https://github.com/connorhoehn/pipeline-runtime/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/connorhoehn/pipeline-runtime/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/connorhoehn/pipeline-runtime/releases/tag/v0.1.0
