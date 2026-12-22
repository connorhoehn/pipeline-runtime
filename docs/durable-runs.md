# Pipelines and durable runs

The exact `distributed-core` commit this package works with is in its
`peerDependencies`.

## The bridge

The root entry wires a bridge from a bootstrap function you supply:

```ts
import { wirePipelineBridge } from '@connorhoehn/pipeline-runtime';

const wiring = wirePipelineBridge({
  log: logger, // anything with info() and error(), such as a pino logger
  inProcessBootstrap: async () => ({ bridge, shutdown }),
});

const readyBridge = await wiring.ready; // the bridge, or null if it failed to start
await wiring.shutdown();
```

## Durable runs

The `/durable` subpath runs a pipeline definition and records each step:

```ts
import { DurableRunner, JsonFileRunStore } from '@connorhoehn/pipeline-runtime/durable';

const store = await JsonFileRunStore.open('./runs.json');
const runner = new DurableRunner({
  store,
  ownerNodeId: 'my-service',
  customStepHandlers, // Map of step kind to handler
});

await runner.recover(); // pick up runs a previous process left active (a run waiting for a person is re-attached unchanged)

const { runId } = await runner.start({ definition, commandId: 'start-1' });
await runner.approve(runId, 'review-step', 'approve');
await runner.rerun(runId, 'render-step');
await runner.cancel(runId);
await runner.close();
```

## Expanding per-item work

The `/compile` subpath expands per-item work when a run is created.
distributed-core has no node that spawns steps at run time, so a node marked
`data.each = '<input>'` is expanded into a fork, one child per item and a join:

```ts
import { expandEach } from '@connorhoehn/pipeline-runtime/compile';

// build has data.each = 'shots'
const runDefinition = expandEach(template, { shots: [{ id: 's1' }, { id: 's2' }] });
// trigger → … → build-each-fork → build[s1] | build[s2] → build-each-join → …
```

Each child is an ordinary step (`build[s1]`) with its item on `data.fanOut`,
so it can fail, resume and re-run on its own. Consecutive marked nodes over the
same input become one chain per item under a single fork and join. An empty list
wires the fork straight to the join, so the run passes through. Item ids must be
unique and use only letters, digits, `_` and `-`. Store the expanded definition
on the run; when the list changes, compile a new definition rather than editing
a live run.

## Stores

`SqliteRunStore` keeps runs in `run_` tables of a SQLite file opened with
distributed-core's `openSqlite` (`distributed-core/persistence/sqlite`,
>= 0.52.0, Node >= 22.13), the same file as a `SqliteGraphStore`. Called inside
`handle.transaction(...)`, a run transition joins the host's transaction, so it
and the host's graph writes commit or roll back together:

```ts
import { openSqlite } from 'distributed-core/persistence/sqlite';
import { SqliteRunStore } from '@connorhoehn/pipeline-runtime/durable';

const handle = openSqlite('./show/.storymaker/graph.sqlite');
const store = new SqliteRunStore(handle);
await handle.transaction(async () => {
  /* host graph writes */
  await store.transact(runId, commandId, (cur) => ({ ...cur!, status: 'running' }));
});
```

The store does not own the handle: `store.close()` leaves it open.

`InMemoryRunStore` is available for tests, and `runStoreContract` lets you check
your own `RunStore` implementation. Commands are idempotent by `commandId`, and
failures surface as `DurableCommandError` with an HTTP-style `status`.
