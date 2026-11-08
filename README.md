# @connorhoehn/pipeline-runtime

A TypeScript library for running pipelines inside your own process and keeping
those runs durable. It defines the shared `PipelineBridge` interface and pipeline
types that `platform-api` and `distributed-core` both use, and a `/durable`
subpath that records every run to a store so a restarted process can resume where
the last one stopped. Use it when you host a `distributed-core` pipeline executor
and want a common contract, or want runs that survive restarts.

There is no service to run and no network transport. Everything executes in the
host process.

## What's in the repo

- `src/` - the library. The root entry holds the bridge interface, the pipeline
  types and `wirePipelineBridge`; `src/durable/` holds the durable run layer.
- `test/` - Jest tests, including checks that pin each entry point's exports.
- `dist/` - compiled output, created by the build and not committed.

## Getting started

Install it as a git dependency, together with its peer dependency
`distributed-core` (the exact commit is in this package's `peerDependencies`):

```bash
npm install github:connorhoehn/pipeline-runtime
```

The package builds itself on install. To work on the library:

```bash
npm install
npm run build       # compile src/ to dist/
npm test            # run the Jest suites
npm run typecheck   # type-check without emitting
npm run lint        # ESLint over src/ and test/
```

CI: `.github/workflows/ci.yml` runs typecheck and tests on push; it has not run yet (no GitHub access from the machine that wrote it).

## Usage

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

The `/durable` subpath runs a pipeline definition and records each step:

```ts
import { DurableRunner, JsonFileRunStore } from '@connorhoehn/pipeline-runtime/durable';

const store = await JsonFileRunStore.open('./runs.json');
const runner = new DurableRunner({
  store,
  ownerNodeId: 'my-service',
  customStepHandlers, // Map of step kind to handler
});

await runner.recover(); // pick up runs a previous process left active

const { runId } = await runner.start({ definition, commandId: 'start-1' });
await runner.approve(runId, 'review-step', 'approve');
await runner.rerun(runId, 'render-step');
await runner.cancel(runId);
await runner.close();
```

`InMemoryRunStore` is available for tests, and `runStoreContract` lets you check
your own `RunStore` implementation. Commands are idempotent by `commandId`, and
failures surface as `DurableCommandError` with an HTTP-style `status`.

## Related repositories

- [`connorhoehn/platform-api`](https://github.com/connorhoehn/platform-api)
  consumes this package.
- [`connorhoehn/distributed-core`](https://github.com/connorhoehn/distributed-core)
  provides the pipeline executor and the types this package builds on.

## License

MIT. See [LICENSE](LICENSE).
