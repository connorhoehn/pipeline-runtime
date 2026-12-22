# @connorhoehn/pipeline-runtime

A TypeScript library for running multi-step pipelines inside your own Node
process so that they survive a restart: every run is recorded in a store, and a
new process resumes where the last one stopped. It also has a local job queue
that several processes on one machine share, for heavy commands that need slots,
deadlines and retries. Use it when you want durable runs without operating a
workflow server. There is no service, daemon or network transport.

## Paste this into Claude or Codex

```text
Add @connorhoehn/pipeline-runtime to my Node project and try it.

1. Check that `node --version` is 22.13 or later (the local job queue and the
   SQLite store need Node's built-in SQLite) and that the machine is macOS or
   Linux. No GitHub account, SSH key or token is needed.
2. Run: npm install github:connorhoehn/pipeline-runtime
   It is a git dependency and builds itself, which takes about a minute.
3. Save the example from https://github.com/connorhoehn/pipeline-runtime as
   example.mts, run it with `npx tsx example.mts`, and check that it prints
   `hello` and then `succeeded`.
4. Look at my project. If it runs heavy local commands, propose lanes and
   deadlines for them; if it runs multi-step work that must survive a restart,
   propose a DurableRunner. Read docs/local-jobs.md and docs/durable-runs.md in
   that repository first.
5. Report what you installed, the example's output and your proposal. Ask before
   changing existing code, and delete the example and its jobs.sqlite files.

Don't deploy anything or create cloud resources.
```

## By hand

```bash
npm install github:connorhoehn/pipeline-runtime
```

To work on the library, clone it and run `npm ci`, `npm test` and `npm run lint`.

## Example

Run a command through a queue with one slot and a hard deadline:

```ts
import { LocalJobQueue } from '@connorhoehn/pipeline-runtime/local';

const queue = LocalJobQueue.open({ file: './jobs.sqlite', lanes: { light: { slots: 1 } } });
const job = await queue.run(
  {
    lane: 'light',
    key: 'hello', // two jobs with one key never overlap
    label: 'Say hello',
    command: '/bin/echo',
    args: ['hello'],
    deadlineMs: 10_000,
  },
  { onOutput: (stream, chunk) => process[stream].write(chunk) },
);
console.log(job.state); // succeeded
queue.close();
```

[docs/local-jobs.md](docs/local-jobs.md) covers memory and disk gates, retries
and recovery. [docs/durable-runs.md](docs/durable-runs.md) covers durable
pipelines, their stores and per-item steps. It builds on
[distributed-core](https://github.com/connorhoehn/distributed-core), which npm
installs with it.

## License

MIT. See [LICENSE](LICENSE).
