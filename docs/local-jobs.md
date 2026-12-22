# Local jobs

The `/local` subpath runs heavy local processes (headless renders, minutes
each) that many separate processes on one machine submit and wait for. Every
participant opens the same SQLite file (Node's built-in `node:sqlite`,
Node >= 22.13: importing `/local` on an older Node throws an error that says
so; the root, `/durable` and `/compile` entries do not need it); there is no
daemon. It gives:

- **Lanes of slots**: `lanes: { render: { slots: 2 }, light: { slots: 1 } }`.
- **A mutex per output key**: two live jobs with the same `key` never overlap.
- **FIFO within a lane**: a job starts only when no older waiter of its lane
  could start; a waiter blocked on its own key holds nobody up.
- **Admission gates** read before the lane's head takes a slot:
  `processMemoryGate` (the real footprint of named processes from macOS
  `top`, which counts GPU and compressed memory that `ps` RSS leaves out) and
  `freeDiskGate`, or any `{ name, check(ctx) }`. A gate gets the job and a
  read-only view of its lane (`ctx.lane`: slots, running and waiting counts,
  the holders with label, key and pid) and what is reserved against it
  (`ctx.reserved`), so it never needs a reference back to the queue.
- **Serialised admission with reservations**: one admission at a time across
  all processes (a lease row held from reading the gates to recording the
  admission), and a job just admitted reserves room under each resource gate
  that has a `reserve` (the memory gate's `reserveBytes`, or the job's own
  `spec.reserve['memory:Blender']` hint) for the gate's `settleMs` (default
  60 s), less what the job is already measured to hold. Two jobs can no longer
  both see room that only one of them will find.
- **Push, not poll**: every state change touches `<file>.notify`; waiters and
  `watch()` listen on it and wake at once (about 1 ms here instead of up to
  `pollMs`), with polling kept as the fallback (`push: false` turns it off).
- **A hard deadline**: each admitted job gets a detached supervisor process
  (its own session) that runs the command in its own process group, writes
  its output under a cap, heartbeats, and at the deadline sends SIGTERM to the
  whole group, then SIGKILL after `graceMs` (default 5000 ms), so a job that
  ignores SIGTERM lives `graceMs` past its deadline. With
  `deadlineMeans: 'dead'` SIGTERM goes `graceMs` (at most a tenth of the
  deadline) before the deadline and
  SIGKILL at it: the group is dead by the deadline. It outlives the submitter.
  If the supervisor is lost too, any participant reaps the group on sight. The
  child starts through `/bin/sh`, which writes its pid to
  `attempt-N.pid` (recorded on the job as `launch` before the spawn) and then
  execs the command, so a supervisor killed before it records the pid still
  leaves the group for the next sweep to kill.
- **Takeover**: holders are named by pid, process start time and boot, so a
  dead or reused pid is never trusted; a waiter whose submitter died is
  abandoned, a job whose supervisor died is reaped and `interrupted`.
- **Recovery**: `open()` sweeps what a crash or a reboot left.
- **Retry** (`retry: { maxAttempts, on, exitCodes, backoffMs }`), a **wait
  limit**, **cancellation** (also through an `AbortSignal`).
- **Records**: every job (who, what, when, how long, exit, signal, peak
  memory, the gate readings it started on, output tails, `lastWaitReason`: the
  last thing it waited for, kept after it stops waiting, so an `expired` job
  says `never ran: waited 1800 s (limit 1800 s) waiting for lane render: 2 of 2
  slots busy (A, B)`), a log of events in order across processes, `status()`,
  `history()` and `watch()`.
- **Peak memory by the gate's measure**: the supervisor samples the job's
  whole process group with the same probe the memory gate reads
  (`memoryProbe`: `footprint` from macOS `top` by default there, else `rss`
  from `ps`) and records `peakMemoryBytes` with its `memoryMeasure`. A `top`
  reading costs about half a second of system CPU, so it samples every 5 s
  (`supervisor.memorySampleMs`); a job shorter than about half a second ends
  before `top` has read it and records no peak. 1.9.0 records keep `peakRssBytes`.
- **Retention**: `retention: { maxAgeMs, keepPerLane }` deletes finished jobs
  (rows, events, output folders) on `open`, and `prune()` does it on demand.
  It never touches a waiting or running job or one that ended in the last ten
  minutes, and it is idempotent and safe from several processes at once.
  Without `retention` nothing is deleted.

```ts
import {
  LocalJobQueue,
  freeDiskGate,
  localJobExitStatus,
  processMemoryGate,
} from '@connorhoehn/pipeline-runtime/local';

const GB = 1024 ** 3;
const queue = LocalJobQueue.open({
  file: `${process.env.HOME}/.cache/handbuilt/jobs.sqlite`,
  retention: { maxAgeMs: 14 * 24 * 3_600_000, keepPerLane: 500 },
  lanes: {
    render: {
      slots: 2,
      gates: [
        processMemoryGate({ processName: 'Blender', limitBytes: 8 * GB, reserveBytes: 2 * GB }),
        freeDiskGate({ path: process.cwd(), floorBytes: 5 * GB }),
      ],
    },
    light: { slots: 1, gates: [freeDiskGate({ path: process.cwd(), floorBytes: 5 * GB })] },
  },
});

const job = await queue.run(
  {
    lane: 'render',
    key: 'part-mina-hand',
    label: 'Mina: hand pose render',
    command: '/Applications/Blender.app/Contents/MacOS/Blender',
    args: ['--background', 'scene.blend', '--python', 'render.py'],
    deadlineMs: 900_000,
    deadlineMeans: 'dead', // killed by 15 min, not 15 min + grace
    waitLimitMs: 1_800_000,
    reserve: { 'memory:Blender': 3 * GB }, // expected memory: held against the gate until it is measured
    retry: { maxAttempts: 2, on: ['interrupted'] },
  },
  { onOutput: (stream, chunk) => process[stream].write(chunk) },
);
process.exitCode = localJobExitStatus(job) ?? 1; // 124 at the deadline, 75 never ran
queue.close();
```

`status()` lists each lane's holders (pid, deadline, elapsed, overdue) and
waiters (place, reason, a rough start estimate from earlier runs of the same
key); it never changes anything. `localJobExitStatus` maps a record to the
shell conventions of a guarded run: the command's own status, 124 for the
deadline, 75 for a job that never ran (wait limit, lost supervisor), 130 for
a cancel.

For multi-step chains, `localProcessStepHandler(queue)` is a `DurableRunner`
step kind (`local:process`) whose node data is the job's spec. The job is
idempotent by run and step, so a run resumed after a crash re-attaches to a
job still running, or takes the result of one that succeeded:

```ts
const runner = new DurableRunner({
  store,
  ownerNodeId: 'kit',
  customStepHandlers: new Map([['local:process', localProcessStepHandler(queue)]]),
});
```

The supervisor is `dist/local/supervisor-main.js`, started with the current
Node (`supervisor` option to change either). It is POSIX only (process
groups); `processMemoryGate`'s default reader is macOS `top`.
