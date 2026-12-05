// A separate submitter process for the tests: opens the queue, runs one job,
// prints its final record as JSON. argv: <job file> <spec json> <lanes json>
// A lane may carry `fixtureMemory: { heldBytes, limitBytes, reserveBytes?,
// settleMs?, delayMs? }`: a memory gate on a fixed reading that takes
// `delayMs` to read (the admission race's fixture).
import { LocalJobQueue } from '../../src/local/queue';
import { processMemoryGate } from '../../src/local/gates';
import type { LocalLaneConfig } from '../../src/local/queue';
import { SUPERVISOR } from './support-paths';

interface FixtureLane {
  slots: number;
  fixtureMemory?: { heldBytes: number; limitBytes: number; reserveBytes?: number; settleMs?: number; delayMs?: number };
}

const [file, specJson, lanesJson] = process.argv.slice(2);
const lanes: Record<string, LocalLaneConfig> = {};
for (const [name, l] of Object.entries(JSON.parse(lanesJson || '{}') as Record<string, FixtureLane>)) {
  const f = l.fixtureMemory;
  lanes[name] = {
    slots: l.slots,
    ...(f
      ? {
          gates: [
            processMemoryGate({
              processName: 'Fixture',
              limitBytes: f.limitBytes,
              reserveBytes: f.reserveBytes,
              settleMs: f.settleMs,
              probe: {
                measure: 'footprint',
                read: async () => {
                  await new Promise((r) => setTimeout(r, f.delayMs ?? 0));
                  return { measure: 'footprint', processes: [{ pid: 1, pgid: 1, command: 'Fixture', bytes: f.heldBytes }] };
                },
              },
            }),
          ],
        }
      : {}),
  };
}
const queue = LocalJobQueue.open({ file, lanes, supervisor: SUPERVISOR, pollMs: 50, sweepEveryMs: 0 });
const job = queue.submit(JSON.parse(specJson));
process.stdout.write(`submitted ${job.id}\n`);
queue.wait(job.id).then((done) => {
  process.stdout.write(`${JSON.stringify(done)}\n`);
  queue.close();
});
