// Entry of the detached supervisor process the queue starts per job:
//   node supervisor-main.js <job file> <job id> [tick ms] [memory measure] [memory sample ms]
import { runSupervisor } from './supervisor';

import type { MemoryMeasure } from './memory';

const [file, jobId, tick, measure, sampleMs] = process.argv.slice(2);
if (!file || !jobId) {
  process.stderr.write('usage: supervisor-main <job file> <job id> [tick ms]\n');
  process.exit(2);
}
runSupervisor({
  file,
  jobId,
  tickMs: Number(tick) || undefined,
  memoryProbe: measure === 'footprint' || measure === 'rss' ? (measure as MemoryMeasure) : undefined,
  memorySampleMs: Number(sampleMs) || undefined,
}).then(
  () => process.exit(0),
  (error: unknown) => {
    process.stderr.write(`local-jobs supervisor ${jobId}: ${(error as Error)?.stack ?? String(error)}\n`);
    process.exit(1);
  },
);
