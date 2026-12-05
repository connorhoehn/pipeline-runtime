// A separate pruning process for the tests: argv <job file> <retention json>; prints the prune's result.
import { LocalJobQueue } from '../../src/local/queue';

const [file, retention] = process.argv.slice(2);
const queue = LocalJobQueue.open({ file, recover: false });
process.stdout.write(`${JSON.stringify(queue.prune(JSON.parse(retention)))}\n`);
queue.close();
