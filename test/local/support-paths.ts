// Where the tests' child processes find the TypeScript supervisor.
import * as path from 'node:path';

export const REGISTER = path.join(__dirname, 'ts-register.js');
export const SUPERVISOR = {
  execArgv: ['-r', REGISTER],
  script: path.join(__dirname, '../../src/local/supervisor-main.ts'),
  tickMs: 50,
};
