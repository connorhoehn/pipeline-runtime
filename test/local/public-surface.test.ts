// Guards the /local subpath surface (added 1.9.0). Growing this list is a
// minor; removing or renaming an entry is a major.

import * as root from '../../src/index';
import * as durable from '../../src/durable';
import * as compile from '../../src/compile';
import * as local from '../../src/local';
import pkg from '../../package.json';

describe('local subpath — runtime exports', () => {
  it('exports exactly this list', () => {
    expect(Object.keys(local).sort()).toEqual([
      'DEFAULT_GRACE_MS',
      'DEFAULT_MEMORY_SETTLE_MS',
      'DEFAULT_OUTPUT_CAP_BYTES',
      'LOCAL_JOBS_NODE',
      'LOCAL_JOB_ACTIVE_STATES',
      'LOCAL_JOB_SCHEMA',
      'LOCAL_PROCESS_STEP',
      'LocalJobDb',
      'LocalJobQueue',
      'PRUNE_FLOOR_MS',
      'cachingProcessTable',
      'defaultMemoryMeasure',
      'footprintProbe',
      'freeDiskGate',
      'groupBytes',
      'identify',
      'isAlive',
      'isLocalJobFinal',
      'jobStepOutput',
      'killDueAt',
      'launchedGroup',
      'localJobExitStatus',
      'localProcessStepHandler',
      'memoryProbe',
      'ownsGroup',
      'parsePsProcesses',
      'parseTopMemory',
      'parseTopProcesses',
      'pidExists',
      'processMemoryGate',
      'retryAllowed',
      'rssProbe',
      'runSupervisor',
      'sameBoot',
      'specFromNode',
      'systemProcessTable',
    ]);
  });

  it('is not part of the root, /durable or /compile surface', () => {
    for (const k of Object.keys(local)) {
      expect(k in root).toBe(false);
      expect(k in durable).toBe(false);
      expect(k in compile).toBe(false);
    }
  });

  it('is served by the exports map', () => {
    expect(pkg.exports['./local']).toEqual({ types: './dist/local/index.d.ts', default: './dist/local/index.js' });
    expect(pkg.typesVersions['*'].local).toEqual(['dist/local/index.d.ts']);
  });
});
