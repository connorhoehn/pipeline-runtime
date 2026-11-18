// Guards the /durable subpath surface (added 1.3.0) and that the locked root
// surface did not absorb it. Growing this list is a minor; removing or
// renaming an entry is a major.

import * as root from '../../src/index';
import * as durable from '../../src/durable';
import pkg from '../../package.json';

describe('durable subpath — runtime exports', () => {
  it('exports exactly this list', () => {
    expect(Object.keys(durable).sort()).toEqual([
      'ACTIVE_RUN_STATUSES',
      'DEFAULT_MAX_CHECKPOINT_BYTES',
      'DurableCommandError',
      'DurableRunner',
      'FOLDED_EVENT_TYPES',
      'GATE_WAIT_REPAIRED',
      'InMemoryRunStore',
      'JsonFileRunStore',
      'RESUMABLE_RUN_STATUSES',
      'RUN_LOG_LIMIT',
      'SQLITE_RUN_SCHEMA',
      'SqliteRunStore',
      'appendRunLog',
      'auditAction',
      'auditPageFromLog',
      'commitRunChange',
      'downstreamNodeIds',
      'foldPipelineEvent',
      'isActiveRunStatus',
      'markInterrupted',
      'pipelineEventFrame',
      'recoverInterruptedRuns',
      'rerunState',
      'restoreGateWaits',
      'resumeFailedState',
      'resumeStateFromRecord',
      'runLogEntry',
      'runStoreContract',
      'sampleRunRecord',
      'slimCheckpoint',
      'trimRunLogs',
      'withoutLog',
    ]);
  });

  it('the root surface does not include any of it', () => {
    for (const k of Object.keys(durable)) expect(k in root).toBe(false);
  });
});

describe('package.json exports map', () => {
  it('serves the root and ./durable with types, and keeps main/types for old resolvers', () => {
    expect(pkg.main).toBe('dist/index.js');
    expect(pkg.types).toBe('dist/index.d.ts');
    expect(pkg.exports['.']).toEqual({ types: './dist/index.d.ts', default: './dist/index.js' });
    expect(pkg.exports['./durable']).toEqual({ types: './dist/durable/index.d.ts', default: './dist/durable/index.js' });
    expect(pkg.typesVersions['*'].durable).toEqual(['dist/durable/index.d.ts']);
    expect(pkg.files).toContain('dist/**/*');
    expect(pkg.files).toContain('LICENSE');
    expect(pkg.license).toBe('MIT');
  });
});
