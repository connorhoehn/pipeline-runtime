// The run-status vocabulary is the whole point of this addition: platform-api
// persisted `succeeded` while the executor and every UI comparison site used
// `completed`, and the widened `PipelineRunSnapshot['status']` let the two
// spellings coexist with no type error. These tests pin the canonical set and
// the legacy folding so that divergence cannot be reintroduced quietly.

import {
  PIPELINE_RUN_STATUSES,
  TERMINAL_RUN_STATUSES,
  LEGACY_RUN_STATUS_ALIASES,
  normalizeRunStatus,
  isTerminalRunStatus,
} from '../src/index';
import type { PipelineRunStatus } from '../src/index';

describe('PIPELINE_RUN_STATUSES', () => {
  it('is the exact canonical set', () => {
    expect([...PIPELINE_RUN_STATUSES].sort()).toEqual([
      'awaiting_approval',
      'cancelled',
      'completed',
      'failed',
      'paused_at_breakpoint',
      'pending',
      'rejected',
      'running',
      'stuck',
    ]);
  });

  it('uses the canonical spellings, not the legacy aliases', () => {
    expect(PIPELINE_RUN_STATUSES).toContain('completed');
    expect(PIPELINE_RUN_STATUSES).toContain('cancelled');
    expect(PIPELINE_RUN_STATUSES).not.toContain('succeeded' as PipelineRunStatus);
    expect(PIPELINE_RUN_STATUSES).not.toContain('canceled' as PipelineRunStatus);
  });

  // An approval gate that was rejected is a settled outcome, not a success.
  // If `rejected` ever drops out of TERMINAL_RUN_STATUSES, every "has this
  // run finished?" caller starts polling a rejected run forever.
  it('treats a rejected approval as terminal, and distinct from completed', () => {
    expect(PIPELINE_RUN_STATUSES).toContain('rejected');
    expect(TERMINAL_RUN_STATUSES).toContain('rejected');
    expect(isTerminalRunStatus('rejected')).toBe(true);
    expect(normalizeRunStatus('rejected')).toBe('rejected');
  });

  it('contains every terminal status', () => {
    for (const s of TERMINAL_RUN_STATUSES) {
      expect(PIPELINE_RUN_STATUSES).toContain(s);
    }
  });
});

describe('normalizeRunStatus', () => {
  it('folds every legacy alias onto a canonical status', () => {
    for (const [alias, canonical] of Object.entries(LEGACY_RUN_STATUS_ALIASES)) {
      expect(normalizeRunStatus(alias)).toBe(canonical);
      expect(PIPELINE_RUN_STATUSES).toContain(canonical);
    }
  });

  it('maps the two spellings that caused the list/detail split', () => {
    expect(normalizeRunStatus('succeeded')).toBe('completed');
    expect(normalizeRunStatus('canceled')).toBe('cancelled');
  });

  it('is idempotent — canonical values pass through untouched', () => {
    for (const s of PIPELINE_RUN_STATUSES) {
      expect(normalizeRunStatus(s)).toBe(s);
      expect(normalizeRunStatus(normalizeRunStatus(s))).toBe(s);
    }
  });

  it('passes through deployment-specific states it does not model', () => {
    // platform-api's orphan-scan state. Coercing this to `failed` would erase
    // the UI's "Resume" affordance, so it must survive normalization.
    expect(normalizeRunStatus('interrupted')).toBe('interrupted');
    expect(normalizeRunStatus('some-future-state')).toBe('some-future-state');
  });
});

describe('isTerminalRunStatus', () => {
  it('accepts both vocabularies for the same terminal state', () => {
    expect(isTerminalRunStatus('completed')).toBe(true);
    expect(isTerminalRunStatus('succeeded')).toBe(true);
    expect(isTerminalRunStatus('cancelled')).toBe(true);
    expect(isTerminalRunStatus('canceled')).toBe(true);
    expect(isTerminalRunStatus('failed')).toBe(true);
  });

  it('rejects in-flight statuses', () => {
    for (const s of ['pending', 'running', 'awaiting_approval', 'paused_at_breakpoint']) {
      expect(isTerminalRunStatus(s)).toBe(false);
    }
  });
});
