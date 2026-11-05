// Guards the v1.0 STABLE surface. This package is a contract: what it
// exports IS the product, so the export list is asserted directly rather
// than left to drift. A failure here is either a genuine regression or a
// deliberate surface change that needs a version bump + CHANGELOG entry.

import * as api from '../src/index';
import { wirePipelineBridge } from '../src/index';
import type {
  PipelineBridge,
  PipelineBridgeMetrics,
  WirePipelineBridgeOptions,
  WirePipelineBridgeResult,
  InProcessBootstrap,
  BridgeLogger,
  PipelineRun,
  PipelineRunStatus,
  PipelineStep,
  PipelineStepStatus,
  PipelineContext,
  PipelineResult,
  PipelineApprovalRequest,
  PipelineApprovalDecision,
  BusEvent,
  PipelineRunSnapshot,
  ContextPatch,
  PatchResult,
  JsonPatchOperation,
  PendingApprovalRow,
} from '../src/index';
import type {
  PipelineDefinition,
  PipelineResumeState,
  RunStatus,
} from 'distributed-core/applications/pipeline';

describe('public surface — runtime exports', () => {
  it('exports the wiring factory plus the run-status vocabulary, and nothing else', () => {
    // Everything else in the package is a type and erases at compile time.
    // If this list grows, it is a STABLE-surface change: bump + changelog.
    // 1.1.0 added the run-status vocabulary (constants + normalizer) so the
    // canonical spelling lives in one place both sides already depend on.
    expect(Object.keys(api).sort()).toEqual([
      'LEGACY_RUN_STATUS_ALIASES',
      'PIPELINE_RUN_STATUSES',
      'TERMINAL_RUN_STATUSES',
      'isTerminalRunStatus',
      'normalizeRunStatus',
      'wirePipelineBridge',
    ]);
    expect(typeof wirePipelineBridge).toBe('function');
  });

  it('no longer exports the singleton accessors removed in 1.0', () => {
    expect('setPipelineBridge' in api).toBe(false);
    expect('getPipelineBridge' in api).toBe(false);
  });

  it('no longer exports the HTTP transport removed in 0.5.0', () => {
    for (const gone of [
      'HTTPPipelineBridge',
      'createWorkerRouter',
      'BridgeRpcError',
    ]) {
      expect(gone in api).toBe(false);
    }
  });

  it('no longer exports the approval lifecycle removed in 0.6.0', () => {
    for (const gone of [
      'PipelineApprovalStateMachine',
      'InMemoryApprovalStore',
    ]) {
      expect(gone in api).toBe(false);
    }
  });
});

describe('public surface — type exports', () => {
  it('every STABLE type is importable from the barrel', () => {
    // Compile-time assertion: this file fails to typecheck if any of the
    // types above stops being exported. The runtime body just anchors it
    // to a test case.
    const shapes: {
      bridge?: PipelineBridge;
      metrics?: PipelineBridgeMetrics;
      opts?: WirePipelineBridgeOptions;
      result?: WirePipelineBridgeResult;
      bootstrap?: InProcessBootstrap;
      logger?: BridgeLogger;
      run?: PipelineRun;
      runStatus?: PipelineRunStatus;
      step?: PipelineStep;
      stepStatus?: PipelineStepStatus;
      context?: PipelineContext;
      result2?: PipelineResult;
      approvalReq?: PipelineApprovalRequest;
      approvalDec?: PipelineApprovalDecision;
      busEvent?: BusEvent;
      snapshot?: PipelineRunSnapshot;
      patch?: ContextPatch;
      patchResult?: PatchResult;
      jsonPatch?: JsonPatchOperation;
      approvalRow?: PendingApprovalRow;
    } = {};

    expect(shapes).toEqual({});
  });

  it('resumeFromStep options carry the distributed-core 0.50 checkpoint fallback (1.5.0)', () => {
    // Compile-time assertion: the inline options type must accept every
    // fallback field with DC's own types, so platform-api can drop its local
    // ResumeFromStepOptions. The pre-1.5.0 shape must still fit.
    type ResumeOptions = NonNullable<Parameters<NonNullable<PipelineBridge['resumeFromStep']>>[2]>;
    type Exact<A, B> = [A] extends [B] ? ([B] extends [A] ? true : false) : false;
    const fieldTypes: [
      Exact<ResumeOptions['allowStatuses'], RunStatus[] | undefined>,
      Exact<ResumeOptions['definition'], PipelineDefinition | undefined>,
      Exact<ResumeOptions['resumeState'], PipelineResumeState | undefined>,
      Exact<ResumeOptions['runStatus'], RunStatus | undefined>,
      Exact<ResumeOptions['speedMultiplier'], number | undefined>,
      Exact<ResumeOptions['preserveApprovals'], boolean | undefined>,
    ] = [true, true, true, true, true, true];
    const legacy: ResumeOptions = { breakpoints: ['a'], allowCompleted: true };
    const fallback: ResumeOptions = {
      allowStatuses: ['failed', 'cancelled', 'rejected'],
      definition: {} as PipelineDefinition,
      resumeState: {} as PipelineResumeState,
      runStatus: 'completed',
      speedMultiplier: 0,
      preserveApprovals: false,
    };
    const none: ResumeOptions = {};
    expect(fieldTypes.every(Boolean)).toBe(true);
    expect([legacy, fallback, none]).toHaveLength(3);
  });

  it('a pino-shaped logger satisfies BridgeLogger', () => {
    // The 0.5.0 swap from service-runtime's Logger to a structural interface
    // is only safe if real pino loggers still fit. Consumers pass pino.
    const pinoLike = {
      info: (_obj: unknown, _msg?: string) => {},
      error: (_obj: unknown, _msg?: string) => {},
      warn: () => {},
      debug: () => {},
      child: () => pinoLike,
    };
    const asBridgeLogger: BridgeLogger = pinoLike;

    const wiring = wirePipelineBridge({ log: asBridgeLogger });
    expect(wiring.mode).toBe('unwired');
  });
});
