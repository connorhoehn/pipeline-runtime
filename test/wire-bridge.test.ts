// Phase M4.1 → extracted to @connorhoehn/pipeline-runtime in M4.3c.
// wire-bridge selects between remote (HTTPPipelineBridge) and in-process
// (caller-supplied bootstrap callback) based on PIPELINE_WORKER_URL.

import { wirePipelineBridge, type InProcessBootstrap } from '../src/wire-bridge';
import { HTTPPipelineBridge } from '../src/http-bridge';
import type { PipelineBridge } from '../src/bridge-types';

function makeLogger() {
  return {
    info: jest.fn(),
    error: jest.fn(),
    warn: jest.fn(),
    debug: jest.fn(),
  } as unknown as import('pino').Logger;
}

function makeFakeBridge(): PipelineBridge {
  return {
    getRun: jest.fn(),
    getHistory: jest.fn(),
    resolveApproval: jest.fn(),
  } as unknown as PipelineBridge;
}

describe('wirePipelineBridge — remote mode', () => {
  it('constructs HTTPPipelineBridge when PIPELINE_WORKER_URL is set; in-process bootstrap not invoked', async () => {
    const log = makeLogger();
    const inProcessBootstrap = jest.fn(async () => ({
      bridge: makeFakeBridge(),
      shutdown: async () => {},
    }));

    const result = wirePipelineBridge({
      log,
      inProcessBootstrap,
      env: { PIPELINE_WORKER_URL: 'http://worker:8088' },
    });

    expect(result.mode).toBe('remote');
    expect(inProcessBootstrap).not.toHaveBeenCalled();
    const bridge = await result.ready;
    expect(bridge).toBeInstanceOf(HTTPPipelineBridge);
  });

  it('passes signOpts when PIPELINE_WORKER_SECRET is provided', async () => {
    const result = wirePipelineBridge({
      log: makeLogger(),
      env: {
        PIPELINE_WORKER_URL: 'http://worker:8088',
        PIPELINE_WORKER_SECRET: 's3cret',
      },
    });
    expect(result.mode).toBe('remote');
    const bridge = await result.ready;
    expect(bridge).toBeInstanceOf(HTTPPipelineBridge);
  });

  it('strips whitespace from PIPELINE_WORKER_URL', async () => {
    const result = wirePipelineBridge({
      log: makeLogger(),
      env: { PIPELINE_WORKER_URL: '  http://worker:8088  ' },
    });
    expect(result.mode).toBe('remote');
    expect(await result.ready).toBeInstanceOf(HTTPPipelineBridge);
  });

  it('shutdown() resolves with no work in remote mode', async () => {
    const result = wirePipelineBridge({
      log: makeLogger(),
      env: { PIPELINE_WORKER_URL: 'http://worker:8088' },
    });
    await expect(result.shutdown()).resolves.toBeUndefined();
  });
});

describe('wirePipelineBridge — in-process mode (default)', () => {
  it('invokes inProcessBootstrap when PIPELINE_WORKER_URL is unset', async () => {
    const fakeBridge = makeFakeBridge();
    const fakeShutdown = jest.fn(async () => {});
    const inProcessBootstrap: InProcessBootstrap = jest.fn(async () => ({
      bridge: fakeBridge,
      shutdown: fakeShutdown,
    }));

    const result = wirePipelineBridge({
      log: makeLogger(),
      env: {},
      inProcessBootstrap,
    });

    expect(result.mode).toBe('in-process');
    const bridge = await result.ready;
    expect(bridge).toBe(fakeBridge);
    expect(inProcessBootstrap).toHaveBeenCalledTimes(1);
  });

  it('shutdown() invokes the bootstrap-returned shutdown', async () => {
    const fakeShutdown = jest.fn(async () => {});
    const result = wirePipelineBridge({
      log: makeLogger(),
      env: {},
      inProcessBootstrap: async () => ({
        bridge: makeFakeBridge(),
        shutdown: fakeShutdown,
      }),
    });

    await result.ready;
    await result.shutdown();

    expect(fakeShutdown).toHaveBeenCalledTimes(1);
  });

  it('bootstrap failure is logged + ready resolves to null (does NOT throw)', async () => {
    const log = makeLogger();
    const result = wirePipelineBridge({
      log,
      env: {},
      inProcessBootstrap: async () => {
        throw new Error('cluster startup hung');
      },
    });

    const bridge = await result.ready;
    expect(bridge).toBeNull();
    expect((log.error as jest.Mock).mock.calls.length).toBeGreaterThan(0);
  });

  it('empty PIPELINE_WORKER_URL string falls back to in-process', async () => {
    const fakeBridge = makeFakeBridge();
    const result = wirePipelineBridge({
      log: makeLogger(),
      env: { PIPELINE_WORKER_URL: '   ' },
      inProcessBootstrap: async () => ({ bridge: fakeBridge, shutdown: async () => {} }),
    });

    expect(result.mode).toBe('in-process');
    expect(await result.ready).toBe(fakeBridge);
  });
});

describe('wirePipelineBridge — unwired mode', () => {
  it('returns mode=unwired when neither remote URL nor inProcessBootstrap provided', async () => {
    const log = makeLogger();
    const result = wirePipelineBridge({ log, env: {} });

    expect(result.mode).toBe('unwired');
    expect(await result.ready).toBeNull();
    expect((log.error as jest.Mock).mock.calls.length).toBeGreaterThan(0);
  });

  it('shutdown() is safe in unwired mode', async () => {
    const result = wirePipelineBridge({ log: makeLogger(), env: {} });
    await expect(result.shutdown()).resolves.toBeUndefined();
  });
});
