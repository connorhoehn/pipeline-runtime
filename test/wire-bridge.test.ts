// wire-bridge constructs the PipelineBridge from the caller-supplied
// in-process bootstrap. The remote (HTTP) branch was removed in 0.5.0.

import { wirePipelineBridge, type InProcessBootstrap, type BridgeLogger } from '../src/wire-bridge';
import type { PipelineBridge } from '../src/bridge-types';

function makeLogger() {
  return {
    info: jest.fn(),
    error: jest.fn(),
  } as unknown as BridgeLogger;
}

function makeFakeBridge(): PipelineBridge {
  return {
    getRun: jest.fn(),
    getHistory: jest.fn(),
    resolveApproval: jest.fn(),
  } as unknown as PipelineBridge;
}

describe('wirePipelineBridge — in-process mode', () => {
  it('invokes inProcessBootstrap and resolves ready with its bridge', async () => {
    const fakeBridge = makeFakeBridge();
    const inProcessBootstrap: InProcessBootstrap = jest.fn(async () => ({
      bridge: fakeBridge,
      shutdown: jest.fn(async () => {}),
    }));

    const result = wirePipelineBridge({ log: makeLogger(), inProcessBootstrap });

    expect(result.mode).toBe('in-process');
    expect(await result.ready).toBe(fakeBridge);
    expect(inProcessBootstrap).toHaveBeenCalledTimes(1);
  });

  it('logs once the bridge is wired', async () => {
    const log = makeLogger();
    const result = wirePipelineBridge({
      log,
      inProcessBootstrap: async () => ({ bridge: makeFakeBridge(), shutdown: async () => {} }),
    });

    await result.ready;
    expect((log.info as jest.Mock).mock.calls.length).toBeGreaterThan(0);
  });

  it('shutdown() invokes the bootstrap-returned shutdown', async () => {
    const fakeShutdown = jest.fn(async () => {});
    const result = wirePipelineBridge({
      log: makeLogger(),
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
      inProcessBootstrap: async () => {
        throw new Error('cluster startup hung');
      },
    });

    expect(await result.ready).toBeNull();
    expect((log.error as jest.Mock).mock.calls.length).toBeGreaterThan(0);
  });

  it('shutdown() resolves safely when bootstrap threw before shutdown was assigned', async () => {
    const result = wirePipelineBridge({
      log: makeLogger(),
      inProcessBootstrap: async () => {
        throw new Error('boot failed');
      },
    });

    await result.ready; // null — bootstrap failed, resolvedShutdown never set
    await expect(result.shutdown()).resolves.toBeUndefined();
  });
});

describe('wirePipelineBridge — unwired mode', () => {
  it('returns mode=unwired when no inProcessBootstrap is provided', async () => {
    const log = makeLogger();
    const result = wirePipelineBridge({ log });

    expect(result.mode).toBe('unwired');
    expect(await result.ready).toBeNull();
    expect((log.error as jest.Mock).mock.calls.length).toBeGreaterThan(0);
  });

  it('shutdown() is safe in unwired mode', async () => {
    const result = wirePipelineBridge({ log: makeLogger() });
    await expect(result.shutdown()).resolves.toBeUndefined();
  });
});
