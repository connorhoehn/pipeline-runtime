// pipeline-runtime/src/wire-bridge.ts
//
// Constructs the pipeline bridge at startup by invoking the caller's
// `inProcessBootstrap` callback, which builds a bridge from whatever
// local plumbing the host has (DC PipelineModule, repositories, etc. —
// that's app code, not generic, so it stays in the consumer).
//
// This package owns the WIRING shape, not the bootstrap shape. Consumers
// call `wirePipelineBridge` with their own `inProcessBootstrap` and use
// the returned `ready` / `shutdown`.
//
// The remote (HTTP) transport branch was removed in 0.5.0 — see
// CHANGELOG. `mode` is retained so consumers can distinguish a
// successfully-wired bridge from an unwired one.

import type { PipelineBridge } from './bridge-types';

/**
 * Minimal structural logger. Satisfied by a pino `Logger` (and by most
 * other structured loggers) without this package taking a dependency on
 * any logging library.
 */
export interface BridgeLogger {
  info(obj: unknown, msg?: string): void;
  info(msg: string): void;
  error(obj: unknown, msg?: string): void;
  error(msg: string): void;
}

/**
 * Caller-supplied factory for the in-process bridge. Invoked exactly once.
 * Returns the constructed bridge plus an idempotent shutdown for the
 * in-process resources.
 */
export type InProcessBootstrap = () => Promise<{
  bridge: PipelineBridge;
  shutdown: () => Promise<void>;
}>;

export interface WirePipelineBridgeOptions {
  /**
   * Builds the in-process bridge. When omitted, wiring resolves to
   * `unwired` and `ready` yields `null` — the caller decides whether
   * that is fatal.
   */
  inProcessBootstrap?: InProcessBootstrap;
  log: BridgeLogger;
}

export interface WirePipelineBridgeResult {
  /** Whether a bridge was wired. */
  mode: 'in-process' | 'unwired';
  /** Resolves with the constructed bridge once ready (or null if unwired/failed). */
  ready: Promise<PipelineBridge | null>;
  /** Idempotent shutdown for the bridge's owned resources. */
  shutdown: () => Promise<void>;
}

export function wirePipelineBridge(opts: WirePipelineBridgeOptions): WirePipelineBridgeResult {
  if (!opts.inProcessBootstrap) {
    opts.log.error('PipelineBridge unwired — no inProcessBootstrap supplied');
    return {
      mode: 'unwired',
      ready: Promise.resolve(null),
      shutdown: async () => {},
    };
  }

  // In-process mode: invoke the caller's bootstrap. Async; the returned
  // `ready` promise lets callers decide whether to await or fire-and-forget.
  let resolvedShutdown: (() => Promise<void>) | null = null;
  const ready = opts.inProcessBootstrap()
    .then(({ bridge, shutdown }) => {
      resolvedShutdown = shutdown;
      opts.log.info('PipelineBridge wired in-process');
      return bridge;
    })
    .catch((err: unknown) => {
      const e = err as { message?: string; stack?: string; name?: string };
      opts.log.error(
        { errName: e?.name, errMessage: e?.message, errStack: e?.stack },
        'PipelineBridge in-process bootstrap FAILED',
      );
      return null;
    });

  return {
    mode: 'in-process',
    ready,
    shutdown: async () => {
      if (resolvedShutdown) await resolvedShutdown();
    },
  };
}
