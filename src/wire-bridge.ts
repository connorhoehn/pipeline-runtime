// pipeline-runtime/src/wire-bridge.ts
//
// Phase M4.1 (extracted to @connorhoehn/pipeline-runtime in M4.3c):
// chooses between the in-process and remote PipelineBridge at startup
// based on `PIPELINE_WORKER_URL`. When set, the remote HTTPPipelineBridge
// is constructed; when unset, the caller's `inProcessBootstrap` callback
// runs to construct an in-process bridge from whatever local plumbing
// they have (DC PipelineModule, repositories, etc. — that's app code,
// not generic, so it stays in the consumer).
//
// This package owns the SELECTOR shape, not the bootstrap shape. Both
// platform-api and pipeline-worker call `wirePipelineBridge` with their
// own `inProcessBootstrap` and use the returned `bridge` / `shutdown`.

import { HTTPPipelineBridge } from './http-bridge';
import type { PipelineBridge } from './bridge-types';
import type { Logger } from '@connorhoehn/service-runtime';

/**
 * Caller-supplied factory for the in-process bridge. Invoked exactly once
 * if remote-mode env vars are absent. Returns the constructed bridge plus
 * an idempotent shutdown for the in-process resources.
 */
export type InProcessBootstrap = () => Promise<{
  bridge: PipelineBridge;
  shutdown: () => Promise<void>;
}>;

export interface WirePipelineBridgeOptions {
  /**
   * Required when in-process is the desired fallback. Omitted when the
   * caller wants remote-or-fail semantics (e.g. pipeline-worker pointing
   * at no-one is wrong; platform-api defaulting to local IS expected).
   */
  inProcessBootstrap?: InProcessBootstrap;
  log: Logger;
  /** Override process.env (tests). */
  env?: NodeJS.ProcessEnv;
}

export interface WirePipelineBridgeResult {
  /** Which transport was selected. */
  mode: 'remote' | 'in-process' | 'unwired';
  /** Resolves with the constructed bridge once ready (or null if unwired/failed). */
  ready: Promise<PipelineBridge | null>;
  /** Idempotent shutdown for the bridge's owned resources. */
  shutdown: () => Promise<void>;
}

export function wirePipelineBridge(opts: WirePipelineBridgeOptions): WirePipelineBridgeResult {
  const env = opts.env ?? process.env;
  const workerUrl = env.PIPELINE_WORKER_URL?.trim();

  // @deprecated since 0.3.3 — the remote (HTTPPipelineBridge) branch
  // below has no live consumer after pipeline-worker was decommissioned
  // 2026-05-19. Kept as an unbroken escape hatch for a future scale
  // split; planned removal in a future major (0.4.0+).
  if (workerUrl) {
    const signSecret = env.PIPELINE_WORKER_SECRET?.trim();
    const signOpts = signSecret
      ? { secret: signSecret, serviceId: env.PIPELINE_WORKER_SERVICE_ID?.trim() || 'platform-api' }
      : undefined;
    const timeoutMs = Number(env.PIPELINE_WORKER_TIMEOUT_MS) || undefined;

    const bridge = new HTTPPipelineBridge({
      workerBaseUrl: workerUrl,
      timeoutMs,
      signOpts,
    });
    opts.log.info(
      { workerUrl, signed: Boolean(signOpts), timeoutMs: timeoutMs ?? 5000 },
      'PipelineBridge wired to remote pipeline-worker (PIPELINE_WORKER_URL set)',
    );
    return {
      mode: 'remote',
      ready: Promise.resolve(bridge),
      shutdown: async () => {
        // HTTPPipelineBridge holds no owned resources — fetch is stateless.
      },
    };
  }

  if (!opts.inProcessBootstrap) {
    opts.log.error(
      'PipelineBridge unwired — neither PIPELINE_WORKER_URL nor inProcessBootstrap supplied',
    );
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
