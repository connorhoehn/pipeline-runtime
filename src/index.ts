// @connorhoehn/pipeline-runtime — shared pipeline bridge wire.
//
// Two halves of the same wire:
//   - HTTPPipelineBridge (client) — platform-api uses this when remote-mode
//   - createWorkerRouter (server) — pipeline-worker mounts this to handle RPCs
// Plus the contract types (PipelineBridge interface) and a small env-var-
// gated selector (wirePipelineBridge) for in-process vs remote.
//
// Wire format: `POST /internal/pipeline/<methodName>` body `{args:[...]}`,
// response `{result}` or non-2xx `{error:{message}}`. Optional HMAC sig
// via @connorhoehn/service-runtime's signEnvelope / verifyEnvelope.

export * from './bridge-types';
export * from './http-bridge';
export * from './worker-router';
export * from './wire-bridge';
