// @connorhoehn/pipeline-runtime/compile — pure helpers that turn a template
// definition into the plain distributed-core PipelineDefinition a run stores.
// Added in 1.6.0 as a subpath so the locked root surface is unchanged.

export {
  expandEach,
  validateFanOutItems,
  fanOutChildId,
  parseFanOutChildId,
  fanOutForkId,
  fanOutJoinId,
  FAN_OUT_ITEM_ID,
  FanOutError,
  type FanOutItem,
  type FanOutInputs,
  type FanOutChildInfo,
  type FanOutGroupInfo,
  type FanOutErrorCode,
} from './fan-out';
