import { BadGatewayError, ErrorDef } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';
import { BROKER_INTERNAL_PARAMS } from './internal-params.ts';

/**
 * The answer to a hook request of `brokerHookTransport` is not a `HookReply` of `@leyyo/core`: the
 * other side does not follow the contract (leyyo/common-mono's `docs/hooks.md`, section 3).
 */
@ErrorDef(FQN, {
  message: 'The answer on the {{channel}} hook channel is not a hook reply',
  internalParams: BROKER_INTERNAL_PARAMS,
})
export class HookReplyInvalidError extends BadGatewayError {}
