import { BadGatewayError, ErrorDef } from '@leyyo/core';
import { FQN } from '../namespace.ts';

/**
 * The answer to a hook request of `brokerHookTransport` is not a `HookReply` of `@leyyo/core`: the
 * other side does not follow the contract (leyyo/common-mono's `docs/hooks.md`, section 3).
 */
@ErrorDef(FQN, {
  message: 'The answer on hook channel {{channel}} is not a hook reply',
})
export class HookReplyInvalidError extends BadGatewayError {}
