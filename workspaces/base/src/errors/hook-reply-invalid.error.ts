import { BadGatewayError, ErrorDef } from '@leyyo/core';

/**
 * The answer to a hook request of `brokerHookTransport` is not a `HookReply` of `@leyyo/core`: the
 * other side does not follow the contract (leyyo/common-mono's `docs/hooks.md`, section 3).
 */
@ErrorDef({
  message: 'The answer on hook channel {{channel}} is not a hook reply',
  fqn: 'leyyo.broker.HookReplyInvalidError',
})
export class HookReplyInvalidError extends BadGatewayError {}
