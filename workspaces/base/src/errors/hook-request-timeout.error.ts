import { ErrorDef, GatewayTimeoutError } from '@leyyo/core';

/** A hook request of `brokerHookTransport` got no answer in time; nobody may be listening. */
@ErrorDef({
  message: 'No answer on hook channel {{channel}} within {{timeoutMs}} ms',
  fqn: 'leyyo.broker.HookRequestTimeoutError',
})
export class HookRequestTimeoutError extends GatewayTimeoutError {}
