import { ErrorDef, GatewayTimeoutError } from '@leyyo/core';
import { FQN } from '../namespace.ts';

/** A hook request of `brokerHookTransport` got no answer in time; nobody may be listening. */
@ErrorDef(FQN, {
  message: 'No answer on hook channel {{channel}} within {{timeoutMs}} ms',
})
export class HookRequestTimeoutError extends GatewayTimeoutError {}
