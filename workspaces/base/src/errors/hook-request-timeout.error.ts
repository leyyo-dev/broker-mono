import { ErrorDef, GatewayTimeoutError } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';
import { BROKER_INTERNAL_PARAMS } from './internal-params.ts';

/** A hook request of `brokerHookTransport` got no answer in time; nobody may be listening. */
@ErrorDef(FQN, {
  message: 'No answer on the {{channel}} hook channel within {{timeoutMs}} ms',
  internalParams: BROKER_INTERNAL_PARAMS,
})
export class HookRequestTimeoutError extends GatewayTimeoutError {}
