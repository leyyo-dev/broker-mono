import { ErrorDef, GatewayTimeoutError } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';
import { BROKER_INTERNAL_PARAMS } from './internal-params.ts';

/**
 * One call of the broker ran out of time: a request, a publish waiting for its acknowledgement.
 * Retrying later may help (504, `dsr.10.2`); the connection stays up.
 */
@ErrorDef(FQN, {
  message: 'Broker {{connection}} did not finish the call in time ({{op}})',
  internalParams: BROKER_INTERNAL_PARAMS,
})
export class BrokerTimeoutError extends GatewayTimeoutError {}
