import { ErrorDef, GatewayTimeoutError } from '@leyyo/core';

/**
 * One call of the broker ran out of time: a request, a publish waiting for its acknowledgement.
 * Retrying later may help (504, `dsr.10.2`); the connection stays up.
 */
@ErrorDef({
  message: 'Broker {{broker}} did not finish the call in time ({{op}})',
  fqn: 'leyyo.broker.BrokerTimeoutError',
})
export class BrokerTimeoutError extends GatewayTimeoutError {}
