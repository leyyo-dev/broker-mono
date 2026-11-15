import { ErrorDef, ServiceUnavailableError } from '@leyyo/core';

/**
 * The broker could not be reached, the connection broke or it failed a call; retrying later may
 * help. The only class of the broker that marks an optional connection down (503, `dsr.10.1`).
 */
@ErrorDef({
  message: 'Broker {{broker}} is unavailable ({{op}})',
  fqn: 'leyyo.broker.BrokerUnavailableError',
})
export class BrokerUnavailableError extends ServiceUnavailableError {}
