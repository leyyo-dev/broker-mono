import { ErrorDef, ServiceUnavailableError } from '@leyyo/core';

/** The broker could not be reached or refused a call; retrying later may help. */
@ErrorDef({
  message: 'Broker {{broker}} is unavailable ({{op}})',
  fqn: 'leyyo.broker.BrokerUnavailableError',
})
export class BrokerUnavailableError extends ServiceUnavailableError {}
