import { BaseError, ErrorDef } from '@leyyo/core';

/**
 * The broker refused the credentials, the signature of a request or a grant the service needs (a
 * topic, a queue, a group it may not use): a problem of the setup (500), not of the connection, so
 * it never marks the connection down.
 */
@ErrorDef({
  message: 'Broker {{broker}} refused the credentials or a grant ({{op}})',
  fqn: 'leyyo.broker.BrokerAuthenticationError',
})
export class BrokerAuthenticationError extends BaseError {}
