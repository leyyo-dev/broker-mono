import { BaseError, ErrorDef } from '@leyyo/core';
import { FQN } from '../namespace.ts';

/**
 * The broker refused the credentials, the signature of a request or a grant the service needs (a
 * topic, a queue, a group it may not use): a problem of the setup (500), not of the connection, so
 * it never marks the connection down.
 */
@ErrorDef(FQN, {
  message: 'Broker {{connection}} refused the credentials or a grant ({{op}})',
})
export class BrokerAuthenticationError extends BaseError {}
