import { ContentTooLargeError, ErrorDef } from '@leyyo/core';

/**
 * The broker refused a message as larger than it takes; sending it again does not help (413). The
 * connection stays up.
 */
@ErrorDef({
  message: 'Broker {{broker}} refused a message as too large ({{op}})',
  fqn: 'leyyo.broker.BrokerMessageTooLargeError',
})
export class BrokerMessageTooLargeError extends ContentTooLargeError {}
