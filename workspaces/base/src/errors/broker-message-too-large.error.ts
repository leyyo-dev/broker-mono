import { ContentTooLargeError, ErrorDef } from '@leyyo/core';
import { FQN } from '../namespace.ts';

/**
 * The broker refused a message as larger than it takes; sending it again does not help (413). The
 * connection stays up.
 */
@ErrorDef(FQN, {
  message: 'Broker {{connection}} refused a message as too large ({{op}})',
})
export class BrokerMessageTooLargeError extends ContentTooLargeError {}
