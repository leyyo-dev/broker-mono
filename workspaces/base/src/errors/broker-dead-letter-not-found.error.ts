import { ErrorDef, NotFoundError } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';
import { BROKER_INTERNAL_PARAMS } from './internal-params.ts';

/**
 * No dead letter of the topic has the id (in the group, when one was named): it was replayed or
 * discarded already, or its time ran out on the broker. Never answered with another letter.
 */
@ErrorDef(FQN, {
  message: 'The {{topic}} topic on the {{connection}} broker has no dead letter {{id}}',
  internalParams: BROKER_INTERNAL_PARAMS,
})
export class BrokerDeadLetterNotFoundError extends NotFoundError {}
