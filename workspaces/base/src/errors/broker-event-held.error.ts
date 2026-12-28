import { ConflictError, ErrorDef } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';
import { BROKER_INTERNAL_PARAMS } from './internal-params.ts';

/**
 * A message whose event another delivery still holds: it is not acknowledged, since that delivery
 * may die, and comes again.
 */
@ErrorDef(FQN, {
  message:
    'The event of a message of the {{topic}} topic on the {{connection}} broker runs in another delivery; the message comes again',
  internalParams: BROKER_INTERNAL_PARAMS,
})
export class BrokerEventHeldError extends ConflictError {}
