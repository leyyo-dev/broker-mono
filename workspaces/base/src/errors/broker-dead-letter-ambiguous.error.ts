import { ConflictError, ErrorDef } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';
import { BROKER_INTERNAL_PARAMS } from './internal-params.ts';

/**
 * An event id fits several dead letters: the event failed in several consumer groups, or more than
 * once in one. `letters` names them (`<id> of <group>`, at most ten); none was touched.
 */
@ErrorDef(FQN, {
  message:
    'The id {{id}} fits {{count}} dead letters of the {{topic}} topic on the {{connection}} broker; name the group or the id of the letter',
  internalParams: BROKER_INTERNAL_PARAMS,
})
export class BrokerDeadLetterAmbiguousError extends ConflictError {}
