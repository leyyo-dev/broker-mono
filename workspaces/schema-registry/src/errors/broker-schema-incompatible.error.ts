import { ErrorDef, ConflictError } from '@leyyo/core';
import { FQN } from '../namespace.ts';

/**
 * The schema of an event breaks the compatibility its subject asks for (409): the registry refused
 * to register it, or the check before a deploy found it. `messages` in the params holds what the
 * registry said of the difference.
 */
@ErrorDef(FQN, {
  message: 'The schema of {{topic}} is not compatible with the schemas of the subject {{subject}}',
})
export class BrokerSchemaIncompatibleError extends ConflictError {}
