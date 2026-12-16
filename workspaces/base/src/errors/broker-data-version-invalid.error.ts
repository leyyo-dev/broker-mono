import { ErrorDef, UnprocessableContentError } from '@leyyo/core';
import { FQN } from '../namespace.ts';

/**
 * A consumed message carries a `data-version` that is not a whole number of 1 or more; trying it
 * again does not help, so it goes to the dead letters with this error's name (422).
 */
@ErrorDef(FQN, {
  message: 'A message of {{topic}} on broker {{connection}} has an invalid data-version',
})
export class BrokerDataVersionInvalidError extends UnprocessableContentError {}
