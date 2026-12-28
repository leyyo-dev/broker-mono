import { ErrorDef, UnprocessableContentError } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';
import { BROKER_INTERNAL_PARAMS } from './internal-params.ts';

/**
 * A consumed message carries a `data-version` that is not a whole number of 1 or more; trying it
 * again does not help, so it goes to the dead letters with this error's name (422).
 */
@ErrorDef(FQN, {
  message:
    'A message of the {{topic}} topic on the {{connection}} broker has an invalid data-version',
  internalParams: BROKER_INTERNAL_PARAMS,
})
export class BrokerDataVersionInvalidError extends UnprocessableContentError {}
