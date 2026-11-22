import { ErrorDef, UnprocessableContentError } from '@leyyo/core';

/**
 * A consumed message carries a `data-version` that is not a whole number of 1 or more; trying it
 * again does not help, so it goes to the dead letters with this error's name (422).
 */
@ErrorDef({
  message: 'A message of {{topic}} on broker {{broker}} has an invalid data-version',
  fqn: 'leyyo.broker.BrokerDataVersionInvalidError',
})
export class BrokerDataVersionInvalidError extends UnprocessableContentError {}
