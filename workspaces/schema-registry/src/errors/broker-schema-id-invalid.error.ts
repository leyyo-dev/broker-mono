import { ErrorDef, UnprocessableContentError } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';
import { BROKER_SCHEMA_INTERNAL_PARAMS } from './internal-params.ts';

/**
 * A received message carries no `Schema-Id` header where one is required, or one that is not a
 * whole number of 1 or more (422); trying it again does not help, so it goes to the dead letters.
 */
@ErrorDef(FQN, {
  message: 'A message of the {{topic}} topic on the {{connection}} broker has no valid Schema-Id',
  internalParams: BROKER_SCHEMA_INTERNAL_PARAMS,
})
export class BrokerSchemaIdInvalidError extends UnprocessableContentError {}
