import { ErrorDef, UnprocessableContentError } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';
import { BROKER_SCHEMA_INTERNAL_PARAMS } from './internal-params.ts';

/**
 * The bytes of a received message cannot be read with the schema their id names (422): cut off,
 * written with another schema, or a number too large to be read exactly; trying them again does
 * not help, so the message goes to the dead letters.
 */
@ErrorDef(FQN, {
  message:
    'The payload of a message of the {{topic}} topic cannot be read with the schema {{schemaId}}',
  internalParams: BROKER_SCHEMA_INTERNAL_PARAMS,
})
export class BrokerSchemaPayloadUnreadableError extends UnprocessableContentError {}
