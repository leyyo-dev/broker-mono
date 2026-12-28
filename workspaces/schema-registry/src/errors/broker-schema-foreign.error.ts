import { ErrorDef, UnprocessableContentError } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';
import { BROKER_SCHEMA_INTERNAL_PARAMS } from './internal-params.ts';

/**
 * The id a received message carries names a schema of another subject (422): the registry knows
 * the schema, but not under the subject of the message's topic and data version (`subject`), so
 * the message was not written with the schema of its event.
 */
@ErrorDef(FQN, {
  message:
    'The schema {{schemaId}} of a message of the {{topic}} topic on the {{connection}} broker does not belong to the {{subject}} subject',
  internalParams: BROKER_SCHEMA_INTERNAL_PARAMS,
})
export class BrokerSchemaForeignError extends UnprocessableContentError {}
