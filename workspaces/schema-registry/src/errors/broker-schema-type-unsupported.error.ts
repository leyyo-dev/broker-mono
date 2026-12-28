import { ErrorDef, UnprocessableContentError } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';
import { BROKER_SCHEMA_INTERNAL_PARAMS } from './internal-params.ts';

/**
 * The schema a received message names cannot be used for its payload (422): a JSON payload whose
 * schema is of another type (`schemaType`), a type this package does not know, or a schema it
 * cannot read, such as an Avro or a Protobuf schema that refers to others.
 */
@ErrorDef(FQN, {
  message:
    'The schema {{schemaId}} ({{schemaType}}) of the {{topic}} topic cannot be used for its payload',
  internalParams: BROKER_SCHEMA_INTERNAL_PARAMS,
})
export class BrokerSchemaTypeUnsupportedError extends UnprocessableContentError {}
