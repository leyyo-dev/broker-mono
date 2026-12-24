import { ErrorDef, UnprocessableContentError } from '@leyyo/core';
import { FQN } from '../namespace.ts';

/**
 * The schema a received message names cannot be used for its payload (422): a JSON payload whose
 * schema is of another type (`schemaType`), a type this package does not know, or a schema it
 * cannot read, such as an Avro or a Protobuf schema that refers to others.
 */
@ErrorDef(FQN, {
  message: 'The schema {{schemaId}} of {{topic}} ({{schemaType}}) cannot be used for its payload',
})
export class BrokerSchemaTypeUnsupportedError extends UnprocessableContentError {}
