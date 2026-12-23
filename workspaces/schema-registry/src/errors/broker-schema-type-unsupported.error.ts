import { ErrorDef, UnprocessableContentError } from '@leyyo/core';
import { FQN } from '../namespace.ts';

/**
 * The schema a received message names is not a JSON Schema (`schemaType`: Avro or Protobuf) (422):
 * this package checks JSON payloads against JSON Schema only.
 */
@ErrorDef(FQN, {
  message: 'The schema {{schemaId}} of {{topic}} is {{schemaType}}, not a JSON Schema',
})
export class BrokerSchemaTypeUnsupportedError extends UnprocessableContentError {}
