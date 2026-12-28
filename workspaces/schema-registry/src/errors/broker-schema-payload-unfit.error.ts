import { ErrorDef, UnprocessableContentError } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';
import { BROKER_SCHEMA_INTERNAL_PARAMS } from './internal-params.ts';

/**
 * A payload about to be published holds something the Avro or Protobuf schema of its event has no
 * place for (422): a field the DTO does not declare, a number that is no safe integer, a value of
 * another type. Nothing is sent, and nothing is left out silently. `path` in the params names the
 * value, never what it is.
 */
@ErrorDef(FQN, {
  message: 'The payload of the {{topic}} topic does not fit its schema at {{path}}: {{reason}}',
  internalParams: BROKER_SCHEMA_INTERNAL_PARAMS,
})
export class BrokerSchemaPayloadUnfitError extends UnprocessableContentError {}
