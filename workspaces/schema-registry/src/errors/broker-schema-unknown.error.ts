import { ErrorDef, UnprocessableContentError } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';
import { BROKER_SCHEMA_INTERNAL_PARAMS } from './internal-params.ts';

/**
 * The registry does not know the schema (422): the id a received message carries (`schemaId`), or
 * the schema of an event under its subject when the service only looks schemas up (`subject`).
 */
@ErrorDef(FQN, {
  message:
    'The schema registry of the {{connection}} broker does not know the schema of the {{topic}} topic',
  internalParams: BROKER_SCHEMA_INTERNAL_PARAMS,
})
export class BrokerSchemaUnknownError extends UnprocessableContentError {}
