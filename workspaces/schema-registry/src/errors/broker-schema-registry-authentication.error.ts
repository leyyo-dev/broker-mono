import { ErrorDef, BaseError } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';
import { BROKER_SCHEMA_INTERNAL_PARAMS } from './internal-params.ts';

/**
 * The schema registry refused the credentials or a grant the service needs (its 401 or 403): a
 * problem of the setup (500), which trying again does not help.
 */
@ErrorDef(FQN, {
  message:
    'The schema registry of the {{connection}} broker refused the credentials or a grant ({{op}})',
  internalParams: BROKER_SCHEMA_INTERNAL_PARAMS,
})
export class BrokerSchemaRegistryAuthenticationError extends BaseError {}
