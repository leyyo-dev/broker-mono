import { ErrorDef, ServiceUnavailableError } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';
import { BROKER_SCHEMA_INTERNAL_PARAMS } from './internal-params.ts';

/**
 * The schema registry could not be reached, did not answer in time or failed the call (503);
 * trying later may help. A publish that needs it fails with it and sends nothing; a received
 * message whose schema cannot be read waits while the registry is down, and is tried again like one
 * whose handler failed when the registry fails for its schema only.
 */
@ErrorDef(FQN, {
  message: 'The schema registry of the {{connection}} broker is unavailable ({{op}})',
  internalParams: BROKER_SCHEMA_INTERNAL_PARAMS,
})
export class BrokerSchemaRegistryUnavailableError extends ServiceUnavailableError {}
