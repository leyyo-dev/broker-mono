import { ErrorDef, ServiceUnavailableError } from '@leyyo/core';
import { FQN } from '../namespace.ts';

/**
 * The schema registry could not be reached, did not answer in time or failed the call (503);
 * trying later may help. A publish that needs it fails with it and sends nothing; a received
 * message whose schema cannot be read is tried again like one whose handler failed.
 */
@ErrorDef(FQN, {
  message: 'The schema registry of broker {{connection}} is unavailable ({{op}})',
})
export class BrokerSchemaRegistryUnavailableError extends ServiceUnavailableError {}
