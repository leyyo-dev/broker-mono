import { Config, Field } from '@leyyo/core';

/**
 * Settings of the Service Bus connection (`AZURE_SERVICEBUS_*`). The connection may also be given
 * in code through `.azure({ connectionString })` or `.azure({ namespace, credential })`.
 */
@Config('leyyo.broker.azure.AzureServiceBusConfig', { prefix: 'AZURE_SERVICEBUS' })
export class AzureServiceBusConfig {
  /** The connection string of the namespace (`AZURE_SERVICEBUS_CONNECTION_STRING`). */
  @Field('text | undefined') connectionString: string | undefined;
}
