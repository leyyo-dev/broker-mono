import './guard.ts';

export { AzureServiceBusConfig } from './config/service-bus.config.ts';
export {
  AzureServiceBusBroker,
  AzureServiceBusSetup,
  type AzureServiceBusClient,
  type AzureServiceBusOptions,
  type AzureServiceBusSetupOptions,
} from './service-bus.ts';
// The Service Bus library of the broker; applications import it from here.
export * as serviceBus from '@azure/service-bus';
