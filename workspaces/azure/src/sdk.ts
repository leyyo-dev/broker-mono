/**
 * The Service Bus library the broker uses, for applications that need it:
 * `import { serviceBus } from '@leyyo/broker-azure/sdk'`. Kept out of the main entry, so importing
 * the driver loads no SDK; the driver loads it when the broker opens.
 */
export * as serviceBus from '@azure/service-bus';
