/**
 * The Pub/Sub library the broker uses, for applications that need it:
 * `import { pubsub } from '@leyyo/broker-gcp/sdk'`. Kept out of the main entry, so importing the
 * driver loads no SDK; the driver loads it when the broker opens.
 */
export * as pubsub from '@google-cloud/pubsub';
