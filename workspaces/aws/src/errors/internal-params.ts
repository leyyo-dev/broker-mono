/**
 * The params of the package's errors that tell the inside of the service: the code that catches
 * an error reads them and the log writes them, but no caller gets them (`internalParams` of
 * `@ErrorDef`), so no answer names the connection, the driver, a topic or the consumer group of
 * an SQS queue.
 */
export const BROKER_AWS_INTERNAL_PARAMS: readonly string[] = [
  'connection',
  'driver',
  'topic',
  'group',
];
