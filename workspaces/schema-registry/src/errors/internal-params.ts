/**
 * The params of the package's errors that tell the inside of the service: the code that catches
 * an error reads them and the log writes them, but no caller gets them (`internalParams` of
 * `@ErrorDef`), so the default answer of a payload that does not fit its schema names no
 * connection, driver, topic or registry subject. A service that wants one in its answer turns the
 * error into its own.
 */
export const BROKER_SCHEMA_INTERNAL_PARAMS: readonly string[] = [
  'connection',
  'driver',
  'topic',
  'subject',
];
