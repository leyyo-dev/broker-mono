import './guard.ts';
import './literals.ts';

export { BrokerSchemaRegistry } from './broker-schema-registry.ts';
export {
  BROKER_SCHEMA_REGISTRY_CONFIG,
  BrokerSchemaRegistryConfig,
  type BrokerSchemaRegistryOptions,
} from './config/broker-schema-registry.config.ts';
export { BrokerSchemaForeignError } from './errors/broker-schema-foreign.error.ts';
export { BrokerSchemaIdInvalidError } from './errors/broker-schema-id-invalid.error.ts';
export { BrokerSchemaIncompatibleError } from './errors/broker-schema-incompatible.error.ts';
export { BrokerSchemaRegistryAuthenticationError } from './errors/broker-schema-registry-authentication.error.ts';
export { BrokerSchemaRegistryUnavailableError } from './errors/broker-schema-registry-unavailable.error.ts';
export { BrokerSchemaTypeUnsupportedError } from './errors/broker-schema-type-unsupported.error.ts';
export { BrokerSchemaUnknownError } from './errors/broker-schema-unknown.error.ts';
export { brokerSchemaCheckTask, type BrokerSchemaCheckTask } from './schema-check-task.ts';
export { SchemaCompatibilityItems, type SchemaCompatibility } from './schema-compatibility.ts';
export {
  SCHEMA_ID_HEADER,
  schemaRegistryChecks,
  type SchemaCompatibilityResult,
  type SchemaRegistryCheck,
  type SchemaRegistryChecks,
  type SchemaRegistryEvent,
  type SchemaRegistryHealth,
} from './schema-registry-check.ts';
export {
  schemaRegistryMetrics,
  type SchemaRegistryFailure,
  type SchemaRegistryMetrics,
} from './schema-registry-metrics.ts';
