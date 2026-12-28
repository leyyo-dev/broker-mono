import { config } from '@leyyo/core';
import type { SchemaRegistryApi } from '../schema-registry-api.ts';
import { SchemaRegistrySetup } from '../schema-registry-setup.ts';
import { GlueRegistryClient } from './glue-registry-client.ts';
import type { GLUE_SCHEMA_REGISTRY_CONFIG } from '../config/glue-schema-registry.config.ts';
import {
  GlueSchemaRegistryConfig,
  type GlueSchemaRegistryOptions,
} from '../config/glue-schema-registry.config.ts';

/**
 * The setup of the schema registry of a broker on AWS Glue:
 * `GlueSchemaRegistry.create().configure(GLUE_SCHEMA_REGISTRY_CONFIG).attach()`. It does what
 * `BrokerSchemaRegistry` does for a registry with the API of Confluent, with the schemas, the ids
 * (UUIDs) and the wire format of Glue. The schema of an event is named after its topic, as the
 * serializers of AWS name it, and `<topic>.v<n>` for a later data version.
 */
export class GlueSchemaRegistry extends SchemaRegistrySetup<GlueSchemaRegistryOptions> {
  /** Starts the setup of the schema registry of a broker, by its name (`main` by default). */
  static create(name = 'main'): GlueSchemaRegistry {
    return new GlueSchemaRegistry(name);
  }

  /**
   * Which registry it is and how it is used: the options, or the token of the config section
   * (`GLUE_SCHEMA_REGISTRY_CONFIG`), read from `BROKER_GLUE_SCHEMA_REGISTRY_*` at the first use.
   * @throws {DeveloperError} `leyyo.broker.schema.configured` when called twice.
   */
  override configure(
    options: GlueSchemaRegistryOptions | typeof GLUE_SCHEMA_REGISTRY_CONFIG,
  ): this {
    return super.configure(options);
  }

  protected fromConfig(): GlueSchemaRegistryOptions {
    return config.get(GlueSchemaRegistryConfig);
  }

  protected connect(name: string, options: GlueSchemaRegistryOptions): SchemaRegistryApi {
    return new GlueRegistryClient(name, options);
  }
}
