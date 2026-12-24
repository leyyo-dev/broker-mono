import { config } from '@leyyo/core';
import type { BROKER_SCHEMA_REGISTRY_CONFIG } from './config/broker-schema-registry.config.ts';
import {
  BrokerSchemaRegistryConfig,
  type BrokerSchemaRegistryOptions,
} from './config/broker-schema-registry.config.ts';
import type { SchemaRegistryApi } from './schema-registry-api.ts';
import { SchemaRegistryClient } from './schema-registry-client.ts';
import { SchemaRegistrySetup } from './schema-registry-setup.ts';

/**
 * The setup of the schema registry of a broker:
 * `BrokerSchemaRegistry.create().configure(BROKER_SCHEMA_REGISTRY_CONFIG).attach()`; the events of
 * the `@Publish` methods of the broker `main` are then registered at start (as JSON Schemas, or with `format` as Avro or Protobuf), each
 * message carries the id of its schema in the `Schema-Id` header, and with `shouldValidate` a
 * received message is checked against the schema its id names. The name is the broker's
 * (`brokerPayloadChecks` of `@leyyo/broker` keeps one check per broker), `main` by default.
 */
export class BrokerSchemaRegistry extends SchemaRegistrySetup<BrokerSchemaRegistryOptions> {
  /** Starts the setup of the schema registry of a broker, by its name (`main` by default). */
  static create(name = 'main'): BrokerSchemaRegistry {
    return new BrokerSchemaRegistry(name);
  }

  /**
   * Where the registry is and how it is used: the options, or the token of the config section
   * (`BROKER_SCHEMA_REGISTRY_CONFIG`), read from `BROKER_SCHEMA_REGISTRY_*` at the first use.
   * @throws {DeveloperError} `leyyo.broker.schema.configured` when called twice.
   */
  override configure(
    options: BrokerSchemaRegistryOptions | typeof BROKER_SCHEMA_REGISTRY_CONFIG,
  ): this {
    return super.configure(options);
  }

  protected fromConfig(): BrokerSchemaRegistryOptions {
    return config.get(BrokerSchemaRegistryConfig);
  }

  protected connect(name: string, options: BrokerSchemaRegistryOptions): SchemaRegistryApi {
    return new SchemaRegistryClient(name, options);
  }
}
