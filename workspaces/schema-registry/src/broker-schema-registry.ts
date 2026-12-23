import { config, DeveloperError, healthChecks, type TypeInput } from '@leyyo/core';
import { brokerPayloadChecks } from '@leyyo/broker';
import type { BROKER_SCHEMA_REGISTRY_CONFIG } from './config/broker-schema-registry.config.ts';
import {
  BrokerSchemaRegistryConfig,
  type BrokerSchemaRegistryOptions,
} from './config/broker-schema-registry.config.ts';
import {
  schemaRegistryChecks,
  type SchemaRegistryCheck,
  type SchemaRegistryEvent,
} from './schema-registry-check.ts';

/**
 * The setup of the schema registry of a broker:
 * `BrokerSchemaRegistry.create().configure(BROKER_SCHEMA_REGISTRY_CONFIG).attach()`; the events of
 * the `@Publish` methods of the broker `main` are then registered at start as JSON Schemas, each
 * message carries the id of its schema in the `Schema-Id` header, and with `shouldValidate` a
 * received message is checked against the schema its id names. The name is the broker's
 * (`brokerPayloadChecks` of `@leyyo/broker` keeps one check per broker), `main` by default.
 */
export class BrokerSchemaRegistry {
  private _given: { readonly value: BrokerSchemaRegistryOptions | string } | undefined;
  private readonly _events: SchemaRegistryEvent[] = [];
  private _isAttached = false;

  private constructor(private readonly _name: string) {}

  /** Starts the setup of the schema registry of a broker, by its name (`main` by default). */
  static create(name = 'main'): BrokerSchemaRegistry {
    return new BrokerSchemaRegistry(name);
  }

  /**
   * Where the registry is and how it is used: the options, or the token of the config section
   * (`BROKER_SCHEMA_REGISTRY_CONFIG`), read from `BROKER_SCHEMA_REGISTRY_*` at the first use.
   * @throws {DeveloperError} `leyyo.broker.schema.configured` when called twice.
   */
  configure(options: BrokerSchemaRegistryOptions | typeof BROKER_SCHEMA_REGISTRY_CONFIG): this {
    if (this._given !== undefined) {
      throw new DeveloperError(
        'leyyo.broker.schema.configured',
        `The schema registry of the broker ${this._name} is configured`,
        { connection: this._name, fix: 'Call configure once per setup.' },
      );
    }
    this._given = { value: options };
    return this;
  }

  /**
   * Declares an event no `@Publish` method declares (one published with `broker.publish`): its
   * topic, the type of its payload and its data version (1 when left out). May repeat.
   */
  event(topic: string, type: TypeInput, options: { readonly dataVersion?: number } = {}): this {
    this._events.push({
      topic,
      type,
      ...(options.dataVersion === undefined ? {} : { dataVersion: options.dataVersion }),
    });
    return this;
  }

  /**
   * Attaches the check to its broker (`brokerPayloadChecks.attach`), at start, before the first
   * message; it calls the registry first when `BrokerHost` prepares it at bootstrap. Registers the
   * health check `broker-schema-registry-<name>` (not critical), once per name and process.
   * @throws {DeveloperError} `leyyo.broker.schema.not-configured` without `configure`,
   * `leyyo.broker.schema.attached` when called twice, and `leyyo.broker.payload-check-taken` for
   * a broker that has a check.
   */
  attach(): SchemaRegistryCheck {
    const given = this._given;
    if (given === undefined) {
      throw new DeveloperError(
        'leyyo.broker.schema.not-configured',
        `The schema registry of the broker ${this._name} is not configured`,
        {
          connection: this._name,
          fix: `BrokerSchemaRegistry.create('${this._name}').configure(BROKER_SCHEMA_REGISTRY_CONFIG).attach()`,
        },
      );
    }
    if (this._isAttached) {
      throw new DeveloperError(
        'leyyo.broker.schema.attached',
        `The schema registry of the broker ${this._name} is attached`,
        { connection: this._name, fix: 'Call attach once per setup.' },
      );
    }
    this._isAttached = true;
    const check = schemaRegistryChecks.create(
      this._name,
      () =>
        typeof given.value === 'string' ? config.get(BrokerSchemaRegistryConfig) : given.value,
      [...this._events],
    );
    brokerPayloadChecks.attach(this._name, check);
    // Not critical: a registry that is down makes the service DEGRADED, never unready.
    const health = `broker-schema-registry-${this._name}`;
    if (!healthChecks.has(health)) {
      healthChecks.register({ name: health, critical: false, check: () => check.health() });
    }
    return check;
  }
}
