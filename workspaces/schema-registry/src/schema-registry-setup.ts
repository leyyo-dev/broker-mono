import { DeveloperError, healthChecks, type TypeInput } from '@leyyo/core';
import { brokerPayloadChecks } from '@leyyo/broker';
import type { SchemaRegistryCheckOptions } from './config/schema-registry-check.config.ts';
import type { SchemaRegistryApi } from './schema-registry-api.ts';
import {
  schemaRegistryChecks,
  type SchemaRegistryCheck,
  type SchemaRegistryEvent,
} from './schema-registry-check.ts';

/** What the setups of the schema registries share: their options, their events and `attach`. */
export abstract class SchemaRegistrySetup<O extends SchemaRegistryCheckOptions> {
  private _given: { readonly value: O | string } | undefined;
  private readonly _events: SchemaRegistryEvent[] = [];
  private _isAttached = false;

  /** Takes the name of the broker. */
  protected constructor(private readonly _name: string) {}

  /** The options of the config section. */
  protected abstract fromConfig(): O;

  /** The registry the options name, asked at the first use. */
  protected abstract connect(name: string, options: O): SchemaRegistryApi;

  /**
   * Where the registry is and how it is used: the options, or the token of the config section
   * of the registry, read from the environment at the first use.
   * @throws {DeveloperError} `leyyo.broker.schema.configured` when called twice.
   */
  configure(options: O | string): this {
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
          fix: `${this.constructor.name}.create('${this._name}').configure(...).attach()`,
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
    let options: O | undefined;
    const check = schemaRegistryChecks.create(
      this._name,
      () => (options ??= typeof given.value === 'string' ? this.fromConfig() : given.value),
      [...this._events],
      () => this.connect(this._name, options ?? this.fromConfig()),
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
