import {
  Config,
  Field,
  Sealed,
  Secret,
  TransportInsecureConfig,
  type TransportInsecure,
} from '@leyyo/core';
import type { SchemaCompatibility } from '../schema-compatibility.ts';

/** The FQN of `BrokerSchemaRegistryConfig`, its token in `.configure(...)`. */
export const BROKER_SCHEMA_REGISTRY_CONFIG = 'leyyo.broker.schema.BrokerSchemaRegistryConfig';

/** The options of the schema registry of a broker. */
export interface BrokerSchemaRegistryOptions {
  /**
   * The address of the Confluent Schema Registry API, without a query and without credentials:
   * `https://registry.example.com` for Confluent's own registry,
   * `https://registry.example.com/apis/ccompat/v7` for Apicurio Registry. Required unless `client`
   * names an HTTP client.
   */
  readonly url?: string | undefined;
  /**
   * The name of an HTTP client of `@leyyo/http` the application attached for the registry
   * (`httpClients`), with its address and its authorization (a signer, mTLS of its provider);
   * it replaces `url`, `user`, `password`, `token`, `timeoutMs` and `insecure`.
   */
  readonly client?: string | undefined;
  /** The user of HTTP Basic authentication (an API key of Confluent Cloud), with `password`. */
  readonly user?: string | undefined;
  /** The password of HTTP Basic authentication (the API secret of Confluent Cloud). */
  readonly password?: string | undefined;
  /** A bearer token, sent as `Authorization: Bearer`; not together with `user`. */
  readonly token?: string | undefined;
  /** How long one call of the registry may take; 10000 when missing. */
  readonly timeoutMs?: number | undefined;
  /**
   * Registers the schema of every event at start (and at the first publish of one the start could
   * not register); on when missing. Off, the service only looks the id of its schema up, so a
   * pipeline registers (`leyyo run broker.schema-check --register`) and the service needs no
   * write grant; a schema the registry lacks then ends the start.
   */
  readonly shouldRegister?: boolean | undefined;
  /**
   * Checks every received message against the schema its `Schema-Id` header names, before its
   * handler, and refuses an id whose schema is not held by the subject of the message's topic
   * and data version (`BrokerSchemaForeignError`); off when missing (the handler's own `@Input` checks the payload against the
   * consumer's DTO either way).
   */
  readonly shouldValidate?: boolean | undefined;
  /**
   * Checks every payload of a declared event against the schema of that event before it is sent
   * (no call of the registry); on when missing. A payload that does not fit fails the publish
   * with the `ValidationError` of `@leyyo/core` and nothing is sent. A `@Publish` method with
   * `@Input` checked its payload already; `broker.publish(...)` of an event declared with
   * `.event(...)` has no other check.
   */
  readonly shouldValidateOutgoing?: boolean | undefined;
  /**
   * Refuses what the registry does not cover: a publish to a topic without a declared event (a
   * developer error) and, with `shouldValidate`, a received message without `Schema-Id`
   * (`BrokerSchemaIdInvalidError`, to the dead letters); off when missing, so such messages pass.
   */
  readonly isRequired?: boolean | undefined;
  /**
   * The compatibility set on the subject of every event at start, before its schema is
   * registered; the registry's own setting stays when missing.
   */
  readonly compatibility?: SchemaCompatibility | undefined;
  /** The most schemas kept by id for the consumers; 1000 when missing, the oldest forgotten first. */
  readonly maxSchemas?: number | undefined;
  /**
   * The exception from the transport policy of `@leyyo/core`: a plain `http://` address off
   * loopback needs `insecure: { reason }`.
   */
  readonly insecure?: TransportInsecure | undefined;
  /**
   * The subject of an event; given in code only. Without it `<topic>-value` for the data version
   * 1 (the `TopicNameStrategy` of Confluent's serializers) and `<topic>.v<n>-value` for a later
   * one: a new data version is a breaking change, which the subject of the first would refuse.
   */
  readonly subjectOf?: ((topic: string, dataVersion: number) => string) | undefined;
}

/**
 * The config of the schema registry of a broker, `BROKER_SCHEMA_REGISTRY_*`, read only when a
 * setup uses it (`.configure(BROKER_SCHEMA_REGISTRY_CONFIG)`).
 */
@Config(BROKER_SCHEMA_REGISTRY_CONFIG, { prefix: 'BROKER_SCHEMA_REGISTRY', onDemand: true })
export class BrokerSchemaRegistryConfig implements BrokerSchemaRegistryOptions {
  /** `BROKER_SCHEMA_REGISTRY_URL`: the address of the Confluent Schema Registry API. */
  @Field('leyyo.core.PlainText | undefined')
  @Sealed()
  url: string | undefined;
  /** `BROKER_SCHEMA_REGISTRY_CLIENT`: the name of an attached HTTP client, instead of the address. */
  @Field('leyyo.core.PlainText | undefined')
  @Sealed()
  client: string | undefined;
  /** `BROKER_SCHEMA_REGISTRY_USER`: the user of HTTP Basic authentication. */
  @Field('leyyo.core.PlainText | undefined')
  @Sealed()
  user: string | undefined;
  /** `BROKER_SCHEMA_REGISTRY_PASSWORD`: the password of HTTP Basic authentication. */
  @Field('leyyo.core.PlainText | undefined')
  @Secret()
  password: string | undefined;
  /** `BROKER_SCHEMA_REGISTRY_TOKEN`: a bearer token; not together with the user. */
  @Field('leyyo.core.PlainText | undefined')
  @Secret()
  token: string | undefined;
  /** `BROKER_SCHEMA_REGISTRY_TIMEOUT_MS`: how long one call may take; 10000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  timeoutMs: number | undefined;
  /** `BROKER_SCHEMA_REGISTRY_SHOULD_REGISTER`: registers the schemas at start; on when missing. */
  @Field('boolean | undefined')
  shouldRegister: boolean | undefined;
  /** `BROKER_SCHEMA_REGISTRY_SHOULD_VALIDATE`: checks received messages; off when missing. */
  @Field('boolean | undefined')
  shouldValidate: boolean | undefined;
  /** `BROKER_SCHEMA_REGISTRY_SHOULD_VALIDATE_OUTGOING`: checks payloads before they are sent; on when missing. */
  @Field('boolean | undefined')
  shouldValidateOutgoing: boolean | undefined;
  /** `BROKER_SCHEMA_REGISTRY_IS_REQUIRED`: refuses what the registry does not cover; off when missing. */
  @Field('boolean | undefined')
  isRequired: boolean | undefined;
  /** `BROKER_SCHEMA_REGISTRY_COMPATIBILITY`: the compatibility set on every subject at start. */
  @Field('leyyo.broker.schema.SchemaCompatibility | undefined')
  compatibility: SchemaCompatibility | undefined;
  /** `BROKER_SCHEMA_REGISTRY_MAX_SCHEMAS`: the most schemas kept by id; 1000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  maxSchemas: number | undefined;
  /** `BROKER_SCHEMA_REGISTRY_INSECURE_REASON`: the exception from the transport policy, with its reason. */
  @Field(TransportInsecureConfig)
  @Sealed()
  insecure!: TransportInsecureConfig;
}
