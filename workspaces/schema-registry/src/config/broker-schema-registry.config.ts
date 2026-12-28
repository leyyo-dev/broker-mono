import {
  Config,
  Field,
  Sealed,
  Secret,
  TransportInsecureConfig,
  type TransportInsecure,
} from '@leyyo/core';
import {
  SchemaRegistryCheckConfig,
  type SchemaRegistryCheckOptions,
} from './schema-registry-check.config.ts';
import { FQN } from '../leyyo/namespace.ts';

/** The FQN of `BrokerSchemaRegistryConfig`, its token in `.configure(...)`. */
export const BROKER_SCHEMA_REGISTRY_CONFIG = FQN.of('BrokerSchemaRegistryConfig');

/** The options of the schema registry of a broker that serves the API of Confluent. */
export interface BrokerSchemaRegistryOptions extends SchemaRegistryCheckOptions {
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
   * The exception from the transport policy of `@leyyo/core`: a plain `http://` address off
   * loopback needs `insecure: { reason }`.
   */
  readonly insecure?: TransportInsecure | undefined;
}

/**
 * The config of the schema registry of a broker, `BROKER_SCHEMA_REGISTRY_*`, read only when a
 * setup uses it (`.configure(BROKER_SCHEMA_REGISTRY_CONFIG)`).
 */
@Config(BROKER_SCHEMA_REGISTRY_CONFIG, { prefix: 'BROKER_SCHEMA_REGISTRY', onDemand: true })
export class BrokerSchemaRegistryConfig
  extends SchemaRegistryCheckConfig
  implements BrokerSchemaRegistryOptions
{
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
  /** `BROKER_SCHEMA_REGISTRY_INSECURE_REASON`: the exception from the transport policy, with its reason. */
  @Field(TransportInsecureConfig)
  @Sealed()
  insecure!: TransportInsecureConfig;
}
