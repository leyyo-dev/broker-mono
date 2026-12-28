import {
  Alias,
  Config,
  Field,
  Sealed,
  TransportInsecureConfig,
  type TransportInsecure,
} from '@leyyo/core';
import { awsCredentials, type AwsCredentialsOptions } from '@leyyo/cloud-aws';
import {
  SchemaRegistryCheckConfig,
  type SchemaRegistryCheckOptions,
} from './schema-registry-check.config.ts';
import { FQN } from '../leyyo/namespace.ts';

/** The FQN of `GlueSchemaRegistryConfig`, its token in `.configure(...)`. */
export const GLUE_SCHEMA_REGISTRY_CONFIG = FQN.of('GlueSchemaRegistryConfig');

/**
 * The options of the schema registry of a broker on AWS Glue: the region and the credentials of
 * `@leyyo/cloud-aws` (keys, profile, role, web identity; the default chain of the AWS SDK without
 * them) and how the registry is used.
 */
export interface GlueSchemaRegistryOptions
  extends SchemaRegistryCheckOptions, AwsCredentialsOptions {
  /** The name of the registry; `default-registry`, the one Glue gives, when missing. */
  readonly registry?: string | undefined;
  /** Another endpoint of Glue, e.g. a VPC endpoint (`http://` on loopback only, or with `insecure`). */
  readonly endpoint?: string | undefined;
  /** How long one call of Glue may take; 10000 when missing. */
  readonly timeoutMs?: number | undefined;
  /**
   * The exception from the transport policy of `@leyyo/core`: a plain `http://` endpoint off
   * loopback needs `insecure: { reason }`.
   */
  readonly insecure?: TransportInsecure | undefined;
}

/**
 * The config of the schema registry of a broker on AWS Glue, `BROKER_GLUE_SCHEMA_REGISTRY_*`, read
 * only when a setup uses it (`.configure(GLUE_SCHEMA_REGISTRY_CONFIG)`). The credential fields come
 * from `@leyyo/cloud-aws` (`_REGION` or `AWS_REGION`, `_ACCESS_KEY_ID`, `_SECRET_ACCESS_KEY`,
 * `_SESSION_TOKEN`, `_PROFILE`, `_ROLE_ARN`, `_ROLE_SESSION_NAME`, `_EXTERNAL_ID`,
 * `_WEB_IDENTITY_TOKEN_FILE`).
 */
@Config(GLUE_SCHEMA_REGISTRY_CONFIG, { prefix: 'BROKER_GLUE_SCHEMA_REGISTRY', onDemand: true })
export class GlueSchemaRegistryConfig
  extends awsCredentials.fieldsOf(SchemaRegistryCheckConfig)
  implements GlueSchemaRegistryOptions
{
  /** `BROKER_GLUE_SCHEMA_REGISTRY_REGISTRY`: the name of the registry; `default-registry` when missing. */
  @Field('leyyo.core.PlainText | undefined')
  registry: string | undefined;
  /** `BROKER_GLUE_SCHEMA_REGISTRY_ENDPOINT`, or `AWS_ENDPOINT_URL`. */
  @Field('leyyo.core.PlainText | undefined')
  @Alias('AWS_ENDPOINT_URL')
  @Sealed()
  endpoint: string | undefined;
  /** `BROKER_GLUE_SCHEMA_REGISTRY_TIMEOUT_MS`: how long one call may take; 10000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  timeoutMs: number | undefined;
  /** `BROKER_GLUE_SCHEMA_REGISTRY_INSECURE_REASON`: the exception from the transport policy, with its reason. */
  @Field(TransportInsecureConfig)
  @Sealed()
  insecure!: TransportInsecureConfig;
}
