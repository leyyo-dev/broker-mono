import {
  Alias,
  Config,
  Field,
  Sealed,
  TransportInsecureConfig,
  type TransportInsecure,
} from '@leyyo/core';
import type { BrokerOptions } from '@leyyo/broker';
import { gcpCredentials, type GcpCredentialsOptions } from '@leyyo/cloud-gcp';
import { FQN } from '../leyyo/namespace.ts';

/** The FQN of `BrokerGcpConfig`, its token in `.configure(...)`. */
export const BROKER_GCP_CONFIG = FQN.of('BrokerGcpConfig');

/**
 * The options of a Google Cloud Pub/Sub broker: the project and the credentials of
 * `@leyyo/cloud-gcp` (a credentials JSON, a service account to act as; Application Default
 * Credentials without them), and those of Pub/Sub. Credentials of `.native({ credentials,
 * authClient, ... })` win.
 */
export interface BrokerGcpOptions extends BrokerOptions, GcpCredentialsOptions {
  /**
   * `host:port` of the Pub/Sub emulator, for local runs; plain text, so on loopback only, or with
   * `insecure`.
   */
  readonly emulatorHost?: string | undefined;
  /** Messages a consumer handles at once; 1 when missing, one after the other. */
  readonly concurrency?: number | undefined;
  /**
   * Ordered delivery: a message's key is its ordering key (the topic without a key), so messages of
   * one key keep their order, as the broker promises; true when missing. `false` gives more
   * throughput, no order.
   */
  readonly ordering?: boolean | undefined;
  /**
   * The exception from the transport policy of `@leyyo/core` (common-1660): the emulator (the
   * `emulatorHost`, or an `apiEndpoint` of `.native(...)` the library takes for one) speaks plain
   * text, so off loopback it needs `insecure: { reason }`. The reason is required in `staging` and
   * `production`.
   */
  readonly insecure?: TransportInsecure | undefined;
}

/**
 * The config of a Google Cloud Pub/Sub broker, `BROKER_GCP_*`, read only when a broker uses it
 * (`.configure(BROKER_GCP_CONFIG)`). The client's own variables are aliases:
 * `GOOGLE_CLOUD_PROJECT` and `PUBSUB_EMULATOR_HOST`. The credential fields come from
 * `@leyyo/cloud-gcp` (`_PROJECT_ID` or `GOOGLE_CLOUD_PROJECT`, `_CREDENTIALS_JSON`,
 * `_IMPERSONATE_SERVICE_ACCOUNT`).
 */
@Config(BROKER_GCP_CONFIG, { prefix: 'BROKER_GCP', onDemand: true })
export class BrokerGcpConfig extends gcpCredentials.fieldsOf(Object) implements BrokerGcpOptions {
  /** `BROKER_GCP_EMULATOR_HOST`, or `PUBSUB_EMULATOR_HOST`. */
  @Field('leyyo.core.PlainText | undefined')
  @Alias('PUBSUB_EMULATOR_HOST')
  @Sealed()
  emulatorHost: string | undefined;
  /** `BROKER_GCP_CONCURRENCY`: messages a consumer handles at once; 1 when missing. */
  @Field('leyyo.core.Integer | undefined')
  concurrency: number | undefined;
  /** `BROKER_GCP_ORDERING`: messages of one key keep their order; true when missing. */
  @Field('boolean | undefined')
  @Sealed()
  ordering: boolean | undefined;
  /** `BROKER_GCP_RETRIES`: tries of a failed message before the dead letters; 3 when missing. */
  @Field('leyyo.core.Integer | undefined')
  retries: number | undefined;
  /** `BROKER_GCP_RETRY_DELAY_MS`: the wait before the first new try; 1000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  retryDelayMs: number | undefined;
  /** `BROKER_GCP_RETRY_MAX_DELAY_MS`: the longest wait between two tries; 30000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  retryMaxDelayMs: number | undefined;
  /** `BROKER_GCP_HANDLER_TIMEOUT_MS`: how long one try of a handler may take; 60000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  handlerTimeoutMs: number | undefined;
  /** `BROKER_GCP_HANDLER_GRACE_MS`: how long a timed-out handler may take to end; 5 % of the timeout (at least 1000) when missing. */
  @Field('leyyo.core.Integer | undefined')
  handlerGraceMs: number | undefined;
  /**
   * `BROKER_GCP_EVENT_LEDGER`: the name of the cache connection of `@leyyo/cache` that keeps the
   * events its listeners finished, so a second message of an event is dropped on every pod;
   * `BROKER_EVENT_LEDGER` when missing, else the memory of the process (one pod only).
   */
  @Field('leyyo.core.PlainText | undefined')
  @Sealed()
  eventLedger: string | undefined;
  /**
   * `BROKER_GCP_EVENT_WINDOW_MS`: how long a finished event is remembered; 86400000 (24 hours)
   * when missing, 0 turns the drop off.
   */
  @Field('leyyo.core.Integer | undefined')
  eventWindowMs: number | undefined;
  /** `BROKER_GCP_CALL_TIMEOUT_MS`: the longest one call of the broker may take; 120000 when missing, 0 turns it off. */
  @Field('leyyo.core.Integer | undefined')
  callTimeoutMs: number | undefined;
  /** `BROKER_GCP_MAX_TOPICS`: the most topics the broker keeps clients and markers for; 1000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  maxTopics: number | undefined;
  /**
   * `BROKER_GCP_IS_BAGGAGE_TRUSTED`: listeners read the `baggage` header. The connection's own
   * setting wins; without one `PROPAGATION_TRUSTED_KINDS` of `@leyyo/core` decides (none by
   * default).
   */
  @Field('boolean | undefined')
  isBaggageTrusted: boolean | undefined;
  /**
   * `BROKER_GCP_EAGER`: the broker opens at start also without listeners; off when missing (it
   * opens on its first publish). `BROKER_EAGER` wins over it.
   */
  @Field('boolean | undefined')
  eager: boolean | undefined;
  /**
   * `BROKER_GCP_LISTENERS`: `off` holds its listeners back at start until `listeners.start(...)`;
   * on when missing. `BROKER_LISTENERS` wins over it.
   */
  @Field('boolean | undefined')
  listeners: boolean | undefined;
  /** `BROKER_GCP_INSECURE_REASON`: the exception from the transport policy, with its reason. */
  @Field(TransportInsecureConfig)
  @Sealed()
  insecure!: TransportInsecureConfig;
}
