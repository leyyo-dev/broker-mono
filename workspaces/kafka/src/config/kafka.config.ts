import {
  Config,
  Field,
  Sealed,
  TransportInsecureConfig,
  type TransportInsecure,
} from '@leyyo/core';
import type { BrokerOptions } from '@leyyo/broker';
import { FQN } from '../leyyo/namespace.ts';

/** The FQN of `BrokerKafkaConfig`, its token in `.configure(...)`. */
export const BROKER_KAFKA_CONFIG = FQN.of('BrokerKafkaConfig');

/**
 * The options of a Kafka broker. SASL, TLS objects and the timeouts of the client go to
 * `.native(...)`.
 */
export interface BrokerKafkaOptions extends BrokerOptions {
  /** `host:port` of the brokers. */
  readonly brokers: readonly string[];
  /** The client id; the service name when missing. */
  readonly clientId?: string | undefined;
  /**
   * TLS with the certificate verified (the system's CAs, or the `ssl` object of `.native(...)`
   * for a private CA). When missing: on when a broker is off loopback, else the `ssl` of
   * `.native(...)` (plain text without one). `false` is plain text, which off loopback needs
   * `insecure`.
   */
  readonly ssl?: boolean | undefined;
  /** Partitions of a topic the broker creates; 3 when missing. */
  readonly partitions?: number | undefined;
  /**
   * Partitions a consumer handles at once, one message of each; `partitions` (3) when missing, so
   * one instance works every partition of a topic the broker created. The messages of one
   * partition are always handled one after the other, in their order; a retry holds only its own
   * partition. Fewer partitions assigned run fewer at once.
   */
  readonly concurrency?: number | undefined;
  /**
   * Writes and reads the id of a message's schema in the Confluent wire format: the `schema-id`
   * header (`@leyyo/broker-schema-registry`) becomes the magic byte 0 and four bytes of the id in
   * front of the value, and a received value that begins so gives the header back. Off when
   * missing: the id stays a header and the value plain JSON. On, the serializers and
   * deserializers of Confluent (JSON Schema) read and write the same messages; every producer
   * and consumer of the topics must then read that format.
   */
  readonly shouldFrameSchemaId?: boolean | undefined;
  /**
   * The exception from the transport policy of `@leyyo/core` (common-1660): off loopback the
   * connection must use TLS with the certificate verified unless it has `insecure: { reason }`,
   * which lets `ssl: false` or `rejectUnauthorized: false` through. The reason is required in
   * `staging` and `production`.
   */
  readonly insecure?: TransportInsecure | undefined;
}

/**
 * The config of a Kafka broker, `BROKER_KAFKA_*`, read only when a broker uses it
 * (`.configure(BROKER_KAFKA_CONFIG)`). The Confluent client reads no environment variable of its
 * own, so there are no aliases.
 */
@Config(BROKER_KAFKA_CONFIG, { prefix: 'BROKER_KAFKA', onDemand: true })
export class BrokerKafkaConfig implements BrokerKafkaOptions {
  /** `BROKER_KAFKA_BROKERS`: `host:port` of the brokers, separated by `;`. */
  @Field('List<leyyo.core.PlainText>')
  @Sealed()
  brokers!: string[];
  /** `BROKER_KAFKA_CLIENT_ID`: the client id; the service name when missing. */
  @Field('leyyo.core.PlainText | undefined')
  @Sealed()
  clientId: string | undefined;
  /**
   * `BROKER_KAFKA_SSL`: TLS with the certificate verified; on when missing and a broker is off
   * loopback.
   */
  @Field('boolean | undefined')
  @Sealed()
  ssl: boolean | undefined;
  /** `BROKER_KAFKA_PARTITIONS`: partitions of a topic the broker creates; 3 when missing. */
  @Field('leyyo.core.Integer | undefined')
  partitions: number | undefined;
  /** `BROKER_KAFKA_CONCURRENCY`: partitions a consumer handles at once; `partitions` (3) when missing. */
  @Field('leyyo.core.Integer | undefined')
  concurrency: number | undefined;
  /** `BROKER_KAFKA_RETRIES`: tries of a failed message before the dead letters; 3 when missing. */
  @Field('leyyo.core.Integer | undefined')
  retries: number | undefined;
  /** `BROKER_KAFKA_RETRY_DELAY_MS`: the wait before the first new try; 1000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  retryDelayMs: number | undefined;
  /** `BROKER_KAFKA_RETRY_MAX_DELAY_MS`: the longest wait between two tries; 30000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  retryMaxDelayMs: number | undefined;
  /** `BROKER_KAFKA_HANDLER_TIMEOUT_MS`: how long one try of a handler may take; 60000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  handlerTimeoutMs: number | undefined;
  /** `BROKER_KAFKA_HANDLER_GRACE_MS`: how long a timed-out handler may take to end; 5 % of the timeout (at least 1000) when missing. */
  @Field('leyyo.core.Integer | undefined')
  handlerGraceMs: number | undefined;
  /**
   * `BROKER_KAFKA_EVENT_LEDGER`: the name of the cache connection of `@leyyo/cache` that keeps the
   * events its listeners finished, so a second message of an event is dropped on every pod;
   * `BROKER_EVENT_LEDGER` when missing, else the memory of the process (one pod only).
   */
  @Field('leyyo.core.PlainText | undefined')
  @Sealed()
  eventLedger: string | undefined;
  /**
   * `BROKER_KAFKA_EVENT_WINDOW_MS`: how long a finished event is remembered; 86400000 (24 hours)
   * when missing, 0 turns the drop off.
   */
  @Field('leyyo.core.Integer | undefined')
  eventWindowMs: number | undefined;
  /** `BROKER_KAFKA_CALL_TIMEOUT_MS`: the longest one call of the broker may take; 120000 when missing, 0 turns it off. */
  @Field('leyyo.core.Integer | undefined')
  callTimeoutMs: number | undefined;
  /** `BROKER_KAFKA_MAX_TOPICS`: the most topics the broker keeps clients and markers for; 1000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  maxTopics: number | undefined;
  /**
   * `BROKER_KAFKA_IS_BAGGAGE_TRUSTED`: listeners read the `baggage` header. The connection's own
   * setting wins; without one `PROPAGATION_TRUSTED_KINDS` of `@leyyo/core` decides (none by
   * default).
   */
  @Field('boolean | undefined')
  isBaggageTrusted: boolean | undefined;
  /**
   * `BROKER_KAFKA_EAGER`: the broker opens at start also without listeners; off when missing (it
   * opens on its first publish). `BROKER_EAGER` wins over it.
   */
  @Field('boolean | undefined')
  eager: boolean | undefined;
  /**
   * `BROKER_KAFKA_LISTENERS`: `off` holds its listeners back at start until `listeners.start(...)`;
   * on when missing. `BROKER_LISTENERS` wins over it.
   */
  @Field('boolean | undefined')
  listeners: boolean | undefined;
  /**
   * `BROKER_KAFKA_SHOULD_FRAME_SCHEMA_ID`: the id of the schema in front of the value (the
   * Confluent wire format) instead of the `schema-id` header; off when missing.
   */
  @Field('boolean | undefined')
  @Sealed()
  shouldFrameSchemaId: boolean | undefined;
  /** `BROKER_KAFKA_INSECURE_REASON`: the exception from the transport policy, with its reason. */
  @Field(TransportInsecureConfig)
  @Sealed()
  insecure!: TransportInsecureConfig;
}
