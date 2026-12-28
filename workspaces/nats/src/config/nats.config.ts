import {
  Config,
  Field,
  Sealed,
  Secret,
  TransportInsecureConfig,
  type TransportInsecure,
} from '@leyyo/core';
import type { BrokerOptions } from '@leyyo/broker';
import { FQN } from '../leyyo/namespace.ts';

/** The FQN of `BrokerNatsConfig`, its token in `.configure(...)`. */
export const BROKER_NATS_CONFIG = FQN.of('BrokerNatsConfig');

/**
 * The options of a NATS broker. TLS, credentials files and the timeouts of the connection go to
 * `.native(...)`.
 */
export interface BrokerNatsOptions extends BrokerOptions {
  /**
   * `host:port` of the servers; `tls://host:port` asks for TLS with the certificate verified (a
   * plain one on loopback only, or with `insecure`).
   */
  readonly servers: readonly string[];
  /** The user, with `password`. */
  readonly user?: string | undefined;
  /** The password of `user`. */
  readonly password?: string | undefined;
  /** A token, instead of a user and a password. */
  readonly token?: string | undefined;
  /**
   * Messages a consumer handles at once; 1 when missing, which keeps the order of a stream. Each
   * is pulled when a slot is free, and sends its own progress signals while it is handled.
   */
  readonly concurrency?: number | undefined;
  /**
   * How long the server waits for a message to be acknowledged before it sends it again; 60000 ms
   * when missing. A handler that runs longer keeps its message with progress signals.
   */
  readonly ackWaitMs?: number | undefined;
  /**
   * How long the stream of a topic of the application keeps a message, in milliseconds; 604800000
   * (7 days) when missing, from 60000 to a year. Set on the stream when it is made, and on a stream
   * made before with other limits when it is next used.
   */
  readonly streamMaxAgeMs?: number | undefined;
  /**
   * How long the stream of dead letters (`<topic>.dlq`) keeps one, in milliseconds; 1209600000
   * (14 days) when missing, from 60000 to a year. Replay them before.
   */
  readonly dlqMaxAgeMs?: number | undefined;
  /**
   * The most bytes the stream of a topic of the application (and of its dead letters) keeps; no
   * limit when missing, at least 1048576. The oldest messages go first when it is full.
   */
  readonly streamMaxBytes?: number | undefined;
  /**
   * The exception from the transport policy of `@leyyo/core` (common-1660): off loopback the
   * connection must use TLS with the certificate verified (a `tls://` server or the `tls` of
   * `.native(...)`) unless it has `insecure: { reason }`, which lets plain text or
   * `rejectUnauthorized: false` through. The reason is required in `staging` and `production`.
   */
  readonly insecure?: TransportInsecure | undefined;
}

/**
 * The config of a NATS broker, `BROKER_NATS_*`, read only when a broker uses it
 * (`.configure(BROKER_NATS_CONFIG)`). nats.js reads no environment variable of its own, so there are
 * no aliases.
 */
@Config(BROKER_NATS_CONFIG, { prefix: 'BROKER_NATS', onDemand: true })
export class BrokerNatsConfig implements BrokerNatsOptions {
  /** `BROKER_NATS_SERVERS`: `host:port` (or `tls://host:port`) of the servers, separated by `;`. */
  @Field('List<leyyo.core.PlainText>')
  @Sealed()
  servers!: string[];
  /** `BROKER_NATS_USER`: the user, with `BROKER_NATS_PASSWORD`. */
  @Field('leyyo.core.PlainText | undefined')
  @Sealed()
  user: string | undefined;
  /** `BROKER_NATS_PASSWORD`: the password of the user. */
  @Field('leyyo.core.PlainText | undefined')
  @Secret()
  @Sealed()
  password: string | undefined;
  /** `BROKER_NATS_TOKEN`: a token, instead of a user and a password. */
  @Field('leyyo.core.PlainText | undefined')
  @Secret()
  @Sealed()
  token: string | undefined;
  /** `BROKER_NATS_CONCURRENCY`: messages a consumer pulls at once; 1 when missing. */
  @Field('leyyo.core.Integer | undefined')
  concurrency: number | undefined;
  /** `BROKER_NATS_ACK_WAIT_MS`: how long the server waits for an acknowledgement; 60000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  ackWaitMs: number | undefined;
  /** `BROKER_NATS_STREAM_MAX_AGE_MS`: how long a stream of the application keeps a message; 7 days when missing. */
  @Field('leyyo.core.Integer | undefined')
  streamMaxAgeMs: number | undefined;
  /** `BROKER_NATS_DLQ_MAX_AGE_MS`: how long a stream of dead letters keeps one; 14 days when missing. */
  @Field('leyyo.core.Integer | undefined')
  dlqMaxAgeMs: number | undefined;
  /** `BROKER_NATS_STREAM_MAX_BYTES`: the most bytes a stream of the application keeps; no limit when missing. */
  @Field('leyyo.core.Integer | undefined')
  streamMaxBytes: number | undefined;
  /** `BROKER_NATS_RETRIES`: tries of a failed message before the dead letters; 3 when missing. */
  @Field('leyyo.core.Integer | undefined')
  retries: number | undefined;
  /** `BROKER_NATS_RETRY_DELAY_MS`: the wait before the first new try; 1000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  retryDelayMs: number | undefined;
  /** `BROKER_NATS_RETRY_MAX_DELAY_MS`: the longest wait between two tries; 30000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  retryMaxDelayMs: number | undefined;
  /** `BROKER_NATS_HANDLER_TIMEOUT_MS`: how long one try of a handler may take; 60000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  handlerTimeoutMs: number | undefined;
  /** `BROKER_NATS_HANDLER_GRACE_MS`: how long a timed-out handler may take to end; 5 % of the timeout (at least 1000) when missing. */
  @Field('leyyo.core.Integer | undefined')
  handlerGraceMs: number | undefined;
  /**
   * `BROKER_NATS_EVENT_LEDGER`: the name of the cache connection of `@leyyo/cache` that keeps the
   * events its listeners finished, so a second message of an event is dropped on every pod;
   * `BROKER_EVENT_LEDGER` when missing, else the memory of the process (one pod only).
   */
  @Field('leyyo.core.PlainText | undefined')
  @Sealed()
  eventLedger: string | undefined;
  /**
   * `BROKER_NATS_EVENT_WINDOW_MS`: how long a finished event is remembered; 86400000 (24 hours)
   * when missing, 0 turns the drop off.
   */
  @Field('leyyo.core.Integer | undefined')
  eventWindowMs: number | undefined;
  /** `BROKER_NATS_CALL_TIMEOUT_MS`: the longest one call of the broker may take; 120000 when missing, 0 turns it off. */
  @Field('leyyo.core.Integer | undefined')
  callTimeoutMs: number | undefined;
  /** `BROKER_NATS_MAX_TOPICS`: the most topics the broker keeps clients and markers for; 1000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  maxTopics: number | undefined;
  /**
   * `BROKER_NATS_IS_BAGGAGE_TRUSTED`: listeners read the `baggage` header. The connection's own
   * setting wins; without one `PROPAGATION_TRUSTED_KINDS` of `@leyyo/core` decides (none by
   * default).
   */
  @Field('boolean | undefined')
  isBaggageTrusted: boolean | undefined;
  /**
   * `BROKER_NATS_EAGER`: the broker opens at start also without listeners; off when missing (it
   * opens on its first publish). `BROKER_EAGER` wins over it.
   */
  @Field('boolean | undefined')
  eager: boolean | undefined;
  /**
   * `BROKER_NATS_LISTENERS`: `off` holds its listeners back at start until `listeners.start(...)`;
   * on when missing. `BROKER_LISTENERS` wins over it.
   */
  @Field('boolean | undefined')
  listeners: boolean | undefined;
  /** `BROKER_NATS_INSECURE_REASON`: the exception from the transport policy, with its reason. */
  @Field(TransportInsecureConfig)
  @Sealed()
  insecure!: TransportInsecureConfig;
}
