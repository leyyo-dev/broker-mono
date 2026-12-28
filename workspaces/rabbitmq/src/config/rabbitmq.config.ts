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

/** The FQN of `BrokerRabbitmqConfig`, its token in `.configure(...)`. */
export const BROKER_RABBITMQ_CONFIG = FQN.of('BrokerRabbitmqConfig');

/** The options of a RabbitMQ broker. TLS and the timeouts of the connection go to `.native(...)`. */
export interface BrokerRabbitmqOptions extends BrokerOptions {
  /**
   * The AMQP address, e.g. `amqps://user:password@rabbit.example:5671` (`amqp://` on loopback
   * only, or with `insecure`).
   */
  readonly url: string;
  /**
   * Messages a consumer handles at once; 1 when missing, which keeps the order of a queue. More is
   * faster, but messages of one key may then be handled out of order.
   */
  readonly concurrency?: number | undefined;
  /**
   * The delivery-limit of the quorum queues: 20 when missing, RabbitMQ 4's default. Set it to the
   * limit a policy gives the queues. A message not handled on this delivery goes to the dead
   * letters of its topic, where the queue would drop it.
   */
  readonly deliveryLimit?: number | undefined;
  /**
   * The exception from the transport policy of `@leyyo/core` (common-1660): off loopback the
   * `url` must be `amqps://` with the certificate verified unless the connection has
   * `insecure: { reason }`, which lets `amqp://` or `rejectUnauthorized: false` through. The
   * reason is required in `staging` and `production`.
   */
  readonly insecure?: TransportInsecure | undefined;
}

/**
 * The config of a RabbitMQ broker, `BROKER_RABBITMQ_*`, read only when a broker uses it
 * (`.configure(BROKER_RABBITMQ_CONFIG)`). rabbitmq-client reads no environment variable of its own,
 * and the address is a secret (it holds a password), so there are no aliases.
 */
@Config(BROKER_RABBITMQ_CONFIG, { prefix: 'BROKER_RABBITMQ', onDemand: true })
export class BrokerRabbitmqConfig implements BrokerRabbitmqOptions {
  /** `BROKER_RABBITMQ_URL`: `amqps://user:password@rabbit.example:5671`. */
  @Field('leyyo.core.PlainText')
  @Secret()
  @Sealed()
  url!: string;
  /** `BROKER_RABBITMQ_CONCURRENCY`: messages a consumer handles at once; 1 when missing. */
  @Field('leyyo.core.Integer | undefined')
  concurrency: number | undefined;
  /** `BROKER_RABBITMQ_DELIVERY_LIMIT`: the delivery-limit of the quorum queues; 20 when missing. */
  @Field('leyyo.core.Integer | undefined')
  deliveryLimit: number | undefined;
  /** `BROKER_RABBITMQ_RETRIES`: tries of a failed message before the dead letters; 3 when missing. */
  @Field('leyyo.core.Integer | undefined')
  retries: number | undefined;
  /** `BROKER_RABBITMQ_RETRY_DELAY_MS`: the wait before the first new try; 1000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  retryDelayMs: number | undefined;
  /** `BROKER_RABBITMQ_RETRY_MAX_DELAY_MS`: the longest wait between two tries; 30000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  retryMaxDelayMs: number | undefined;
  /** `BROKER_RABBITMQ_HANDLER_TIMEOUT_MS`: how long one try of a handler may take; 60000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  handlerTimeoutMs: number | undefined;
  /** `BROKER_RABBITMQ_HANDLER_GRACE_MS`: how long a timed-out handler may take to end; 5 % of the timeout (at least 1000) when missing. */
  @Field('leyyo.core.Integer | undefined')
  handlerGraceMs: number | undefined;
  /**
   * `BROKER_RABBITMQ_EVENT_LEDGER`: the name of the cache connection of `@leyyo/cache` that keeps the
   * events its listeners finished, so a second message of an event is dropped on every pod;
   * `BROKER_EVENT_LEDGER` when missing, else the memory of the process (one pod only).
   */
  @Field('leyyo.core.PlainText | undefined')
  @Sealed()
  eventLedger: string | undefined;
  /**
   * `BROKER_RABBITMQ_EVENT_WINDOW_MS`: how long a finished event is remembered; 86400000 (24 hours)
   * when missing, 0 turns the drop off.
   */
  @Field('leyyo.core.Integer | undefined')
  eventWindowMs: number | undefined;
  /** `BROKER_RABBITMQ_CALL_TIMEOUT_MS`: the longest one call of the broker may take; 120000 when missing, 0 turns it off. */
  @Field('leyyo.core.Integer | undefined')
  callTimeoutMs: number | undefined;
  /** `BROKER_RABBITMQ_MAX_TOPICS`: the most topics the broker keeps clients and markers for; 1000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  maxTopics: number | undefined;
  /**
   * `BROKER_RABBITMQ_IS_BAGGAGE_TRUSTED`: listeners read the `baggage` header. The connection's own
   * setting wins; without one `PROPAGATION_TRUSTED_KINDS` of `@leyyo/core` decides (none by
   * default).
   */
  @Field('boolean | undefined')
  isBaggageTrusted: boolean | undefined;
  /**
   * `BROKER_RABBITMQ_EAGER`: the broker opens at start also without listeners; off when missing (it
   * opens on its first publish). `BROKER_EAGER` wins over it.
   */
  @Field('boolean | undefined')
  eager: boolean | undefined;
  /**
   * `BROKER_RABBITMQ_LISTENERS`: `off` holds its listeners back at start until `listeners.start(...)`;
   * on when missing. `BROKER_LISTENERS` wins over it.
   */
  @Field('boolean | undefined')
  listeners: boolean | undefined;
  /** `BROKER_RABBITMQ_INSECURE_REASON`: the exception from the transport policy, with its reason. */
  @Field(TransportInsecureConfig)
  @Sealed()
  insecure!: TransportInsecureConfig;
}
