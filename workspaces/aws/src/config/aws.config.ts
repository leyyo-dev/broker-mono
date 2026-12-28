import {
  Alias,
  Config,
  Field,
  Sealed,
  TransportInsecureConfig,
  type TransportInsecure,
} from '@leyyo/core';
import type { BrokerOptions } from '@leyyo/broker';
import { awsCredentials, type AwsCredentialsOptions } from '@leyyo/cloud-aws';
import { FQN } from '../leyyo/namespace.ts';

/** The FQN of `BrokerAwsConfig`, its token in `.configure(...)`. */
export const BROKER_AWS_CONFIG = FQN.of('BrokerAwsConfig');

/**
 * The options of an AWS broker: the region and the credentials of `@leyyo/cloud-aws` (keys,
 * profile, role, web identity; the default chain of the AWS SDK without them), and those of SNS and
 * SQS. A provider of `.native({ sns: { credentials }, sqs: { credentials } })` is used when the
 * options name none.
 */
export interface BrokerAwsOptions extends BrokerOptions, AwsCredentialsOptions {
  /**
   * Another endpoint of SNS and SQS, e.g. LocalStack's `http://localhost:4566` (`http://` on
   * loopback only, or with `insecure`).
   */
  readonly endpoint?: string | undefined;
  /** Messages a consumer receives at once, 1 to 10; 1 when missing. They are handled in order. */
  readonly concurrency?: number | undefined;
  /**
   * How long a received message stays hidden from the other instances, in seconds; 60 when
   * missing. A longer handler keeps its message hidden, so it is not handled twice.
   */
  readonly visibilitySeconds?: number | undefined;
  /**
   * FIFO topics and queues, so messages of one key (of one topic without a key) keep their order, as
   * the broker promises; true when missing. `false` gives standard ones: more throughput, no order.
   */
  readonly fifo?: boolean | undefined;
  /**
   * How often a running instance renews `leyyo:seen` on its broadcast queues, in ms; 300000 (5
   * minutes) when missing.
   */
  readonly broadcastHeartbeatMs?: number | undefined;
  /**
   * A broadcast queue not seen for this long belongs to a gone instance and is removed with its
   * subscriptions, in ms; 3600000 (1 hour) when missing. At least twice `broadcastHeartbeatMs`.
   */
  readonly broadcastStaleMs?: number | undefined;
  /**
   * How often every instance looks for broadcast queues of gone instances, in ms, give or take a
   * quarter; 1800000 (30 minutes) when missing, 0 turns it off.
   */
  readonly broadcastReapIntervalMs?: number | undefined;
  /** The most queues one look takes; the next goes on from there. 100 when missing. */
  readonly broadcastReapMax?: number | undefined;
  /** How long a broadcast queue keeps a message, in seconds (60 at least); 3600 when missing. */
  readonly broadcastRetentionSeconds?: number | undefined;
  /**
   * The exception from the transport policy of `@leyyo/core` (common-1660): off loopback an
   * `endpoint` must be `https://` unless the broker has `insecure: { reason }`, which lets
   * `http://` through. The reason is required in `staging` and `production`.
   */
  readonly insecure?: TransportInsecure | undefined;
}

/**
 * The config of an AWS broker, `BROKER_AWS_*`, read only when a broker uses it
 * (`.configure(BROKER_AWS_CONFIG)`). The credential fields come from `@leyyo/cloud-aws`
 * (`BROKER_AWS_REGION` or `AWS_REGION`, `_ACCESS_KEY_ID`, `_SECRET_ACCESS_KEY`, `_SESSION_TOKEN`,
 * `_PROFILE`, `_ROLE_ARN`, `_ROLE_SESSION_NAME`, `_EXTERNAL_ID`, `_WEB_IDENTITY_TOKEN_FILE`). The
 * endpoint falls back to `AWS_ENDPOINT_URL`.
 */
@Config(BROKER_AWS_CONFIG, { prefix: 'BROKER_AWS', onDemand: true })
export class BrokerAwsConfig extends awsCredentials.fieldsOf(Object) implements BrokerAwsOptions {
  /** `BROKER_AWS_ENDPOINT`, or `AWS_ENDPOINT_URL`. */
  @Field('leyyo.core.PlainText | undefined')
  @Alias('AWS_ENDPOINT_URL')
  @Sealed()
  endpoint: string | undefined;
  /** `BROKER_AWS_CONCURRENCY`: messages a consumer receives at once, 1 to 10; 1 when missing. */
  @Field('leyyo.core.Integer | undefined')
  concurrency: number | undefined;
  /** `BROKER_AWS_VISIBILITY_SECONDS`: how long a received message stays hidden; 60 when missing. */
  @Field('leyyo.core.Integer | undefined')
  visibilitySeconds: number | undefined;
  /** `BROKER_AWS_FIFO`: FIFO topics and queues; true when missing. */
  @Field('boolean | undefined')
  @Sealed()
  fifo: boolean | undefined;
  /** `BROKER_AWS_BROADCAST_HEARTBEAT_MS`: how often a broadcast queue is marked alive; 300000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  broadcastHeartbeatMs: number | undefined;
  /** `BROKER_AWS_BROADCAST_STALE_MS`: when a broadcast queue not seen is removed; 3600000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  broadcastStaleMs: number | undefined;
  /** `BROKER_AWS_BROADCAST_REAP_INTERVAL_MS`: how often gone queues are looked for; 1800000 when missing, 0 off. */
  @Field('leyyo.core.Integer | undefined')
  broadcastReapIntervalMs: number | undefined;
  /** `BROKER_AWS_BROADCAST_REAP_MAX`: the most queues one look takes; 100 when missing. */
  @Field('leyyo.core.Integer | undefined')
  broadcastReapMax: number | undefined;
  /** `BROKER_AWS_BROADCAST_RETENTION_SECONDS`: how long a broadcast queue keeps a message; 3600 when missing. */
  @Field('leyyo.core.Integer | undefined')
  broadcastRetentionSeconds: number | undefined;
  /** `BROKER_AWS_RETRIES`: tries of a failed message before the dead letters; 3 when missing. */
  @Field('leyyo.core.Integer | undefined')
  retries: number | undefined;
  /** `BROKER_AWS_RETRY_DELAY_MS`: the wait before the first new try; 1000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  retryDelayMs: number | undefined;
  /** `BROKER_AWS_RETRY_MAX_DELAY_MS`: the longest wait between two tries; 30000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  retryMaxDelayMs: number | undefined;
  /** `BROKER_AWS_HANDLER_TIMEOUT_MS`: how long one try of a handler may take; 60000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  handlerTimeoutMs: number | undefined;
  /** `BROKER_AWS_HANDLER_GRACE_MS`: how long a timed-out handler may take to end; 5 % of the timeout (at least 1000) when missing. */
  @Field('leyyo.core.Integer | undefined')
  handlerGraceMs: number | undefined;
  /**
   * `BROKER_AWS_EVENT_LEDGER`: the name of the cache connection of `@leyyo/cache` that keeps the
   * events its listeners finished, so a second message of an event is dropped on every pod;
   * `BROKER_EVENT_LEDGER` when missing, else the memory of the process (one pod only).
   */
  @Field('leyyo.core.PlainText | undefined')
  @Sealed()
  eventLedger: string | undefined;
  /**
   * `BROKER_AWS_EVENT_WINDOW_MS`: how long a finished event is remembered; 86400000 (24 hours)
   * when missing, 0 turns the drop off.
   */
  @Field('leyyo.core.Integer | undefined')
  eventWindowMs: number | undefined;
  /** `BROKER_AWS_CALL_TIMEOUT_MS`: the longest one call of the broker may take; 120000 when missing, 0 turns it off. */
  @Field('leyyo.core.Integer | undefined')
  callTimeoutMs: number | undefined;
  /** `BROKER_AWS_MAX_TOPICS`: the most topics the broker keeps clients and markers for; 1000 when missing. */
  @Field('leyyo.core.Integer | undefined')
  maxTopics: number | undefined;
  /**
   * `BROKER_AWS_IS_BAGGAGE_TRUSTED`: listeners read the `baggage` header. The connection's own
   * setting wins; without one `PROPAGATION_TRUSTED_KINDS` of `@leyyo/core` decides (none by
   * default).
   */
  @Field('boolean | undefined')
  isBaggageTrusted: boolean | undefined;
  /**
   * `BROKER_AWS_EAGER`: the broker opens at start also without listeners; off when missing (it
   * opens on its first publish). `BROKER_EAGER` wins over it.
   */
  @Field('boolean | undefined')
  eager: boolean | undefined;
  /**
   * `BROKER_AWS_LISTENERS`: `off` holds its listeners back at start until `listeners.start(...)`;
   * on when missing. `BROKER_LISTENERS` wins over it.
   */
  @Field('boolean | undefined')
  listeners: boolean | undefined;
  /** `BROKER_AWS_INSECURE_REASON`: the exception from the transport policy, with its reason. */
  @Field(TransportInsecureConfig)
  @Sealed()
  insecure!: TransportInsecureConfig;
}
