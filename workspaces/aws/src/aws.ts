import { randomUUID } from 'node:crypto';
import { connections, DeveloperError, logger, transportPolicy } from '@leyyo/core';
import {
  BROKER_DLQ_SUFFIX,
  BROKER_KEY_HEADER,
  BrokerAuthenticationError,
  BrokerBase,
  type BrokerErrorClass,
  BrokerMessageTooLargeError,
  BrokerQuotaError,
  BrokerSetup,
  BrokerTimeoutError,
  BrokerUnavailableError,
  type BrokerSettings,
  type BrokerTopicCache,
  type WireConsumer,
  type WireConsumerOptions,
  type WireMessage,
} from '@leyyo/broker';
import type { SNSClient, SNSClientConfig } from '@aws-sdk/client-sns';
import type { Message, SQSClient, SQSClientConfig } from '@aws-sdk/client-sqs';
import { awsCredentials } from '@leyyo/cloud-aws';
import { awsSdk } from './aws-sdk.ts';
import { BrokerAwsConfig, type BrokerAwsOptions } from './config/aws.config.ts';
import { BroadcastQueues, type BroadcastSettings } from './broadcast-queues.ts';
import { BrokerEnvelopeInvalidError } from './errors/broker-envelope-invalid.error.ts';

/** The clients of the AWS SDK: SNS for the topics, SQS for the queues of the groups. */
export interface AwsSnsClient {
  readonly sns: SNSClient;
  readonly sqs: SQSClient;
}

/** The library's own options of `.native(...)`, per client: credentials, retries, handlers. */
export interface BrokerAwsNative {
  readonly sns?: SNSClientConfig;
  readonly sqs?: SQSClientConfig;
}

/**
 * The setup of `BrokerAws`: `.configure(...)`, `.native(...)` with the options of the SNS and SQS
 * clients (the `region` and `endpoint` of the options win), `.attach()`.
 */
export class BrokerAwsSetup extends BrokerSetup<
  BrokerAws,
  BrokerAwsOptions,
  BrokerAwsOptions,
  BrokerAwsNative
> {}

/** The body of an SQS message an SNS topic delivered (not raw). */
interface SnsEnvelope {
  readonly MessageId?: string;
  readonly TopicArn?: string;
  readonly Message?: string;
  readonly MessageAttributes?: Readonly<Record<string, { readonly Value?: string }>>;
}

/** A received message as the base takes it, or why it is not an SNS envelope. */
type Unwrapped =
  | { readonly topic: string; readonly wire: WireMessage }
  | { readonly topic: string; readonly error: BrokerEnvelopeInvalidError };

/** A queue of a group with its subscriptions. */
interface BoundQueue {
  readonly url: string;
  readonly subscriptions: readonly string[];
}

/** SNS takes at most ten message attributes; the headers travel as one, in JSON. */
const HEADERS_ATTRIBUTE = 'headers';
const MAX_QUEUE_NAME = 80;
const FIFO = '.fifo';
const WAIT_SECONDS = 20;
/** The time limit of a call without `callTimeoutMs`, as in the base (`dsr.10.3`). */
const CALL_TIMEOUT_MS = 120_000;

/** A message kept hidden while it waits and runs (`_keep`). */
interface Kept {
  /** Aborted once the message could not be kept hidden any longer (fencing). */
  readonly lost: AbortSignal;
  /** Stops keeping it hidden. */
  readonly stop: () => void;
}
/** Dead letters and unread messages are kept as long as SQS allows: 14 days. */
const RETENTION_SECONDS = 14 * 24 * 3600;
/** The shortest retention SQS allows. */
const MIN_RETENTION_SECONDS = 60;

/** The errors of a receive from a queue that no longer exists. */
const QUEUE_GONE: ReadonlySet<string> = new Set([
  'QueueDoesNotExist',
  'AWS.SimpleQueueService.NonExistentQueue',
]);

const log = logger.named('leyyo.broker.BrokerAws');

/** The names of the SDK's errors for a call SNS or SQS throttled, or a limit it reached. */
const QUOTA_NAMES = new Set([
  'KMSThrottlingException',
  'KmsThrottled',
  'OverLimit',
  'RequestThrottled',
  'Throttled',
  'ThrottledException',
  'Throttling',
  'ThrottlingException',
]);
/** The names of the SDK's errors for refused credentials, signatures or grants. */
const AUTH_NAMES = new Set([
  'AccessDenied',
  'AccessDeniedException',
  'AuthorizationError',
  'AuthorizationErrorException',
  'ExpiredToken',
  'ExpiredTokenException',
  'IncompleteSignature',
  'InvalidClientTokenId',
  'InvalidSecurity',
  'InvalidSecurityToken',
  'MissingAuthenticationToken',
  'NotAuthorized',
  'SignatureDoesNotMatch',
  'UnrecognizedClientException',
]);
/** The names of the SDK's errors for a call that ran out of time. */
const TIMEOUT_NAMES = new Set(['RequestTimeout', 'RequestTimeoutException', 'TimeoutError']);
/** The names of the SDK's errors for a request over the size SNS or SQS takes. */
const TOO_LARGE_NAMES = new Set(['BatchRequestTooLong', 'RequestEntityTooLarge']);
/** The text of SNS and SQS when they refuse a message as too long (`InvalidParameter…`). */
const TOO_LARGE_TEXT = /too long|shorter than|too large/i;

/**
 * A broker on AWS: a topic is an SNS topic, a consumer group an SQS queue subscribed to the topics
 * of the group, so every group gets every message and the instances of a group share them:
 * `BrokerAws.create().configure(BROKER_AWS_CONFIG).attach()` reads `BROKER_AWS_*`,
 * `.configure({ region: 'eu-central-1' })` takes the options. Without a region the SDK finds it
 * itself. The credentials are those of `@leyyo/cloud-aws` (keys, profile, role, web identity) and
 * win over `.native(...)`; without them the SDK's chain or a provider of `.native(...)`.
 *
 * Topics and queues are FIFO by default: a message's key is its message group, so messages of one
 * key keep their order. SNS names cannot have dots, so the names use `_` for them and end with
 * `.fifo` (`orders.order-created` → `orders_order-created.fifo`). A broadcast group gets a queue
 * that is removed when it stops, and by the other instances (`BroadcastQueues`) when its instance
 * died without stopping. `<topic>.dlq` also gets a queue, so dead letters are kept (14 days). A queue gets the messages
 * published after it subscribed: `fromBeginning` has nothing to replay.
 */
export class BrokerAws extends BrokerBase<AwsSnsClient, BrokerAwsOptions> {
  private readonly _library: BrokerAwsNative;
  private _client: AwsSnsClient | undefined;
  /** The ARNs of the topics, so a topic is created once (`maxTopics` of them). */
  private readonly _arns: BrokerTopicCache<string> = this.topicCache('topic ARNs');
  private readonly _broadcasts: BroadcastQueues;

  /** The setup of an AWS broker. */
  static create(name?: string): BrokerAwsSetup {
    return new BrokerAwsSetup(
      name,
      (settings, n, library) => new BrokerAws(n, settings, library),
      BrokerAwsConfig,
    );
  }

  protected constructor(
    name: string,
    settings: BrokerSettings<BrokerAwsOptions, BrokerAwsOptions>,
    library: BrokerAwsNative | undefined,
  ) {
    super('aws-sns', name, settings, library);
    this._library = library ?? {};
    this._broadcasts = new BroadcastQueues(
      name,
      () => this._ready(),
      () => this._broadcastSettings(),
      (policy) => this._sourcesOf(policy),
    );
    // Options given in code are checked at attach; a config section when it is read.
    if ('options' in settings) {
      this._checkTransport(settings.options);
    }
  }

  /**
   * The options of the config, checked by the transport policy when they are read.
   * @throws {DeveloperError} `leyyo.core.transport.refused`, `leyyo.core.transport.no-reason`.
   */
  protected override toOptions(values: BrokerAwsOptions): BrokerAwsOptions {
    this._checkTransport(values);
    return values;
  }

  /**
   * Reports the clients to the transport policy of `@leyyo/core` (common-1660): an endpoint of
   * SNS or SQS (the `endpoint` of the options, else a string `endpoint` of `.native({ sns, sqs })`)
   * off loopback is `https://`, unless the broker has an exception (`insecure`). Requests are signed
   * (SigV4), so the secret never travels; the messages would. Without an endpoint the SDK goes to
   * AWS over https. An endpoint given as a provider or an object, or a request handler of
   * `.native(...)` that skips the certificate check, cannot be read and is not reported.
   * @throws {DeveloperError} `leyyo.core.transport.refused`, `leyyo.core.transport.no-reason`.
   */
  private _checkTransport(options: BrokerAwsOptions): void {
    for (const [kind, native] of [
      ['sns', this._library.sns?.endpoint],
      ['sqs', this._library.sqs?.endpoint],
    ] as const) {
      const endpoint = options.endpoint ?? (typeof native === 'string' ? native : undefined);
      if (endpoint === undefined || endpoint.trim() === '') {
        continue;
      }
      transportPolicy.check({
        kind,
        name: this.name,
        address: endpoint,
        tls: /^https:/i.test(endpoint.trim()) ? 'verified' : 'none',
        hasCredentials: false,
        insecure: options.insecure,
        setting: 'BROKER_AWS_ENDPOINT (https://), or BROKER_AWS_INSECURE_REASON',
      });
    }
  }

  /** The SNS name of a topic: dots become `_`, which topics never have; FIFO ones end with `.fifo`. */
  static topicNameOf(topic: string, isFifo = true): string {
    return topic.replaceAll('.', '_') + (isFifo ? FIFO : '');
  }

  /** The topic of an SNS name, the other way round. */
  static topicOf(name: string): string {
    return (name.endsWith(FIFO) ? name.slice(0, -FIFO.length) : name).replaceAll('_', '.');
  }

  /**
   * The SQS name of a group's queue: dots become `_`, FIFO ones end with `.fifo`; a long one ends
   * with a hash, within 80.
   */
  static queueNameOf(group: string, isFifo = true): string {
    const suffix = isFifo ? FIFO : '';
    const name = group.replaceAll('.', '_');
    return BrokerAws.hashedNameOf(name, MAX_QUEUE_NAME - suffix.length, '_') + suffix;
  }

  /**
   * The clients.
   * @throws {DeveloperError} `leyyo.broker.not-open` before `connect`.
   */
  get native(): AwsSnsClient {
    return this._ready();
  }

  /** Whether the clients are open. */
  get isConnected(): boolean {
    return this._client !== undefined;
  }

  /**
   * Opens the clients and checks that SNS answers. The region and the endpoint of the options win
   * over those of `.native(...)`.
   * @throws {ConfigLoadError} when the config of the broker is wrong.
   * @throws {DeveloperError} `leyyo.broker.aws.invalid-broadcast-limits` for a broadcast setting
   * out of its range, `leyyo.broker.aws.broadcast-stale-too-short` for a `broadcastStaleMs` not
   * above twice `broadcastHeartbeatMs`; `leyyo.cloud.aws.*` when the credential options don't fit
   * together.
   */
  protected async open(): Promise<void> {
    if (this._client !== undefined) {
      return;
    }
    this._checkBroadcast();
    const options = this.resolved();
    const { region, endpoint } = options;
    // One provider for both clients, so they share the credentials it keeps.
    const credentials = awsCredentials.sdkProviderOf(options);
    const own = {
      ...(region === undefined ? {} : { region }),
      ...(endpoint === undefined ? {} : { endpoint }),
      ...(credentials === undefined ? {} : { credentials }),
    };
    this.warnOverridden(own, this._library.sns, 'sns.');
    this.warnOverridden(own, this._library.sqs, 'sqs.');
    // Loaded on the first open: an application whose broker never opens never loads the SDK.
    const { ListTopicsCommand, SNSClient } = await awsSdk.sns();
    const { SQSClient } = await awsSdk.sqs();
    const client: AwsSnsClient = {
      sns: new SNSClient({ ...this._library.sns, ...own }),
      sqs: new SQSClient({ ...this._library.sqs, ...own }),
    };
    try {
      await client.sns.send(new ListTopicsCommand({}));
    } catch (e) {
      client.sns.destroy();
      client.sqs.destroy();
      throw e;
    }
    this._client = client;
  }

  protected disconnect(): Promise<void> {
    const client = this._client;
    this._client = undefined;
    this._arns.clear();
    this._broadcasts.close();
    client?.sns.destroy();
    client?.sqs.destroy();
    return Promise.resolve();
  }

  /**
   * Throttling and limits of SNS and SQS (`Throttled…`, `RequestThrottled`, `OverLimit`, an HTTP
   * 429) are `BrokerQuotaError`, request timeouts `BrokerTimeoutError`, a message over 256 KiB
   * `BrokerMessageTooLargeError`, refused credentials, signatures or grants (`AccessDenied`,
   * SNS's `AuthorizationError`, `InvalidClientTokenId`, ...) `BrokerAuthenticationError`. The rest
   * is `BrokerUnavailableError`.
   */
  protected override errorClassOf(e: unknown): BrokerErrorClass | undefined {
    if (typeof e !== 'object' || e === null) {
      return undefined;
    }
    const { name, message, $metadata } = e as {
      readonly name?: unknown;
      readonly message?: unknown;
      readonly $metadata?: { readonly httpStatusCode?: unknown };
    };
    const text = typeof message === 'string' ? message : '';
    if (typeof name === 'string') {
      if (QUOTA_NAMES.has(name)) {
        return BrokerQuotaError;
      }
      if (TIMEOUT_NAMES.has(name) || BrokerAws._isLimitAbort(e, name)) {
        return BrokerTimeoutError;
      }
      if (AUTH_NAMES.has(name)) {
        return BrokerAuthenticationError;
      }
      if (
        TOO_LARGE_NAMES.has(name) ||
        (name.startsWith('InvalidParameter') && TOO_LARGE_TEXT.test(text))
      ) {
        return BrokerMessageTooLargeError;
      }
    }
    const status = $metadata?.httpStatusCode;
    return status === 429
      ? BrokerQuotaError
      : status === 413
        ? BrokerMessageTooLargeError
        : undefined;
  }

  /** The health check's question: one page of the SNS topics, as `open` asks. */
  protected override async pingServer(signal: AbortSignal): Promise<void> {
    const { ListTopicsCommand } = await awsSdk.sns();
    await this._ready().sns.send(new ListTopicsCommand({}), { abortSignal: signal });
  }

  protected async send(topic: string, messages: readonly WireMessage[]): Promise<void> {
    const { sns } = this._ready();
    const { PublishCommand } = await awsSdk.sns();
    const arn = await this._arnOf(topic);
    for (const m of messages) {
      const headers = {
        ...m.headers,
        ...(m.key === undefined ? {} : { [BROKER_KEY_HEADER]: m.key }),
      };
      await sns.send(
        new PublishCommand({
          TopicArn: arn,
          Message: m.value,
          ...(this._isFifo()
            ? { MessageGroupId: m.key ?? topic, MessageDeduplicationId: randomUUID() }
            : {}),
          MessageAttributes: {
            [HEADERS_ATTRIBUTE]: { DataType: 'String', StringValue: JSON.stringify(headers) },
          },
        }),
      );
    }
  }

  protected async createTopics(topics: readonly string[]): Promise<void> {
    for (const topic of topics) {
      await this._arnOf(topic);
      if (topic.endsWith(BROKER_DLQ_SUFFIX)) {
        // Without a subscriber, SNS drops what it gets; the dead letters wait in this queue.
        await this._bind(BrokerAws.queueNameOf(topic, this._isFifo()), [topic]);
      }
    }
  }

  protected async consume(options: WireConsumerOptions): Promise<WireConsumer> {
    const { sns, sqs } = this._ready();
    const { UnsubscribeCommand } = await awsSdk.sns();
    const { DeleteQueueCommand } = await awsSdk.sqs();
    // A replay reads the queue that keeps the dead letters of the .dlq topic.
    const queue = options.isKept === true ? (options.topics[0] ?? options.group) : options.group;
    const name = BrokerAws.queueNameOf(queue, this._isFifo());
    let bound = await this._bind(name, options.topics, options.isBroadcast);
    if (options.isBroadcast) {
      await this._broadcasts.adopt(bound.url, options.group);
    }
    // A queue removed under a running consumer (the reaper of another instance after a long
    // outage of this one, a hand in the console) is created and subscribed again.
    const rebind = async (): Promise<string> => {
      const gone = bound;
      bound = await this._bind(name, options.topics, options.isBroadcast);
      if (options.isBroadcast) {
        this._broadcasts.release(gone.url);
        await this._broadcasts.adopt(bound.url, options.group);
      }
      log.warn('the queue of a consumer was gone; it is created again', { group: options.group });
      return bound.url;
    };
    const abort = new AbortController();
    // Observed at once: a loop that ends with an error (its client went away under it) is logged,
    // never an unhandled rejection while the consumer runs.
    let hasEnded = false;
    const done = this._loop(bound.url, rebind, options, abort.signal)
      .catch((e: unknown) => {
        log.error('a consumer stopped', e, { group: options.group });
      })
      .finally(() => {
        hasEnded = true;
      });
    return {
      // The loop ends only on a stop or a failure: ended without a stop, it takes nothing.
      isRunning: () => !hasEnded || abort.signal.aborted,
      stop: async () => {
        abort.abort();
        await done;
        if (options.isBroadcast) {
          this._broadcasts.release(bound.url);
          for (const arn of bound.subscriptions) {
            await sns
              .send(new UnsubscribeCommand({ SubscriptionArn: arn }), {
                abortSignal: this._limitOf(0),
              })
              .catch(() => undefined);
          }
          await sqs
            .send(new DeleteQueueCommand({ QueueUrl: bound.url }), {
              abortSignal: this._limitOf(0),
            })
            .catch(() => undefined);
        }
      },
    };
  }

  /** The ARN of a topic, created when missing (creating an existing one returns it). */
  private async _arnOf(topic: string): Promise<string> {
    const known = this._arns.get(topic);
    if (known !== undefined) {
      return known;
    }
    const { sns } = this._ready();
    const { CreateTopicCommand } = await awsSdk.sns();
    const created = await sns.send(
      new CreateTopicCommand({
        Name: BrokerAws.topicNameOf(topic, this._isFifo()),
        ...(this._isFifo() ? { Attributes: { FifoTopic: 'true' } } : {}),
      }),
    );
    const arn = this._answered(created.TopicArn, 'create-topic');
    this._arns.set(topic, arn);
    return arn;
  }

  /**
   * Creates the queue, lets the topics of the group write to it and subscribes it to them. The
   * queue's policy names each topic: the topics it named before stay (another instance of the group
   * may still read them) and new ones are added, so no other topic of the account can write to it.
   * A broadcast queue keeps its messages `broadcastRetentionSeconds` (an hour by default): they
   * are worth nothing to an instance that is gone. A queue that exists with other attributes (an
   * older version, another `visibilitySeconds`) is taken over and set to the new ones.
   */
  private async _bind(
    queue: string,
    topics: readonly string[],
    isBroadcast = false,
  ): Promise<BoundQueue> {
    const { sns, sqs } = this._ready();
    const { SubscribeCommand } = await awsSdk.sns();
    const {
      CreateQueueCommand,
      GetQueueAttributesCommand,
      GetQueueUrlCommand,
      SetQueueAttributesCommand,
    } = await awsSdk.sqs();
    const arns = await Promise.all(topics.map((t) => this._arnOf(t)));
    const retention = isBroadcast
      ? (this.resolved().broadcastRetentionSeconds ?? 3600)
      : RETENTION_SECONDS;
    const changeable = {
      VisibilityTimeout: String(this._visibility()),
      MessageRetentionPeriod: String(retention),
    };
    let url: string;
    try {
      const created = await sqs.send(
        new CreateQueueCommand({
          QueueName: queue,
          Attributes: { ...changeable, ...(this._isFifo() ? { FifoQueue: 'true' } : {}) },
        }),
      );
      url = this._answered(created.QueueUrl, 'create-queue');
    } catch (e) {
      if ((e as { name?: unknown }).name !== 'QueueNameExists') {
        throw e;
      }
      const found = await sqs.send(new GetQueueUrlCommand({ QueueName: queue }));
      url = this._answered(found.QueueUrl, 'get-queue-url');
      await sqs.send(new SetQueueAttributesCommand({ QueueUrl: url, Attributes: changeable }));
    }
    const attributes = await sqs.send(
      new GetQueueAttributesCommand({ QueueUrl: url, AttributeNames: ['QueueArn', 'Policy'] }),
    );
    const queueArn = this._answered(attributes.Attributes?.QueueArn, 'get-queue-attributes');
    const known = this._sourcesOf(attributes.Attributes?.Policy);
    const sources = [...new Set([...known, ...arns])].sort();
    if (sources.length !== known.length || !known.every((i, index) => i === sources[index])) {
      const policy = {
        Version: '2012-10-17',
        Statement: [
          {
            Effect: 'Allow',
            Principal: { Service: 'sns.amazonaws.com' },
            Action: 'sqs:SendMessage',
            Resource: queueArn,
            Condition: { ArnEquals: { 'aws:SourceArn': sources } },
          },
        ],
      };
      await sqs.send(
        new SetQueueAttributesCommand({
          QueueUrl: url,
          Attributes: { Policy: JSON.stringify(policy) },
        }),
      );
    }
    const subscriptions: string[] = [];
    for (const arn of arns) {
      // Subscribing again returns the same subscription.
      const subscribed = await sns.send(
        new SubscribeCommand({ TopicArn: arn, Protocol: 'sqs', Endpoint: queueArn }),
      );
      subscriptions.push(subscribed.SubscriptionArn ?? '');
    }
    return { url, subscriptions };
  }

  /**
   * Receives and handles messages until it is stopped. A failed receive is logged, reported to the
   * connection (only `BrokerUnavailableError` marks the broker down) and tried again after a
   * growing wait; the first receive that works again reports the broker up. A stop ends the batch
   * at its next message: the messages not begun yet are given back unhandled.
   */
  private async _loop(
    firstUrl: string,
    rebind: () => Promise<string>,
    options: WireConsumerOptions,
    signal: AbortSignal,
  ): Promise<void> {
    let url = firstUrl;
    const { sqs } = this._ready();
    const { ReceiveMessageCommand } = await awsSdk.sqs();
    const max = Math.min(10, Math.max(1, this.resolved().concurrency ?? 1));
    const isStopped = (): boolean => signal.aborted;
    // Failures in a row: the wait before the next try grows with them.
    let failures = 0;
    while (!isStopped()) {
      let messages: Message[];
      try {
        const received = await sqs.send(
          new ReceiveMessageCommand({
            QueueUrl: url,
            MaxNumberOfMessages: max,
            WaitTimeSeconds: WAIT_SECONDS,
            // How often SQS gave each message (`deliveryCount`) and, on FIFO, its group, so a
            // failed one holds back the rest of its group.
            MessageSystemAttributeNames: this._isFifo()
              ? ['ApproximateReceiveCount', 'MessageGroupId']
              : ['ApproximateReceiveCount'],
          }),
          // The long poll and callTimeoutMs: a receive on a half-open socket never holds the loop.
          { abortSignal: this._limitOf(WAIT_SECONDS * 1000, signal) },
        );
        messages = received.Messages ?? [];
        if (failures > 0) {
          failures = 0;
          connections.find('broker', this.name)?.report();
        }
      } catch (e) {
        // Read again: stopping aborts the receive, and the loop condition was read before it.
        if (isStopped()) {
          return;
        }
        if (QUEUE_GONE.has(String((e as { name?: unknown }).name))) {
          try {
            url = await rebind();
            continue;
          } catch (again) {
            log.error('the queue of a consumer could not be created again; trying later', again, {
              group: options.group,
            });
            await this.wait(1000, signal);
            continue;
          }
        }
        failures++;
        const error = this.mapError(e, 'receive');
        log.error('receiving failed; trying again', error, { group: options.group });
        connections.find('broker', this.name)?.report(error);
        await this.wait(this.retryDelayOf(failures), signal);
        continue;
      }
      // Every message of the batch stays hidden from its receipt until it is settled; started
      // only at its turn, the later ones of the batch would show up again and be handled twice.
      const keeps = messages.map((m) => this._keep(url, m.ReceiptHandle ?? '', options.group));
      // FIFO: the groups whose message failed back in this batch; their later messages are given
      // back unhandled, so they come again after it, in order.
      const failedGroups = new Set<string>();
      try {
        for (const [index, message] of messages.entries()) {
          const group = this._isFifo() ? message.Attributes?.MessageGroupId : undefined;
          // A consumer that stops handles no further message of the batch: the rest is given
          // back at once, so the stop never waits for them and another consumer takes them.
          if (isStopped() || (group !== undefined && failedGroups.has(group))) {
            keeps[index]?.stop();
            await this._release(url, message.ReceiptHandle ?? '');
            continue;
          }
          const isHandled = await this._handleOne(url, message, options, keeps[index]);
          if (!isHandled && group !== undefined) {
            failedGroups.add(group);
          }
        }
      } finally {
        keeps.forEach((keep) => {
          keep.stop();
        });
      }
    }
  }

  /**
   * Whether the SDK aborted a call at its time limit (`_limitOf`): an `AbortError` caused by the
   * `TimeoutError` of `AbortSignal.timeout`.
   */
  private static _isLimitAbort(e: object, name: string): boolean {
    const cause = (e as { readonly cause?: unknown }).cause;
    return (
      name === 'AbortError' &&
      typeof cause === 'object' &&
      cause !== null &&
      (cause as { readonly name?: unknown }).name === 'TimeoutError'
    );
  }

  /**
   * The signal of one call a consumer makes on its own (outside `bounded`): aborted after
   * `callTimeoutMs` plus `extraMs` (`dsr.10.3`), and by `stopping` when given. The SDK has no
   * socket timeout by default, so a call on a half-open connection would hold the consumer's loop
   * forever. A delete or a visibility change is never cut by a stop, only by the limit.
   */
  private _limitOf(extraMs: number, stopping?: AbortSignal): AbortSignal {
    const timeoutMs = this.resolved().callTimeoutMs ?? CALL_TIMEOUT_MS;
    if (timeoutMs === 0) {
      // No limit: only the stop ends it, or nothing.
      return stopping ?? new AbortController().signal;
    }
    const limit = AbortSignal.timeout(timeoutMs + extraMs);
    return stopping === undefined ? limit : AbortSignal.any([stopping, limit]);
  }

  /**
   * Extends the visibility of a message every third of it, so retries in the process may outlast
   * it and one failed extension is tried again before the message shows. When no extension worked
   * for the visibility less one interval, the next would come too late: `lost` aborts (fencing),
   * so the base stops the handler instead of running the message next to the consumer that gets
   * it now. An extension that hangs counts as failed after half an interval. Both times are whole
   * milliseconds (`AbortSignal.timeout` refuses a fraction), and a tick never throws: an error
   * thrown in a timer would end the process.
   */
  private _keep(url: string, receipt: string, group: string): Kept {
    const { sqs } = this._ready();
    const visibility = this._visibility();
    const intervalMs = Math.max(1000, Math.floor((visibility * 1000) / 3));
    const hangMs = Math.floor(intervalMs / 2);
    const lease = new AbortController();
    const kept = { at: Date.now(), isKeeping: false };
    const isLate = (): boolean => Date.now() - kept.at >= visibility * 1000 - intervalMs;
    const lose = (): void => {
      clearInterval(timer);
      if (!lease.signal.aborted) {
        log.warn('a message could not be kept hidden; its handler is stopped', { group });
        lease.abort(new BrokerUnavailableError({ broker: this.name, op: 'keep-hidden' }));
      }
    };
    // A plain timer on purpose (CONTRIBUTING, backgroundWork): the lease lives inside this one message's
    // handler and must keep beating inside an edge invocation, where `backgroundWork.every` runs only
    // at the next tick.
    const timer = setInterval(() => {
      if (kept.isKeeping) {
        if (isLate()) {
          lose();
        }
        return;
      }
      kept.isKeeping = true;
      let sent: Promise<unknown>;
      try {
        // Loaded already: the broker opened before it took the message.
        sent = awsSdk.sqs().then(({ ChangeMessageVisibilityCommand }) =>
          sqs.send(
            new ChangeMessageVisibilityCommand({
              QueueUrl: url,
              ReceiptHandle: receipt,
              VisibilityTimeout: visibility,
            }),
            { abortSignal: AbortSignal.timeout(hangMs) },
          ),
        );
      } catch (e) {
        kept.isKeeping = false;
        log.warn('could not keep a message hidden', e, { group });
        if (isLate()) {
          lose();
        }
        return;
      }
      sent
        .then(
          () => {
            kept.at = Date.now();
          },
          (e: unknown) => {
            log.warn('could not keep a message hidden', e, { group });
            if (isLate()) {
              lose();
            }
          },
        )
        .finally(() => {
          kept.isKeeping = false;
        });
    }, intervalMs);
    return {
      lost: lease.signal,
      stop: () => {
        clearInterval(timer);
      },
    };
  }

  /**
   * Hands one message to the base; deletes it when handled, or shows it again at once. One that
   * is not an SNS envelope goes to the dead letters at once (`_deadLetter`). `kept` stops
   * keeping it hidden. Answers whether it was handled (a message given back is not).
   */
  private async _handleOne(
    url: string,
    message: Message,
    options: WireConsumerOptions,
    kept: Kept | undefined,
  ): Promise<boolean> {
    const { sqs } = this._ready();
    const { DeleteMessageCommand } = await awsSdk.sqs();
    const receipt = message.ReceiptHandle ?? '';
    try {
      const unwrapped = this._unwrap(message, options);
      if ('error' in unwrapped) {
        await this._deadLetter(url, message, unwrapped.topic, unwrapped.error, options);
        return true;
      }
      try {
        await options.onMessage(
          unwrapped.topic,
          kept === undefined ? unwrapped.wire : { ...unwrapped.wire, leaseLost: kept.lost },
        );
      } catch {
        // The base logged why (`onMessage`); the error is not logged twice.
        log.debug('a message comes again', { group: options.group });
        await this._release(url, receipt);
        return false;
      }
      try {
        await sqs.send(new DeleteMessageCommand({ QueueUrl: url, ReceiptHandle: receipt }), {
          abortSignal: this._limitOf(0),
        });
      } catch (e) {
        log.warn('a handled message could not be deleted; it comes again', e, {
          group: options.group,
        });
        await this._release(url, receipt);
      }
      return true;
    } finally {
      kept?.stop();
    }
  }

  /** Shows a message again at once, for this or another instance; a failure is ignored. */
  private async _release(url: string, receipt: string): Promise<void> {
    const { ChangeMessageVisibilityCommand } = await awsSdk.sqs();
    await this._ready()
      .sqs.send(
        new ChangeMessageVisibilityCommand({
          QueueUrl: url,
          ReceiptHandle: receipt,
          VisibilityTimeout: 0,
        }),
        { abortSignal: this._limitOf(0) },
      )
      .catch(() => undefined);
  }

  /**
   * The topic and the message of an SNS envelope, or why the body is not one. The topic of a
   * body that names none is the group's first (its only one, unless the group reads several).
   */
  private _unwrap(message: Message, options: WireConsumerOptions): Unwrapped {
    const fallback = options.topics[0] ?? '';
    const invalid = (reason: string, cause?: unknown): Unwrapped => {
      const params = { group: options.group, reason };
      return {
        topic: fallback,
        error:
          cause === undefined
            ? new BrokerEnvelopeInvalidError(params)
            : BrokerEnvelopeInvalidError.from(cause, params),
      };
    };
    let envelope: unknown;
    try {
      envelope = JSON.parse(message.Body ?? '');
    } catch (e) {
      return invalid('the body is not JSON', e);
    }
    const {
      TopicArn,
      Message: value,
      MessageId,
      MessageAttributes,
    } = (typeof envelope === 'object' && envelope !== null ? envelope : {}) as SnsEnvelope;
    if (typeof TopicArn !== 'string' || typeof value !== 'string') {
      return invalid('no TopicArn or Message');
    }
    const topic = BrokerAws.topicOf(TopicArn.split(':').pop() ?? '');
    let all: unknown;
    try {
      all = JSON.parse(MessageAttributes?.[HEADERS_ATTRIBUTE]?.Value ?? '{}');
    } catch (e) {
      const failed = invalid('the headers attribute is not JSON', e);
      return { ...failed, topic };
    }
    if (typeof all !== 'object' || all === null || Array.isArray(all)) {
      return { ...invalid('the headers attribute is not an object'), topic };
    }
    const headers: Record<string, string> = {};
    let key: string | undefined;
    for (const [name, header] of Object.entries(all)) {
      if (typeof header !== 'string') {
        continue;
      }
      if (name === BROKER_KEY_HEADER) {
        key = header;
      } else {
        headers[name] = header;
      }
    }
    // Counted by SQS, the first receive included.
    const received = Number(message.Attributes?.ApproximateReceiveCount);
    return {
      topic,
      wire: {
        ...(key === undefined ? {} : { key }),
        value,
        headers,
        ...(typeof MessageId === 'string' ? { messageId: MessageId } : {}),
        ...(Number.isSafeInteger(received) && received > 0 ? { deliveryCount: received } : {}),
      },
    };
  }

  /**
   * Sends a message that is not an SNS envelope to `<topic>.dlq` with its body as it came, and
   * deletes it: trying it again would show it again at once, without end, ahead of the rest of
   * its batch (and of its FIFO group). One that came on a `.dlq` topic is dropped, like a dead
   * letter that cannot be read at all. When the publish fails it stays hidden and comes again
   * after the visibility timeout.
   */
  private async _deadLetter(
    url: string,
    message: Message,
    topic: string,
    error: BrokerEnvelopeInvalidError,
    options: WireConsumerOptions,
  ): Promise<void> {
    const { sqs } = this._ready();
    const { DeleteMessageCommand } = await awsSdk.sqs();
    const receipt = message.ReceiptHandle ?? '';
    const context = { topic, group: options.group, messageId: message.MessageId };
    if (topic.endsWith(BROKER_DLQ_SUFFIX)) {
      log.error('a dead letter that is not an SNS envelope is dropped', error, context);
    } else {
      try {
        await this.bounded('dead-letter', () =>
          this.send(topic + BROKER_DLQ_SUFFIX, [
            {
              value: message.Body ?? '',
              headers: {
                'dlq-error': this.errorNameOf(error),
                'dlq-attempts': '0',
                'dlq-topic': topic,
              },
            },
          ]),
        );
      } catch (e) {
        log.error('a message that is not an SNS envelope could not go to the dead letters', e, {
          ...context,
          failure: error.name,
        });
        return;
      }
      log.error('a message that is not an SNS envelope goes to the dead letters', error, context);
    }
    await sqs
      .send(new DeleteMessageCommand({ QueueUrl: url, ReceiptHandle: receipt }), {
        abortSignal: this._limitOf(0),
      })
      .catch((e: unknown) => {
        log.warn('could not delete a message that is not an SNS envelope', e, context);
      });
  }

  /**
   * The topic ARNs a queue policy of this broker lets write (`ArnEquals` of `aws:SourceArn`),
   * sorted; none for a missing or foreign policy. A pattern (`arn:...:*` of an older policy) is
   * left out, so it is replaced by the topics themselves.
   */
  private _sourcesOf(policy: string | undefined): string[] {
    if (policy === undefined) {
      return [];
    }
    let statements: unknown;
    try {
      statements = (JSON.parse(policy) as { Statement?: unknown }).Statement;
    } catch {
      return [];
    }
    const sources: string[] = [];
    for (const statement of Array.isArray(statements) ? (statements as unknown[]) : []) {
      const condition = (statement as { Condition?: { ArnEquals?: Record<string, unknown> } })
        .Condition;
      const value = condition?.ArnEquals?.['aws:SourceArn'];
      for (const arn of Array.isArray(value) ? (value as unknown[]) : [value]) {
        if (typeof arn === 'string' && !arn.includes('*')) {
          sources.push(arn);
        }
      }
    }
    return [...new Set(sources)].sort();
  }

  /** The settings of the broadcast queues, with their defaults. */
  private _broadcastSettings(): BroadcastSettings {
    const own = this.resolved();
    return {
      heartbeatMs: own.broadcastHeartbeatMs ?? 300_000,
      staleMs: own.broadcastStaleMs ?? 3_600_000,
      reapIntervalMs: own.broadcastReapIntervalMs ?? 1_800_000,
      reapMax: own.broadcastReapMax ?? 100,
    };
  }

  /** Checks the broadcast settings, before anything is opened. */
  private _checkBroadcast(): void {
    const { heartbeatMs, staleMs, reapIntervalMs, reapMax } = this._broadcastSettings();
    const retention = this.resolved().broadcastRetentionSeconds ?? 3600;
    const limits: [string, number, number, number][] = [
      ['broadcastHeartbeatMs', heartbeatMs, 1000, 86_400_000],
      ['broadcastReapIntervalMs', reapIntervalMs, 0, 86_400_000],
      ['broadcastReapMax', reapMax, 1, 10_000],
      ['broadcastRetentionSeconds', retention, MIN_RETENTION_SECONDS, RETENTION_SECONDS],
    ];
    for (const [option, value, least, most] of limits) {
      if (!Number.isInteger(value) || value < least || value > most) {
        throw new DeveloperError(
          'leyyo.broker.aws.invalid-broadcast-limits',
          `${option} is an integer from ${String(least)} to ${String(most)}`,
          {
            broker: this.name,
            option,
            value,
            hint: 'The broadcast settings keep the queues of running instances alive and remove those of gone ones.',
            fix: `Set ${option} within ${String(least)} to ${String(most)}, or leave it out for its default.`,
          },
        );
      }
    }
    if (staleMs < 2 * heartbeatMs) {
      throw new DeveloperError(
        'leyyo.broker.aws.broadcast-stale-too-short',
        'broadcastStaleMs is at least twice broadcastHeartbeatMs',
        {
          broker: this.name,
          staleMs,
          heartbeatMs,
          hint: 'A queue not seen for broadcastStaleMs is removed; with less than two heartbeats in it, one late heartbeat would remove the queue of a running instance.',
          fix: 'Raise BROKER_AWS_BROADCAST_STALE_MS (1 hour by default) or lower BROKER_AWS_BROADCAST_HEARTBEAT_MS (5 minutes by default).',
        },
      );
    }
  }

  /**
   * A name SNS or SQS answers with (an ARN, a queue URL). One that is missing or empty is refused
   * with `BrokerUnavailableError`, so an empty string is never cached or used as a found value.
   */
  private _answered(value: string | undefined, op: string): string {
    if (value === undefined || value === '') {
      throw new BrokerUnavailableError({ broker: this.name, op });
    }
    return value;
  }

  private _isFifo(): boolean {
    return this.resolved().fifo ?? true;
  }

  private _visibility(): number {
    return this.resolved().visibilitySeconds ?? 60;
  }

  private _ready(): AwsSnsClient {
    return this.requireOpen(this._client, 'AWS clients');
  }
}
