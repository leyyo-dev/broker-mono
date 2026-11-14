import { randomUUID } from 'node:crypto';
import { logger } from '@leyyo/core';
import {
  BROKER_DLQ_SUFFIX,
  BROKER_KEY_HEADER,
  BrokerBase,
  BrokerSetup,
  type BrokerSettings,
  type WireConsumer,
  type WireConsumerOptions,
  type WireMessage,
} from '@leyyo/broker';
import {
  CreateTopicCommand,
  ListTopicsCommand,
  PublishCommand,
  SNSClient,
  SubscribeCommand,
  UnsubscribeCommand,
  type SNSClientConfig,
} from '@aws-sdk/client-sns';
import {
  ChangeMessageVisibilityCommand,
  CreateQueueCommand,
  DeleteMessageCommand,
  DeleteQueueCommand,
  GetQueueAttributesCommand,
  ReceiveMessageCommand,
  SetQueueAttributesCommand,
  SQSClient,
  type Message,
  type SQSClientConfig,
} from '@aws-sdk/client-sqs';
import { BrokerAwsConfig, type BrokerAwsOptions } from './config/aws.config.ts';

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
/** Dead letters and unread messages are kept as long as SQS allows: 14 days. */
const RETENTION_SECONDS = String(14 * 24 * 3600);

const log = logger.named('leyyo.broker.aws');

/**
 * A broker on AWS: a topic is an SNS topic, a consumer group an SQS queue subscribed to the topics
 * of the group, so every group gets every message and the instances of a group share them:
 * `BrokerAws.create().configure(BROKER_AWS_CONFIG).attach()` reads `BROKER_AWS_*`,
 * `.configure({ region: 'eu-central-1' })` takes the options. Without a region the SDK finds it
 * itself; the credentials always come from the SDK's chain or `.native(...)`.
 *
 * Topics and queues are FIFO by default: a message's key is its message group, so messages of one
 * key keep their order. SNS names cannot have dots, so the names use `_` for them and end with
 * `.fifo` (`orders.order-created` → `orders_order-created.fifo`). A broadcast group gets a queue that is removed when it stops.
 * `<topic>.dlq` also gets a queue, so dead letters are kept (14 days). A queue gets the messages
 * published after it subscribed: `fromBeginning` has nothing to replay.
 */
export class BrokerAws extends BrokerBase<AwsSnsClient, BrokerAwsOptions> {
  private readonly _library: BrokerAwsNative;
  private _client: AwsSnsClient | undefined;
  private readonly _arns = new Map<string, string>();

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
   */
  protected async open(): Promise<void> {
    if (this._client !== undefined) {
      return;
    }
    const { region, endpoint } = this.resolved();
    const own = {
      ...(region === undefined ? {} : { region }),
      ...(endpoint === undefined ? {} : { endpoint }),
    };
    this.warnOverridden(own, this._library.sns, 'sns.');
    this.warnOverridden(own, this._library.sqs, 'sqs.');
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
    client?.sns.destroy();
    client?.sqs.destroy();
    return Promise.resolve();
  }

  protected async send(topic: string, messages: readonly WireMessage[]): Promise<void> {
    const { sns } = this._ready();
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
    // A replay reads the queue that keeps the dead letters of the .dlq topic.
    const queue = options.isKept === true ? (options.topics[0] ?? options.group) : options.group;
    const bound = await this._bind(BrokerAws.queueNameOf(queue, this._isFifo()), options.topics);
    const abort = new AbortController();
    const done = this._loop(bound.url, options, abort.signal);
    return {
      stop: async () => {
        abort.abort();
        await done;
        if (options.isBroadcast) {
          for (const arn of bound.subscriptions) {
            await sns.send(new UnsubscribeCommand({ SubscriptionArn: arn })).catch(() => undefined);
          }
          await sqs.send(new DeleteQueueCommand({ QueueUrl: bound.url })).catch(() => undefined);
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
    const created = await sns.send(
      new CreateTopicCommand({
        Name: BrokerAws.topicNameOf(topic, this._isFifo()),
        ...(this._isFifo() ? { Attributes: { FifoTopic: 'true' } } : {}),
      }),
    );
    const arn = created.TopicArn ?? '';
    this._arns.set(topic, arn);
    return arn;
  }

  /**
   * Creates the queue, lets the topics of the group write to it and subscribes it to them. The
   * queue's policy names each topic: the topics it named before stay (another instance of the group
   * may still read them) and new ones are added, so no other topic of the account can write to it.
   */
  private async _bind(queue: string, topics: readonly string[]): Promise<BoundQueue> {
    const { sns, sqs } = this._ready();
    const arns = await Promise.all(topics.map((t) => this._arnOf(t)));
    const created = await sqs.send(
      new CreateQueueCommand({
        QueueName: queue,
        Attributes: {
          VisibilityTimeout: String(this._visibility()),
          MessageRetentionPeriod: RETENTION_SECONDS,
          ...(this._isFifo() ? { FifoQueue: 'true' } : {}),
        },
      }),
    );
    const url = created.QueueUrl ?? '';
    const attributes = await sqs.send(
      new GetQueueAttributesCommand({ QueueUrl: url, AttributeNames: ['QueueArn', 'Policy'] }),
    );
    const queueArn = attributes.Attributes?.QueueArn ?? '';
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

  /** Receives and handles messages until it is stopped; a failed receive is tried again. */
  private async _loop(
    url: string,
    options: WireConsumerOptions,
    signal: AbortSignal,
  ): Promise<void> {
    const { sqs } = this._ready();
    const max = Math.min(10, Math.max(1, this.resolved().concurrency ?? 1));
    const isStopped = (): boolean => signal.aborted;
    while (!isStopped()) {
      let messages: Message[];
      try {
        const received = await sqs.send(
          new ReceiveMessageCommand({
            QueueUrl: url,
            MaxNumberOfMessages: max,
            WaitTimeSeconds: WAIT_SECONDS,
          }),
          { abortSignal: signal },
        );
        messages = received.Messages ?? [];
      } catch (e) {
        // Read again: stopping aborts the receive, and the loop condition was read before it.
        if (isStopped()) {
          return;
        }
        log.error('receiving failed; trying again', e, { group: options.group });
        await this.wait(1000, signal);
        continue;
      }
      for (const message of messages) {
        await this._handleOne(url, message, options);
      }
    }
  }

  /** Hands one message to the base; deletes it when handled, or shows it again at once. */
  private async _handleOne(
    url: string,
    message: Message,
    options: WireConsumerOptions,
  ): Promise<void> {
    const { sqs } = this._ready();
    const receipt = message.ReceiptHandle ?? '';
    const visibility = this._visibility();
    // Retries in the process may outlast the visibility timeout; extending it keeps the message.
    const keep = setInterval(
      () => {
        sqs
          .send(
            new ChangeMessageVisibilityCommand({
              QueueUrl: url,
              ReceiptHandle: receipt,
              VisibilityTimeout: visibility,
            }),
          )
          .catch((e: unknown) => {
            log.warn('could not keep a message hidden', e, { group: options.group });
          });
      },
      Math.max(1000, (visibility * 1000) / 2),
    );
    try {
      const envelope = JSON.parse(message.Body ?? '{}') as SnsEnvelope;
      const all = JSON.parse(
        envelope.MessageAttributes?.[HEADERS_ATTRIBUTE]?.Value ?? '{}',
      ) as Record<string, string>;
      const { [BROKER_KEY_HEADER]: key, ...headers } = all;
      const topicName = (envelope.TopicArn ?? '').split(':').pop() ?? '';
      await options.onMessage(BrokerAws.topicOf(topicName), {
        ...(key === undefined ? {} : { key }),
        value: envelope.Message ?? 'null',
        headers,
        ...(envelope.MessageId === undefined ? {} : { messageId: envelope.MessageId }),
      });
      await sqs.send(new DeleteMessageCommand({ QueueUrl: url, ReceiptHandle: receipt }));
    } catch (e) {
      log.error('a message comes again', e, { group: options.group });
      await sqs
        .send(
          new ChangeMessageVisibilityCommand({
            QueueUrl: url,
            ReceiptHandle: receipt,
            VisibilityTimeout: 0,
          }),
        )
        .catch(() => undefined);
    } finally {
      clearInterval(keep);
    }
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
