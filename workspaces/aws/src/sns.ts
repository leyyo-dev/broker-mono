import { createHash, randomUUID } from 'node:crypto';
import { DeveloperError, logger } from '@leyyo/core';
import {
  Broker,
  BrokerSetup,
  type BrokerSetupOptions,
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
} from '@aws-sdk/client-sqs';

/** The clients of the AWS SDK: SNS for the topics, SQS for the queues of the groups. */
export interface AwsSnsClient {
  readonly sns: SNSClient;
  readonly sqs: SQSClient;
}

/** The options of `.aws(...)`: where the clients connect and how consumers work. */
export interface AwsSnsOptions {
  /** The region; the SDK's own (`AWS_REGION`, the profile) when left out. */
  readonly region?: string;
  /** Another endpoint, e.g. LocalStack's `http://localhost:4566`. */
  readonly endpoint?: string;
  /** The credentials; the SDK's own chain (environment, profile, role) when left out. */
  readonly credentials?: SNSClientConfig['credentials'];
  /** Messages a consumer receives at once, 1 to 10; 1 by default. They are handled in order. */
  readonly concurrency?: number;
  /**
   * How long a received message stays hidden from the other instances, in seconds; 60 by default.
   * A longer handler keeps its message hidden, so it is not handled twice.
   */
  readonly visibilitySeconds?: number;
  /**
   * FIFO topics and queues, so messages of one key (of one topic without a key) keep their order, as
   * the broker promises; true by default. `false` gives standard ones: more throughput, no order.
   */
  readonly fifo?: boolean;
}

/** Options an AWS setup collects, by setup method. */
export interface AwsSnsSetupOptions extends BrokerSetupOptions {
  readonly aws?: AwsSnsOptions;
}

/** The setup of `AwsSnsBroker`: `.aws(...)`, `.broker(...)`, `.attach()`. */
export class AwsSnsSetup extends BrokerSetup<AwsSnsBroker, AwsSnsSetupOptions> {
  /** The region, endpoint and credentials of the clients, and how consumers work. */
  aws(options: AwsSnsOptions): this {
    return this.set('aws', options);
  }
}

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

const DLQ = '.dlq';
const KEY_HEADER = 'message-key';
/** SNS takes at most ten message attributes; the headers travel as one, in JSON. */
const HEADERS_ATTRIBUTE = 'headers';
const MAX_QUEUE_NAME = 80;
const FIFO = '.fifo';
const WAIT_SECONDS = 20;
/** Dead letters and unread messages are kept as long as SQS allows: 14 days. */
const RETENTION_SECONDS = String(14 * 24 * 3600);

const log = logger.named('leyyo.broker.aws');

const wait = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

/**
 * A broker on AWS: a topic is an SNS topic, a consumer group an SQS queue subscribed to the topics
 * of the group, so every group gets every message and the instances of a group share them:
 * `AwsSnsBroker.create('main').aws({ region: 'eu-central-1' }).attach()`. Without options the SDK
 * finds the region and the credentials itself.
 *
 * Topics and queues are FIFO by default: a message's key is its message group, so messages of one
 * key keep their order. SNS names cannot have dots, so the names use `_` for them and end with
 * `.fifo` (`orders.order-created` → `orders_order-created.fifo`). A broadcast group gets a queue that is removed when it stops.
 * `<topic>.dlq` also gets a queue, so dead letters are kept (14 days). A queue gets the messages
 * published after it subscribed: `fromBeginning` has nothing to replay.
 */
export class AwsSnsBroker extends Broker<AwsSnsClient> {
  private readonly _options: AwsSnsOptions;
  private _client: AwsSnsClient | undefined;
  private readonly _arns = new Map<string, string>();

  /** The setup of an AWS broker. */
  static create(name?: string): AwsSnsSetup {
    return new AwsSnsSetup(name, (o, n) => new AwsSnsBroker(n, o));
  }

  protected constructor(name: string | undefined, options: Readonly<AwsSnsSetupOptions>) {
    super('aws-sns', name, options.broker);
    this._options = options.aws ?? {};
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
    const max = MAX_QUEUE_NAME - suffix.length;
    if (name.length <= max) {
      return name + suffix;
    }
    const hash = createHash('sha256').update(name).digest('hex').slice(0, 8);
    return `${name.slice(0, max - 9)}_${hash}${suffix}`;
  }

  /**
   * The clients.
   * @throws {DeveloperError} `leyyo.broker.aws.not-connected` before `connect`.
   */
  get native(): AwsSnsClient {
    return this._ready();
  }

  /** Whether the clients are open. */
  get isConnected(): boolean {
    return this._client !== undefined;
  }

  /** Opens the clients and checks that SNS answers. */
  async connect(): Promise<void> {
    if (this._client !== undefined) {
      return;
    }
    const { region, endpoint, credentials } = this._options;
    const config = {
      ...(region === undefined ? {} : { region }),
      ...(endpoint === undefined ? {} : { endpoint }),
      ...(credentials === undefined ? {} : { credentials }),
    };
    const client: AwsSnsClient = { sns: new SNSClient(config), sqs: new SQSClient(config) };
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
      const headers = { ...m.headers, ...(m.key === undefined ? {} : { [KEY_HEADER]: m.key }) };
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
      if (topic.endsWith(DLQ)) {
        // Without a subscriber, SNS drops what it gets; the dead letters wait in this queue.
        await this._bind(AwsSnsBroker.queueNameOf(topic, this._isFifo()), [topic]);
      }
    }
  }

  protected async consume(options: WireConsumerOptions): Promise<WireConsumer> {
    const { sns, sqs } = this._ready();
    const bound = await this._bind(
      AwsSnsBroker.queueNameOf(options.group, this._isFifo()),
      options.topics,
    );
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
        Name: AwsSnsBroker.topicNameOf(topic, this._isFifo()),
        ...(this._isFifo() ? { Attributes: { FifoTopic: 'true' } } : {}),
      }),
    );
    const arn = created.TopicArn ?? '';
    this._arns.set(topic, arn);
    return arn;
  }

  /** Creates the queue, lets the topics of the account write to it and subscribes it to them. */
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
      new GetQueueAttributesCommand({ QueueUrl: url, AttributeNames: ['QueueArn'] }),
    );
    const queueArn = attributes.Attributes?.QueueArn ?? '';
    // Every topic of the account may write to it, so a group may add topics later.
    const account = (arns[0] ?? '').split(':').slice(0, 5).join(':');
    const policy = {
      Version: '2012-10-17',
      Statement: [
        {
          Effect: 'Allow',
          Principal: { Service: 'sns.amazonaws.com' },
          Action: 'sqs:SendMessage',
          Resource: queueArn,
          Condition: { ArnLike: { 'aws:SourceArn': `${account}:*` } },
        },
      ],
    };
    await sqs.send(
      new SetQueueAttributesCommand({
        QueueUrl: url,
        Attributes: { Policy: JSON.stringify(policy) },
      }),
    );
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
    const max = Math.min(10, Math.max(1, this._options.concurrency ?? 1));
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
        await wait(1000);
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
      const { [KEY_HEADER]: key, ...headers } = all;
      const topicName = (envelope.TopicArn ?? '').split(':').pop() ?? '';
      await options.onMessage(AwsSnsBroker.topicOf(topicName), {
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

  private _isFifo(): boolean {
    return this._options.fifo ?? true;
  }

  private _visibility(): number {
    return this._options.visibilitySeconds ?? 60;
  }

  private _ready(): AwsSnsClient {
    if (this._client === undefined) {
      throw new DeveloperError(
        'leyyo.broker.aws.not-connected',
        'The AWS clients exist once the broker is connected',
        { broker: this.name },
      );
    }
    return this._client;
  }
}
