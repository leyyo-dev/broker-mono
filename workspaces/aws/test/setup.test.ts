import { afterEach, describe, onTestFinished, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  backgroundWork,
  config,
  connections,
  DeveloperError,
  envSource,
  isolateBackgroundWorkHost,
  logger,
  registry,
  Sealed,
  stereotypes,
} from '@leyyo/core';
import {
  BrokerAuthenticationError,
  BrokerMessageTooLargeError,
  BrokerQuotaError,
  brokers,
  BrokerTimeoutError,
  BrokerUnavailableError,
} from '@leyyo/broker';
import {
  BROKER_AWS_CONFIG,
  BrokerAws,
  BrokerAwsConfig,
  BrokerEnvelopeInvalidError,
} from '@leyyo/broker-aws';
import { sns, sqs } from '@leyyo/broker-aws/sdk';
import en from '../src/assets/i18n/en.json' with { type: 'json' };

afterEach(() => {
  vi.restoreAllMocks();
  brokers.$testReset();
  config.$testReset();
  vi.unstubAllEnvs();
});

describe('setup without AWS', () => {
  test('[broker-t31] the clients do not exist before connecting; SNS and SQS carry text, so a binary payload is refused', () => {
    const broker = BrokerAws.create('early').configure({}).attach();
    assert.equal(broker.isConnected, false);
    assert.throws(() => broker.native, testMatch.error({ code: 'leyyo.broker.not-open' }));
    assert.equal(broker.canCarryBytes, false);
    assert.throws(
      () => {
        broker.$leyyo.checkBytes('orders.order-created');
      },
      testMatch.error({ code: 'leyyo.broker.unsupported-bytes' }),
    );
  });

  test('[broker-t32] each setup method is called once', () => {
    const setup = BrokerAws.create('twice').configure({ region: 'eu-central-1' });
    assert.throws(() => setup.configure({ region: 'us-east-1' }), DeveloperError);
  });
});

describe('names', () => {
  test('[broker-t33] topic and queue names use _ for the dots and end with .fifo by default', () => {
    assert.equal(
      BrokerAws.topicNameOf('orders.order-created.dlq'),
      'orders_order-created_dlq.fifo',
    );
    assert.equal(BrokerAws.queueNameOf('orders-service.billing', false), 'orders-service_billing');
    assert.equal(BrokerAws.topicOf('orders_order-created_dlq.fifo'), 'orders.order-created.dlq');
  });

  test('[broker-t34] a long queue name ends with a hash and stays within 80', () => {
    const group = `orders-service.billing.${'pod-'.repeat(20)}x`;
    const name = BrokerAws.queueNameOf(group);
    assert.equal(name.length, 80);
    assert.match(name, /_[0-9a-f]{8}\.fifo$/);
    assert.equal(BrokerAws.queueNameOf(group), name);
  });
});

describe('stereotype', () => {
  test('[broker-t35] an attached AWS broker is a `broker:aws-sns`', () => {
    const broker = BrokerAws.create('typed').configure({}).attach();
    assert.equal(stereotypes.of(broker)?.kind, 'broker');
    assert.equal(stereotypes.of(broker)?.sub, 'aws-sns');
  });
});

describe('config', () => {
  test('[broker-t36] BROKER_AWS_* wins over the SDK variables, which are aliases', () => {
    // The key itself would win over its alias.
    vi.stubEnv('BROKER_AWS_ENDPOINT', undefined);
    vi.stubEnv('AWS_REGION', 'eu-west-1');
    vi.stubEnv('AWS_ENDPOINT_URL', 'http://localhost:4566');
    vi.stubEnv('BROKER_AWS_REGION', 'eu-central-1');
    vi.stubEnv('BROKER_AWS_FIFO', 'false');
    const main = BrokerAws.create().configure(BROKER_AWS_CONFIG).attach();
    config.load({ sources: [envSource()] });
    testMatch.like(main.$leyyo.options(), {
      region: 'eu-central-1',
      endpoint: 'http://localhost:4566',
      fifo: false,
    });
  });

  test('[broker-t37] the credential fields of @leyyo/cloud-aws are read under BROKER_AWS_*', () => {
    vi.stubEnv('BROKER_AWS_PROFILE', 'dev');
    vi.stubEnv('BROKER_AWS_WEB_IDENTITY_TOKEN_FILE', '/var/run/token');
    vi.stubEnv('BROKER_AWS_ROLE_ARN', 'arn:aws:iam::1:role/events');
    const main = BrokerAws.create().configure(BROKER_AWS_CONFIG).attach();
    config.load({ sources: [envSource()] });
    testMatch.like(main.$leyyo.options(), {
      profile: 'dev',
      webIdentityTokenFile: '/var/run/token',
      roleArn: 'arn:aws:iam::1:role/events',
    });
  });

  test('[broker-t38] credential options that do not fit together fail at connect, before AWS', async () => {
    const broker = BrokerAws.create('misfit')
      .configure({ region: 'eu-central-1', secretAccessKey: 'secret' })
      .attach();
    const error = await testTool.rejectionOf(broker.connect());
    assert.equal((error as { code?: string }).code, 'leyyo.cloud.aws.partial-credentials');
  });
});

describe('queue policy', () => {
  test('[broker-t39] only the topics of the group may write to a queue; new ones are added', async () => {
    const account = 'arn:aws:sns:eu-central-1:123456789012';
    const policies = new Map<string, string>();
    let writes = 0;
    vi.spyOn(sns.SNSClient.prototype, 'send').mockImplementation(((command: unknown) => {
      if (command instanceof sns.CreateTopicCommand) {
        return Promise.resolve({ TopicArn: `${account}:${command.input.Name ?? ''}` });
      }
      if (command instanceof sns.SubscribeCommand) {
        return Promise.resolve({ SubscriptionArn: `${command.input.TopicArn ?? ''}:sub` });
      }
      return Promise.resolve({});
    }) as never);
    vi.spyOn(sqs.SQSClient.prototype, 'send').mockImplementation(((command: unknown) => {
      if (command instanceof sqs.CreateQueueCommand) {
        return Promise.resolve({ QueueUrl: command.input.QueueName });
      }
      if (command instanceof sqs.GetQueueAttributesCommand) {
        const url = command.input.QueueUrl ?? '';
        const policy = policies.get(url);
        return Promise.resolve({
          Attributes: {
            QueueArn: `arn:aws:sqs:eu-central-1:123456789012:${url}`,
            ...(policy === undefined ? {} : { Policy: policy }),
          },
        });
      }
      if (command instanceof sqs.SetQueueAttributesCommand) {
        writes++;
        policies.set(command.input.QueueUrl ?? '', command.input.Attributes?.Policy ?? '');
      }
      return Promise.resolve({});
    }) as never);
    const queue = BrokerAws.queueNameOf('orders.order-created.dlq');
    const other = `${account}:${BrokerAws.topicNameOf('orders.order-kept')}`;
    // A policy of an older version: every topic of the account, and a topic named before.
    policies.set(
      queue,
      JSON.stringify({
        Statement: [
          { Condition: { ArnLike: { 'aws:SourceArn': `${account}:*` } } },
          { Condition: { ArnEquals: { 'aws:SourceArn': [other] } } },
        ],
      }),
    );
    const broker = BrokerAws.create('policy').configure({ region: 'eu-central-1' }).attach();
    await broker.connect();
    await broker.ensureTopics(['orders.order-created.dlq']);
    const policy = JSON.parse(policies.get(queue) ?? '{}') as {
      Statement: { Condition: Record<string, Record<string, unknown>> }[];
    };
    assert.equal(policy.Statement.length, 1);
    testMatch.same(policy.Statement[0]?.Condition, {
      ArnEquals: {
        'aws:SourceArn': [`${account}:${BrokerAws.topicNameOf('orders.order-created.dlq')}`, other],
      },
    });
    assert.ok(!policies.get(queue)?.includes('*'));
    // The same topics again leave the policy as it is.
    await broker.ensureTopics(['orders.order-created.dlq']);
    assert.equal(writes, 1);
    await broker.close();
  });
});

describe('sealed fields', () => {
  test('[broker-t40] the connection fields are sealed, so a change while running never touches them; tuning fields stay open', () => {
    const sealed = registry
      .decoratorsOf(BrokerAwsConfig, { def: registry.get(Sealed) })
      .map((e) => e.member)
      .sort();
    testMatch.same(sealed, [
      'accessKeyId',
      'endpoint',
      'eventLedger',
      'externalId',
      'fifo',
      'insecure',
      'profile',
      'region',
      'roleArn',
      'roleSessionName',
      'secretAccessKey',
      'sessionToken',
      'webIdentityTokenFile',
    ]);
  });
});

/** SNS and SQS of a test: the commands sent, a first batch to receive, then nothing until stopped. */
const fakeAws = (batch: readonly object[]) => {
  const account = 'arn:aws:sns:eu-central-1:123456789012';
  const published: { topicArn: string; message: string; headers: Record<string, string> }[] = [];
  const sqsCommands: unknown[] = [];
  let isReceived = false;
  vi.spyOn(sns.SNSClient.prototype, 'send').mockImplementation(((command: unknown) => {
    if (command instanceof sns.CreateTopicCommand) {
      return Promise.resolve({ TopicArn: `${account}:${command.input.Name ?? ''}` });
    }
    if (command instanceof sns.PublishCommand) {
      published.push({
        topicArn: command.input.TopicArn ?? '',
        message: command.input.Message ?? '',
        headers: JSON.parse(
          command.input.MessageAttributes?.['headers']?.StringValue ?? '{}',
        ) as Record<string, string>,
      });
    }
    return Promise.resolve({});
  }) as never);
  vi.spyOn(sqs.SQSClient.prototype, 'send').mockImplementation(((
    command: unknown,
    options?: { abortSignal?: AbortSignal },
  ) => {
    sqsCommands.push(command);
    if (command instanceof sqs.CreateQueueCommand) {
      return Promise.resolve({ QueueUrl: command.input.QueueName });
    }
    if (command instanceof sqs.GetQueueAttributesCommand) {
      return Promise.resolve({ Attributes: { QueueArn: 'arn:aws:sqs:queue' } });
    }
    if (command instanceof sqs.ReceiveMessageCommand) {
      if (!isReceived) {
        isReceived = true;
        return Promise.resolve({ Messages: batch });
      }
      // A long poll that ends when the consumer stops.
      return new Promise((resolve) => {
        options?.abortSignal?.addEventListener('abort', () => {
          resolve({ Messages: [] });
        });
      });
    }
    return Promise.resolve({});
  }) as never);
  return { account, published, sqsCommands };
};

interface Consuming {
  consume: (options: object) => Promise<{ stop: () => Promise<void> }>;
}

test('[broker-t423] SQS binds the queue before activation and only polls after success', async () => {
  const aws = fakeAws([]);
  const broker = BrokerAws.create('activation').configure({ region: 'eu-central-1' }).attach();
  await broker.connect();
  const outcome = Promise.withResolvers<boolean>();
  const abandoned = Promise.withResolvers<boolean>();
  const subscribe = (activationOutcome: Promise<boolean>) =>
    (broker as unknown as Consuming).consume({
      group: 'billing.invoices',
      topics: ['orders.order-created'],
      fromBeginning: false,
      isBroadcast: false,
      activationOutcome,
      onMessage: () => Promise.resolve(),
    });
  const hasPolled = () =>
    aws.sqsCommands.some((command) => command instanceof sqs.ReceiveMessageCommand);
  try {
    const stopped = await subscribe(abandoned.promise);
    assert.ok(aws.sqsCommands.some((command) => command instanceof sqs.CreateQueueCommand));
    assert.equal(hasPolled(), false);
    await stopped.stop();
    abandoned.resolve(true);
    await abandoned.promise;
    assert.equal(hasPolled(), false);

    const consumer = await subscribe(outcome.promise);
    try {
      assert.equal(hasPolled(), false);
      outcome.resolve(true);
      await vi.waitFor(() => {
        assert.equal(hasPolled(), true);
      });
    } finally {
      await consumer.stop();
    }
  } finally {
    abandoned.resolve(false);
    outcome.resolve(false);
    await broker.close();
  }
});

describe('a body that is not an SNS envelope', () => {
  test('[broker-t41] a body that is not JSON goes to the dead letters of the topic at once and is deleted', async () => {
    const aws = fakeAws([{ Body: 'not json', ReceiptHandle: 'r1', MessageId: 'm1' }]);
    const broker = BrokerAws.create('raw').configure({ region: 'eu-central-1' }).attach();
    await broker.connect();
    const onMessage = vi.fn(() => Promise.resolve());
    const consumer = await (broker as unknown as Consuming).consume({
      group: 'billing.invoices',
      topics: ['orders.order-created'],
      fromBeginning: false,
      isBroadcast: false,
      onMessage,
    });
    await vi.waitFor(() => {
      assert.equal(
        aws.sqsCommands.some((c) => c instanceof sqs.DeleteMessageCommand),
        true,
      );
    });
    await consumer.stop();
    await broker.close();
    assert.equal(onMessage.mock.calls.length, 0);
    testMatch.same(aws.published, [
      {
        topicArn: `${aws.account}:${BrokerAws.topicNameOf('orders.order-created.dlq')}`,
        message: 'not json',
        headers: {
          'dlq-error': 'leyyo.broker.aws.BrokerEnvelopeInvalidError',
          'dlq-attempts': '0',
          'dlq-topic': 'orders.order-created',
        },
      },
    ]);
    const shownAgain = aws.sqsCommands.filter(
      (c) => c instanceof sqs.ChangeMessageVisibilityCommand && c.input.VisibilityTimeout === 0,
    );
    testMatch.same(shownAgain, []);
  });

  test('[broker-t42] an envelope with broken headers goes to the dead letters of its own topic', async () => {
    const arn = `arn:aws:sns:eu-central-1:123456789012:${BrokerAws.topicNameOf('orders.order-paid')}`;
    const body = JSON.stringify({
      TopicArn: arn,
      Message: '{}',
      MessageAttributes: { headers: { Type: 'String', Value: '{broken' } },
    });
    const aws = fakeAws([{ Body: body, ReceiptHandle: 'r1' }]);
    const broker = BrokerAws.create('broken').configure({ region: 'eu-central-1' }).attach();
    await broker.connect();
    const onMessage = vi.fn(() => Promise.resolve());
    const consumer = await (broker as unknown as Consuming).consume({
      group: 'billing.invoices',
      topics: ['orders.order-created', 'orders.order-paid'],
      fromBeginning: false,
      isBroadcast: false,
      onMessage,
    });
    await vi.waitFor(() => {
      assert.equal(
        aws.sqsCommands.some((c) => c instanceof sqs.DeleteMessageCommand),
        true,
      );
    });
    await consumer.stop();
    await broker.close();
    assert.equal(onMessage.mock.calls.length, 0);
    testMatch.same(
      aws.published.map((p) => [p.topicArn, p.message, p.headers['dlq-topic']]),
      [[`${arn.slice(0, -'.fifo'.length)}_dlq.fifo`, body, 'orders.order-paid']],
    );
  });
});

describe('a batch of messages', () => {
  test('[broker-t43] every message of a batch stays hidden from its receipt until it is settled', async () => {
    const arn = `arn:aws:sns:eu-central-1:123456789012:${BrokerAws.topicNameOf('orders.order-created')}`;
    const envelope = (id: string) => ({
      Body: JSON.stringify({ TopicArn: arn, Message: '{}', MessageId: id }),
      ReceiptHandle: `r-${id}`,
    });
    const aws = fakeAws([envelope('1'), envelope('2'), envelope('3')]);
    vi.useFakeTimers();
    try {
      const broker = BrokerAws.create('batch')
        .configure({ region: 'eu-central-1', concurrency: 3, visibilitySeconds: 60 })
        .attach();
      await broker.connect();
      const kept = () =>
        aws.sqsCommands
          .filter(
            (c): c is InstanceType<typeof sqs.ChangeMessageVisibilityCommand> =>
              c instanceof sqs.ChangeMessageVisibilityCommand,
          )
          .map((c) => c.input.ReceiptHandle);
      // Each handler takes 50 s: the third one's turn comes after 100 s.
      const consumer = await (broker as unknown as Consuming).consume({
        group: 'billing.invoices',
        topics: ['orders.order-created'],
        fromBeginning: false,
        isBroadcast: false,
        onMessage: () => new Promise<void>((resolve) => setTimeout(resolve, 50_000)),
      });
      await vi.advanceTimersByTimeAsync(31_000);
      testMatch.same(kept().sort(), ['r-1', 'r-2', 'r-3']);
      await vi.advanceTimersByTimeAsync(120_000);
      const settled = kept().length;
      await vi.advanceTimersByTimeAsync(120_000);
      // All three are deleted and none is kept any longer.
      assert.equal(kept().length, settled);
      assert.equal(aws.sqsCommands.filter((c) => c instanceof sqs.DeleteMessageCommand).length, 3);
      await consumer.stop();
      await broker.close();
    } finally {
      vi.useRealTimers();
    }
  });

  test('[broker-t286] a stop ends a batch at its next message: the rest is given back unhandled', async () => {
    const arn = `arn:aws:sns:eu-central-1:123456789012:${BrokerAws.topicNameOf('orders.order-created')}`;
    const envelope = (id: string) => ({
      Body: JSON.stringify({ TopicArn: arn, Message: '{}', MessageId: id }),
      ReceiptHandle: `r-${id}`,
    });
    const aws = fakeAws([envelope('1'), envelope('2'), envelope('3')]);
    const broker = BrokerAws.create('batch-stop')
      .configure({ region: 'eu-central-1', concurrency: 3 })
      .attach();
    await broker.connect();
    let handled = 0;
    let finish: () => void = () => undefined;
    const consumer = await (broker as unknown as Consuming).consume({
      group: 'billing.invoices',
      topics: ['orders.order-created'],
      fromBeginning: false,
      isBroadcast: false,
      onMessage: () => {
        handled++;
        return new Promise<void>((resolve) => {
          finish = resolve;
        });
      },
    });
    await vi.waitFor(() => {
      assert.equal(handled, 1);
    });
    const stopping = consumer.stop();
    finish();
    await stopping;
    await broker.close();
    assert.equal(handled, 1);
    const deleted = aws.sqsCommands
      .filter((c) => c instanceof sqs.DeleteMessageCommand)
      .map((c) => c.input.ReceiptHandle);
    testMatch.same(deleted, ['r-1']);
    const givenBack = aws.sqsCommands
      .filter(
        (c): c is InstanceType<typeof sqs.ChangeMessageVisibilityCommand> =>
          c instanceof sqs.ChangeMessageVisibilityCommand && c.input.VisibilityTimeout === 0,
      )
      .map((c) => c.input.ReceiptHandle);
    testMatch.same(givenBack, ['r-2', 'r-3']);
  });
});

describe('en texts', () => {
  test('[broker-t44] every error class has a text', () => {
    const errors = (en as Record<string, Record<string, string> | undefined>)[
      'leyyo.broker.aws.error'
    ];
    assert.equal(typeof errors?.[BrokerEnvelopeInvalidError.name], 'string');
  });
});

/** A queue of the fake SQS: its attributes (the policy among them) and its tags. */
interface FakeQueue {
  attributes: Record<string, string>;
  tags: Record<string, string>;
}

/** An AWS error as the SDK throws it, told apart by its name. */
const awsError = (name: string): Error => Object.assign(new Error(name), { name });

/**
 * SQS and SNS of an account: queues with their tags and policies, topics with their
 * subscriptions, the commands sent by name; the commands named in `denied` fail with
 * `AccessDenied`.
 */
const fakeAccount = (denied: ReadonlySet<string> = new Set()) => {
  const region = 'arn:aws:sns:eu-central-1:123456789012';
  const queues = new Map<string, FakeQueue>();
  const subscriptions = new Map<string, { topicArn: string; endpoint: string }>();
  const calls: { name: string; input: Record<string, unknown> }[] = [];
  const urlOf = (name: string) => `https://sqs.eu-central-1.amazonaws.com/123456789012/${name}`;
  const nameOf = (url: string) => url.slice(url.lastIndexOf('/') + 1);
  const queueArnOf = (name: string) => `arn:aws:sqs:eu-central-1:123456789012:${name}`;
  const topicArnOf = (topic: string) => `${region}:${BrokerAws.topicNameOf(topic)}`;
  const subscribe = (topicArn: string, endpoint: string): string => {
    for (const [arn, s] of subscriptions) {
      if (s.topicArn === topicArn && s.endpoint === endpoint) {
        return arn;
      }
    }
    const arn = `${topicArn}:sub-${String(subscriptions.size + 1)}`;
    subscriptions.set(arn, { topicArn, endpoint });
    return arn;
  };
  /** Adds a queue of another instance, subscribed to the topics, with these tags. */
  const add = (name: string, tags: Record<string, string>, topics: readonly string[] = []) => {
    const sources = topics.map(topicArnOf);
    queues.set(urlOf(name), {
      attributes: {
        MessageRetentionPeriod: '1209600',
        Policy: JSON.stringify({
          Statement: [{ Condition: { ArnEquals: { 'aws:SourceArn': sources } } }],
        }),
      },
      tags: { ...tags },
    });
    for (const arn of sources) {
      subscribe(arn, queueArnOf(name));
    }
  };
  const record = (command: object) => {
    const name = command.constructor.name;
    calls.push({ name, input: (command as { input: Record<string, unknown> }).input });
    return denied.has(name) ? Promise.reject(awsError('AccessDenied')) : undefined;
  };
  vi.spyOn(sns.SNSClient.prototype, 'send').mockImplementation(((command: object) => {
    const refused = record(command);
    if (refused !== undefined) {
      return refused;
    }
    if (command instanceof sns.CreateTopicCommand) {
      return Promise.resolve({ TopicArn: `${region}:${command.input.Name ?? ''}` });
    }
    if (command instanceof sns.SubscribeCommand) {
      const arn = subscribe(command.input.TopicArn ?? '', command.input.Endpoint ?? '');
      return Promise.resolve({ SubscriptionArn: arn });
    }
    if (command instanceof sns.ListSubscriptionsByTopicCommand) {
      const found = [...subscriptions]
        .filter(([, s]) => s.topicArn === command.input.TopicArn)
        .map(([arn, s]) => ({ SubscriptionArn: arn, Endpoint: s.endpoint, Protocol: 'sqs' }));
      return Promise.resolve({ Subscriptions: found });
    }
    if (command instanceof sns.UnsubscribeCommand) {
      subscriptions.delete(command.input.SubscriptionArn ?? '');
    }
    return Promise.resolve({});
  }) as never);
  vi.spyOn(sqs.SQSClient.prototype, 'send').mockImplementation(((
    command: object,
    options?: { abortSignal?: AbortSignal },
  ) => {
    const refused = record(command);
    if (refused !== undefined) {
      return refused;
    }
    if (command instanceof sqs.CreateQueueCommand) {
      const url = urlOf(command.input.QueueName ?? '');
      const attributes = command.input.Attributes ?? {};
      const found = queues.get(url);
      if (found === undefined) {
        queues.set(url, { attributes: { ...attributes }, tags: {} });
      } else if (
        Object.entries(attributes).some(([key, value]) => found.attributes[key] !== value)
      ) {
        return Promise.reject(awsError('QueueNameExists'));
      }
      return Promise.resolve({ QueueUrl: url });
    }
    if (command instanceof sqs.GetQueueUrlCommand) {
      const url = urlOf(command.input.QueueName ?? '');
      return queues.has(url)
        ? Promise.resolve({ QueueUrl: url })
        : Promise.reject(awsError('QueueDoesNotExist'));
    }
    const url = (command as { input: { QueueUrl?: string } }).input.QueueUrl ?? '';
    const queue = queues.get(url);
    if (command instanceof sqs.ListQueuesCommand) {
      const prefix = command.input.QueueNamePrefix ?? '';
      const after = command.input.NextToken ?? '';
      const names = [...queues.keys()]
        .map(nameOf)
        .filter((n) => n.startsWith(prefix) && n > after)
        .sort();
      const max = command.input.MaxResults ?? 1000;
      const page = names.slice(0, max);
      return Promise.resolve({
        QueueUrls: page.map(urlOf),
        ...(names.length > max ? { NextToken: page.at(-1) } : {}),
      });
    }
    if (command instanceof sqs.ReceiveMessageCommand) {
      if (queue === undefined) {
        return Promise.reject(awsError('QueueDoesNotExist'));
      }
      // A long poll that ends after its wait, or when the consumer stops.
      return new Promise((resolve) => {
        const timer = setTimeout(
          () => {
            resolve({ Messages: [] });
          },
          (command.input.WaitTimeSeconds ?? 0) * 1000,
        );
        options?.abortSignal?.addEventListener('abort', () => {
          clearTimeout(timer);
          resolve({ Messages: [] });
        });
      });
    }
    if (queue === undefined) {
      return Promise.reject(awsError('QueueDoesNotExist'));
    }
    if (command instanceof sqs.GetQueueAttributesCommand) {
      return Promise.resolve({
        Attributes: { QueueArn: queueArnOf(nameOf(url)), ...queue.attributes },
      });
    }
    if (command instanceof sqs.SetQueueAttributesCommand) {
      Object.assign(queue.attributes, command.input.Attributes);
    }
    if (command instanceof sqs.TagQueueCommand) {
      Object.assign(queue.tags, command.input.Tags);
    }
    if (command instanceof sqs.ListQueueTagsCommand) {
      return Promise.resolve({ Tags: { ...queue.tags } });
    }
    if (command instanceof sqs.DeleteQueueCommand) {
      queues.delete(url);
    }
    return Promise.resolve({});
  }) as never);
  return { queues, subscriptions, calls, add, urlOf, queueArnOf, topicArnOf };
};

/** The tags of a broadcast queue of `instance` in `billing.cache-clear`, last seen `agoMs` ago. */
const broadcastTags = (instance: string, agoMs: number) => ({
  'leyyo:broadcast': 'true',
  'leyyo:group': 'billing.cache-clear',
  'leyyo:instance': instance,
  'leyyo:seen': String(Date.now() - agoMs),
});

/** A broadcast consumer of `billing.cache-clear` on the pod `pod-a`. */
const broadcastOf = (broker: unknown, isBroadcast = true) =>
  (broker as Consuming).consume({
    group: isBroadcast ? 'billing.cache-clear.pod-a' : 'billing.invoices',
    topics: ['orders.order-created'],
    fromBeginning: false,
    isBroadcast,
    onMessage: () => Promise.resolve(),
  });

const HOUR = 3_600_000;

describe('broadcast queues of gone instances', () => {
  afterEach(() => {
    vi.useRealTimers();
    logger.$testReset();
  });

  test('[broker-t45] a broadcast queue is tagged with its group, instance and heartbeat, and keeps messages an hour', async () => {
    const aws = fakeAccount();
    const broker = BrokerAws.create('tagged').configure({ region: 'eu-central-1' }).attach();
    await broker.connect();
    const before = Date.now();
    const broadcast = await broadcastOf(broker);
    const shared = await broadcastOf(broker, false);
    const own = aws.queues.get(aws.urlOf('billing_cache-clear_pod-a.fifo'));
    testMatch.like(own?.tags, {
      'leyyo:broadcast': 'true',
      'leyyo:group': 'billing.cache-clear',
      'leyyo:instance': 'pod-a',
    });
    assert.ok(Number(own?.tags['leyyo:seen']) >= before);
    assert.equal(own?.attributes['MessageRetentionPeriod'], '3600');
    const group = aws.queues.get(aws.urlOf('billing_invoices.fifo'));
    testMatch.same(group?.tags, {});
    assert.equal(group?.attributes['MessageRetentionPeriod'], '1209600');
    await broadcast.stop();
    await shared.stop();
    await broker.close();
    assert.equal(aws.queues.has(aws.urlOf('billing_cache-clear_pod-a.fifo')), false);
  });

  test('[broker-t46] the heartbeat renews the seen tag of the running queues, and stops with them', async () => {
    vi.useFakeTimers();
    const aws = fakeAccount();
    const broker = BrokerAws.create('beat').configure({ region: 'eu-central-1' }).attach();
    await broker.connect();
    const consumer = await broadcastOf(broker);
    const url = aws.urlOf('billing_cache-clear_pod-a.fifo');
    const first = Number(aws.queues.get(url)?.tags['leyyo:seen']);
    await vi.advanceTimersByTimeAsync(5 * 60_000 + 1000);
    assert.ok(Number(aws.queues.get(url)?.tags['leyyo:seen']) >= first + 5 * 60_000);
    await consumer.stop();
    await broker.close();
    const tags = aws.calls.filter((c) => c.name === 'TagQueueCommand').length;
    await vi.advanceTimersByTimeAsync(HOUR);
    assert.equal(aws.calls.filter((c) => c.name === 'TagQueueCommand').length, tags);
  });

  test('[broker-t47] a stale queue of another instance is removed with its subscription; fresh, own, untagged and foreign ones stay', async () => {
    vi.useFakeTimers();
    const aws = fakeAccount();
    const topics = ['orders.order-created'];
    aws.add('billing_cache-clear_pod-b.fifo', broadcastTags('pod-b', 2 * HOUR), topics);
    aws.add('billing_cache-clear_pod-c.fifo', broadcastTags('pod-c', 10 * 60_000), topics);
    aws.add('billing_cache-clear_pod-d.fifo', {}, topics);
    aws.add('billing_other_pod-a.fifo', { ...broadcastTags('pod-a', 2 * HOUR) }, topics);
    aws.add('orders_cache-clear_pod-e.fifo', broadcastTags('pod-e', 2 * HOUR), topics);
    const lines = logger.$testCapture();
    const broker = BrokerAws.create('reaper').configure({ region: 'eu-central-1' }).attach();
    await broker.connect();
    const consumer = await broadcastOf(broker);
    // The first run comes within a minute of the start.
    await vi.advanceTimersByTimeAsync(61_000);
    const names = [...aws.queues.keys()].map((u) => u.slice(u.lastIndexOf('/') + 1)).sort();
    testMatch.same(names, [
      'billing_cache-clear_pod-a.fifo',
      'billing_cache-clear_pod-c.fifo',
      'billing_cache-clear_pod-d.fifo',
      'billing_other_pod-a.fifo',
      'orders_cache-clear_pod-e.fifo',
    ]);
    const endpoints = [...aws.subscriptions.values()].map((s) => s.endpoint);
    assert.ok(!endpoints.includes(aws.queueArnOf('billing_cache-clear_pod-b.fifo')));
    assert.ok(endpoints.includes(aws.queueArnOf('billing_cache-clear_pod-c.fifo')));
    const removed = lines.filter(
      (l) => l.message === 'a broadcast queue of a gone instance is removed',
    );
    testMatch.same(
      removed.map((l) => [l.level, l.fields?.['queue']]),
      [['info', 'billing_cache-clear_pod-b.fifo']],
    );
    await consumer.stop();
    await broker.close();
  });

  test('[broker-t369] on an isolate the heartbeat and the reaper wait for the due work of backgroundWork, and stop with the broker', async () => {
    vi.useFakeTimers();
    backgroundWork.use(isolateBackgroundWorkHost);
    onTestFinished(() => {
      backgroundWork.$testReset();
    });
    const aws = fakeAccount();
    aws.add('billing_cache-clear_pod-b.fifo', broadcastTags('pod-b', 2 * HOUR), [
      'orders.order-created',
    ]);
    const broker = BrokerAws.create('isolate').configure({ region: 'eu-central-1' }).attach();
    await broker.connect();
    const consumer = await broadcastOf(broker);
    const tags = () => aws.calls.filter((c) => c.name === 'TagQueueCommand').length;
    const adopted = tags();
    // No timer of its own: an hour passes without a tag or a run of the reaper.
    await vi.advanceTimersByTimeAsync(HOUR);
    assert.equal(tags(), adopted);
    assert.equal(aws.queues.has(aws.urlOf('billing_cache-clear_pod-b.fifo')), true);
    await backgroundWork.runDue(new Date(Date.now() + HOUR));
    assert.equal(tags(), adopted + 1);
    assert.equal(aws.queues.has(aws.urlOf('billing_cache-clear_pod-b.fifo')), false);
    await consumer.stop();
    await broker.close();
    const closed = tags();
    await backgroundWork.runDue(new Date(Date.now() + 10 * HOUR));
    assert.equal(tags(), closed);
  });

  test('[broker-t401] on Node.js the timers of the heartbeat and the reaper never keep the process alive', async () => {
    fakeAccount();
    const timers: unknown[] = [];
    const realInterval = globalThis.setInterval;
    const realTimeout = globalThis.setTimeout;
    vi.spyOn(globalThis, 'setInterval').mockImplementation(((
      ...args: Parameters<typeof setInterval>
    ) => {
      const timer = realInterval(...args);
      timers.push(timer);
      return timer;
    }) as typeof setInterval);
    vi.spyOn(globalThis, 'setTimeout').mockImplementation(((
      ...args: Parameters<typeof setTimeout>
    ) => {
      const timer = realTimeout(...args);
      timers.push(timer);
      return timer;
    }) as typeof setTimeout);
    // The timers each run of backgroundWork made, by the name of the run.
    const made = new Map<string, unknown[]>();
    for (const method of ['every', 'retryLater'] as const) {
      const original = backgroundWork[method].bind(backgroundWork);
      vi.spyOn(backgroundWork, method).mockImplementation(((
        name: string,
        delayMs: number,
        run: () => Promise<void>,
      ) => {
        const before = timers.length;
        const stop = original(name, delayMs, run);
        made.set(name, timers.slice(before));
        return stop;
      }) as never);
    }
    const broker = BrokerAws.create('unref').configure({ region: 'eu-central-1' }).attach();
    await broker.connect();
    const consumer = await broadcastOf(broker);
    try {
      testMatch.same([...made.keys()].filter((n) => n.startsWith('leyyo.broker.aws.')).sort(), [
        'leyyo.broker.aws.BroadcastQueues.heartbeat',
        'leyyo.broker.aws.BroadcastQueues.reap',
      ]);
      for (const [name, own] of made) {
        assert.equal(own.length, 1, name);
        assert.equal((own[0] as { hasRef(): boolean }).hasRef(), false, name);
      }
    } finally {
      await consumer.stop();
      await broker.close();
    }
  });

  test('[broker-t48] missing permissions are logged and never break the consumer', async () => {
    vi.useFakeTimers();
    const aws = fakeAccount(
      new Set(['TagQueueCommand', 'ListQueueTagsCommand', 'ListQueuesCommand']),
    );
    aws.add('billing_cache-clear_pod-b.fifo', broadcastTags('pod-b', 2 * HOUR));
    const lines = logger.$testCapture();
    const broker = BrokerAws.create('denied').configure({ region: 'eu-central-1' }).attach();
    await broker.connect();
    const consumer = await broadcastOf(broker);
    await vi.advanceTimersByTimeAsync(61_000);
    assert.equal(aws.queues.has(aws.urlOf('billing_cache-clear_pod-b.fifo')), true);
    const warned = lines.filter((l) => l.level === 'warn').map((l) => l.message);
    assert.ok(warned.includes('a broadcast queue could not be marked as alive'));
    assert.ok(warned.includes('the broadcast queues of gone instances could not be listed'));
    // The consumer still reads its queue.
    const receives = aws.calls.filter((c) => c.name === 'ReceiveMessageCommand');
    assert.ok(receives.length > 0);
    await consumer.stop();
    await broker.close();
    assert.equal(aws.queues.has(aws.urlOf('billing_cache-clear_pod-a.fifo')), false);
  });

  test('[broker-t49] a run looks at broadcastReapMax queues at most, and the next run goes on from there', async () => {
    vi.useFakeTimers();
    const aws = fakeAccount();
    for (let index = 0; index < 150; index++) {
      aws.add(
        `billing_cache-clear_pod-x${String(index).padStart(3, '0')}.fifo`,
        broadcastTags(`pod-x${String(index)}`, 2 * HOUR),
      );
    }
    const broker = BrokerAws.create('paged')
      .configure({ region: 'eu-central-1', broadcastReapMax: 40 })
      .attach();
    await broker.connect();
    const consumer = await broadcastOf(broker);
    const stale = () => aws.queues.size - 1;
    await vi.advanceTimersByTimeAsync(61_000);
    // The own queue comes first and counts.
    assert.equal(stale(), 150 - 39);
    const lists = aws.calls.filter((c) => c.name === 'ListQueuesCommand');
    assert.equal(
      lists.every((c) => (c.input['MaxResults'] as number) <= 40),
      true,
    );
    await vi.advanceTimersByTimeAsync(38 * 60_000);
    assert.equal(stale(), 150 - 39 - 40);
    await consumer.stop();
    await broker.close();
  });

  test('[broker-t50] a stale time not above twice the heartbeat stops the connect', async () => {
    fakeAccount();
    const broker = BrokerAws.create('short')
      .configure({
        region: 'eu-central-1',
        broadcastHeartbeatMs: 10 * 60_000,
        broadcastStaleMs: 15 * 60_000,
      })
      .attach();
    await assert.rejects(
      broker.connect(),
      testMatch.error({
        code: 'leyyo.broker.aws.broadcast-stale-too-short',
      }),
    );
  });

  test('[broker-t51] a queue that exists with other attributes is taken over and set to the new ones', async () => {
    const aws = fakeAccount();
    aws.add('billing_cache-clear_pod-a.fifo', {});
    const broker = BrokerAws.create('reused').configure({ region: 'eu-central-1' }).attach();
    await broker.connect();
    const consumer = await broadcastOf(broker);
    const own = aws.queues.get(aws.urlOf('billing_cache-clear_pod-a.fifo'));
    assert.equal(own?.attributes['MessageRetentionPeriod'], '3600');
    assert.equal(own.tags['leyyo:instance'], 'pod-a');
    await consumer.stop();
    await broker.close();
  });

  test('[broker-t52] broadcastReapIntervalMs 0 turns the reaper off', async () => {
    vi.useFakeTimers();
    const aws = fakeAccount();
    aws.add('billing_cache-clear_pod-b.fifo', broadcastTags('pod-b', 2 * HOUR));
    const broker = BrokerAws.create('off')
      .configure({ region: 'eu-central-1', broadcastReapIntervalMs: 0 })
      .attach();
    await broker.connect();
    const consumer = await broadcastOf(broker);
    await vi.advanceTimersByTimeAsync(2 * HOUR);
    assert.equal(
      aws.calls.some((c) => c.name === 'ListQueuesCommand'),
      false,
    );
    assert.equal(aws.queues.has(aws.urlOf('billing_cache-clear_pod-b.fifo')), true);
    await consumer.stop();
    await broker.close();
  });

  test('[broker-t53] a queue that may not be removed is logged, and the run goes on with the next', async () => {
    vi.useFakeTimers();
    const aws = fakeAccount(new Set(['UnsubscribeCommand']));
    const topics = ['orders.order-created'];
    aws.add('billing_cache-clear_pod-b.fifo', broadcastTags('pod-b', 2 * HOUR), topics);
    aws.add('billing_cache-clear_pod-c.fifo', broadcastTags('pod-c', 2 * HOUR), topics);
    const lines = logger.$testCapture();
    const broker = BrokerAws.create('partly').configure({ region: 'eu-central-1' }).attach();
    await broker.connect();
    const consumer = await broadcastOf(broker);
    await vi.advanceTimersByTimeAsync(61_000);
    assert.equal(aws.queues.has(aws.urlOf('billing_cache-clear_pod-b.fifo')), false);
    assert.equal(aws.queues.has(aws.urlOf('billing_cache-clear_pod-c.fifo')), false);
    const warned = lines.filter(
      (l) => l.message === 'a subscription of a removed broadcast queue could not be removed',
    );
    assert.equal(warned.length, 2);
    await consumer.stop();
    await broker.close();
  });

  test('[broker-t54] a queue removed under its running consumer is created, subscribed and tagged again', async () => {
    vi.useFakeTimers();
    const aws = fakeAccount();
    const lines = logger.$testCapture();
    const broker = BrokerAws.create('back').configure({ region: 'eu-central-1' }).attach();
    await broker.connect();
    const consumer = await broadcastOf(broker);
    const url = aws.urlOf('billing_cache-clear_pod-a.fifo');
    const endpoint = aws.queueArnOf('billing_cache-clear_pod-a.fifo');
    // What the reaper of another instance does after a long outage of this one.
    aws.queues.delete(url);
    for (const [arn, s] of aws.subscriptions) {
      if (s.endpoint === endpoint) {
        aws.subscriptions.delete(arn);
      }
    }
    await vi.advanceTimersByTimeAsync(21_000);
    testMatch.like(aws.queues.get(url)?.tags, { 'leyyo:instance': 'pod-a' });
    assert.ok([...aws.subscriptions.values()].some((s) => s.endpoint === endpoint));
    assert.ok(
      lines.some((l) => l.message === 'the queue of a consumer was gone; it is created again'),
    );
    await consumer.stop();
    await broker.close();
  });
});

describe('failures of SNS and SQS', () => {
  test('[broker-t55] throttling, a timeout and a message too large fail the call only; the rest marks the broker down', () => {
    const broker = BrokerAws.create('limits').configure({}).attach();
    const map = (e: unknown): unknown =>
      (broker as unknown as { mapError(e: unknown, op: string): unknown }).mapError(e, 'publish');
    const failure = (name: string, message = name, status = 400): Error =>
      Object.assign(new Error(message), { name, $metadata: { httpStatusCode: status } });
    const busy = map(failure('ThrottledException'));
    assert.ok(busy instanceof BrokerQuotaError);
    assert.equal(busy.params['$status'], 429);
    assert.ok(map(failure('KMSThrottlingException')) instanceof BrokerQuotaError);
    assert.ok(map(failure('SomethingNew', 'slow down', 429)) instanceof BrokerQuotaError);
    assert.ok(map(failure('TimeoutError')) instanceof BrokerTimeoutError);
    const big = map(failure('InvalidParameterException', 'Invalid parameter: Message too long'));
    assert.ok(big instanceof BrokerMessageTooLargeError);
    assert.equal(big.params['$status'], 413);
    assert.ok(
      map(failure('InvalidParameterException', 'Invalid parameter: TopicArn')) instanceof
        BrokerUnavailableError,
    );
    assert.ok(map(failure('InternalError', 'oops', 500)) instanceof BrokerUnavailableError);
  });
});

describe('a consumer whose loop fails', () => {
  test('[broker-t56] a loop that ends with an error is logged, never an unhandled rejection, and the stop ends', async () => {
    const broker = BrokerAws.create('broken').configure({}).attach();
    const inner = broker as unknown as {
      _client: unknown;
      _bind(): Promise<{ url: string; subscriptions: string[] }>;
      _loop(): Promise<void>;
      consume(options: object): Promise<{ stop(): Promise<void> }>;
    };
    inner._client = { sns: {}, sqs: {} };
    inner._bind = () => Promise.resolve({ url: 'https://sqs/q', subscriptions: [] });
    inner._loop = () => Promise.reject(new Error('the client went away'));
    const unhandled: unknown[] = [];
    const onUnhandled = (e: unknown): void => void unhandled.push(e);
    process.on('unhandledRejection', onUnhandled);
    try {
      const consumer = await inner.consume({
        group: 'billing.invoices',
        topics: ['orders.order-created'],
        fromBeginning: false,
        isBroadcast: false,
        onMessage: () => Promise.resolve(),
      });
      await testTool.settle(20);
      await consumer.stop();
    } finally {
      process.off('unhandledRejection', onUnhandled);
      inner._client = undefined;
    }
    testMatch.same(unhandled, []);
  });
});

describe('the health check, refused grants and failed receives', () => {
  test('[broker-t57] the health check asks SNS for its topics; refused credentials or grants are BrokerAuthenticationError', async () => {
    const broker = BrokerAws.create('pinged').configure({}).attach();
    const inner = broker as unknown as { _client: unknown };
    const asked: unknown[] = [];
    inner._client = {
      sqs: {},
      sns: {
        send: (command: unknown) => {
          asked.push(command);
          return Promise.resolve({});
        },
      },
    };
    try {
      await broker.ping();
      assert.equal(asked.length, 1);
      assert.ok(asked[0] instanceof sns.ListTopicsCommand);
    } finally {
      inner._client = undefined;
    }
    const map = (e: unknown): unknown =>
      (broker as unknown as { mapError(e: unknown, op: string): unknown }).mapError(e, 'publish');
    for (const name of ['AccessDenied', 'AuthorizationError', 'InvalidClientTokenId']) {
      assert.ok(
        map(Object.assign(new Error('refused'), { name })) instanceof BrokerAuthenticationError,
        name,
      );
    }
  });

  test('[broker-t58] a failed receive reports the broker down; the next receive that works reports it up', async () => {
    connections.markOptional('broker', 'receiving');
    const broker = BrokerAws.create('receiving').configure({}).attach();
    await connections.open({
      area: 'broker',
      name: 'receiving',
      open: () => Promise.resolve(),
      unavailable: () => new BrokerUnavailableError({ connection: 'receiving', op: 'down' }),
    });
    const inner = broker as unknown as {
      _client: unknown;
      retryDelayOf(failures: number): number;
      _loop(
        url: string,
        rebind: () => Promise<string>,
        options: object,
        signal: AbortSignal,
      ): Promise<void>;
    };
    const states: boolean[] = [];
    const stop = new AbortController();
    let receives = 0;
    inner.retryDelayOf = () => 1;
    inner._client = {
      sns: {},
      sqs: {
        send: () => {
          receives++;
          if (receives === 1) {
            return Promise.reject(Object.assign(new Error('socket hang up'), { name: 'Error' }));
          }
          states.push(connections.find('broker', 'receiving')?.isUp ?? true);
          if (receives === 2) {
            return Promise.resolve({ Messages: [] });
          }
          states.push(connections.find('broker', 'receiving')?.isUp ?? false);
          stop.abort();
          return Promise.resolve({ Messages: [] });
        },
      },
    };
    try {
      await inner._loop(
        'https://sqs/q',
        () => Promise.resolve('https://sqs/q'),
        { group: 'billing.invoices', topics: ['orders.order-created'] },
        stop.signal,
      );
      testMatch.same(states, [false, true, true]);
    } finally {
      inner._client = undefined;
      connections.$testReset();
    }
  });
});

describe('FIFO order within a batch', () => {
  test('[broker-t59] a message that fails back holds back the later messages of its group in the batch; other groups go on', async () => {
    const broker = BrokerAws.create('ordered').configure({}).attach();
    const envelope = (data: string): string =>
      JSON.stringify({
        TopicArn: 'arn:aws:sns:us-east-1:1:orders_order-created.fifo',
        Message: JSON.stringify(data),
        MessageAttributes: { headers: { Value: '{}' } },
      });
    const batch = [
      { ReceiptHandle: 'a1', Body: envelope('a1'), Attributes: { MessageGroupId: 'a' } },
      { ReceiptHandle: 'b1', Body: envelope('b1'), Attributes: { MessageGroupId: 'b' } },
      { ReceiptHandle: 'a2', Body: envelope('a2'), Attributes: { MessageGroupId: 'a' } },
    ];
    const released: string[] = [];
    const deleted: string[] = [];
    const handled: string[] = [];
    const stop = new AbortController();
    const inner = broker as unknown as {
      _client: unknown;
      _loop(
        url: string,
        rebind: () => Promise<string>,
        options: object,
        signal: AbortSignal,
      ): Promise<void>;
    };
    let receives = 0;
    inner._client = {
      sns: {},
      sqs: {
        send: (command: { input: { ReceiptHandle?: string; VisibilityTimeout?: number } }) => {
          if (command instanceof sqs.ReceiveMessageCommand) {
            receives++;
            if (receives > 1) {
              stop.abort();
              return Promise.resolve({ Messages: [] });
            }
            return Promise.resolve({ Messages: batch });
          }
          if (command instanceof sqs.DeleteMessageCommand) {
            deleted.push(command.input.ReceiptHandle ?? '');
          }
          if (
            command instanceof sqs.ChangeMessageVisibilityCommand &&
            command.input.VisibilityTimeout === 0
          ) {
            released.push(command.input.ReceiptHandle ?? '');
          }
          return Promise.resolve({});
        },
      },
    };
    try {
      await inner._loop(
        'https://sqs/q.fifo',
        () => Promise.resolve('https://sqs/q.fifo'),
        {
          group: 'billing.invoices',
          topics: ['orders.order-created'],
          onMessage: (_topic: string, wire: { value: string }) => {
            const data = JSON.parse(wire.value) as string;
            handled.push(data);
            return data === 'a1' ? Promise.reject(new Error('not now')) : Promise.resolve();
          },
        },
        stop.signal,
      );
      testMatch.same(handled, ['a1', 'b1']);
      testMatch.same(deleted, ['b1']);
      testMatch.same(released, ['a1', 'a2']);
    } finally {
      inner._client = undefined;
    }
  });
});

describe('calls of a consumer outside the base', () => {
  test('[broker-t60] a delete that never answers is cut at callTimeoutMs; the loop goes on, the broker stays up', async () => {
    const broker = BrokerAws.create('half-open').configure({ callTimeoutMs: 50 }).attach();
    const envelope = JSON.stringify({
      TopicArn: 'arn:aws:sns:us-east-1:1:orders_order-created.fifo',
      Message: JSON.stringify('a1'),
      MessageAttributes: { headers: { Value: '{}' } },
    });
    const stop = new AbortController();
    const cut: unknown[] = [];
    const inner = broker as unknown as {
      _client: unknown;
      _loop(
        url: string,
        rebind: () => Promise<string>,
        options: object,
        signal: AbortSignal,
      ): Promise<void>;
      mapError(e: unknown, op: string): unknown;
    };
    let receives = 0;
    inner._client = {
      sns: {},
      sqs: {
        send: (command: unknown, options?: { abortSignal?: AbortSignal }) => {
          if (command instanceof sqs.ReceiveMessageCommand) {
            receives++;
            if (receives > 1) {
              stop.abort();
              return Promise.resolve({ Messages: [] });
            }
            return Promise.resolve({ Messages: [{ ReceiptHandle: 'a1', Body: envelope }] });
          }
          if (command instanceof sqs.DeleteMessageCommand) {
            // A half-open socket: only the signal ends it, as the SDK does.
            return new Promise((_resolve, reject) => {
              options?.abortSignal?.addEventListener('abort', () => {
                const aborted = Object.assign(new Error('Request aborted'), {
                  name: 'AbortError',
                  cause: options.abortSignal?.reason as unknown,
                });
                cut.push(aborted);
                reject(aborted);
              });
            });
          }
          return Promise.resolve({});
        },
      },
    };
    try {
      await inner._loop(
        'https://sqs/q.fifo',
        () => Promise.resolve('https://sqs/q.fifo'),
        {
          group: 'billing.invoices',
          topics: ['orders.order-created'],
          onMessage: () => Promise.resolve(),
        },
        stop.signal,
      );
      assert.equal(receives, 2);
      assert.equal(cut.length, 1);
      assert.ok(inner.mapError(cut[0], 'delete') instanceof BrokerTimeoutError);
    } finally {
      inner._client = undefined;
    }
  });
});

describe('a message that cannot be kept hidden', () => {
  test('[broker-t61] its lease is lost before it shows again: the handler is told, the message is not deleted', async () => {
    vi.useFakeTimers();
    const broker = BrokerAws.create('fenced').configure({ visibilitySeconds: 60 }).attach();
    const envelope = JSON.stringify({
      TopicArn: 'arn:aws:sns:us-east-1:1:orders_order-created.fifo',
      Message: JSON.stringify('a1'),
      MessageAttributes: { headers: { Value: '{}' } },
    });
    const stop = new AbortController();
    const commands: string[] = [];
    const inner = broker as unknown as {
      _client: unknown;
      _loop(
        url: string,
        rebind: () => Promise<string>,
        options: object,
        signal: AbortSignal,
      ): Promise<void>;
    };
    let receives = 0;
    inner._client = {
      sns: {},
      sqs: {
        send: (command: {
          constructor: { name: string };
          input: { VisibilityTimeout?: number };
        }) => {
          commands.push(`${command.constructor.name}:${String(command.input.VisibilityTimeout)}`);
          if (command instanceof sqs.ReceiveMessageCommand) {
            receives++;
            if (receives > 1) {
              stop.abort();
              return Promise.resolve({ Messages: [] });
            }
            return Promise.resolve({ Messages: [{ ReceiptHandle: 'a1', Body: envelope }] });
          }
          if (
            command instanceof sqs.ChangeMessageVisibilityCommand &&
            command.input.VisibilityTimeout === 60
          ) {
            return Promise.reject(Object.assign(new Error('throttled'), { name: 'Throttling' }));
          }
          return Promise.resolve({});
        },
      },
    };
    const lines = logger.$testCapture();
    const reasons: unknown[] = [];
    try {
      const looping = inner._loop(
        'https://sqs/q.fifo',
        () => Promise.resolve('https://sqs/q.fifo'),
        {
          group: 'billing.invoices',
          topics: ['orders.order-created'],
          onMessage: (_topic: string, wire: { leaseLost?: AbortSignal }) =>
            new Promise<void>((_resolve, reject) => {
              wire.leaseLost?.addEventListener('abort', () => {
                reasons.push(wire.leaseLost?.reason as unknown);
                reject(wire.leaseLost?.reason as Error);
              });
            }),
        },
        stop.signal,
      );
      // Extensions every 20 s fail; at 40 s none worked for 60 s less one interval.
      await vi.advanceTimersByTimeAsync(20_500);
      assert.equal(reasons.length, 0);
      await vi.advanceTimersByTimeAsync(20_000);
      await looping;
      assert.equal(reasons.length, 1);
      assert.ok(reasons[0] instanceof BrokerUnavailableError);
      assert.equal(commands.includes('DeleteMessageCommand:undefined'), false);
      assert.equal(
        lines.filter(
          (l) => l.message === 'a message could not be kept hidden; its handler is stopped',
        ).length,
        1,
      );
    } finally {
      logger.$testReset();
      inner._client = undefined;
      vi.useRealTimers();
    }
  });

  test('[broker-t62] a visibility that is no multiple of 3 s keeps whole-millisecond timers, and a tick never throws', async () => {
    vi.useFakeTimers();
    const broker = BrokerAws.create('fraction').configure({ visibilitySeconds: 4 }).attach();
    const inner = broker as unknown as {
      _client: unknown;
      _keep(
        url: string,
        receipt: string,
        group: string,
      ): { readonly lost: AbortSignal; readonly stop: () => void };
    };
    let sends = 0;
    inner._client = {
      sns: {},
      sqs: {
        send: (_command: unknown, options: { abortSignal?: AbortSignal }) => {
          sends++;
          assert.ok(options.abortSignal instanceof AbortSignal);
          if (sends === 2) {
            // A library that throws instead of rejecting.
            throw new Error('broken client');
          }
          return Promise.resolve({});
        },
      },
    };
    const lines = logger.$testCapture();
    try {
      const kept = inner._keep('https://sqs/q.fifo', 'r-1', 'billing.invoices');
      // 4 s / 3 is 1333.3 ms: the interval and the timeout of an extension are floored.
      await vi.advanceTimersByTimeAsync(1_333);
      assert.equal(sends, 1);
      await vi.advanceTimersByTimeAsync(1_333);
      assert.equal(sends, 2);
      assert.equal(lines.filter((l) => l.message === 'could not keep a message hidden').length, 1);
      await vi.advanceTimersByTimeAsync(1_333);
      assert.equal(sends, 3);
      assert.equal(kept.lost.aborted, false);
      kept.stop();
    } finally {
      logger.$testReset();
      inner._client = undefined;
      vi.useRealTimers();
    }
  });
});

describe('names SNS and SQS answer with', () => {
  test('[broker-t63] a topic created without an ARN is refused and never cached; the next call asks again', async () => {
    const broker = BrokerAws.create('no-arn').configure({ region: 'eu-central-1' }).attach();
    const inner = broker as unknown as {
      _client: unknown;
      _arnOf(topic: string): Promise<string>;
    };
    let creates = 0;
    inner._client = {
      sqs: {},
      sns: {
        send: (command: unknown) => {
          if (command instanceof sns.CreateTopicCommand) {
            creates++;
            return Promise.resolve(
              creates === 1 ? {} : { TopicArn: 'arn:aws:sns:eu-central-1:1:orders' },
            );
          }
          return Promise.resolve({});
        },
      },
    };
    try {
      await assert.rejects(inner._arnOf('orders.order-created'), BrokerUnavailableError);
      assert.equal(await inner._arnOf('orders.order-created'), 'arn:aws:sns:eu-central-1:1:orders');
      assert.equal(await inner._arnOf('orders.order-created'), 'arn:aws:sns:eu-central-1:1:orders');
      assert.equal(creates, 2);
    } finally {
      inner._client = undefined;
    }
  });
});
