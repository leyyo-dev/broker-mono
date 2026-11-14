import { afterEach, describe, expect, it, vi } from 'vitest';
import { config, DeveloperError, envSource, registry, Sealed, stereotypes } from '@leyyo/core';
import { brokers } from '@leyyo/broker';
import { BROKER_AWS_CONFIG, BrokerAws, BrokerAwsConfig, sns, sqs } from '@leyyo/broker-aws';

afterEach(() => {
  vi.restoreAllMocks();
  brokers.$testReset();
  config.$testReset();
  vi.unstubAllEnvs();
});

describe('[3.1] setup without AWS', () => {
  it('[3.1.1] the clients do not exist before connecting', () => {
    const broker = BrokerAws.create('early').configure({}).attach();
    expect(broker.isConnected).toBe(false);
    expect(() => broker.native).toThrow(
      expect.objectContaining({ code: 'leyyo.broker.not-open' }) as DeveloperError,
    );
  });

  it('[3.1.2] each setup method is called once', () => {
    const setup = BrokerAws.create('twice').configure({ region: 'eu-central-1' });
    expect(() => setup.configure({ region: 'us-east-1' })).toThrow(DeveloperError);
  });
});

describe('[3.2] names', () => {
  it('[3.2.1] topic and queue names use _ for the dots and end with .fifo by default', () => {
    expect(BrokerAws.topicNameOf('orders.order-created.dlq')).toBe('orders_order-created_dlq.fifo');
    expect(BrokerAws.queueNameOf('orders-service.billing', false)).toBe('orders-service_billing');
    expect(BrokerAws.topicOf('orders_order-created_dlq.fifo')).toBe('orders.order-created.dlq');
  });

  it('[3.2.2] a long queue name ends with a hash and stays within 80', () => {
    const group = `orders-service.billing.${'pod-'.repeat(20)}x`;
    const name = BrokerAws.queueNameOf(group);
    expect(name).toHaveLength(80);
    expect(name).toMatch(/_[0-9a-f]{8}\.fifo$/);
    expect(BrokerAws.queueNameOf(group)).toBe(name);
  });
});

describe('[3.3] stereotype', () => {
  it('[3.3.1] an attached AWS broker is a `broker:aws-sns`', () => {
    const broker = BrokerAws.create('typed').configure({}).attach();
    expect(stereotypes.of(broker)?.kind).toBe('broker');
    expect(stereotypes.of(broker)?.sub).toBe('aws-sns');
  });
});

describe('[3.4] config', () => {
  it('[3.4.1] BROKER_AWS_* wins over the SDK variables, which are aliases', () => {
    // The key itself would win over its alias.
    vi.stubEnv('BROKER_AWS_ENDPOINT', undefined);
    vi.stubEnv('AWS_REGION', 'eu-west-1');
    vi.stubEnv('AWS_ENDPOINT_URL', 'http://aws:4566');
    vi.stubEnv('BROKER_AWS_REGION', 'eu-central-1');
    vi.stubEnv('BROKER_AWS_FIFO', 'false');
    const main = BrokerAws.create().configure(BROKER_AWS_CONFIG).attach();
    config.load({ sources: [envSource()] });
    expect(main.$leyyo.options()).toMatchObject({
      region: 'eu-central-1',
      endpoint: 'http://aws:4566',
      fifo: false,
    });
  });
});

describe('[3.5] queue policy', () => {
  it('[3.5.1] only the topics of the group may write to a queue; new ones are added', async () => {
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
    expect(policy.Statement).toHaveLength(1);
    expect(policy.Statement[0]?.Condition).toEqual({
      ArnEquals: {
        'aws:SourceArn': [`${account}:${BrokerAws.topicNameOf('orders.order-created.dlq')}`, other],
      },
    });
    expect(policies.get(queue)).not.toContain('*');
    // The same topics again leave the policy as it is.
    await broker.ensureTopics(['orders.order-created.dlq']);
    expect(writes).toBe(1);
    await broker.close();
  });
});

describe('[3.6] sealed fields', () => {
  it('[3.6.1] the connection fields are sealed, so a change while running never touches them; tuning fields stay open', () => {
    const sealed = registry
      .decoratorsOf(BrokerAwsConfig, { def: registry.get(Sealed) })
      .map((e) => e.member)
      .sort();
    expect(sealed).toEqual(['endpoint', 'fifo', 'region']);
  });
});
