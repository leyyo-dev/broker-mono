import { describe } from 'vitest';
import { testTool } from '@leyyo/core/testing';
import { brokerSuite } from '@leyyo/broker-testing';
import { BrokerAws } from '@leyyo/broker-aws';
import { sns, sqs } from '@leyyo/broker-aws/sdk';
import { vitestKit } from '@leyyo/test/vitest';

// Runs against LocalStack (or another AWS endpoint) when BROKER_AWS_ENDPOINT is set, e.g.
// `ly-localstack`, `http://127.0.0.1:34566`; skipped otherwise. Every run uses topics and queues of its own and
// deletes them at the end.
const env = testTool.envOf('BROKER_AWS');
const endpoint = env['endpoint'];
const config = {
  region: env['region'] ?? 'us-east-1',
  ...(endpoint === undefined ? {} : { endpoint }),
  credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
};

describe.skipIf(endpoint === undefined)(
  'aws',
  () => {
    vitestKit.useRealRun({
      package: '@leyyo/broker-aws',
      target: 'LocalStack (localstack/localstack:latest)',
      kind: 'emulator',
    });
    brokerSuite(
      2,
      async (prefix) => {
        const broker = BrokerAws.create(prefix)
          .configure({ region: config.region, endpoint: endpoint ?? '' })
          .native({
            sns: { credentials: config.credentials },
            sqs: { credentials: config.credentials },
          })
          .attach();
        await broker.connect();
        return {
          broker,
          readsLag: true,
          // The suite closes the broker first, so the cleanup opens clients of its own.
          dispose: async (topics, groups) => {
            const snsClient = new sns.SNSClient(config);
            const sqsClient = new sqs.SQSClient(config);
            const queues = [...groups, ...topics.filter((t) => t.endsWith('.dlq'))];
            for (const name of new Set(queues.map((q) => BrokerAws.queueNameOf(q)))) {
              const found = await sqsClient
                .send(new sqs.GetQueueUrlCommand({ QueueName: name }))
                .catch(() => undefined);
              if (found?.QueueUrl !== undefined) {
                await sqsClient.send(new sqs.DeleteQueueCommand({ QueueUrl: found.QueueUrl }));
              }
            }
            const { Topics = [] } = await snsClient.send(new sns.ListTopicsCommand({}));
            const ours = new Set(topics.map((t) => BrokerAws.topicNameOf(t)));
            for (const { TopicArn } of Topics) {
              if (ours.has(TopicArn?.split(':').pop() ?? '')) {
                await snsClient.send(new sns.DeleteTopicCommand({ TopicArn }));
              }
            }
            snsClient.destroy();
            sqsClient.destroy();
          },
        };
      },
      30_000,
    );
  },
  180_000,
);
