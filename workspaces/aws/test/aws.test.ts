import { describe } from 'vitest';
import { brokerSuite } from '@leyyo/broker/testing';
import { AwsSnsBroker, sns, sqs } from '@leyyo/broker-aws';

// Runs against LocalStack (or another AWS endpoint) when AWS_ENDPOINT_URL is set, e.g.
// `http://localhost:4566`; skipped otherwise. Every run uses topics and queues of its own and
// deletes them at the end.
const endpoint = process.env['AWS_ENDPOINT_URL'];
const config = {
  region: process.env['AWS_REGION'] ?? 'us-east-1',
  ...(endpoint === undefined ? {} : { endpoint }),
  credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
};

describe.skipIf(endpoint === undefined)(
  '[2] aws',
  () => {
    brokerSuite(
      2,
      async (prefix) => {
        const broker = AwsSnsBroker.create(prefix).aws(config).attach();
        await broker.connect();
        return {
          broker,
          // The suite closes the broker first, so the cleanup opens clients of its own.
          dispose: async (topics, groups) => {
            const snsClient = new sns.SNSClient(config);
            const sqsClient = new sqs.SQSClient(config);
            const queues = [...groups, ...topics.filter((t) => t.endsWith('.dlq'))];
            for (const name of new Set(queues.map((q) => AwsSnsBroker.queueNameOf(q)))) {
              const found = await sqsClient
                .send(new sqs.GetQueueUrlCommand({ QueueName: name }))
                .catch(() => undefined);
              if (found?.QueueUrl !== undefined) {
                await sqsClient.send(new sqs.DeleteQueueCommand({ QueueUrl: found.QueueUrl }));
              }
            }
            const { Topics = [] } = await snsClient.send(new sns.ListTopicsCommand({}));
            const ours = new Set(topics.map((t) => AwsSnsBroker.topicNameOf(t)));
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
