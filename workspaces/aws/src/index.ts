import './guard.ts';

export {
  AwsSnsBroker,
  AwsSnsSetup,
  type AwsSnsClient,
  type AwsSnsOptions,
  type AwsSnsSetupOptions,
} from './sns.ts';
// The SNS and SQS clients of the broker; applications import them from here.
export * as sns from '@aws-sdk/client-sns';
export * as sqs from '@aws-sdk/client-sqs';
