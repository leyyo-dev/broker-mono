import './guard.ts';

export { BROKER_AWS_CONFIG, BrokerAwsConfig, type BrokerAwsOptions } from './config/aws.config.ts';
export { BrokerAws, BrokerAwsSetup, type AwsSnsClient, type BrokerAwsNative } from './aws.ts';
export { BrokerEnvelopeInvalidError } from './errors/broker-envelope-invalid.error.ts';
// The SNS and SQS clients of the broker; applications import them from here.
export * as sns from '@aws-sdk/client-sns';
export * as sqs from '@aws-sdk/client-sqs';
