/**
 * The SNS and SQS modules of the AWS SDK the broker uses, for applications that need them:
 * `import { sns, sqs } from '@leyyo/broker-aws/sdk'`. Kept out of the main entry, so importing the
 * driver loads no SDK; the driver loads it when the broker opens.
 */
export * as sns from '@aws-sdk/client-sns';
export * as sqs from '@aws-sdk/client-sqs';
