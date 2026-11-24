import { ErrorDef, UnprocessableContentError } from '@leyyo/core';

/**
 * A message of an SQS queue is not the SNS envelope the broker publishes (a raw delivery, a body
 * someone else wrote, broken headers): trying again never helps, so it goes to the dead letters
 * of its topic at once, with the FQN of this class in `dlq-error`.
 */
@ErrorDef({
  message: 'A message of group {{group}} is not an SNS envelope ({{reason}})',
  fqn: 'leyyo.broker.aws.BrokerEnvelopeInvalidError',
})
export class BrokerEnvelopeInvalidError extends UnprocessableContentError {}
