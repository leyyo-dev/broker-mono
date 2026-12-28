import { ErrorDef, UnprocessableContentError } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';
import { BROKER_AWS_INTERNAL_PARAMS } from './internal-params.ts';

/**
 * A message of an SQS queue is not the SNS envelope the broker publishes (a raw delivery, a body
 * someone else wrote, broken headers): trying again never helps, so it goes to the dead letters
 * of its topic at once, with the FQN of this class in `dlq-error`.
 */
@ErrorDef(FQN, {
  message: 'A message of the {{group}} group is not an SNS envelope ({{reason}})',
  internalParams: BROKER_AWS_INTERNAL_PARAMS,
})
export class BrokerEnvelopeInvalidError extends UnprocessableContentError {}
