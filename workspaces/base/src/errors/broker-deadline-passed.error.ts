import { ErrorDef, GatewayTimeoutError } from '@leyyo/core';
import { FQN } from '../namespace.ts';

/**
 * A message came, or its next try began, after the deadline its publisher gave it (`deadline` of
 * the publish, the `Deadline` header): nobody waits for its work anymore, so it is not run and
 * goes to the dead letters with this error's name (504).
 */
@ErrorDef(FQN, {
  message: 'A message of {{topic}} on broker {{connection}} passed its deadline {{deadline}}',
})
export class BrokerDeadlinePassedError extends GatewayTimeoutError {}
