import { ErrorDef, TooManyRequestsError } from '@leyyo/core';
import { FQN } from '../namespace.ts';

/**
 * The broker throttled a call or a quota of it was reached: too many requests, a full queue of the
 * client, a limit of a stream or a queue. Retrying later or slower may help (429, `dsr.10.2`); the
 * connection stays up.
 */
@ErrorDef(FQN, {
  message: 'Broker {{connection}} refused the call: a limit was reached ({{op}})',
})
export class BrokerQuotaError extends TooManyRequestsError {}
