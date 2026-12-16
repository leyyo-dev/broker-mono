import { ConflictError, ErrorDef } from '@leyyo/core';
import { FQN } from '../namespace.ts';

/**
 * A dead letter that reached a replay after its limit: it is left among the dead letters (the
 * driver takes the rejection as "not handled") for the next replay.
 */
@ErrorDef(FQN, {
  message: 'The replay of {{topic}} on broker {{connection}} has ended; the dead letter stays',
})
export class BrokerReplayEndedError extends ConflictError {}
