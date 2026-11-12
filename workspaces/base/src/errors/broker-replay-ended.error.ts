import { ConflictError, ErrorDef } from '@leyyo/core';

/**
 * A dead letter that reached a replay after its limit: it is left among the dead letters (the
 * driver takes the rejection as "not handled") for the next replay.
 */
@ErrorDef({
  message: 'The replay of {{topic}} on broker {{broker}} has ended; the dead letter stays',
  fqn: 'leyyo.broker.BrokerReplayEndedError',
})
export class BrokerReplayEndedError extends ConflictError {}
