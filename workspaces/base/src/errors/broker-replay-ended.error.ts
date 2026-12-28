import { ConflictError, ErrorDef } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';
import { BROKER_INTERNAL_PARAMS } from './internal-params.ts';

/**
 * A dead letter that reached a replay after its limit: it is left among the dead letters (the
 * driver takes the rejection as "not handled") for the next replay.
 */
@ErrorDef(FQN, {
  message:
    'The replay of the {{topic}} topic on the {{connection}} broker has ended; the dead letter stays',
  internalParams: BROKER_INTERNAL_PARAMS,
})
export class BrokerReplayEndedError extends ConflictError {}
