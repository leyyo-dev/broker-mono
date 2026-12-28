import { ErrorDef, LoopDetectedError } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';
import { BROKER_INTERNAL_PARAMS } from './internal-params.ts';

/**
 * A message the broker delivered again and again without it being handled (a handler that never
 * ends within its grace, a process that dies on it): its deliveries used up the tries of its
 * consumer (`retries + 1`), so it goes to the dead letters with this error's name, without
 * another try (508).
 */
@ErrorDef(FQN, {
  message:
    'A message of the {{topic}} topic on the {{connection}} broker came {{deliveries}} times without being handled',
  internalParams: BROKER_INTERNAL_PARAMS,
})
export class BrokerDeliveryLimitError extends LoopDetectedError {}
