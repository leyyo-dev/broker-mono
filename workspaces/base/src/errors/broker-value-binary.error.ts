import { ErrorDef, UnprocessableContentError } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';
import { BROKER_INTERNAL_PARAMS } from './internal-params.ts';

/**
 * A received message has a binary value (Avro, Protobuf) and the broker has nothing that reads it:
 * no payload check, or one that decodes nothing (422). Trying it again does not help, so it goes
 * to the dead letters as it came.
 */
@ErrorDef(FQN, {
  message:
    'A message of the {{topic}} topic on the {{connection}} broker has a binary value nothing reads',
  internalParams: BROKER_INTERNAL_PARAMS,
})
export class BrokerValueBinaryError extends UnprocessableContentError {}
