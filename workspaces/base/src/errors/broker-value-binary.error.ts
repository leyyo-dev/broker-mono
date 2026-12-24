import { ErrorDef, UnprocessableContentError } from '@leyyo/core';
import { FQN } from '../namespace.ts';

/**
 * A received message has a binary value (Avro, Protobuf) and the broker has nothing that reads it:
 * no payload check, or one that decodes nothing (422). Trying it again does not help, so it goes
 * to the dead letters as it came.
 */
@ErrorDef(FQN, {
  message: 'A message of {{topic}} on broker {{connection}} has a binary value nothing reads',
})
export class BrokerValueBinaryError extends UnprocessableContentError {}
