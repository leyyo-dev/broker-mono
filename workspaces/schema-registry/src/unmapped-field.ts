import { DeveloperError } from '@leyyo/core';
import type { SchemaFormat } from './schema-format.ts';

/** What is known of an event while its schema is written. */
export interface MappedEvent {
  /** The name of the broker. */
  readonly connection: string;
  readonly topic: string;
  readonly dataVersion: number;
  readonly format: SchemaFormat;
}

/**
 * The refusal of a field no Avro or Protobuf type says faithfully; thrown while the events are
 * declared, so at the start and not at the first message.
 */
class UnmappedField {
  /** The error for the field at `path` (the payload itself without one). */
  of(event: MappedEvent, path: string, reason: string, fix: string): DeveloperError {
    const field = path === '' ? 'the payload' : path;
    return new DeveloperError(
      'leyyo.broker.schema.unmapped-field',
      `${field} of ${event.topic} (data version ${String(event.dataVersion)}) has no faithful ${event.format} form: ${reason}`,
      {
        connection: event.connection,
        topic: event.topic,
        dataVersion: event.dataVersion,
        format: event.format,
        field,
        reason,
        hint: 'An Avro or a Protobuf schema is made from the DTO of the event. A field whose values could not be read back as they were written is refused, not approximated.',
        fix: `${fix} Or write this event as JSON: formatOf: (topic) => (topic === '${event.topic}' ? 'json' : undefined).`,
      },
    );
  }
}

/** Makes the error of a field without a faithful form. */
export const unmappedField = new UnmappedField();
