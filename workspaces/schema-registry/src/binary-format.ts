import type { RecordShape } from './payload-shape.ts';
import type { SchemaId } from './schema-id.ts';
import type { MappedEvent } from './unmapped-field.ts';

/**
 * Which message of a Protobuf file a payload is, as the wire format says it: by the indexes of the
 * message and of those it is nested in (Confluent), or by its place among all messages of the file
 * sorted by their full names (AWS Glue).
 */
export type MessagePick =
  | { readonly by: 'path'; readonly path: readonly number[] }
  | { readonly by: 'name-order'; readonly index: number };

/** What writes the payloads of an event. */
export interface PayloadWriter {
  /** For Protobuf only: the place of the message among those of the schema sorted by name. */
  readonly nameOrder?: number;
  /**
   * The bytes of a payload in its JSON form, without the wire format.
   * @throws {BrokerSchemaPayloadUnfitError}
   */
  write(data: unknown): Uint8Array;
}

/** The message a payload is read for, for the errors. */
export interface ReadPayload {
  readonly connection: string;
  readonly topic: string;
  readonly schemaId: SchemaId;
  /** For Protobuf only. */
  readonly pick?: MessagePick;
}

/**
 * Reads the bytes of a payload into its JSON form; what the library throws at bytes it cannot read
 * goes through as it is.
 */
export type PayloadReader = (payload: Uint8Array, about: ReadPayload) => unknown;

/** A binary format of payloads: its schema made from the shape of a DTO, and both ways. */
export interface BinaryFormat {
  /** The name of the format in the registries. */
  readonly schemaType: 'AVRO' | 'PROTOBUF';
  /** The media type of the messages. */
  readonly contentType: string;
  /**
   * The schema of an event as the text the registry keeps.
   * @throws {DeveloperError} `leyyo.broker.schema.unmapped-field` for a field the format cannot say.
   */
  schemaOf(event: MappedEvent, record: RecordShape): string;
  /**
   * What writes the payloads of an event with its schema.
   * @throws {DeveloperError} `leyyo.broker.schema.no-library` without the library of the format.
   */
  writerOf(event: MappedEvent, record: RecordShape, schema: string): Promise<PayloadWriter>;
  /**
   * What reads the payloads written with a schema of the registry, whoever registered it.
   * @throws {DeveloperError} `leyyo.broker.schema.no-library` without the library of the format.
   */
  readerOf(schema: string): Promise<PayloadReader>;
}
