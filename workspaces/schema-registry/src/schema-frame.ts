import type { MessagePick } from './binary-format.ts';
import type { SchemaId } from './schema-id.ts';

/** What the bytes of a value say before the payload. */
export interface FramedPayload {
  readonly id: SchemaId;
  /** What follows the id; for Protobuf it begins with the place of the message (`pick`). */
  readonly payload: Uint8Array;
}

/** The place of the message of a Protobuf payload, with the rest of the bytes. */
export interface PickedPayload {
  readonly pick: MessagePick;
  readonly payload: Uint8Array;
}

/** The wire format of a schema registry: how a value names its schema in front of its payload. */
export interface SchemaFrame {
  /**
   * The value of a payload. `nameOrder` is there for Protobuf only: the place of its message among
   * those of the schema sorted by name; the message is always the first one of the schema.
   */
  write(id: SchemaId, payload: Uint8Array, nameOrder: number | undefined): Uint8Array;
  /** The id and the rest of a value; `undefined` for a value of another wire format. */
  read(value: Uint8Array): FramedPayload | undefined;
  /** Takes the place of the message off a Protobuf payload; `undefined` when it is cut off. */
  pick(payload: Uint8Array): PickedPayload | undefined;
}
