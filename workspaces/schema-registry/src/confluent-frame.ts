import { DeveloperError } from '@leyyo/core';
import type { FramedPayload, PickedPayload, SchemaFrame } from './schema-frame.ts';
import type { SchemaId } from './schema-id.ts';
import { varint } from './varint.ts';

/** The magic byte and the id. */
const HEAD_BYTES = 5;
/** The largest id the four bytes hold for every reader (Java reads them with a sign). */
const MAX_ID = 0x7fffffff;
/** The deepest message a payload may name. */
const MAX_DEPTH = 100;

/**
 * The wire format of Confluent's serializers: the magic byte 0, the id as four big-endian bytes,
 * for Protobuf the indexes of the message, the payload. The indexes are zigzag varints after
 * their count; the first message of a schema (`[0]`) is written as the single byte 0.
 * @see Confluent Schema Registry wire format
 */
class ConfluentFrame implements SchemaFrame {
  write(id: SchemaId, payload: Uint8Array, nameOrder: number | undefined): Uint8Array {
    if (typeof id !== 'number' || !Number.isSafeInteger(id) || id < 1 || id > MAX_ID) {
      throw new DeveloperError(
        'leyyo.broker.schema.id-unframed',
        'The id of a schema does not fit the wire format of the registry',
        {
          schemaId: id,
          hint: 'The wire format of Confluent has four bytes for the id: 1 to 2147483647.',
          fix: 'Let the registry give ids in that range (Apicurio Registry: the content ids of its ccompat API), or write the event as JSON, whose id travels in the Schema-Id header.',
        },
      );
    }
    const isProtobuf = nameOrder !== undefined;
    const out = Buffer.alloc(HEAD_BYTES + (isProtobuf ? 1 : 0) + payload.byteLength);
    out.writeUInt32BE(id, 1);
    out.set(payload, HEAD_BYTES + (isProtobuf ? 1 : 0));
    return out;
  }

  read(value: Uint8Array): FramedPayload | undefined {
    if (value[0] !== 0 || value.byteLength < HEAD_BYTES) {
      return undefined;
    }
    const id = Buffer.from(value.buffer, value.byteOffset, value.byteLength).readUInt32BE(1);
    return id === 0 ? undefined : { id, payload: value.subarray(HEAD_BYTES) };
  }

  pick(payload: Uint8Array): PickedPayload | undefined {
    const count = this._signed(payload, 0);
    if (count === undefined || count.value < 0 || count.value > MAX_DEPTH) {
      return undefined;
    }
    const path: number[] = [];
    let { end } = count;
    for (let index = 0; index < count.value; index++) {
      const next = this._signed(payload, end);
      if (next === undefined || next.value < 0) {
        return undefined;
      }
      path.push(next.value);
      end = next.end;
    }
    return {
      pick: { by: 'path', path: path.length === 0 ? [0] : path },
      payload: payload.subarray(end),
    };
  }

  /** A zigzag varint. */
  private _signed(
    bytes: Uint8Array,
    from: number,
  ): { readonly value: number; readonly end: number } | undefined {
    const read = varint.read(bytes, from);
    return read === undefined
      ? undefined
      : { value: read.value % 2 === 0 ? read.value / 2 : -(read.value + 1) / 2, end: read.end };
  }
}

/** The wire format of Confluent's serializers. */
export const confluentFrame: SchemaFrame = new ConfluentFrame();
