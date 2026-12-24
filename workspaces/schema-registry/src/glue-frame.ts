import { inflateSync } from 'node:zlib';
import { DeveloperError } from '@leyyo/core';
import type { FramedPayload, PickedPayload, SchemaFrame } from './schema-frame.ts';
import type { SchemaId } from './schema-id.ts';
import { varint } from './varint.ts';

/** The version of the header, its first byte. */
const VERSION = 3;
/** The second byte: the payload as it is, or compressed with zlib. */
const PLAIN = 0;
const ZLIB = 5;
/** The version, the compression and the UUID of the schema version. */
const HEAD_BYTES = 18;
/** The most bytes a compressed payload may become. */
const MAX_INFLATED_BYTES = 64 * 1024 * 1024;
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/**
 * The wire format of the serializers of the AWS Glue Schema Registry: the header version 3, a
 * compression byte, the UUID of the schema version, for Protobuf the place of the message among
 * all messages of the schema sorted by name (an unsigned varint), the payload. Written without
 * compression, read with either.
 * @see awslabs/aws-glue-schema-registry, `SerializationDataEncoder` and `MessageIndexFinder`
 */
class GlueFrame implements SchemaFrame {
  write(id: SchemaId, payload: Uint8Array, nameOrder: number | undefined): Uint8Array {
    if (typeof id !== 'string' || !UUID.test(id)) {
      throw new DeveloperError(
        'leyyo.broker.schema.id-unframed',
        'The id of a schema does not fit the wire format of the registry',
        {
          schemaId: id,
          hint: 'The header of AWS Glue holds the version id of the schema, a UUID.',
          fix: 'Take the id GlueSchemaRegistry gave the event (idOf).',
        },
      );
    }
    const head = Buffer.alloc(HEAD_BYTES);
    head[0] = VERSION;
    head[1] = PLAIN;
    head.write(id.replaceAll('-', ''), 2, 'hex');
    const place = nameOrder === undefined ? [] : [varint.write(nameOrder)];
    return Buffer.concat([head, ...place, payload]);
  }

  read(value: Uint8Array): FramedPayload | undefined {
    const compression = value[1];
    if (
      value[0] !== VERSION ||
      value.byteLength < HEAD_BYTES ||
      (compression !== PLAIN && compression !== ZLIB)
    ) {
      return undefined;
    }
    const hex = Buffer.from(value.subarray(2, HEAD_BYTES)).toString('hex');
    const id = [
      hex.slice(0, 8),
      hex.slice(8, 12),
      hex.slice(12, 16),
      hex.slice(16, 20),
      hex.slice(20),
    ].join('-');
    const rest = value.subarray(HEAD_BYTES);
    if (compression === PLAIN) {
      return { id, payload: rest };
    }
    try {
      return { id, payload: inflateSync(rest, { maxOutputLength: MAX_INFLATED_BYTES }) };
    } catch {
      // Cut off, not zlib at all, or larger than any message should be.
      return undefined;
    }
  }

  pick(payload: Uint8Array): PickedPayload | undefined {
    const place = varint.read(payload, 0);
    return place === undefined
      ? undefined
      : { pick: { by: 'name-order', index: place.value }, payload: payload.subarray(place.end) };
  }
}

/** The wire format of the AWS Glue Schema Registry. */
export const glueFrame: SchemaFrame = new GlueFrame();
