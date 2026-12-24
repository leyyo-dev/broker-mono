import { isUtf8 } from 'node:buffer';
import { DeveloperError } from '@leyyo/core';
import { wireValueTool } from '@leyyo/broker';

/** The header that carries the id of the schema of a message (`@leyyo/broker-schema-registry`). */
const SCHEMA_ID_HEADER = 'schema-id';
/** The first byte of a value in the Confluent wire format. */
const MAGIC_BYTE = 0;
/** The magic byte and the four bytes of the id. */
const FRAME_BYTES = 5;
/** The largest id four bytes hold as the signed integer the registries give. */
const MAX_ID = 0x7fffffff;
/** The content type of a CloudEvent in structured mode: the value is the envelope, not the payload. */
const STRUCTURED_TYPE = 'application/cloudevents+json';

/** The media types of the binary formats `@leyyo/broker-schema-registry` writes. */
const BINARY_TYPES = ['application/avro', 'application/protobuf'] as const;
/** A media type of JSON: `application/json`, `application/schema+json`. */
const JSON_TYPE = /^application\/(?:[^;]+\+)?json\b/;
/** What a JSON text begins with: white space of JSON (RFC 8259), a container, a scalar. */
const JSON_START = /^[\t\n\r {["\-0-9tfn]/;
/** The first and the last byte of a JSON object and of a list. */
const CONTAINERS: ReadonlyMap<number, number> = new Map([
  [0x7b, 0x7d],
  [0x5b, 0x5d],
]);

/** A message as the driver hands it to the library or takes it from it. */
interface FramedMessage<V> {
  readonly value: V;
  readonly headers: Readonly<Record<string, string>>;
}

/**
 * The Confluent wire format of a Kafka value: the magic byte 0, the id of the schema as four
 * bytes (big-endian), then the payload, here the JSON text as it is. It moves the id between the
 * `schema-id` header of a message and the front of its value, so the serializers and
 * deserializers of Confluent read and write the same messages (`shouldFrameSchemaId`).
 * @see Confluent Schema Registry, wire format
 */
export interface SchemaIdFrame {
  /**
   * The value and the headers to send: with a `schema-id` header, the id goes in front of the
   * value and the header is left out; a message without one goes as it is, and so does a value in
   * a binary format, which the registry package framed itself.
   * @throws {DeveloperError} `leyyo.broker.kafka.schema-id-unframed` for an id that is not an
   * integer of 1 to 2147483647, `leyyo.broker.kafka.framed-cloud-event` for a CloudEvent in
   * structured mode.
   */
  write(message: FramedMessage<string | Uint8Array>): FramedMessage<string | Uint8Array>;
  /**
   * The text and the headers of a received value: one that begins with the magic byte gives its
   * id as the `schema-id` header (over a header of that name) and the rest as its text; any other
   * value is its text as it is. What follows the id of an Avro or a Protobuf message is no JSON:
   * such a value stays the bytes it is, with its frame, for the payload check to read.
   *
   * A short binary payload can look like a JSON scalar: an Avro record of one integer 25 is the
   * byte of the text `2`. Only the schema of the id tells, so with `canDecode` (the broker has a
   * payload check that reads bytes) everything but an object or a list is left to that check.
   */
  read(
    message: FramedMessage<Buffer | null>,
    canDecode?: boolean,
  ): FramedMessage<string | Uint8Array>;
}

class SchemaIdFrameImpl implements SchemaIdFrame {
  write(message: FramedMessage<string | Uint8Array>): FramedMessage<string | Uint8Array> {
    const carried = message.headers[SCHEMA_ID_HEADER];
    if (carried === undefined || typeof message.value !== 'string') {
      return message;
    }
    const id = Number(carried);
    if (!/^[1-9][0-9]*$/.test(carried) || id > MAX_ID) {
      throw new DeveloperError(
        'leyyo.broker.kafka.schema-id-unframed',
        'The schema id of a message does not fit the Confluent wire format',
        {
          schemaId: carried.slice(0, 32),
          hint: 'With shouldFrameSchemaId the id of the schema-id header is written as four bytes in front of the value; it must be an integer of 1 to 2147483647, as a schema registry gives.',
          fix: 'Leave the schema-id header to @leyyo/broker-schema-registry, or turn BROKER_KAFKA_SHOULD_FRAME_SCHEMA_ID off.',
        },
      );
    }
    if ((message.headers['content-type'] ?? '').toLowerCase().startsWith(STRUCTURED_TYPE)) {
      throw new DeveloperError(
        'leyyo.broker.kafka.framed-cloud-event',
        'A CloudEvent in structured mode cannot be written in the Confluent wire format',
        {
          hint: 'In structured mode the value is the envelope of the CloudEvent; a Confluent deserializer would check the envelope against the schema of the payload.',
          fix: 'Use the binary mode of CloudEvents (BROKER_CLOUD_EVENTS=binary), or turn BROKER_KAFKA_SHOULD_FRAME_SCHEMA_ID off.',
        },
      );
    }
    const frame = Buffer.alloc(FRAME_BYTES);
    frame.writeUInt8(MAGIC_BYTE, 0);
    frame.writeUInt32BE(id, 1);
    const headers = Object.fromEntries(
      Object.entries(message.headers).filter(([name]) => name !== SCHEMA_ID_HEADER),
    );
    return { value: Buffer.concat([frame, Buffer.from(message.value, 'utf8')]), headers };
  }

  read(
    message: FramedMessage<Buffer | null>,
    canDecode = false,
  ): FramedMessage<string | Uint8Array> {
    const { value, headers } = message;
    if (value === null) {
      return { value: 'null', headers };
    }
    // A JSON text never begins with the byte 0.
    if (value.length < FRAME_BYTES || value.readUInt8(0) !== MAGIC_BYTE) {
      return { value: wireValueTool.read(value), headers };
    }
    const payload = value.subarray(FRAME_BYTES);
    if (!this._isJson(payload, headers, canDecode)) {
      return { value, headers };
    }
    return {
      value: payload.toString(),
      headers: { ...headers, [SCHEMA_ID_HEADER]: String(value.readUInt32BE(1)) },
    };
  }

  /**
   * Whether what follows the id is taken as JSON: the media type of a binary format says no; for a
   * message without one (a serializer of Confluent's writes none) its ends and its encoding
   * decide, so a payload that cannot be a JSON text is never turned into a broken text.
   */
  private _isJson(
    payload: Buffer,
    headers: Readonly<Record<string, string>>,
    canDecode: boolean,
  ): boolean {
    const type = headers['content-type']?.toLowerCase();
    if (type !== undefined && BINARY_TYPES.some((t) => type.startsWith(t))) {
      return false;
    }
    const first = payload[0] ?? 0;
    const last = CONTAINERS.get(first);
    // Of a type that says JSON the text is taken as it is; a broken one fails as JSON.
    const isTyped = type !== undefined && JSON_TYPE.test(type);
    if (canDecode && !isTyped && (last === undefined || payload.at(-1) !== last)) {
      return false;
    }
    return JSON_START.test(String.fromCharCode(first)) && isUtf8(payload);
  }
}

/** The Confluent wire format of the values of the Kafka driver. */
export const schemaIdFrame: SchemaIdFrame = new SchemaIdFrameImpl();
