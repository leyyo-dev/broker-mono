import { DeveloperError } from '@leyyo/core';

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
   * value and the header is left out; a message without one goes as it is.
   * @throws {DeveloperError} `leyyo.broker.kafka.schema-id-unframed` for an id that is not an
   * integer of 1 to 2147483647, `leyyo.broker.kafka.framed-cloud-event` for a CloudEvent in
   * structured mode.
   */
  write(message: FramedMessage<string>): FramedMessage<string | Buffer>;
  /**
   * The text and the headers of a received value: one that begins with the magic byte gives its
   * id as the `schema-id` header (over a header of that name) and the rest as its text; any other
   * value is its text as it is.
   */
  read(message: FramedMessage<Buffer | null>): FramedMessage<string>;
}

class SchemaIdFrameImpl implements SchemaIdFrame {
  write(message: FramedMessage<string>): FramedMessage<string | Buffer> {
    const carried = message.headers[SCHEMA_ID_HEADER];
    if (carried === undefined) {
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

  read(message: FramedMessage<Buffer | null>): FramedMessage<string> {
    const { value, headers } = message;
    if (value === null) {
      return { value: 'null', headers };
    }
    // A JSON text never begins with the byte 0.
    if (value.length < FRAME_BYTES || value.readUInt8(0) !== MAGIC_BYTE) {
      return { value: value.toString(), headers };
    }
    return {
      value: value.subarray(FRAME_BYTES).toString(),
      headers: { ...headers, [SCHEMA_ID_HEADER]: String(value.readUInt32BE(1)) },
    };
  }
}

/** The Confluent wire format of the values of the Kafka driver. */
export const schemaIdFrame: SchemaIdFrame = new SchemaIdFrameImpl();
