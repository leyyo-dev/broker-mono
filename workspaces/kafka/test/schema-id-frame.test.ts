import { afterEach, beforeAll, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { config } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { brokers } from '@leyyo/broker';
import { BROKER_KAFKA_CONFIG, BrokerKafka } from '@leyyo/broker-kafka';
import type { PartitionReader as PartitionReaderOfSource } from '../src/partition-reader.ts';
import type { schemaIdFrame as schemaIdFrameOfSource } from '../src/schema-id-frame.ts';

// The frame and the reader are internal: this file runs on the sources only (see
// CONTRIBUTING.md). Under `dist` a static import would load a second copy of the package beside
// the built one.
const IS_DIST = process.env['LEYYO_TEST_MODE'] === 'dist';
let PartitionReader: typeof PartitionReaderOfSource;
let schemaIdFrame: typeof schemaIdFrameOfSource;

beforeAll(async () => {
  if (!IS_DIST) {
    ({ PartitionReader } = await import('../src/partition-reader.ts'));
    ({ schemaIdFrame } = await import('../src/schema-id-frame.ts'));
  }
});

afterEach(() => {
  brokers.$testReset();
  config.$testReset();
});

/** The messages a reader hands on for the values the library read. */
async function readOf(
  isFramed: boolean,
  values: readonly (Buffer | null)[],
): Promise<{ value: string | Uint8Array; headers: Readonly<Record<string, string>> }[]> {
  const got: { value: string | Uint8Array; headers: Readonly<Record<string, string>> }[] = [];
  const reader = new PartitionReader(
    {
      pause: () => undefined,
      resume: () => undefined,
      seek: () => undefined,
      commitOffsets: () => Promise.resolve(),
    },
    {
      group: 'orders.billing',
      topics: ['orders.order-created'],
      fromBeginning: false,
      isBroadcast: false,
      onMessage: (
        _topic: string,
        wire: { value: string | Uint8Array; headers: Record<string, string> },
      ) => {
        got.push({ value: wire.value, headers: wire.headers });
        return Promise.resolve();
      },
    },
    1,
    (v) => (Buffer.isBuffer(v) ? v.toString() : typeof v === 'string' ? v : undefined),
    isFramed,
  );
  values.forEach((value, offset) => {
    reader.take('orders.order-created', 0, {
      key: null,
      value,
      headers: { 'data-version': Buffer.from('1'), 'schema-id': '3' },
      offset: String(offset),
      timestamp: '0',
      attributes: 0,
      size: 1,
    } as never);
  });
  await testTool.until(() => got.length === values.length, { timeoutMs: 2000, intervalMs: 1 });
  await reader.stop();
  return got;
}

describe.skipIf(IS_DIST)('the Confluent wire format of a Kafka value (broker-11)', () => {
  test('[broker-t554] with shouldFrameSchemaId the schema-id header becomes the magic byte 0 and four big-endian bytes in front of the JSON text, and a received value that begins so gives the header back; a message without an id, and every message with the option off, stays as it is; an id that does not fit and a structured CloudEvent are refused', async () => {
    const sent = schemaIdFrame.write({
      value: '{"orderId":"ö"}',
      headers: { 'schema-id': '100042', 'data-version': '1' },
    });
    assert.ok(Buffer.isBuffer(sent.value));
    assert.deepEqual([...sent.value.subarray(0, 5)], [0, 0x00, 0x01, 0x86, 0xca]);
    assert.equal(sent.value.subarray(5).toString('utf8'), '{"orderId":"ö"}');
    assert.deepEqual(sent.headers, { 'data-version': '1' });
    // The largest id four bytes hold.
    const last = schemaIdFrame.write({ value: '1', headers: { 'schema-id': '2147483647' } });
    assert.deepEqual([...(last.value as Buffer).subarray(0, 5)], [0, 0x7f, 0xff, 0xff, 0xff]);
    // Nothing to frame: the message goes as it is.
    const plain = { value: '{"a":1}', headers: { 'data-version': '1' } };
    assert.equal(schemaIdFrame.write(plain), plain);
    for (const id of ['0', '-1', '1.5', 'abc', '2147483648', '']) {
      assert.equal(
        testTool.codeOf(() => schemaIdFrame.write({ value: '{}', headers: { 'schema-id': id } })),
        'leyyo.broker.kafka.schema-id-unframed',
        id,
      );
    }
    assert.equal(
      testTool.codeOf(() =>
        schemaIdFrame.write({
          value: '{}',
          headers: {
            'schema-id': '7',
            'content-type': 'application/cloudevents+json; charset=utf-8',
          },
        }),
      ),
      'leyyo.broker.kafka.framed-cloud-event',
    );
    // Read back: what a Confluent serializer wrote, a plain JSON text, a short value, no value.
    const framed = sent.value;
    const got = await readOf(true, [framed, Buffer.from('{"a":1}'), Buffer.from([0, 1]), null]);
    assert.deepEqual(got, [
      { value: '{"orderId":"ö"}', headers: { 'data-version': '1', 'schema-id': '100042' } },
      { value: '{"a":1}', headers: { 'data-version': '1', 'schema-id': '3' } },
      { value: Buffer.from([0, 1]), headers: { 'data-version': '1', 'schema-id': '3' } },
      { value: 'null', headers: { 'data-version': '1', 'schema-id': '3' } },
    ]);
    // Off (the default): the frame is left to a payload check, so the value stays its bytes.
    const off = await readOf(false, [framed, Buffer.from('{"a":1}')]);
    assert.deepEqual(off[0]?.value, framed);
    assert.equal(off[0].headers['schema-id'], '3');
    assert.equal(off[1]?.value, '{"a":1}');
    // The option of the config.
    const broker = BrokerKafka.create().configure(BROKER_KAFKA_CONFIG).attach();
    config.load({
      sources: [
        testTool.source(
          { BROKER_KAFKA_BROKERS: 'localhost:9092', BROKER_KAFKA_SHOULD_FRAME_SCHEMA_ID: 'true' },
          'env',
        ),
      ],
    });
    assert.equal(broker.$leyyo.options().shouldFrameSchemaId, true);
    assert.equal(
      BrokerKafka.create('plain')
        .configure({ brokers: ['localhost:9092'] })
        .attach()
        .$leyyo.options().shouldFrameSchemaId,
      undefined,
    );
  });

  test('[broker-t584] a value in a binary format goes and comes with its own frame, also with shouldFrameSchemaId: by its content-type, and without one by what follows the id, so bytes are never turned into a broken text', async () => {
    const avro = Buffer.from([0, 0, 0, 0, 7, 2, 0x7b]);
    const message = { value: avro, headers: { 'content-type': 'application/avro' } };
    assert.equal(schemaIdFrame.write(message), message);
    // Begins like a JSON text after the id, but is no UTF-8.
    const odd = Buffer.from([0, 0, 0, 0, 7, 0x7b, 0xff]);
    const [first, second] = await readOf(true, [avro, odd]);
    assert.deepEqual(first?.value, avro);
    assert.deepEqual(second?.value, odd);
    const typed = schemaIdFrame.read({
      value: Buffer.from([0, 0, 0, 0, 7, 0x30]),
      headers: { 'content-type': 'application/avro' },
    });
    assert.ok(typed.value instanceof Uint8Array);
  });

  test("[broker-t589] a framed payload that only looks like JSON is left to the broker's payload check, which knows the schema of the id: the length or the number an Avro record begins with is white space, a quote or a digit of a text", () => {
    const framed = (payload: string): Buffer =>
      Buffer.concat([Buffer.from([0, 0, 0, 0, 7]), Buffer.from(payload)]);
    const kindOf = (payload: string, canDecode: boolean, type?: string): string =>
      typeof schemaIdFrame.read(
        { value: framed(payload), headers: type === undefined ? {} : { 'content-type': type } },
        canDecode,
      ).value === 'string'
        ? 'text'
        : 'bytes';
    // Avro: a text of 5, 6 and 17 letters first, the integers 25 and -62, a text of 23 letters.
    const binaries = [
      '\nIzmir',
      '\fAnkara',
      '"Afyonkarahisar1234',
      '2',
      '{\u0002a',
      '.12345678901234567890123',
    ];
    assert.deepEqual(
      binaries.map((payload) => kindOf(payload, true)),
      binaries.map(() => 'bytes'),
    );
    // Without a check nobody could read bytes: what may be a JSON text is one, a form feed never is.
    assert.deepEqual(
      binaries.map((payload) => kindOf(payload, false)),
      ['text', 'bytes', 'text', 'text', 'text', 'bytes'],
    );
    // An object, a list, and whatever a media type says is JSON need no check.
    assert.deepEqual(
      [kindOf('{"a":1}', true), kindOf('[1]', true), kindOf('2', true, 'application/json')],
      ['text', 'text', 'text'],
    );
  });
});
