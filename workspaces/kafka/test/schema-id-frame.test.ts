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
): Promise<{ value: string; headers: Readonly<Record<string, string>> }[]> {
  const got: { value: string; headers: Readonly<Record<string, string>> }[] = [];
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
      onMessage: (_topic: string, wire: { value: string; headers: Record<string, string> }) => {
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
      { value: '\u0000\u0001', headers: { 'data-version': '1', 'schema-id': '3' } },
      { value: 'null', headers: { 'data-version': '1', 'schema-id': '3' } },
    ]);
    // Off (the default): the value is not looked into, a framed one is no JSON for the base.
    const off = await readOf(false, [framed, Buffer.from('{"a":1}')]);
    assert.equal(off[0]?.value.startsWith('\u0000'), true);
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
});
