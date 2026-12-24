import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { mkdtemp, readdir, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import {
  config,
  DeveloperError,
  healthChecks,
  Input,
  logger,
  provider as providers,
  settings,
  testResets,
} from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { brokers, listeners, Producer, Publish, published } from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';
import { httpClients } from '@leyyo/http';
import { MemoryHttpClientProvider } from '@leyyo/http/testing';
import {
  BROKER_SCHEMA_REGISTRY_CONFIG,
  BrokerSchemaPayloadUnfitError,
  BrokerSchemaRegistry,
  brokerSchemaFilesTask,
  SCHEMA_ID_HEADER,
  schemaRegistryBuild,
  type BrokerSchemaRegistryOptions,
  type SchemaRegistryCheck,
} from '@leyyo/broker-schema-registry';
import {
  BothSent,
  LooseSent,
  ParcelHeld,
  ParcelSent,
  Place,
  UnionSent,
} from './fixtures/binary.ts';
import { CatalogChanged } from './fixtures/nested.ts';
import { OrderCreated, RegistryMemory } from './fixtures/registry-memory.ts';
import type avsc from 'avsc';
import type protobufjs from 'protobufjs';

const URL = 'https://registry.test';
const SENT = 'shipping.parcel-sent';
const TREE = 'shipping.catalog-changed';
const HELD = 'shipping.parcel-held';
const PARCEL: ParcelSent = {
  parcelId: 'p-ö1',
  grams: 9_007_199_254_740_990,
  price: 12.5,
  isFragile: false,
  sentAt: '2026-12-24T10:00:00.000Z',
  note: undefined,
  from: { city: 'İzmir', zip_code: '35000' },
  stops: [{ city: 'Ankara', zip_code: undefined }],
  counts: { box: 0, tape: -3 },
};
/** The parcel as JSON holds it: what is undefined is gone. */
const PARCEL_JSON: unknown = JSON.parse(JSON.stringify(PARCEL));

@Producer()
class ParcelProducer {
  @Publish(SENT)
  @Input(ParcelSent)
  sent(data: ParcelSent): Promise<void> {
    return published(data);
  }
}

/** Puts a registry behind every HTTP client of the test. */
function registryOf(registry = new RegistryMemory()): RegistryMemory {
  MemoryHttpClientProvider.create().client({ timeoutMs: 1000 }).handle(registry.handler).attach();
  return registry;
}

async function open(
  options: BrokerSchemaRegistryOptions,
  events: readonly (readonly [string, Parameters<BrokerSchemaRegistry['event']>[1]])[],
): Promise<{ broker: BrokerMemory; check: SchemaRegistryCheck; got: unknown[] }> {
  const broker = BrokerMemory.create().configure({}).attach();
  await broker.connect();
  const setup = BrokerSchemaRegistry.create().configure({ url: URL, ...options });
  for (const [topic, type] of events) {
    setup.event(topic, type);
  }
  return { broker, check: setup.attach(), got: [] };
}

/** Collects what the handlers of the topics get. */
async function collect(broker: BrokerMemory, topics: string[], got: unknown[]): Promise<void> {
  await broker.subscribe({
    topics,
    purpose: 'collect',
    retries: 2,
    retryDelayMs: 1,
    handler: (message) => {
      got.push(message.data);
      return Promise.resolve();
    },
  });
}

async function rejectionOf(work: Promise<unknown>): Promise<unknown> {
  try {
    await work;
  } catch (e) {
    return e;
  }
  return undefined;
}

/** The dead letters of a topic as `<error> <attempts>`. */
function lettersOf(broker: BrokerMemory, topic: string): string[] {
  return (broker.native.get(`${topic}.dlq`) ?? []).map(
    (m) => `${m.headers['dlq-error'] ?? ''} ${m.headers['dlq-attempts'] ?? ''}`,
  );
}

/** Puts a value on a topic as another producer would. */
async function put(broker: BrokerMemory, topic: string, value: Uint8Array): Promise<void> {
  await broker.ensureTopics([topic]);
  await (
    broker as unknown as {
      send(topic: string, messages: readonly unknown[]): Promise<void>;
    }
  ).send(topic, [{ value, headers: {} }]);
}

/** The value in Confluent's wire format, written by hand. */
function framed(id: number, ...rest: (Uint8Array | number[])[]): Buffer {
  const head = Buffer.alloc(5);
  head.writeUInt32BE(id, 1);
  return Buffer.concat([head, ...rest.map((r) => Buffer.from(r))]);
}

async function avroOf(schema: string): Promise<avsc.Type> {
  const { default: library } = await import('avsc');
  return library.Type.forSchema(JSON.parse(schema) as avsc.Schema);
}

async function protobufOf(schema: string, type: string): Promise<protobufjs.Type> {
  const { default: library } = await import('protobufjs');
  return library.parse(schema, new library.Root(), { keepCase: true }).root.lookupType(type);
}

afterEach(async () => {
  vi.useRealTimers();
  await listeners.stop();
  listeners.$testReset();
  brokers.$testReset();
  await testResets.$testRun();
  healthChecks.$testReset();
  httpClients.$testReset();
  providers.$testClear('http-client');
  config.$testReset();
  settings.$testReset();
  logger.$testReset();
});

describe('Avro and Protobuf payloads (broker-11; a fake of the REST API, the real server is broker-t580)', () => {
  test('[broker-t573] format avro: the DTO becomes an Avro schema registered as AVRO, the value is the magic byte, the id and the Avro bytes a plain avsc reads, without a Schema-Id header, and the handler gets the JSON form back; a missing field stays missing and a null stays null', async () => {
    const registry = registryOf();
    const { broker, check, got } = await open({ format: 'avro', shouldValidate: true }, [
      [SENT, ParcelSent],
      [HELD, ParcelHeld],
    ]);
    await check.prepare([], broker.$leyyo);
    await collect(broker, [SENT, HELD], got);
    const [asked] = registry.callsOf('POST', `/subjects/${SENT}-value/versions`);
    assert.equal(asked?.body?.schemaType, 'AVRO');
    const schema = asked.body.schema ?? '';
    assert.deepEqual(
      (JSON.parse(schema) as { namespace: string; name: string }).name,
      'ParcelSent',
    );
    await new ParcelProducer().sent(PARCEL);
    await broker.publish(SENT, {
      data: Object.assign(new ParcelSent(), PARCEL, { note: 'fragile' }),
    });
    await broker.publish(HELD, { data: { reason: null } });
    await broker.publish(HELD, { data: { reason: 'customs', tags: [], note: 'x' } });
    await broker.drain();
    assert.deepEqual(got, [
      PARCEL_JSON,
      { ...(PARCEL_JSON as object), note: 'fragile' },
      { reason: null },
      { reason: 'customs', tags: [], note: 'x' },
    ]);
    const [message] = broker.native.get(SENT) ?? [];
    assert.ok(message?.value instanceof Uint8Array);
    assert.equal(message.headers['content-type'], 'application/avro');
    assert.equal(message.headers[SCHEMA_ID_HEADER], undefined);
    const value = Buffer.from(message.value);
    assert.deepEqual([value[0], value.readUInt32BE(1)], [0, check.idOf(SENT)]);
    const read = (await avroOf(schema)).fromBuffer(value.subarray(5)) as ParcelSent;
    assert.equal(read.parcelId, 'p-ö1');
    assert.equal(read.grams, 9_007_199_254_740_990);
    assert.equal(read.note, null);
  });

  test('[broker-t574] format protobuf: the DTO becomes a proto3 file registered as PROTOBUF, the value has the index 0 of its first message after the id and a plain protobufjs reads it; an empty text, a zero and an empty list come back, a missing optional stays missing; a number of a field comes from its name, whatever its place, or from fieldNumberOf', async () => {
    const registry = registryOf();
    const { broker, check, got } = await open(
      {
        format: 'protobuf',
        fieldNumberOf: (_topic, path) => (path === 'parcelId' ? 1 : undefined),
      },
      [[SENT, ParcelSent]],
    );
    await check.prepare([], broker.$leyyo);
    await collect(broker, [SENT], got);
    const [asked] = registry.callsOf('POST', `/subjects/${SENT}-value/versions`);
    assert.equal(asked?.body?.schemaType, 'PROTOBUF');
    const schema = asked.body.schema ?? '';
    assert.match(schema, /^syntax = "proto3";\n\npackage shipping;\n\nmessage ParcelSent \{/);
    assert.match(schema, /^ {2}string parcelId = 1;$/m);
    assert.match(schema, /^ {2}optional string note = \d+;$/m);
    assert.match(schema, /^ {2}map<string, int64> counts = \d+;$/m);
    // The same field of another message has the same number: it is made of the name.
    const numbers = [...schema.matchAll(/ city = (\d+);/g)].map(([, n]) => n);
    assert.equal(numbers.length, 2);
    assert.equal(new Set(numbers).size, 1);
    const empty = {
      parcelId: 'x',
      grams: 0,
      price: 0,
      isFragile: false,
      sentAt: 'x',
      from: { city: 'x' },
      stops: [],
      counts: {},
    };
    await new ParcelProducer().sent(PARCEL);
    await broker.publish(SENT, { data: empty });
    await broker.drain();
    assert.deepEqual(got, [PARCEL_JSON, empty]);
    const [message] = broker.native.get(SENT) ?? [];
    assert.ok(message?.value instanceof Uint8Array);
    assert.equal(message.headers['content-type'], 'application/protobuf');
    const value = Buffer.from(message.value);
    assert.deepEqual([value[0], value.readUInt32BE(1), value[5]], [0, check.idOf(SENT), 0]);
    const type = await protobufOf(schema, 'shipping.ParcelSent');
    const read = type.toObject(type.decode(value.subarray(6)), { longs: String });
    assert.equal(read['grams'], '9007199254740990');
    assert.deepEqual(read['from'], { city: 'İzmir', zip_code: '35000' });
  });

  test('[broker-t575] a field without a faithful form is a developer error at start that names it, before any call of the registry; so are a taken or reserved field number and a broker that carries text only; as json the same event is fine', async () => {
    const registry = registryOf();
    const broker = BrokerMemory.create().configure({}).attach();
    const cases = [
      ['avro', LooseSent, 'lines[].extra'],
      ['avro', UnionSent, 'value'],
      ['avro', BothSent, 'value'],
      ['avro', 'Record<string, leyyo.core.PlainText>', 'the payload'],
      ['protobuf', LooseSent, 'lines[].extra'],
      ['protobuf', ParcelHeld, 'reason'],
      ['protobuf', 'List<leyyo.core.PlainText>', 'the payload'],
    ] as const;
    for (const [index, [format, type, field]] of cases.entries()) {
      const check = BrokerSchemaRegistry.create(`b-${String(index)}`)
        .configure({ url: URL, format })
        .event(SENT, type)
        .attach();
      const error = await rejectionOf(check.prepare());
      assert.ok(error instanceof DeveloperError, `${format} ${field}`);
      assert.equal(
        testTool.codeOf(() => {
          throw error;
        }),
        'leyyo.broker.schema.unmapped-field',
      );
      assert.equal(error.params['field'], field);
    }
    for (const [name, number] of [
      ['taken', 7],
      ['kept', 19_500],
      ['zero', 0],
    ] as const) {
      const check = BrokerSchemaRegistry.create(name)
        .configure({ url: URL, format: 'protobuf', fieldNumberOf: () => number })
        .event(SENT, Place)
        .attach();
      const error = await rejectionOf(check.prepare());
      assert.equal(
        testTool.codeOf(() => {
          throw error;
        }),
        'leyyo.broker.schema.field-number',
      );
    }
    const refused = await rejectionOf(
      BrokerSchemaRegistry.create('text')
        .configure({ url: URL, format: 'avro' })
        .event(SENT, Place)
        .attach()
        .prepare([], {
          checkBytes: () => {
            throw new DeveloperError('leyyo.broker.unsupported-bytes', 'text only');
          },
        }),
    );
    assert.ok(refused instanceof DeveloperError);
    assert.equal(registry.asked.length, 0);
    const json = BrokerSchemaRegistry.create('json')
      .configure({ url: URL, format: 'avro', formatOf: () => 'json' })
      .event(SENT, LooseSent)
      .attach();
    await json.prepare([], broker.$leyyo);
    assert.equal(registry.asked.length, 1);
  });

  test('[broker-t576] a payload the schema has no place for is BrokerSchemaPayloadUnfitError with the path and nothing is sent: an undeclared field, an integer avsc cannot write, half a surrogate pair, a null, a missing field', async () => {
    registryOf();
    const { broker } = await open({ format: 'avro', shouldValidateOutgoing: false }, [
      [SENT, ParcelSent],
    ]);
    const good = PARCEL_JSON as Record<string, unknown>;
    const headless = Object.fromEntries(Object.entries(good).filter(([k]) => k !== 'parcelId'));
    for (const [data, path] of [
      [{ ...good, extra: 1 }, 'extra'],
      [{ ...good, from: { city: 'x', street: 'y' } }, 'from.street'],
      [{ ...good, grams: 2 ** 53 - 1 }, 'grams'],
      [{ ...good, grams: 1.5 }, 'grams'],
      [{ ...good, stops: [{ city: '\ud800' }] }, 'stops[0].city'],
      [{ ...good, note: null }, 'note'],
      [{ ...good, counts: { box: 'x' } }, 'counts.box'],
      [headless, 'parcelId'],
      [undefined, 'the payload'],
    ] as const) {
      const error = await rejectionOf(broker.publish(SENT, { data }));
      assert.ok(error instanceof BrokerSchemaPayloadUnfitError, path);
      assert.equal(error.params['path'], path);
    }
    assert.deepEqual(broker.native.get(SENT) ?? [], []);
  });

  test('[broker-t577] messages of other producers: Avro unions and bytes, a Protobuf message named by a nested index with an enum, a timestamp and a json_name, and JSON framed by a serializer are read with the schema their id names, read once; what cannot be read goes to the dead letters untried', async () => {
    const registry = registryOf();
    const { broker, got } = await open({}, []);
    const topic = 'legacy.thing-made';
    const avro = JSON.stringify({
      type: 'record',
      name: 'Thing',
      fields: [
        { name: 'raw', type: 'bytes' },
        { name: 'mixed', type: ['null', 'long', 'string'] },
      ],
    });
    const proto = `syntax = "proto3";
import "google/protobuf/timestamp.proto";
package legacy;
enum Color { NONE = 0; RED = 1; }
message Other { string id = 1; }
message Outer {
  message Skipped { string id = 1; }
  message Inner {
    string thing_id = 1;
    Color color = 2;
    google.protobuf.Timestamp at = 3;
    int64 big = 4;
    repeated int32 sizes = 5;
  }
  string id = 1;
}
`;
    const avroId = registry.add('a', avro);
    const protoId = registry.add('p', proto, 'PROTOBUF');
    const jsonId = registry.add('j', '{"type":"object"}', 'JSON');
    const missing = registry.add(
      'm',
      'syntax = "proto3"; import "other.proto"; message A { B b = 1; }',
      'PROTOBUF',
    );
    await collect(broker, [topic], got);
    const avroBytes = (await avroOf(avro)).toBuffer({ raw: Buffer.from([1, 2]), mixed: 'x' });
    await put(broker, topic, framed(avroId, avroBytes));
    const { default: library } = await import('protobufjs');
    const inner = library
      .parse(proto.replace(/import.*\n/, '').replace(/.*Timestamp.*\n/, ''), new library.Root(), {
        keepCase: true,
      })
      .root.lookupType('legacy.Outer.Inner');
    const bytes = inner.encode({ thing_id: 't', color: 1, big: 5, sizes: [1, 2] }).finish();
    // The indexes [1, 1]: the count 2 and both, zigzag.
    await put(broker, topic, framed(protoId, [4, 2, 2], bytes));
    await put(broker, topic, framed(jsonId, Buffer.from('{"a":1}')));
    await put(broker, topic, framed(jsonId, Buffer.from('{"a":2}')));
    await broker.drain();
    assert.deepEqual(got, [
      { raw: 'AQI=', mixed: 'x' },
      { thingId: 't', color: 'RED', big: 5, sizes: [1, 2] },
      { a: 1 },
      { a: 2 },
    ]);
    assert.equal(registry.callsOf('GET', `/schemas/ids/${String(jsonId)}`).length, 1);
    const huge = inner
      .encode({
        big: (library.util.Long as unknown as { fromString(text: string): number }).fromString(
          '9007199254740993',
        ),
      })
      .finish();
    for (const value of [
      framed(avroId, avroBytes.subarray(0, 2)),
      framed(protoId, [4, 2, 18], bytes),
      framed(protoId, [4, 2]),
      framed(protoId, [4, 2, 2], huge),
      framed(jsonId, Buffer.from('{')),
      framed(missing, [0]),
      framed(999, [0]),
      Buffer.from([0, 0, 0]),
      Buffer.from([3, 0, 1, 2]),
    ]) {
      await put(broker, topic, value);
    }
    await broker.drain();
    const error = (name: string): string => `leyyo.broker.schema.${name} 1`;
    assert.deepEqual(lettersOf(broker, topic), [
      ...Array.from({ length: 5 }, () => error('BrokerSchemaPayloadUnreadableError')),
      error('BrokerSchemaTypeUnsupportedError'),
      error('BrokerSchemaUnknownError'),
      error('BrokerSchemaIdInvalidError'),
      error('BrokerSchemaIdInvalidError'),
    ]);
    assert.equal(got.length, 4);
  });

  test('[broker-t578] a class that holds itself, formatOf per event, the format from the environment; without a payload check a binary value is BrokerValueBinaryError, and CloudEvents in structured mode refuse a binary payload', async () => {
    registryOf();
    const tree = { root: { name: 'a', children: [{ name: 'b', children: [] }] } };
    const { broker, check, got } = await open(
      { formatOf: (topic) => (topic === TREE ? 'protobuf' : topic === HELD ? 'avro' : undefined) },
      [
        [TREE, CatalogChanged],
        [HELD, CatalogChanged],
        ['orders.order-created', OrderCreated],
      ],
    );
    await collect(broker, [TREE, HELD, 'orders.order-created'], got);
    const order = { orderId: 'o', amount: 1 };
    // Not prepared: the first publish declares, loads and registers.
    await broker.publish(TREE, { data: tree });
    await broker.publish(HELD, { data: tree });
    await broker.publish('orders.order-created', { data: order });
    await broker.drain();
    assert.deepEqual(got, [tree, tree, order]);
    const [plain] = broker.native.get('orders.order-created') ?? [];
    assert.equal(typeof plain?.value, 'string');
    assert.equal(plain?.headers[SCHEMA_ID_HEADER], String(check.idOf('orders.order-created')));

    config.load({
      sources: [
        testTool.source(
          { BROKER_SCHEMA_REGISTRY_URL: URL, BROKER_SCHEMA_REGISTRY_FORMAT: 'avro' },
          'env',
        ),
      ],
    });
    const env = BrokerSchemaRegistry.create('env')
      .configure(BROKER_SCHEMA_REGISTRY_CONFIG)
      .event(SENT, Place)
      .attach();
    assert.equal(env.schemas()[0]?.format, 'avro');

    const bare = BrokerMemory.create('bare').configure({}).attach();
    await bare.connect();
    await collect(bare, ['x.y'], got);
    await put(bare, 'x.y', framed(1, [1]));
    await bare.drain();
    assert.deepEqual(lettersOf(bare, 'x.y'), ['leyyo.broker.BrokerValueBinaryError 1']);

    const events = BrokerMemory.create('events').configure({ cloudEvents: 'structured' }).attach();
    await events.connect();
    BrokerSchemaRegistry.create('events')
      .configure({ url: URL, format: 'avro' })
      .event(SENT, Place)
      .attach();
    const error = await rejectionOf(events.publish(SENT, { data: { city: 'x' } }));
    assert.equal(
      testTool.codeOf(() => {
        throw error;
      }),
      'leyyo.broker.structured-bytes',
    );
  });

  test('[broker-t579] schemaRegistryBuild gives the schemas without a call, checks them, and registers them unless one is incompatible; a broker without a registry is a developer error', async () => {
    const registry = registryOf();
    await open({ format: 'avro' }, [
      [HELD, ParcelHeld],
      ['orders.order-created', OrderCreated],
    ]);
    const given = await schemaRegistryBuild.run();
    assert.equal(registry.asked.length, 0);
    const mine = given.events.filter((e) => e.topic !== SENT);
    assert.deepEqual(
      mine.map((e) => [e.topic, e.format, e.subject]),
      [
        [HELD, 'avro', `${HELD}-value`],
        ['orders.order-created', 'avro', 'orders.order-created-value'],
      ],
    );
    const checked = await schemaRegistryBuild.run({ mode: 'check' });
    assert.equal(checked.isCompatible, true);
    assert.equal(checked.events[0]?.compatibility?.isNew, true);
    registry.add(`${HELD}-value`, '"string"');
    registry.frozen.add(`${HELD}-value`);
    const refused = await schemaRegistryBuild.run({ mode: 'register' });
    assert.equal(refused.isCompatible, false);
    assert.equal(registry.idsOf('orders.order-created-value').length, 0);
    registry.frozen.clear();
    const registered = await schemaRegistryBuild.run({ mode: 'register' });
    assert.equal(registered.isCompatible, true);
    assert.ok(registered.events.every((e) => typeof e.id === 'number'));
    const error = await rejectionOf(schemaRegistryBuild.run({ broker: 'none' }));
    assert.equal(
      testTool.codeOf(() => {
        throw error;
      }),
      'leyyo.broker.schema.build.no-registry',
    );
  });

  test('[broker-t587] broker.schema-files writes a file per event in its format, without asking the registry; an unknown word is a developer error', async () => {
    const registry = registryOf();
    await open({ formatOf: (topic) => (topic === HELD ? 'avro' : undefined) }, [
      [HELD, ParcelHeld],
      ['orders.order-created', OrderCreated],
    ]);
    const out = await mkdtemp(path.join(tmpdir(), 'leyyo-schemas-'));
    const written = vi.spyOn(process.stdout, 'write').mockImplementation(() => true);
    try {
      await brokerSchemaFilesTask.run(['--out', out]);
      assert.equal(registry.asked.length, 0);
      const files = await readdir(out);
      assert.ok(files.includes(`${HELD}.v1.avsc`), files.join());
      assert.ok(files.includes('orders.order-created.v1.json'), files.join());
      const avro = JSON.parse(await readFile(path.join(out, `${HELD}.v1.avsc`), 'utf8')) as {
        type: string;
      };
      assert.equal(avro.type, 'record');
      for (const args of [['--nope'], ['--out'], ['--broker', '--out']]) {
        assert.equal(
          await testTool.rejectionCodeOf(brokerSchemaFilesTask.run(args)),
          'leyyo.broker.schema.files.invalid-argument',
        );
      }
    } finally {
      written.mockRestore();
      await rm(out, { recursive: true });
    }
  });
});
