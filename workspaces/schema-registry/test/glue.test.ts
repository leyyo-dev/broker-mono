import { afterEach, beforeEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { deflateSync } from 'node:zlib';
import { config, DeveloperError, healthChecks, logger, settings, testResets } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { brokers, listeners } from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';
import {
  BrokerSchemaIncompatibleError,
  BrokerSchemaRegistryAuthenticationError,
  BrokerSchemaRegistryUnavailableError,
  BrokerSchemaUnknownError,
  SCHEMA_ID_HEADER,
  schemaRegistryBuild,
  type SchemaRegistryCheck,
} from '@leyyo/broker-schema-registry';
import {
  GLUE_SCHEMA_REGISTRY_CONFIG,
  GlueSchemaRegistry,
  type GlueSchemaRegistryOptions,
} from '@leyyo/broker-schema-registry/glue';
import { ParcelSent, Place } from './fixtures/binary.ts';
import { GlueServer } from './fixtures/glue-server.ts';
import { CatalogChanged } from './fixtures/nested.ts';
import { OrderCreated, OrderCreatedChanged } from './fixtures/registry-memory.ts';

const CREATED = 'orders.order-created';
const SENT = 'shipping.parcel-sent';
const MOVED = 'shipping.place-moved';
const ORDER = { orderId: 'o-1', amount: 3 };
const PARCEL = {
  parcelId: 'p',
  grams: 5,
  price: 1.5,
  isFragile: true,
  sentAt: '2026-12-24',
  from: { city: 'a' },
  stops: [{ city: 'b' }],
  counts: { box: 1 },
};
let glue: GlueServer;
let endpoint: string;

async function open(
  options: GlueSchemaRegistryOptions,
  events: readonly (readonly [string, Parameters<GlueSchemaRegistry['event']>[1]])[],
  name = 'main',
): Promise<{ broker: BrokerMemory; check: SchemaRegistryCheck; got: unknown[] }> {
  const broker = BrokerMemory.create(name).configure({}).attach();
  await broker.connect();
  const setup = GlueSchemaRegistry.create(name).configure({
    endpoint,
    region: 'eu-central-1',
    accessKeyId: 'test',
    secretAccessKey: 'test',
    registry: 'events',
    ...options,
  });
  for (const [topic, type] of events) {
    setup.event(topic, type);
  }
  const got: unknown[] = [];
  return { broker, check: setup.attach(), got };
}

async function collect(broker: BrokerMemory, topics: string[], got: unknown[]): Promise<void> {
  await broker.subscribe({
    topics,
    purpose: 'collect',
    retries: 0,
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

beforeEach(async () => {
  glue = new GlueServer();
  endpoint = await glue.start();
});

afterEach(async () => {
  await listeners.stop();
  listeners.$testReset();
  brokers.$testReset();
  await testResets.$testRun();
  healthChecks.$testReset();
  config.$testReset();
  settings.$testReset();
  logger.$testReset();
  await glue.stop();
});

describe('AWS Glue Schema Registry (broker-11; the AWS SDK against a fake of the service)', () => {
  test('[broker-t581] an Avro and a Protobuf event: the schema is created under the topic with BACKWARD, the value is the header 3, no compression, the UUID, for Protobuf the place of the message by name, and the payload; a compressed value is read too, and one of another schema is refused with shouldValidate', async () => {
    const { broker, check, got } = await open(
      { formatOf: (topic) => (topic === SENT ? 'protobuf' : 'avro'), shouldValidate: true },
      [
        [CREATED, OrderCreated],
        [SENT, ParcelSent],
        [MOVED, Place],
      ],
    );
    await check.prepare([], broker.$leyyo);
    assert.deepEqual(glue.ops().slice(0, 2), ['RegisterSchemaVersion', 'CreateSchema']);
    assert.deepEqual([...glue.schemas.keys()], [CREATED, SENT, MOVED]);
    assert.equal(glue.schemas.get(CREATED)?.compatibility, 'BACKWARD');
    assert.equal(glue.schemas.get(SENT)?.format, 'PROTOBUF');
    await collect(broker, [CREATED, SENT, MOVED], got);
    await broker.publish(CREATED, { data: ORDER });
    await broker.publish(SENT, { data: PARCEL });
    await broker.drain();
    assert.deepEqual(got, [ORDER, PARCEL]);
    const [order] = broker.native.get(CREATED) ?? [];
    const [parcel] = broker.native.get(SENT) ?? [];
    assert.ok(order?.value instanceof Uint8Array && parcel?.value instanceof Uint8Array);
    const value = Buffer.from(order.value);
    assert.deepEqual([value[0], value[1]], [3, 0]);
    assert.equal(
      value.subarray(2, 18).toString('hex'),
      String(check.idOf(CREATED)).replaceAll('-', ''),
    );
    assert.equal(order.headers[SCHEMA_ID_HEADER], undefined);
    // ParcelSent sorts before its own CountsEntry, ParcelSent_from and ParcelSent_stops.
    assert.equal(parcel.value[18], 0);
    const send = (topic: string, bytes: Uint8Array): Promise<void> =>
      (
        broker as unknown as { send(topic: string, messages: readonly unknown[]): Promise<void> }
      ).send(topic, [{ value: bytes, headers: {} }]);
    const packed = Buffer.concat([value.subarray(0, 18), deflateSync(value.subarray(18))]);
    packed[1] = 5;
    await send(CREATED, packed);
    await broker.drain();
    assert.deepEqual(got[2], ORDER);
    await send(MOVED, value);
    await send(CREATED, Buffer.concat([value.subarray(0, 1), Buffer.from([5]), value.subarray(2)]));
    await broker.drain();
    assert.equal(got.length, 3);
    assert.deepEqual(
      [MOVED, CREATED].map((t) => broker.native.get(`${t}.dlq`)?.[0]?.headers['dlq-error']),
      [
        'leyyo.broker.schema.BrokerSchemaForeignError',
        'leyyo.broker.schema.BrokerSchemaIdInvalidError',
      ],
    );
  });

  test('[broker-t615] without the grant to read schema versions a message waits, though its schema name may be asked; one refused version among readable ones is a dead letter', async () => {
    const { broker, check, got } = await open({ shouldValidate: true }, [[CREATED, OrderCreated]]);
    await check.prepare();
    const { id: own } = glue.schemas.get(CREATED)?.versions[0] ?? { id: '' };
    const reader = await open({ shouldValidate: true }, [], 'reader');
    const send = async (id: string): Promise<void> => {
      await reader.broker.publish(CREATED, { data: ORDER, headers: { [SCHEMA_ID_HEADER]: id } });
      await reader.broker.drain();
    };
    const deadLetters = (): number => reader.broker.native.get(`${CREATED}.dlq`)?.length ?? 0;
    await reader.broker.subscribe({
      topics: CREATED,
      purpose: 'collect',
      retries: 1,
      retryDelayMs: 1,
      retryMaxDelayMs: 5,
      handlerTimeoutMs: 400,
      handlerGraceMs: 1,
      handler: (message) => {
        got.push(message.data);
        return Promise.resolve();
      },
    });
    glue.denied.add('GetSchemaVersion');
    await send(own);
    assert.deepEqual([got.length, deadLetters()], [0, 0]);
    glue.denied.clear();
    await send(own);
    assert.deepEqual([got.length, deadLetters()], [2, 0]);
    const foreign = '11111111-2222-4333-8444-555555555555';
    glue.denied.add(foreign);
    await send(foreign);
    assert.deepEqual([got.length, deadLetters()], [2, 1]);
    await broker.close();
    await reader.broker.close();
  });

  test('[broker-t617] a refused version that comes first in a new process is a dead letter when the latest version of the schema of the topic can be read or there is no such schema, else the message waits', async () => {
    const { broker, check, got } = await open({ shouldValidate: true }, [[CREATED, OrderCreated]]);
    await check.prepare();
    const { id: own } = glue.schemas.get(CREATED)?.versions[0] ?? { id: '' };
    const foreign = '11111111-2222-4333-8444-555555555555';
    const deadLettersOf = async (name: string): Promise<number> => {
      const reader = await open({ shouldValidate: true }, [], name);
      await reader.broker.subscribe({
        topics: CREATED,
        purpose: 'collect',
        retries: 1,
        retryDelayMs: 1,
        retryMaxDelayMs: 5,
        handlerTimeoutMs: 400,
        handlerGraceMs: 1,
        handler: (message) => {
          got.push(message.data);
          return Promise.resolve();
        },
      });
      await reader.broker.publish(CREATED, {
        data: ORDER,
        headers: { [SCHEMA_ID_HEADER]: foreign },
      });
      await reader.broker.drain();
      const { length } = reader.broker.native.get(`${CREATED}.dlq`) ?? [];
      await reader.broker.close();
      return length;
    };
    glue.denied.add(foreign).add(own);
    assert.equal(await deadLettersOf('first'), 0);
    glue.denied.delete(own);
    assert.equal(await deadLettersOf('second'), 1);
    // The schema of the topic does not exist (EntityNotFoundException): an answer as well.
    glue.schemas.delete(CREATED);
    assert.equal(await deadLettersOf('third'), 1);
    assert.deepEqual(got, []);
    await broker.close();
  });

  test('[broker-t582] JSON messages keep their text with the UUID in the Schema-Id header and a draft-07 schema; a pending version is waited for, a failed one is BrokerSchemaIncompatibleError; the compatibility is changed only where it differs; shouldRegister false looks up', async () => {
    glue.pending = 2;
    const { broker, check, got } = await open(
      { shouldValidate: true, compatibility: 'full-transitive' },
      [
        [CREATED, OrderCreated],
        ['catalog.catalog-changed', CatalogChanged],
      ],
    );
    await check.prepare();
    const held = JSON.parse(
      glue.schemas.get('catalog.catalog-changed')?.versions[0]?.definition ?? '',
    ) as {
      $schema: string;
      definitions: object;
    };
    assert.equal(held.$schema, 'http://json-schema.org/draft-07/schema#');
    assert.deepEqual(Object.keys(held.definitions), ['def1']);
    assert.equal(JSON.stringify(held).includes('$defs'), false);
    assert.equal(glue.schemas.get(CREATED)?.compatibility, 'FULL_ALL');
    await collect(broker, [CREATED], got);
    await broker.publish(CREATED, { data: ORDER });
    await broker.drain();
    assert.deepEqual(got, [ORDER]);
    const [message] = broker.native.get(CREATED) ?? [];
    assert.equal(message?.value, JSON.stringify(ORDER));
    assert.equal(message.headers[SCHEMA_ID_HEADER], check.idOf(CREATED));

    glue.ops();
    const same = await open(
      { compatibility: 'full-transitive' },
      [[CREATED, OrderCreated]],
      'same',
    );
    await same.check.prepare();
    assert.deepEqual(glue.ops(), ['GetSchema', 'RegisterSchemaVersion']);
    const looks = await open({ shouldRegister: false }, [[CREATED, OrderCreated]], 'looks');
    await looks.check.prepare();
    assert.equal(looks.check.idOf(CREATED), check.idOf(CREATED));
    const lacks = await open({ shouldRegister: false }, [[CREATED, OrderCreatedChanged]], 'lacks');
    assert.ok((await rejectionOf(lacks.check.prepare())) instanceof BrokerSchemaUnknownError);
    glue.frozen.add(CREATED);
    glue.pending = 1;
    const changed = await open({}, [[CREATED, OrderCreatedChanged]], 'changed');
    assert.ok(
      (await rejectionOf(changed.check.prepare())) instanceof BrokerSchemaIncompatibleError,
    );
    const built = await schemaRegistryBuild.run({ broker: 'changed', mode: 'register' });
    assert.equal(built.isCompatible, false);
  });

  test('[broker-t583] comparing without registering is refused by name; refused credentials, a service that does not answer and a refused schema are the errors of the package; the config is read from BROKER_GLUE_SCHEMA_REGISTRY_*; a plain http endpoint off loopback is refused', async () => {
    const { check } = await open({}, [[CREATED, OrderCreated]]);
    await check.register();
    const comparison = await rejectionOf(schemaRegistryBuild.run({ mode: 'check' }));
    assert.equal(
      testTool.codeOf(() => {
        throw comparison;
      }),
      'leyyo.broker.schema.no-comparison',
    );
    assert.equal((await check.health()).status, 'UP');
    glue.failure = 'AccessDeniedException';
    assert.ok(
      (await rejectionOf(check.register())) instanceof BrokerSchemaRegistryAuthenticationError,
    );
    assert.equal((await check.health()).details.registry, 'refused');
    glue.failure = 'InvalidInputException';
    const refused = await rejectionOf(check.register());
    assert.ok(refused instanceof DeveloperError);
    assert.equal(
      testTool.codeOf(() => {
        throw refused;
      }),
      'leyyo.broker.schema.refused-schema',
    );
    glue.failure = 'EntityLimitExceededException';
    assert.ok(
      (await rejectionOf(check.register())) instanceof BrokerSchemaRegistryUnavailableError,
    );
    glue.failure = undefined;

    config.load({
      sources: [
        testTool.source(
          {
            BROKER_GLUE_SCHEMA_REGISTRY_ENDPOINT: endpoint,
            BROKER_GLUE_SCHEMA_REGISTRY_REGION: 'eu-central-1',
            BROKER_GLUE_SCHEMA_REGISTRY_ACCESS_KEY_ID: 'test',
            BROKER_GLUE_SCHEMA_REGISTRY_SECRET_ACCESS_KEY: 'test',
            BROKER_GLUE_SCHEMA_REGISTRY_REGISTRY: 'events',
            BROKER_GLUE_SCHEMA_REGISTRY_FORMAT: 'avro',
          },
          'env',
        ),
      ],
    });
    const env = GlueSchemaRegistry.create('env')
      .configure(GLUE_SCHEMA_REGISTRY_CONFIG)
      .event(MOVED, Place)
      .attach();
    await env.prepare();
    assert.equal(glue.schemas.get(MOVED)?.format, 'AVRO');
    const plain = await open(
      { endpoint: 'http://glue.example.com' },
      [[CREATED, OrderCreated]],
      'plain',
    );
    const error = await rejectionOf(plain.check.prepare());
    assert.equal(
      testTool.codeOf(() => {
        throw error;
      }),
      'leyyo.core.transport.refused',
    );
  });
});
