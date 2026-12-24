import { execFile } from 'node:child_process';
import { afterAll, afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { randomBytes } from 'node:crypto';
import { config, logger, provider as providers, settings, testResets } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { brokers, listeners } from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';
import { BrokerKafka } from '@leyyo/broker-kafka';
import { httpClients } from '@leyyo/http';
import { FetchProvider } from '@leyyo/http-fetch';
import {
  BrokerSchemaForeignError,
  BrokerSchemaIncompatibleError,
  BrokerSchemaRegistry,
  BrokerSchemaUnknownError,
  SCHEMA_ID_HEADER,
  type BrokerSchemaRegistryOptions,
  type SchemaRegistryCheck,
} from '@leyyo/broker-schema-registry';
import { ParcelSent, ParcelSentChanged, ParcelSentMore, Place } from './fixtures/binary.ts';
import { OrderPlaced, OrderPlacedChanged, OrderPlacedRenamed } from './fixtures/nested.ts';
import { OrderCreated, OrderCreatedChanged } from './fixtures/registry-memory.ts';
import { vitestKit } from '@leyyo/test/vitest';

// Runs against a real registry that serves the Confluent Schema Registry API when
// BROKER_SCHEMA_REGISTRY_URL is set (the ly-schema-registry container of leyyo/docker-compose:
// Apicurio Registry, http://127.0.0.1:38089/apis/ccompat/v7; or ly-confluent-registry: Confluent's
// own, http://127.0.0.1:38098, with BROKER_SCHEMA_REGISTRY_USER and _PASSWORD); skipped otherwise. Each run uses
// subjects of its own and deletes them at its end, so a shared server is fine.
const live = testTool.envOf('BROKER_SCHEMA_REGISTRY');
const liveUrl = live['url'];
/** The address and the sign-in of the registry, as the package takes them. */
const SERVER: BrokerSchemaRegistryOptions = {
  url: liveUrl,
  ...(live['user'] === undefined ? {} : { user: live['user'], password: live['password'] }),
};
const TARGET = (liveUrl ?? '').includes('/apis/ccompat')
  ? 'Apicurio Registry 3.4.1, Confluent Schema Registry API /apis/ccompat/v7 (apicurio/apicurio-registry:3.4)'
  : 'Confluent Schema Registry 8.4.1, HTTP Basic (confluentinc/cp-schema-registry:8.4.1)';
// The Kafka cluster of the wire format test (the ly-kafka container), when BROKER_KAFKA_BROKERS is set.
const kafkaBrokers = testTool.envOf('BROKER_KAFKA')['brokers'];
/** The container of Confluent's registry, whose image has its serializers as command line tools. */
const container = live['container'];
const RUN = `run-${String(process.pid)}-${randomBytes(3).toString('hex')}`;
const CREATED = `${RUN}.order-created`;
const PAID = `${RUN}.order-paid`;
/** The subjects of the run, deleted at its end. */
const made = new Set<string>();
/** Whether the test attached the HTTP provider already. */
let hasProvider = false;

/** One call of the registry as its operator, apart from the package's client. */
async function registry(
  method: 'GET' | 'DELETE',
  path: string,
): Promise<{ readonly status: number; readonly body: unknown }> {
  const response = await fetch(`${liveUrl ?? ''}${path}`, {
    method,
    ...(live['user'] === undefined
      ? {}
      : {
          headers: {
            authorization: `Basic ${Buffer.from(`${live['user']}:${live['password'] ?? ''}`).toString('base64')}`,
          },
        }),
  });
  const text = await response.text();
  return { status: response.status, body: text === '' ? undefined : (JSON.parse(text) as unknown) };
}

/** A connected memory broker with the real registry attached; the fetch provider sends the calls. */
async function open(
  name: string,
  options: BrokerSchemaRegistryOptions,
  events: readonly (readonly [string, Parameters<BrokerSchemaRegistry['event']>[1]])[],
): Promise<{ broker: BrokerMemory; check: SchemaRegistryCheck }> {
  if (!hasProvider) {
    hasProvider = true;
    FetchProvider.create().client({ timeoutMs: 10_000 }).attach();
  }
  const broker = BrokerMemory.create(name).configure({}).attach();
  await broker.connect();
  const setup = BrokerSchemaRegistry.create(name).configure({ ...SERVER, ...options });
  for (const [topic, type] of events) {
    setup.event(topic, type);
    made.add(`${topic}-value`);
  }
  return { broker, check: setup.attach() };
}

/** The error a promise rejects with. */
async function rejectionOf(work: Promise<unknown>): Promise<unknown> {
  try {
    await work;
  } catch (e) {
    return e;
  }
  return undefined;
}

afterEach(async () => {
  await listeners.stop();
  listeners.$testReset();
  brokers.$testReset();
  await testResets.$testRun();
  httpClients.$testReset();
  providers.$testClear('http-client');
  hasProvider = false;
  config.$testReset();
  settings.$testReset();
  logger.$testReset();
});

afterAll(async () => {
  if (liveUrl === undefined) {
    return;
  }
  for (const subject of made) {
    const path = `/subjects/${encodeURIComponent(subject)}`;
    await registry('DELETE', path);
    await registry('DELETE', `${path}?permanent=true`);
    await registry('DELETE', `/config/${encodeURIComponent(subject)}`);
  }
});

describe.skipIf(liveUrl === undefined)(
  'a real schema registry (BROKER_SCHEMA_REGISTRY_URL)',
  () => {
    vitestKit.useRealRun({
      package: '@leyyo/broker-schema-registry',
      target: TARGET,
      kind: 'container',
    });
    test('[broker-t530] the JSON Schema of a DTO is registered under <topic>-value and read back as JSON; the same schema again has the same id; a message carries the id, and a consumer checks the payload against the schema of that id', async () => {
      const { broker, check } = await open(
        'main',
        // The second publish stands for another service: not checked before it goes.
        { shouldValidate: true, shouldValidateOutgoing: false, compatibility: 'backward' },
        [[CREATED, OrderCreated]],
      );
      await check.prepare();
      const id = Number(check.idOf(CREATED));
      assert.ok(id >= 1);
      const stored = await registry('GET', `/schemas/ids/${String(id)}`);
      assert.equal(stored.status, 200);
      const body = stored.body as { schema: string; schemaType: string };
      assert.equal(body.schemaType, 'JSON');
      // Confluent's registry answers the normalized text: the keys in its own order.
      const schema = JSON.parse(body.schema) as { properties: { orderId: { type: string } } };
      assert.equal(schema.properties.orderId.type, 'string');
      const versions = await registry(
        'GET',
        `/subjects/${encodeURIComponent(`${CREATED}-value`)}/versions`,
      );
      assert.deepEqual(versions.body, [1]);
      const mode = await registry('GET', `/config/${encodeURIComponent(`${CREATED}-value`)}`);
      assert.equal((mode.body as { compatibilityLevel?: string }).compatibilityLevel, 'BACKWARD');
      // Another pod registers the same schema: the same id, no second version.
      const pod = await open('pod', {}, [[CREATED, OrderCreated]]);
      await pod.check.prepare();
      assert.equal(pod.check.idOf(CREATED), id);
      assert.deepEqual(
        (await registry('GET', `/subjects/${encodeURIComponent(`${CREATED}-value`)}/versions`))
          .body,
        [1],
      );
      const got: unknown[] = [];
      await broker.subscribe({
        topics: CREATED,
        purpose: 'billing',
        retries: 1,
        retryDelayMs: 1,
        handler: (message) => {
          got.push(message.data);
          return Promise.resolve();
        },
      });
      await broker.publish(CREATED, { data: { orderId: 'a', amount: 1 } });
      await broker.publish(CREATED, { data: { orderId: 'b', amount: 'two' } });
      await broker.drain();
      assert.deepEqual(
        (broker.native.get(CREATED) ?? []).map((m) => m.headers[SCHEMA_ID_HEADER]),
        [String(id), String(id)],
      );
      assert.deepEqual(got, [{ orderId: 'a', amount: 1 }]);
      const letters = broker.native.get(`${CREATED}.dlq`) ?? [];
      assert.equal(letters.length, 1);
      assert.equal(letters[0]?.headers['dlq-error'], 'leyyo.core.ValidationError');
      assert.equal(letters[0].headers['dlq-attempts'], '1');
      await broker.close();
      await pod.broker.close();
    });

    test('[broker-t531] the registry says before a deploy that a changed DTO breaks a backward subject, and refuses to register it; an id it does not know sends the message to the dead letters; a service that only looks ids up finds a registered schema and ends its start on a missing one', async () => {
      const first = await open('main', { compatibility: 'backward', shouldValidate: true }, [
        [CREATED, OrderCreated],
      ]);
      await first.check.prepare();
      const id = first.check.idOf(CREATED);
      const next = await open('next', {}, [[CREATED, OrderCreatedChanged]]);
      const [result] = await next.check.compatibility();
      assert.equal(result?.subject, `${CREATED}-value`);
      assert.equal(result.isCompatible, false);
      assert.equal(result.isNew, false);
      assert.ok(result.messages.length > 0);
      const refused = await rejectionOf(next.check.prepare());
      assert.ok(refused instanceof BrokerSchemaIncompatibleError);
      assert.ok((refused.params['messages'] as string[]).length > 0);
      await assert.rejects(
        next.broker.publish(CREATED, { data: { orderId: 'a', amount: '1' } }),
        BrokerSchemaIncompatibleError,
      );
      assert.equal(next.broker.native.get(CREATED), undefined);
      // A subject without a schema is new: nothing can break.
      const fresh = await open('fresh', {}, [[PAID, OrderCreated]]);
      assert.deepEqual(await fresh.check.compatibility(), [
        {
          topic: PAID,
          dataVersion: 1,
          subject: `${PAID}-value`,
          isCompatible: true,
          isNew: true,
          messages: [],
        },
      ]);
      // A consumer meets an id the registry does not know.
      const MOVED = `${RUN}.order-moved`;
      await first.broker.subscribe({
        topics: MOVED,
        purpose: 'billing',
        handler: () => Promise.resolve(),
      });
      await first.broker.publish(MOVED, { data: {}, headers: { 'schema-id': '2147480000' } });
      await first.broker.drain();
      assert.equal(
        first.broker.native.get(`${MOVED}.dlq`)?.[0]?.headers['dlq-error'],
        'leyyo.broker.schema.BrokerSchemaUnknownError',
      );
      // Lookup only: the registered schema is found, a missing one ends the start.
      const reader = await open('reader', { shouldRegister: false }, [[CREATED, OrderCreated]]);
      await reader.check.prepare();
      assert.equal(reader.check.idOf(CREATED), id);
      const lost = await open('lost', { shouldRegister: false }, [[PAID, OrderCreated]]);
      const missing = await rejectionOf(lost.check.prepare());
      assert.ok(missing instanceof BrokerSchemaUnknownError);
      assert.equal(missing.params['subject'], `${PAID}-value`);
      assert.equal(
        (await registry('GET', `/subjects/${encodeURIComponent(`${PAID}-value`)}/versions`)).status,
        404,
      );
      for (const opened of [first, next, fresh, reader, lost]) {
        await opened.broker.close();
      }
    });

    test('[broker-t555] on a real registry: an id of another subject is refused as foreign and goes to the dead letters; a renamed nested DTO has the same id and no new version, a changed one is said to break a backward subject and is refused; the health check answers UP', async () => {
      const PLACED = `${RUN}.order-placed`;
      const first = await open('main', { shouldValidate: true, compatibility: 'backward' }, [
        [CREATED, OrderCreated],
        [PLACED, OrderPlaced],
      ]);
      await first.check.prepare();
      const created = first.check.idOf(CREATED);
      const placed = first.check.idOf(PLACED);
      assert.ok(created !== undefined && placed !== undefined && created !== placed);
      assert.deepEqual(await first.check.health(), {
        status: 'UP',
        details: { registry: 'up', declared: 2, cached: 2, schemas: 0, canPublish: true },
      });
      // An order-created message that carries the id of the order-placed schema.
      const refused = await rejectionOf(
        first.check.incoming(CREATED, {
          data: { orderId: 'a', first: { sku: 's', quantity: 1 }, lines: [] },
          dataVersion: 1,
          headers: { [SCHEMA_ID_HEADER]: String(placed) },
        }),
      );
      assert.ok(refused instanceof BrokerSchemaForeignError);
      assert.equal(refused.params['subject'], `${CREATED}-value`);
      assert.equal(refused.params['schemaId'], placed);
      // Through the broker: the header of the check wins on a declared topic, so the foreign id
      // is written on a topic the first service declares nothing for, read by a third service.
      const MOVED = `${RUN}.order-moved`;
      const reader = await open('reader', { shouldValidate: true }, []);
      await reader.broker.subscribe({
        topics: MOVED,
        purpose: 'billing',
        handler: () => Promise.resolve(),
      });
      await reader.broker.publish(MOVED, {
        data: { orderId: 'a', amount: 1 },
        headers: { [SCHEMA_ID_HEADER]: String(created) },
      });
      await reader.broker.drain();
      assert.equal(
        reader.broker.native.get(`${MOVED}.dlq`)?.[0]?.headers['dlq-error'],
        'leyyo.broker.schema.BrokerSchemaForeignError',
      );
      // The nested class renamed: the same schema, so the same id and still one version.
      const renamed = await open('renamed', {}, [[PLACED, OrderPlacedRenamed]]);
      const same = await renamed.check.compatibility();
      assert.deepEqual([same[0]?.isCompatible, same[0]?.isNew], [true, false]);
      await renamed.check.prepare();
      assert.equal(renamed.check.idOf(PLACED), placed);
      const subject = encodeURIComponent(`${PLACED}-value`);
      assert.deepEqual((await registry('GET', `/subjects/${subject}/versions`)).body, [1]);
      const looked = await open('looked', { shouldRegister: false }, [
        [PLACED, OrderPlacedRenamed],
      ]);
      await looked.check.prepare();
      assert.equal(looked.check.idOf(PLACED), placed);
      // The nested class changed: the registry sees inside it now.
      const changed = await open('changed', {}, [[PLACED, OrderPlacedChanged]]);
      const [result] = await changed.check.compatibility();
      assert.equal(result?.isCompatible, false);
      assert.ok(result.messages.length > 0);
      assert.ok(
        (await rejectionOf(changed.check.prepare())) instanceof BrokerSchemaIncompatibleError,
      );
      assert.deepEqual((await registry('GET', `/subjects/${subject}/versions`)).body, [1]);
      for (const opened of [first, reader, renamed, looked, changed]) {
        await opened.broker.close();
      }
    });

    test('[broker-t580] Avro and Protobuf schemas made of the DTOs are taken by the registry as they are, found again by a second service, read back by their ids into the payloads, and compared: a changed type is incompatible, an added optional field is not', async () => {
      for (const format of ['avro', 'protobuf'] as const) {
        const topic = `${RUN}.${format}-sent`;
        const subject = encodeURIComponent(`${topic}-value`);
        const writer = await open(`${format}-writer`, { format, compatibility: 'backward' }, [
          [topic, ParcelSent],
        ]);
        await writer.check.prepare([], writer.broker.$leyyo);
        const id = Number(writer.check.idOf(topic));
        assert.ok(id >= 1);
        const stored = (await registry('GET', `/schemas/ids/${String(id)}`)).body as {
          schemaType?: string;
        };
        assert.equal(stored.schemaType ?? 'AVRO', format.toUpperCase());
        const looked = await open(`${format}-looked`, { format, shouldRegister: false }, [
          [topic, ParcelSent],
        ]);
        await looked.check.prepare();
        assert.equal(looked.check.idOf(topic), id);
        // The reader has another check, so it reads the schema from the registry.
        const got: unknown[] = [];
        await writer.broker.subscribe({
          topics: topic,
          purpose: 'reads',
          handler: (message) => {
            got.push(message.data);
            return Promise.resolve();
          },
        });
        const parcel = {
          parcelId: 'p',
          grams: 12,
          price: 1.25,
          isFragile: true,
          sentAt: '2026-12-24',
          from: { city: 'İzmir', zip_code: '35' },
          stops: [{ city: 'a' }],
          counts: { box: 2 },
        };
        await writer.broker.publish(topic, { data: parcel });
        await writer.broker.drain();
        assert.deepEqual(got, [parcel]);
        const more = await open(`${format}-more`, { format }, [[topic, ParcelSentMore]]);
        assert.equal((await more.check.compatibility())[0]?.isCompatible, true);
        const changed = await open(`${format}-changed`, { format }, [[topic, ParcelSentChanged]]);
        assert.equal((await changed.check.compatibility())[0]?.isCompatible, false);
        assert.ok(
          (await rejectionOf(changed.check.prepare())) instanceof BrokerSchemaIncompatibleError,
        );
        assert.deepEqual((await registry('GET', `/subjects/${subject}/versions`)).body, [1]);
        for (const opened of [writer, looked, more, changed]) {
          await opened.broker.close();
        }
      }
    });

    describe.skipIf(kafkaBrokers === undefined)('with Kafka (BROKER_KAFKA_BROKERS)', () => {
      test('[broker-t585] an Avro and a Protobuf message over Kafka have the wire format of Confluent, with and without shouldFrameSchemaId, and are read back', async () => {
        const prefix = `bin${String(process.pid)}x${String(Date.now())}`;
        FetchProvider.create().client({ timeoutMs: 10_000 }).attach();
        hasProvider = true;
        for (const [format, shouldFrameSchemaId] of [
          ['avro', false],
          ['protobuf', true],
        ] as const) {
          const topic = `${prefix}.${format}-sent`;
          const name = `${prefix}-${format}`;
          const broker = BrokerKafka.create(name)
            .configure({
              brokers: (kafkaBrokers ?? '').split(';'),
              partitions: 1,
              shouldFrameSchemaId,
            })
            .attach();
          await broker.connect();
          made.add(`${topic}-value`);
          const check = BrokerSchemaRegistry.create(name)
            .configure({ ...SERVER, format, shouldValidate: true })
            .event(topic, Place)
            .attach();
          await check.prepare([], broker.$leyyo);
          const admin = broker.native.admin();
          await admin.connect();
          const raw = broker.native.consumer({
            kafkaJS: { groupId: `${name}.raw`, fromBeginning: true },
          });
          const values: Buffer[] = [];
          const got: unknown[] = [];
          const sub = await broker.subscribe({
            topics: topic,
            purpose: name,
            fromBeginning: true,
            retries: 0,
            handler: (message) => {
              got.push(message.data);
              return Promise.resolve();
            },
          });
          try {
            await broker.publish(topic, { data: { city: 'İzmir' } });
            await raw.connect();
            await raw.subscribe({ topics: [topic] });
            await raw.run({
              eachMessage: ({ message }) => {
                values.push(message.value ?? Buffer.alloc(0));
                return Promise.resolve();
              },
            });
            await vi.waitFor(
              () => {
                assert.equal(values.length, 1);
                assert.deepEqual(got, [{ city: 'İzmir' }]);
              },
              { timeout: 30_000, interval: 200 },
            );
            const [value] = values;
            assert.deepEqual([value?.[0], value?.readUInt32BE(1)], [0, check.idOf(topic)]);
          } finally {
            await sub.stop();
            await Promise.allSettled([raw.disconnect()]);
            await broker.close();
            const existing = new Set(await admin.listTopics());
            await admin.deleteTopics({
              topics: [topic, `${topic}.dlq`].filter((t) => existing.has(t)),
            });
            const known = new Set((await admin.listGroups()).groups.map((g) => g.groupId));
            const ours = [sub.group, `${name}.raw`].filter((g) => known.has(g));
            if (ours.length > 0) {
              await admin.deleteGroups(ours);
            }
            await admin.disconnect();
          }
        }
      }, 90_000);

      describe.skipIf(container === undefined)(
        "Confluent's own serializers (BROKER_SCHEMA_REGISTRY_CONTAINER)",
        () => {
          /** Runs a console tool of the registry's image, which uses Confluent's Java serializers. */
          const tool = (kind: 'producer' | 'consumer', topic: string, format: string) => {
            const isReading = kind === 'consumer';
            const property = isReading ? '--formatter-property' : '--reader-property';
            const settings = [
              'schema.registry.url=http://localhost:8081',
              'basic.auth.credentials.source=USER_INFO',
              `schema.registry.basic.auth.user.info=${live['user'] ?? ''}:${live['password'] ?? ''}`,
            ];
            return (more: readonly string[], input: string): Promise<string> =>
              new Promise((resolve, reject) => {
                const child = execFile(
                  'docker',
                  [
                    ...['exec', '-i', '-e', 'SCHEMA_REGISTRY_LOG4J_LOGGERS=ERROR', container ?? ''],
                    `kafka-${format}-console-${kind}`,
                    ...['--bootstrap-server', 'ly-kafka-test:9092', '--topic', topic],
                    ...(isReading
                      ? ['--from-beginning', '--max-messages', '1', '--timeout-ms', '20000']
                      : []),
                    ...[...settings, ...more].flatMap((setting) => [property, setting]),
                  ],
                  { timeout: 40_000 },
                  (e, stdout, stderr) => {
                    if (e === null) {
                      resolve(`${stdout}\n${stderr}`);
                    } else {
                      reject(new Error(`${e.message}\n${stdout}\n${stderr}`));
                    }
                  },
                );
                child.stdin?.end(input);
              });
          };

          test("[broker-t588] a message written by Confluent's own serializer (JSON Schema, Avro, Protobuf) with the schema leyyo registered is read, checked and handled; one written by leyyo is read by Confluent's own deserializer", async () => {
            // The JSON of each format's own tool: Avro names the member of a union.
            const INPUTS = {
              json: '{"city":"Ankara","zip_code":"06"}\n',
              avro: '{"city":"Ankara","zip_code":{"string":"06"}}\n',
              protobuf: '{"city":"Ankara","zip_code":"06"}\n',
            };
            const SEEN = {
              json: { city: 'İzmir', zip_code: '35' },
              avro: { city: 'İzmir', zip_code: { string: '35' } },
              protobuf: { city: 'İzmir', zip_code: '35' },
            };
            const prefix = `own${String(process.pid)}x${String(Date.now())}`;
            FetchProvider.create().client({ timeoutMs: 10_000 }).attach();
            hasProvider = true;
            const read = await Promise.all(
              (['json', 'avro', 'protobuf'] as const).map(async (format) => {
                const topic = `${prefix}.${format}-sent`;
                const name = `${prefix}-${format}`;
                const broker = BrokerKafka.create(name)
                  .configure({
                    brokers: (kafkaBrokers ?? '').split(';'),
                    partitions: 1,
                    shouldFrameSchemaId: true,
                  })
                  .attach();
                await broker.connect();
                made.add(`${topic}-value`);
                const check = BrokerSchemaRegistry.create(name)
                  .configure({ ...SERVER, format, shouldValidate: true })
                  .event(topic, Place)
                  .attach();
                await check.prepare([], broker.$leyyo);
                const got: unknown[] = [];
                const sub = await broker.subscribe({
                  topics: topic,
                  purpose: name,
                  fromBeginning: true,
                  retries: 0,
                  handler: (message) => {
                    got.push(message.data);
                    return Promise.resolve();
                  },
                });
                const admin = broker.native.admin();
                await admin.connect();
                try {
                  await broker.publish(topic, { data: { city: 'İzmir', zip_code: '35' } });
                  const kind = format === 'json' ? 'json-schema' : format;
                  // First the one leyyo wrote, then one of Confluent's, by the id in the registry.
                  const seen = await tool('consumer', topic, kind)([], '');
                  await tool(
                    'producer',
                    topic,
                    kind,
                  )([`value.schema.id=${String(check.idOf(topic))}`], INPUTS[format]);
                  await vi.waitFor(
                    () => {
                      assert.equal(got.length, 2);
                    },
                    { timeout: 20_000, interval: 100 },
                  );
                  const line = seen.split('\n').find((l) => l.includes('zmir'));
                  return [format, JSON.parse(line ?? 'null') as unknown, ...got];
                } finally {
                  await sub.stop();
                  await broker.close();
                  const existing = new Set(await admin.listTopics());
                  await admin.deleteTopics({
                    topics: [topic, `${topic}.dlq`].filter((t) => existing.has(t)),
                  });
                  await admin.disconnect();
                }
              }),
            );
            assert.deepEqual(
              read,
              (['json', 'avro', 'protobuf'] as const).map((format) => [
                format,
                SEEN[format],
                { city: 'İzmir', zip_code: '35' },
                { city: 'Ankara', zip_code: '06' },
              ]),
            );
          }, 90_000);
        },
      );

      test('[broker-t556] with shouldFrameSchemaId of the Kafka driver a message is written in the Confluent wire format (the magic byte, the id of the registry, the JSON) without the schema-id header, and a value a Confluent serializer would write is read, checked against its schema and handled; one that does not fit goes to the dead letters', async () => {
        const prefix = `frame${String(process.pid)}x${String(Date.now())}`;
        const topic = `${prefix}.order-created`;
        FetchProvider.create().client({ timeoutMs: 10_000 }).attach();
        hasProvider = true;
        const broker = BrokerKafka.create(prefix)
          .configure({
            brokers: (kafkaBrokers ?? '').split(';'),
            partitions: 1,
            shouldFrameSchemaId: true,
          })
          .attach();
        await broker.connect();
        made.add(`${topic}-value`);
        const check = BrokerSchemaRegistry.create(prefix)
          .configure({ ...SERVER, shouldValidate: true })
          .event(topic, OrderCreated)
          .attach();
        await check.prepare();
        const id = Number(check.idOf(topic));
        assert.ok(id >= 1);
        const frame = Buffer.alloc(5);
        frame.writeUInt32BE(id, 1);
        const seen: string[] = [];
        const admin = broker.native.admin();
        await admin.connect();
        const sub = await broker.subscribe({
          topics: topic,
          purpose: prefix,
          fromBeginning: true,
          retries: 0,
          handler: (message) => {
            seen.push(`${JSON.stringify(message.data)} ${message.headers[SCHEMA_ID_HEADER] ?? ''}`);
            return Promise.resolve();
          },
        });
        const producer = broker.native.producer();
        const raw = broker.native.consumer({
          kafkaJS: { groupId: `${prefix}.raw`, fromBeginning: true },
        });
        const read: { topic: string; value: Buffer; headers: Record<string, string> }[] = [];
        try {
          await broker.publish(topic, { data: { orderId: 'a', amount: 1 } });
          // As a Confluent JSON Schema serializer writes: the frame and the JSON, no header.
          await producer.connect();
          await producer.send({
            topic,
            messages: [
              { value: Buffer.concat([frame, Buffer.from('{"orderId":"b","amount":2}')]) },
              { value: Buffer.concat([frame, Buffer.from('{"orderId":"c","amount":"x"}')]) },
            ],
          });
          await vi.waitFor(
            () => {
              assert.deepEqual(seen, [
                `{"orderId":"a","amount":1} ${String(id)}`,
                `{"orderId":"b","amount":2} ${String(id)}`,
              ]);
            },
            { timeout: 30_000, interval: 200 },
          );
          await raw.connect();
          await raw.subscribe({ topics: [topic, `${topic}.dlq`] });
          await raw.run({
            eachMessage: ({ topic: from, message }) => {
              read.push({
                topic: from,
                value: message.value ?? Buffer.alloc(0),
                headers: Object.fromEntries(
                  Object.entries(message.headers ?? {}).map(([k, v]) => [k, String(v)]),
                ),
              });
              return Promise.resolve();
            },
          });
          await vi.waitFor(
            () => {
              assert.equal(read.length, 4);
            },
            { timeout: 30_000, interval: 200 },
          );
          const [own] = read.filter((m) => m.topic === topic);
          assert.deepEqual([...(own?.value.subarray(0, 5) ?? [])], [...frame]);
          assert.equal(own?.value.subarray(5).toString(), '{"orderId":"a","amount":1}');
          assert.equal(SCHEMA_ID_HEADER in own.headers, false);
          assert.equal(own.headers['data-version'], '1');
          const [letter] = read.filter((m) => m.topic === `${topic}.dlq`);
          assert.equal(letter?.headers['dlq-error'], 'leyyo.core.ValidationError');
          // The dead letter keeps the format: the frame again, the payload as it came.
          assert.deepEqual([...letter.value.subarray(0, 5)], [...frame]);
          assert.equal(letter.value.subarray(5).toString(), '{"orderId":"c","amount":"x"}');
        } finally {
          await sub.stop();
          await Promise.allSettled([raw.disconnect(), producer.disconnect()]);
          await broker.close();
          const existing = new Set(await admin.listTopics());
          await admin.deleteTopics({
            topics: [topic, `${topic}.dlq`].filter((t) => existing.has(t)),
          });
          const known = new Set((await admin.listGroups()).groups.map((g) => g.groupId));
          const ours = [sub.group, `${prefix}.raw`].filter((g) => known.has(g));
          if (ours.length > 0) {
            await admin.deleteGroups(ours);
          }
          await admin.disconnect();
        }
      }, 90_000);
    });
  },
);
