import { afterEach, describe, onTestFinished, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  config,
  Input,
  logger,
  provider as providers,
  settings,
  tasks,
  testResets,
} from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import {
  BrokerHost,
  brokers,
  listeners,
  Producer,
  producers,
  Publish,
  published,
} from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';
import { JSON_SCHEMA_DIALECT } from '@leyyo/doc';
import { HttpClient, httpClients } from '@leyyo/http';
import { MemoryHttpClientProvider } from '@leyyo/http/testing';
import {
  BROKER_SCHEMA_REGISTRY_CONFIG,
  brokerSchemaCheckTask,
  BrokerSchemaIdInvalidError,
  BrokerSchemaIncompatibleError,
  BrokerSchemaRegistry,
  BrokerSchemaRegistryAuthenticationError,
  BrokerSchemaRegistryUnavailableError,
  BrokerSchemaTypeUnsupportedError,
  BrokerSchemaUnknownError,
  SCHEMA_ID_HEADER,
  SchemaCompatibilityItems,
  schemaRegistryChecks,
  type BrokerSchemaRegistryOptions,
  type SchemaRegistryCheck,
} from '@leyyo/broker-schema-registry';
import en from '../src/assets/i18n/en.json' with { type: 'json' };
import { OrderCreated, OrderCreatedChanged, RegistryMemory } from './fixtures/registry-memory.ts';

const URL = 'https://registry.test';
const CREATED = 'orders.order-created';
const MOVED_AWAY = 'orders.order-moved-away';
const SUBJECT = 'orders.order-created-value';

@Producer()
class OrderProducer {
  @Publish(CREATED)
  @Input(OrderCreated)
  created(data: OrderCreated): Promise<void> {
    return published(data);
  }

  @Publish(CREATED, { dataVersion: 2 })
  @Input(OrderCreatedChanged)
  changed(data: OrderCreatedChanged): Promise<void> {
    return published(data);
  }

  @Publish('orders.order-noted')
  noted(data: unknown): Promise<void> {
    return published(data);
  }
}

/** Puts a registry behind every HTTP client of the test. */
function registryOf(registry = new RegistryMemory()): RegistryMemory {
  MemoryHttpClientProvider.create().client({ timeoutMs: 1000 }).handle(registry.handler).attach();
  return registry;
}

/** A connected memory broker with a schema registry attached. */
async function open(
  options: BrokerSchemaRegistryOptions = {},
  name?: string,
): Promise<{ broker: BrokerMemory; check: SchemaRegistryCheck }> {
  const broker = BrokerMemory.create(name).configure({}).attach();
  await broker.connect();
  const check = BrokerSchemaRegistry.create(name)
    .configure({ url: URL, ...options })
    .attach();
  return { broker, check };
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

/** The value of a header of the messages of a topic. */
function headersOf(broker: BrokerMemory, topic: string, header: string): (string | undefined)[] {
  return (broker.native.get(topic) ?? []).map((m) => m.headers[header]);
}

afterEach(async () => {
  await listeners.stop();
  listeners.$testReset();
  brokers.$testReset();
  await testResets.$testRun();
  httpClients.$testReset();
  providers.$testClear('http-client');
  config.$testReset();
  settings.$testReset();
  logger.$testReset();
});

describe('schema registry of a broker (broker-11; a fake of the REST API, the real server is broker-t530 and broker-t531)', () => {
  test('[broker-t523] the host registers the JSON Schema of every event at start, one subject per topic and data version; every message carries its Schema-Id, the registry is asked once per event', async () => {
    const registry = registryOf();
    const broker = BrokerMemory.create().configure({}).attach();
    const check = BrokerSchemaRegistry.create()
      .configure({ url: URL })
      .event('orders.order-shipped', OrderCreated)
      .attach();
    assert.equal(schemaRegistryChecks.find(), check);
    const lines = logger.$testCapture();
    const lifecycle = testTool.lifecycle([BrokerHost, OrderProducer]);
    onTestFinished(async () => {
      await lifecycle.stop();
    });
    await lifecycle.start();
    // `<topic>-value` for the first data version, `<topic>.v<n>-value` for a later one.
    assert.deepEqual(registry.idsOf(SUBJECT), [1]);
    assert.deepEqual(registry.idsOf('orders.order-created.v2-value'), [2]);
    // The same DTO under another subject: the registry gives the schema its one id.
    assert.deepEqual(registry.idsOf('orders.order-shipped-value'), [1]);
    assert.equal(check.subjectOf(CREATED), SUBJECT);
    assert.equal(check.subjectOf(CREATED, 3), 'orders.order-created.v3-value');
    assert.equal(check.idOf(CREATED), 1);
    assert.equal(check.idOf(CREATED, 2), 2);
    assert.equal(check.idOf('orders.order-noted'), undefined);
    const schema = registry.schemaOf(1);
    assert.equal(schema['$schema'], JSON_SCHEMA_DIALECT);
    assert.equal(registry.asked[0]?.body?.schemaType, 'JSON');
    assert.match(JSON.stringify(schema), /"orderId":\{"type":"string"/);
    // A method without a type of its payload is said once and left out.
    assert.equal(
      lines.filter(
        (l) =>
          l.message ===
          'a @Publish method has no type of its payload; its messages carry no schema id',
      ).length,
      1,
    );
    const before = registry.asked.length;
    assert.equal(before, 3);
    const producer = new OrderProducer();
    await producer.created({ orderId: 'a', amount: 1 });
    await producer.created({ orderId: 'b', amount: 2 });
    await producer.changed({ orderId: 'c', amount: '3' });
    await producer.noted({ any: 'thing' });
    await broker.publish('orders.order-shipped', { data: { orderId: 'd', amount: 4 } });
    await broker.publish('orders.order-moved', { data: {} });
    assert.equal(SCHEMA_ID_HEADER, 'schema-id');
    assert.deepEqual(headersOf(broker, CREATED, SCHEMA_ID_HEADER), ['1', '1', '2']);
    assert.deepEqual(headersOf(broker, CREATED, 'data-version'), ['1', '1', '2']);
    assert.deepEqual(headersOf(broker, CREATED, 'content-type'), [
      'application/json',
      'application/json',
      'application/json',
    ]);
    assert.deepEqual(headersOf(broker, 'orders.order-shipped', SCHEMA_ID_HEADER), ['1']);
    // Outside the registry: no header, the message still goes.
    assert.deepEqual(headersOf(broker, 'orders.order-noted', SCHEMA_ID_HEADER), [undefined]);
    assert.deepEqual(headersOf(broker, 'orders.order-moved', SCHEMA_ID_HEADER), [undefined]);
    // The payload stays plain JSON.
    assert.deepEqual(JSON.parse(String(broker.native.get(CREATED)?.[0]?.value ?? '')), {
      orderId: 'a',
      amount: 1,
    });
    assert.equal(registry.asked.length, before);
  });

  test('[broker-t524] a schema its subject refuses ends the start with BrokerSchemaIncompatibleError and is never published; the configured compatibility is set on the subject first; isRequired refuses what has no schema', async () => {
    const registry = registryOf();
    registry.add(SUBJECT, '{"type":"string"}', 'JSON');
    registry.frozen.add(SUBJECT);
    const { broker, check } = await open({ compatibility: 'backward-transitive' });
    const refused = await rejectionOf(check.prepare(producers.events()));
    assert.ok(refused instanceof BrokerSchemaIncompatibleError);
    assert.equal(refused.params['subject'], SUBJECT);
    assert.equal(refused.params['topic'], CREATED);
    assert.equal(refused.params['$status'], 409);
    assert.match(String((refused.params['messages'] as string[])[0]), /incompatible/);
    // The compatibility was set before the schema was sent.
    assert.equal(registry.config.get(SUBJECT), 'BACKWARD_TRANSITIVE');
    assert.deepEqual(
      registry.asked.map((c) => c.method),
      ['PUT', 'POST'],
    );
    // A publish of the event asks again and fails the same way: nothing goes without an id.
    await assert.rejects(
      broker.publish(CREATED, { data: { orderId: 'a', amount: 1 } }),
      BrokerSchemaIncompatibleError,
    );
    assert.equal(broker.native.get(CREATED), undefined);

    // isRequired: an event without a type, and a topic without an event, are developer errors.
    const strict = await open({ isRequired: true }, 'strict');
    assert.equal(
      await testTool.rejectionCodeOf(strict.check.prepare(producers.events())),
      'leyyo.broker.schema.no-type',
    );
    assert.equal(
      await testTool.rejectionCodeOf(strict.broker.publish('orders.order-moved', { data: {} })),
      'leyyo.broker.schema.undeclared-event',
    );
    assert.equal(strict.broker.native.get('orders.order-moved'), undefined);
    // One topic and data version, two different DTOs.
    const two = BrokerSchemaRegistry.create('two')
      .configure({ url: URL })
      .event(CREATED, OrderCreatedChanged)
      .attach();
    assert.equal(
      await testTool.rejectionCodeOf(two.prepare(producers.events())),
      'leyyo.broker.schema.two-types',
    );
  });

  test('[broker-t525] a registry that is down at start is warned about and left for the first publish, which fails with the unavailable error and sends nothing; once back the schema is registered once; a kept id publishes while the registry is down', async () => {
    const registry = registryOf();
    registry.failure = 503;
    const { broker, check } = await open();
    const lines = logger.$testCapture();
    await check.prepare(producers.events());
    assert.equal(
      lines.filter(
        (l) =>
          l.level === 'warn' &&
          l.message ===
            'the schema registry is unavailable at start; the schema is left for its first publish',
      ).length,
      2,
    );
    const down = await rejectionOf(broker.publish(CREATED, { data: { orderId: 'a', amount: 1 } }));
    assert.ok(down instanceof BrokerSchemaRegistryUnavailableError);
    assert.equal(down.params['$status'], 503);
    assert.equal(down.params['op'], 'register');
    assert.equal(down.params['reason'], 'error-status');
    assert.equal(down.params['status'], 503);
    assert.equal(broker.native.get(CREATED), undefined);
    registry.failure = undefined;
    const before = registry.asked.length;
    // Publishes that wait for the same schema share one registration.
    await Promise.all([
      broker.publish(CREATED, { data: { orderId: 'a', amount: 1 } }),
      broker.publish(CREATED, { data: { orderId: 'b', amount: 2 } }),
      broker.publish(CREATED, { data: { orderId: 'c', amount: 3 } }),
    ]);
    assert.equal(registry.asked.length, before + 1);
    assert.equal(check.idOf(CREATED), 1);
    registry.failure = 503;
    await broker.publish(CREATED, { data: { orderId: 'd', amount: 4 } });
    assert.deepEqual(headersOf(broker, CREATED, SCHEMA_ID_HEADER), ['1', '1', '1', '1']);
    assert.equal(registry.asked.length, before + 1);
    // The other event was never registered: still refused while the registry is down.
    await assert.rejects(
      broker.publish(CREATED, { data: { orderId: 'e', amount: '5' }, dataVersion: 2 }),
      BrokerSchemaRegistryUnavailableError,
    );
  });

  test('[broker-t526] with shouldValidate a received message is checked against the schema its Schema-Id names, read once per id: a failing payload, an unknown id, a schema that is not JSON and an invalid id go to the dead letters untried; a registry that is down is a failed try', async () => {
    const registry = registryOf();
    // The publisher here stands for another service: its payloads are not checked before they go.
    const { broker, check } = await open({ shouldValidate: true, shouldValidateOutgoing: false });
    await check.prepare(producers.events());
    const MOVED = 'orders.order-moved';
    const got: unknown[] = [];
    await broker.subscribe({
      topics: [CREATED, MOVED],
      purpose: 'billing',
      retries: 1,
      retryDelayMs: 1,
      retryMaxDelayMs: 1,
      handler: (message) => {
        got.push(message.data);
        return Promise.resolve();
      },
    });
    const letters = (topic: string): (string | undefined)[] =>
      (broker.native.get(`${topic}.dlq`) ?? []).map(
        (m) => `${m.headers['dlq-error'] ?? ''} ${m.headers['dlq-attempts'] ?? ''}`,
      );
    await broker.publish(CREATED, { data: { orderId: 'a', amount: 1 } });
    await broker.publish(CREATED, { data: { orderId: 'b', amount: 2 } });
    await broker.drain();
    assert.equal(got.length, 2);
    assert.equal(registry.callsOf('GET', '/schemas/ids/1').length, 1);
    // A payload that breaks the schema of its id: no run, no further try.
    await broker.publish(CREATED, { data: { orderId: 'c', amount: 'three' } });
    await broker.drain();
    assert.equal(got.length, 2);
    assert.deepEqual(letters(CREATED), ['leyyo.core.ValidationError 1']);
    // An id the registry does not know, asked once for both messages.
    await broker.publish(MOVED, { data: {}, headers: { 'schema-id': '999' } });
    await broker.publish(MOVED, { data: {}, headers: { 'schema-id': '999' } });
    await broker.drain();
    assert.equal(registry.callsOf('GET', '/schemas/ids/999').length, 1);
    // An Avro schema (the API names no type for it), and an id that is no number.
    const avro = registry.add('legacy-value', '{"type":"record","name":"A","fields":[]}');
    await broker.publish(MOVED, { data: {}, headers: { 'schema-id': String(avro) } });
    await broker.publish(MOVED, { data: {}, headers: { 'schema-id': '1e3' } });
    await broker.drain();
    assert.deepEqual(letters(MOVED), [
      'leyyo.broker.schema.BrokerSchemaUnknownError 1',
      'leyyo.broker.schema.BrokerSchemaUnknownError 1',
      'leyyo.broker.schema.BrokerSchemaTypeUnsupportedError 1',
      'leyyo.broker.schema.BrokerSchemaIdInvalidError 1',
    ]);
    assert.equal(got.length, 2);
    // A message of a publisher outside the registry passes to its handler.
    await broker.publish(MOVED, { data: { free: true } });
    await broker.drain();
    assert.equal(got.length, 3);
    // The registry fails for this one schema only: every try fails, as a failing handler's.
    const fresh = registry.add('fresh-value', '{"type":"object"}', 'JSON');
    registry.broken.add(fresh);
    await broker.publish(MOVED, { data: {}, headers: { 'schema-id': String(fresh) } });
    await broker.drain();
    assert.equal(letters(MOVED)[4], 'leyyo.broker.schema.BrokerSchemaRegistryUnavailableError 2');
    // Kept schemas need no registry.
    registry.failure = 503;
    await broker.publish(CREATED, { data: { orderId: 'z', amount: 9 } });
    await broker.drain();
    assert.equal(got.length, 4);

    // isRequired with shouldValidate: a message without Schema-Id is refused.
    registry.failure = undefined;
    const strict = await open({ shouldValidate: true, isRequired: true }, 'strict');
    const absent = await rejectionOf(
      strict.check.incoming(MOVED, { data: {}, dataVersion: 1, headers: {} }),
    );
    assert.ok(absent instanceof BrokerSchemaIdInvalidError);
    assert.equal(absent.params['$status'], 422);
    assert.equal(absent.params['topic'], MOVED);
    await strict.broker.close();
    await broker.close();
  });

  test('[broker-t604] refused credentials of the registry never make a message a dead letter: it waits, is given back past its time and runs once the credentials are right', async () => {
    const registry = registryOf();
    const { broker, check } = await open({ shouldValidate: true, shouldValidateOutgoing: false });
    await check.prepare(producers.events());
    const got: unknown[] = [];
    await broker.subscribe({
      topics: MOVED_AWAY,
      purpose: 'billing',
      retries: 1,
      retryDelayMs: 1,
      retryMaxDelayMs: 5,
      handlerTimeoutMs: 200,
      handlerGraceMs: 1,
      handler: (message) => {
        got.push(message.data);
        return Promise.resolve();
      },
    });
    const id = String(registry.add(`${MOVED_AWAY}-value`, '{"type":"object"}', 'JSON'));
    registry.authorization = 'Bearer right-token';
    // The memory broker gives a message back with the next one: more deliveries than tries, and
    // one given back for this spends none.
    for (const n of [1, 2, 3, 4]) {
      await broker.publish(MOVED_AWAY, { data: { n }, headers: { 'schema-id': id } });
      await broker.drain();
    }
    assert.equal(broker.native.get(`${MOVED_AWAY}.dlq`)?.length ?? 0, 0);
    assert.equal(got.length, 0);
    registry.authorization = undefined;
    await broker.publish(MOVED_AWAY, { data: { n: 5 }, headers: { 'schema-id': id } });
    await broker.drain();
    assert.deepEqual(got, [{ n: 1 }, { n: 2 }, { n: 3 }, { n: 4 }, { n: 5 }]);
    await broker.close();
  });

  test('[broker-t638] a registry that is down never makes a message a dead letter: it waits and runs once the registry is back', async () => {
    const registry = registryOf();
    const { broker, check } = await open({ shouldValidate: true, shouldValidateOutgoing: false });
    await check.prepare(producers.events());
    const got: unknown[] = [];
    await broker.subscribe({
      topics: MOVED_AWAY,
      purpose: 'billing',
      retries: 1,
      retryDelayMs: 1,
      retryMaxDelayMs: 5,
      handlerTimeoutMs: 200,
      handlerGraceMs: 1,
      handler: (message) => {
        got.push(message.data);
        return Promise.resolve();
      },
    });
    const id = String(registry.add(`${MOVED_AWAY}-value`, '{"type":"object"}', 'JSON'));
    // It takes no call at all, then answers 500 to everything (its own store is down).
    for (const [n, status] of [0, 503, 500, 500].entries()) {
      registry.failure = status;
      await broker.publish(MOVED_AWAY, { data: { n }, headers: { 'schema-id': id } });
      await broker.drain();
    }
    assert.equal(broker.native.get(`${MOVED_AWAY}.dlq`)?.length ?? 0, 0);
    assert.equal(got.length, 0);
    registry.failure = undefined;
    await broker.publish(MOVED_AWAY, { data: { n: 4 }, headers: { 'schema-id': id } });
    await broker.drain();
    assert.deepEqual(got, [{ n: 0 }, { n: 1 }, { n: 2 }, { n: 3 }, { n: 4 }]);
    await broker.close();
  });

  test('[broker-t639] a registry that is up and fails for one schema id only holds nothing back: the message spends its tries, the next one runs', async () => {
    const registry = registryOf();
    const { broker, check } = await open({ shouldValidate: true, shouldValidateOutgoing: false });
    await check.prepare(producers.events());
    const got: unknown[] = [];
    await broker.subscribe({
      topics: MOVED_AWAY,
      purpose: 'billing',
      retries: 1,
      retryDelayMs: 1,
      retryMaxDelayMs: 5,
      handler: (message) => {
        got.push(message.data);
        return Promise.resolve();
      },
    });
    const broken = registry.add(`${MOVED_AWAY}-value`, '{"type":"object","title":"x"}', 'JSON');
    const own = registry.add(`${MOVED_AWAY}-value`, '{"type":"object"}', 'JSON');
    registry.broken.add(broken);
    const deadLetters = (): number => broker.native.get(`${MOVED_AWAY}.dlq`)?.length ?? 0;
    const send = async (n: number, id: number): Promise<void> => {
      await broker.publish(MOVED_AWAY, { data: { n }, headers: { 'schema-id': String(id) } });
      await broker.drain();
    };
    // Also in a process that has read no schema yet.
    await send(1, broken);
    assert.equal(deadLetters(), 1);
    await send(2, own);
    await send(3, broken);
    assert.equal(deadLetters(), 2);
    assert.deepEqual(got, [{ n: 2 }]);
    await broker.close();
  });

  test('[broker-t608] a refusal of one schema id, not of the topic, makes its message a dead letter and never holds the others back', async () => {
    const registry = registryOf();
    const { broker, check } = await open({ shouldValidate: true, shouldValidateOutgoing: false });
    await check.prepare(producers.events());
    const got: unknown[] = [];
    await broker.subscribe({
      topics: MOVED_AWAY,
      purpose: 'billing',
      retries: 1,
      retryDelayMs: 1,
      retryMaxDelayMs: 5,
      handlerTimeoutMs: 200,
      handlerGraceMs: 1,
      handler: (message) => {
        got.push(message.data);
        return Promise.resolve();
      },
    });
    const own = registry.add(`${MOVED_AWAY}-value`, '{"type":"object"}', 'JSON');
    const other = registry.add('payroll-value', '{"type":"object","title":"x"}', 'JSON');
    registry.forbidden.add(other);
    const send = async (n: number, id: number): Promise<void> => {
      await broker.publish(MOVED_AWAY, { data: { n }, headers: { 'schema-id': String(id) } });
      await broker.drain();
    };
    const deadLetters = (): number => broker.native.get(`${MOVED_AWAY}.dlq`)?.length ?? 0;
    // It has read a schema, so its credentials do read schemas.
    await send(0, own);
    await send(1, other);
    assert.equal(deadLetters(), 1);
    const asked = registry.asked.length;
    await send(2, other);
    assert.equal(deadLetters(), 2);
    assert.equal(registry.asked.length, asked);
    await send(3, own);
    assert.deepEqual(got, [{ n: 0 }, { n: 3 }]);
    // Without a grant for the subject of the topic itself it is the setup: the message waits.
    const third = registry.add('hr-value', '{"type":"object","title":"y"}', 'JSON');
    registry.forbidden.add(third).add(`${MOVED_AWAY}-value`);
    await send(4, third);
    assert.equal(deadLetters(), 2);
    await broker.close();
  });

  test('[broker-t614] a refusal that passes, a 401 and credentials that read no schema never make a message a dead letter', async () => {
    const registry = registryOf();
    const { broker, check } = await open({ shouldValidate: true, shouldValidateOutgoing: false });
    await check.prepare(producers.events());
    const got: unknown[] = [];
    await broker.subscribe({
      topics: MOVED_AWAY,
      purpose: 'billing',
      retries: 1,
      retryDelayMs: 1,
      retryMaxDelayMs: 5,
      handlerTimeoutMs: 200,
      handlerGraceMs: 1,
      handler: (message) => {
        got.push(message.data);
        return Promise.resolve();
      },
    });
    const schemaOf = (title: string): number =>
      registry.add(`${MOVED_AWAY}-value`, JSON.stringify({ type: 'object', title }), 'JSON');
    const send = async (n: number, id: number): Promise<void> => {
      await broker.publish(MOVED_AWAY, { data: { n }, headers: { 'schema-id': String(id) } });
      await broker.drain();
    };
    // The subject may be asked, no schema may be read: the setup lacks a grant.
    const first = schemaOf('a');
    registry.forbidden.add(first);
    await send(1, first);
    assert.deepEqual(got, []);
    registry.forbidden.clear();
    // One 401 or 403 among good answers, also once a schema was read.
    registry.failing.push(401);
    await send(2, first);
    registry.failing.push(403);
    await send(3, schemaOf('b'));
    registry.failing.push(401);
    await send(4, schemaOf('c'));
    assert.deepEqual(got, [{ n: 1 }, { n: 2 }, { n: 3 }, { n: 4 }]);
    assert.equal(broker.native.get(`${MOVED_AWAY}.dlq`)?.length ?? 0, 0);
    await broker.close();
  });

  test('[broker-t616] in a process that has read no schema yet a refused foreign id is a dead letter when a schema of the topic itself can be read or the registry says that its subject has none; when either is refused, the message waits', async () => {
    const registry = registryOf();
    /** A new process that consumes the topic, with the event declared or not. */
    const start = async (name: string, isDeclared: boolean) => {
      const { broker, check } = await open(
        { shouldValidate: true, shouldValidateOutgoing: false },
        name,
      );
      if (isDeclared) {
        await check.prepare(producers.events());
      }
      const got: unknown[] = [];
      await broker.subscribe({
        topics: isDeclared ? CREATED : MOVED_AWAY,
        purpose: 'billing',
        retries: 1,
        retryDelayMs: 1,
        retryMaxDelayMs: 5,
        handlerTimeoutMs: 200,
        handlerGraceMs: 1,
        handler: (message) => {
          got.push(message.data);
          return Promise.resolve();
        },
      });
      const topic = isDeclared ? CREATED : MOVED_AWAY;
      const send = async (id: number): Promise<number> => {
        await broker.publish(topic, { data: { n: 1 }, headers: { 'schema-id': String(id) } });
        await broker.drain();
        return broker.native.get(`${topic}.dlq`)?.length ?? 0;
      };
      return { broker, got, send };
    };
    const foreign = registry.add('payroll-value', '{"type":"object","title":"x"}', 'JSON');
    registry.forbidden.add(foreign);
    // The registry answers that the subject of the topic has no schema: it lets the process ask
    // about the topic, so the refusal is of this id, as in a process that has read a schema.
    const none = await start('none', false);
    assert.equal(await none.send(foreign), 1);
    await none.broker.close();
    // Its latest schema is refused by its id, though the subject may be asked.
    const own = registry.add(`${MOVED_AWAY}-value`, '{"type":"object"}', 'JSON');
    registry.forbidden.add(own);
    const refused = await start('refused', false);
    assert.equal(await refused.send(foreign), 0);
    await refused.broker.close();
    registry.forbidden.delete(own);
    // The subject may not be asked.
    registry.forbidden.add(`${MOVED_AWAY}-value`);
    const closed = await start('closed', false);
    assert.equal(await closed.send(foreign), 0);
    await closed.broker.close();
    registry.forbidden.delete(`${MOVED_AWAY}-value`);
    // It reads the latest schema of the topic: the refusal is of this id only.
    const fresh = await start('fresh', false);
    assert.equal(await fresh.send(foreign), 1);
    assert.deepEqual(fresh.got, []);
    await fresh.send(own);
    assert.deepEqual(fresh.got, [{ n: 1 }]);
    await fresh.broker.close();
    // The id the service registered itself for the event serves as well, without a look-up.
    const declared = await start('declared', true);
    registry.asked.length = 0;
    assert.equal(await declared.send(foreign), 1);
    assert.equal(registry.asked.filter((a) => a.path.endsWith('/versions/latest')).length, 0);
    await declared.broker.close();
  });

  test('[broker-t527] Basic credentials and a bearer token go in Authorization; a refused credential is BrokerSchemaRegistryAuthenticationError; no secret is in an error or a log line; a named HTTP client replaces the address', async () => {
    const registry = registryOf();
    const lines = logger.$testCapture();
    const basic = await open({ user: 'leyyo', password: 'S3cret-pass-41' });
    await basic.check.prepare(producers.events());
    assert.equal(
      registry.asked[0]?.authorization,
      `Basic ${Buffer.from('leyyo:S3cret-pass-41').toString('base64')}`,
    );
    const bearer = await open({ token: 'tok-9f3a71c2' }, 'bearer');
    await bearer.check.prepare(producers.events());
    assert.equal(registry.asked.at(-1)?.authorization, 'Bearer tok-9f3a71c2');
    // The registry refuses the token (401): a setup problem, the start ends.
    registry.authorization = 'Bearer right-token';
    const wrong = await open({ token: 'wrong-token-77e1' }, 'wrong');
    const refused = await rejectionOf(wrong.check.prepare(producers.events()));
    assert.ok(refused instanceof BrokerSchemaRegistryAuthenticationError);
    assert.equal(refused.params['status'], 401);
    assert.equal(refused.params['op'], 'register');
    // Down with credentials: the warning of the start carries none of them.
    registry.authorization = undefined;
    registry.failure = 503;
    const down = await open({ user: 'leyyo', password: 'S3cret-pass-41' }, 'down');
    await down.check.prepare(producers.events());
    const unavailable = await rejectionOf(
      down.broker.publish(CREATED, { data: { orderId: 'a', amount: 1 } }),
    );
    assert.ok(unavailable instanceof BrokerSchemaRegistryUnavailableError);
    const said = JSON.stringify([refused, unavailable, lines]);
    for (const secret of [
      'S3cret-pass-41',
      Buffer.from('leyyo:S3cret-pass-41').toString('base64'),
      'tok-9f3a71c2',
      'wrong-token-77e1',
    ]) {
      assert.equal(said.includes(secret), false, secret);
    }
    registry.failure = undefined;
    // What a setup cannot connect with is a developer error at its first call.
    for (const [name, options, code] of [
      ['a', { url: undefined }, 'leyyo.broker.schema.no-address'],
      ['b', { token: 't', user: 'u', password: 'p' }, 'leyyo.broker.schema.two-credentials'],
      ['c', { user: 'u' }, 'leyyo.broker.schema.no-password'],
    ] as const) {
      const check = BrokerSchemaRegistry.create(name)
        .configure({ url: URL, ...options })
        .attach();
      assert.equal(await testTool.rejectionCodeOf(check.prepare(producers.events())), code);
    }
    // The application's own HTTP client, by its name.
    new HttpClient({
      name: 'registry',
      baseUrl: 'https://other.test/apis/ccompat/v7',
      timeoutMs: 1000,
      signer: () => ({ Authorization: 'Bearer of-the-client' }),
    }).attach();
    const named = BrokerSchemaRegistry.create('named').configure({ client: 'registry' }).attach();
    await named.prepare(producers.events());
    assert.equal(registry.asked.at(-1)?.authorization, 'Bearer of-the-client');
    assert.match(registry.asked.at(-1)?.path ?? '', /^\/apis\/ccompat\/v7\/subjects\//);
    assert.equal(named.idOf(CREATED), undefined);
  });

  test('[broker-t528] the compatibility check before a deploy registers nothing; the task broker.schema-check prints one line per event and fails on an incompatible one; a service that only looks ids up ends its start on a missing schema until the pipeline registered it', async () => {
    const registry = registryOf();
    const { check } = await open();
    const events = producers.events();
    assert.deepEqual(await check.compatibility(events), [
      {
        topic: CREATED,
        dataVersion: 1,
        subject: SUBJECT,
        isCompatible: true,
        isNew: true,
        messages: [],
      },
      {
        topic: CREATED,
        dataVersion: 2,
        subject: 'orders.order-created.v2-value',
        isCompatible: true,
        isNew: true,
        messages: [],
      },
    ]);
    assert.equal(registry.callsOf('POST', '/subjects').length, 0);
    // A subject the registry does not know is new: its versions say so, nothing is compared.
    assert.deepEqual(
      registry.asked.map((c) => `${c.method} ${c.path}`),
      [`GET /subjects/${SUBJECT}/versions`, 'GET /subjects/orders.order-created.v2-value/versions'],
    );
    await check.prepare(events);
    assert.deepEqual(
      (await check.compatibility(events)).map((r) => [r.isCompatible, r.isNew]),
      [
        [true, false],
        [true, false],
      ],
    );
    assert.equal(
      registry.asked.at(-1)?.path,
      '/compatibility/subjects/orders.order-created.v2-value/versions/latest?verbose=true',
    );
    // The next release changed the DTO of the first data version.
    registry.frozen.add(SUBJECT);
    BrokerMemory.create('next').configure({}).attach();
    const next = BrokerSchemaRegistry.create('next')
      .configure({ url: URL })
      .event(CREATED, OrderCreatedChanged)
      .attach();
    assert.deepEqual(await next.compatibility(), [
      {
        topic: CREATED,
        dataVersion: 1,
        subject: SUBJECT,
        isCompatible: false,
        isNew: false,
        messages: ['The declared type of amount was changed'],
      },
    ]);
    // The task: defined at load, one line per event, a failure on the incompatible one.
    assert.equal(tasks.find('broker.schema-check')?.name, 'broker.schema-check');
    const printed: string[] = [];
    const write = vi.spyOn(process.stdout, 'write').mockImplementation((text) => {
      printed.push(String(text));
      return true;
    });
    onTestFinished(() => {
      write.mockRestore();
    });
    await brokerSchemaCheckTask.run([]);
    assert.deepEqual(printed, [
      `broker.schema-check: ${SUBJECT} (${CREATED}, data version 1): compatible\n`,
      `broker.schema-check: orders.order-created.v2-value (${CREATED}, data version 2): compatible\n`,
    ]);
    printed.length = 0;
    const broken = await rejectionOf(brokerSchemaCheckTask.run(['--broker', 'next']));
    assert.ok(broken instanceof BrokerSchemaIncompatibleError);
    assert.deepEqual(broken.params['messages'], ['The declared type of amount was changed']);
    assert.deepEqual(printed, [
      `broker.schema-check: ${SUBJECT} (${CREATED}, data version 1): INCOMPATIBLE: The declared type of amount was changed\n`,
    ]);
    assert.equal(
      await testTool.rejectionCodeOf(brokerSchemaCheckTask.run(['--nope'])),
      'leyyo.broker.schema.check.invalid-argument',
    );
    assert.equal(
      await testTool.rejectionCodeOf(brokerSchemaCheckTask.run(['--broker'])),
      'leyyo.broker.schema.check.invalid-argument',
    );
    assert.equal(
      await testTool.rejectionCodeOf(brokerSchemaCheckTask.run(['--broker=none'])),
      'leyyo.broker.schema.check.no-registry',
    );
    // A service that only looks its ids up: the registry lacks the schema, the start ends.
    BrokerMemory.create('reader').configure({}).attach();
    const reader = BrokerSchemaRegistry.create('reader')
      .configure({ url: URL, shouldRegister: false })
      .event('orders.order-paid', OrderCreated)
      .attach();
    const missing = await rejectionOf(reader.prepare());
    assert.ok(missing instanceof BrokerSchemaUnknownError);
    assert.equal(missing.params['subject'], 'orders.order-paid-value');
    assert.deepEqual(registry.idsOf('orders.order-paid-value'), []);
    // The pipeline registers; the service then finds its id without writing.
    printed.length = 0;
    await brokerSchemaCheckTask.run(['--broker', 'reader', '--register']);
    assert.equal(printed.at(-1), 'broker.schema-check: 1 schemas registered\n');
    assert.deepEqual(registry.idsOf('orders.order-paid-value'), [1]);
    const again = BrokerSchemaRegistry.create('reader-2')
      .configure({ url: URL, shouldRegister: false })
      .event('orders.order-paid', OrderCreated)
      .attach();
    const before = registry.callsOf('POST', '/subjects/orders.order-paid-value/versions').length;
    await again.prepare();
    assert.equal(again.idOf('orders.order-paid'), 1);
    assert.equal(
      registry.callsOf('POST', '/subjects/orders.order-paid-value/versions').length,
      before,
    );
  });

  test('[broker-t529] the setup reads BROKER_SCHEMA_REGISTRY_* through its config token; a setup is configured and attached once; a subject strategy of the service; every error and literal value has a text', async () => {
    const registry = registryOf();
    config.load({
      sources: [
        testTool.source({
          BROKER_SCHEMA_REGISTRY_URL: URL,
          BROKER_SCHEMA_REGISTRY_TOKEN: 'tok-of-env',
          BROKER_SCHEMA_REGISTRY_SHOULD_VALIDATE: 'true',
          BROKER_SCHEMA_REGISTRY_COMPATIBILITY: 'full',
        }),
      ],
    });
    const broker = BrokerMemory.create().configure({}).attach();
    const check = BrokerSchemaRegistry.create().configure(BROKER_SCHEMA_REGISTRY_CONFIG).attach();
    // Nothing prepared the check (a task, no host): the first publish of an event registers it.
    await broker.connect();
    await broker.publish(CREATED, { data: { orderId: 'a', amount: 1 } });
    assert.deepEqual(headersOf(broker, CREATED, SCHEMA_ID_HEADER), ['1']);
    assert.equal(check.idOf(CREATED, 2), undefined);
    assert.equal(registry.asked[0]?.authorization, 'Bearer tok-of-env');
    assert.equal(registry.config.get(SUBJECT), 'FULL');
    assert.equal(check.idOf(CREATED), 1);
    // shouldValidate came from the environment.
    await assert.rejects(
      check.incoming(CREATED, { data: {}, dataVersion: 1, headers: { 'schema-id': '0' } }),
      BrokerSchemaIdInvalidError,
    );
    const setup = BrokerSchemaRegistry.create('other');
    assert.equal(
      testTool.codeOf(() => setup.attach()),
      'leyyo.broker.schema.not-configured',
    );
    setup.configure({
      url: URL,
      subjectOf: (topic, version) => `acme.${topic}.${String(version)}`,
    });
    assert.equal(
      testTool.codeOf(() => setup.configure({})),
      'leyyo.broker.schema.configured',
    );
    const other = setup.event(CREATED, OrderCreated, { dataVersion: 4 }).attach();
    assert.equal(
      testTool.codeOf(() => setup.attach()),
      'leyyo.broker.schema.attached',
    );
    // One check per broker.
    assert.equal(
      testTool.codeOf(() => BrokerSchemaRegistry.create('other').configure({ url: URL }).attach()),
      'leyyo.broker.payload-check-taken',
    );
    await other.prepare();
    assert.deepEqual(registry.idsOf('acme.orders.order-created.4'), [1]);
    assert.equal(other.name, 'other');
    assert.equal(schemaRegistryChecks.find('other'), other);
    assert.equal(schemaRegistryChecks.find('none'), undefined);

    const texts = en as Record<string, Record<string, string> | undefined>;
    const errors = texts['leyyo.broker.schema.error'] ?? {};
    for (const cls of [
      BrokerSchemaIdInvalidError,
      BrokerSchemaIncompatibleError,
      BrokerSchemaRegistryAuthenticationError,
      BrokerSchemaRegistryUnavailableError,
      BrokerSchemaTypeUnsupportedError,
      BrokerSchemaUnknownError,
    ]) {
      assert.equal(typeof errors[cls.name], 'string', cls.name);
    }
    const values = texts['leyyo.broker.schema.SchemaCompatibility'] ?? {};
    for (const value of SchemaCompatibilityItems) {
      assert.equal(typeof values[value], 'string', value);
    }
  });
});
