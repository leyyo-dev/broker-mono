import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  config,
  healthChecks,
  Input,
  logger,
  provider as providers,
  settings,
  testResets,
  ValidationError,
} from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { brokers, listeners, Producer, producers, Publish, published } from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';
import { httpClients } from '@leyyo/http';
import { MemoryHttpClientProvider } from '@leyyo/http/testing';
import {
  BrokerSchemaForeignError,
  BrokerSchemaRegistry,
  BrokerSchemaRegistryUnavailableError,
  SCHEMA_ID_HEADER,
  type BrokerSchemaRegistryOptions,
  type SchemaRegistryCheck,
  type SchemaRegistryHealth,
} from '@leyyo/broker-schema-registry';
import en from '../src/assets/i18n/en.json' with { type: 'json' };
import {
  CatalogChanged,
  CatalogChangedRenamed,
  OrderPlaced,
  OrderPlacedChanged,
  OrderPlacedRenamed,
} from './fixtures/nested.ts';
import { OrderCreated, RegistryMemory } from './fixtures/registry-memory.ts';

@Producer()
class SecondProducer {
  @Publish('orders.order-created')
  @Input(OrderCreated)
  created(data: OrderCreated): Promise<void> {
    return published(data);
  }

  /** Without a type of its own: the event is declared by the setup. */
  @Publish('orders.order-paid')
  loose(data: unknown): Promise<void> {
    return published(data);
  }
}

const URL = 'https://registry.test';
const CREATED = 'orders.order-created';
const PAID = 'orders.order-paid';
const SUBJECT = 'orders.order-created-value';

/** Puts a registry behind every HTTP client of the test. */
function registryOf(registry = new RegistryMemory()): RegistryMemory {
  MemoryHttpClientProvider.create().client({ timeoutMs: 1000 }).handle(registry.handler).attach();
  return registry;
}

/** A connected memory broker with a schema registry attached and its events declared. */
async function open(
  options: BrokerSchemaRegistryOptions,
  events: readonly (readonly [string, Parameters<BrokerSchemaRegistry['event']>[1]])[],
  name?: string,
): Promise<{ broker: BrokerMemory; check: SchemaRegistryCheck }> {
  const broker = BrokerMemory.create(name).configure({}).attach();
  await broker.connect();
  const setup = BrokerSchemaRegistry.create(name).configure({ url: URL, ...options });
  for (const [topic, type] of events) {
    setup.event(topic, type);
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

/** The dead letters of a topic as `<error> <attempts>`. */
function lettersOf(broker: BrokerMemory, topic: string): string[] {
  return (broker.native.get(`${topic}.dlq`) ?? []).map(
    (m) => `${m.headers['dlq-error'] ?? ''} ${m.headers['dlq-attempts'] ?? ''}`,
  );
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

describe('schema registry of a broker, second round (broker-11; a fake of the REST API, the real server is broker-t555 and broker-t556)', () => {
  test('[broker-t549] with shouldValidate an id whose schema belongs to another subject is BrokerSchemaForeignError, to the dead letters untried; the registry is asked once per id and again after 5 minutes; the id the service registered for the event is not asked about', async () => {
    const registry = registryOf();
    const { broker, check } = await open({ shouldValidate: true, shouldValidateOutgoing: false }, [
      [CREATED, OrderCreated],
    ]);
    await check.prepare();
    // A schema of another event: the registry knows it, the payload even fits it.
    const other = registry.add('billing.invoice-sent-value', '{"type":"object"}', 'JSON');
    const got: unknown[] = [];
    await broker.subscribe({
      topics: [CREATED, PAID],
      purpose: 'billing',
      retries: 1,
      retryDelayMs: 1,
      handler: (message) => {
        got.push(message.data);
        return Promise.resolve();
      },
    });
    await broker.publish(CREATED, { data: { orderId: 'a', amount: 1 } });
    await broker.drain();
    assert.equal(got.length, 1);
    // The service's own id of the event: no question about its subjects.
    assert.equal(registry.callsOf('GET', '/schemas/ids/1/subjects').length, 0);
    const foreign = { data: { orderId: 'b' }, headers: { [SCHEMA_ID_HEADER]: String(other) } };
    await broker.publish(PAID, foreign);
    await broker.publish(PAID, foreign);
    await broker.drain();
    assert.equal(got.length, 1);
    assert.deepEqual(lettersOf(broker, PAID), [
      'leyyo.broker.schema.BrokerSchemaForeignError 1',
      'leyyo.broker.schema.BrokerSchemaForeignError 1',
    ]);
    const path = `/schemas/ids/${String(other)}/subjects`;
    assert.equal(registry.callsOf('GET', path).length, 1);
    const refused = await rejectionOf(
      check.incoming(PAID, { data: {}, dataVersion: 2, headers: { 'schema-id': String(other) } }),
    );
    assert.ok(refused instanceof BrokerSchemaForeignError);
    assert.equal(refused.params['$status'], 422);
    assert.deepEqual(
      [refused.params['topic'], refused.params['subject'], refused.params['schemaId']],
      [PAID, 'orders.order-paid.v2-value', other],
    );
    assert.equal('code' in refused.params, false);
    assert.ok(en['leyyo.broker.schema.error'].BrokerSchemaForeignError.includes('{{subject}}'));
    // The same schema is registered under the subject later: found once the 5 minutes passed.
    registry.add('orders.order-paid-value', '{"type":"object"}', 'JSON');
    vi.useFakeTimers({ toFake: ['Date'] });
    vi.setSystemTime(Date.now() + 299_000);
    await assert.rejects(
      check.incoming(PAID, { data: {}, dataVersion: 1, headers: { 'schema-id': String(other) } }),
      BrokerSchemaForeignError,
    );
    assert.equal(registry.callsOf('GET', path).length, 2);
    vi.setSystemTime(Date.now() + 2_000);
    await check.incoming(PAID, {
      data: {},
      dataVersion: 1,
      headers: { 'schema-id': String(other) },
    });
    assert.equal(registry.callsOf('GET', path).length, 3);
    // Known to belong: never asked again.
    await check.incoming(PAID, {
      data: {},
      dataVersion: 1,
      headers: { 'schema-id': String(other) },
    });
    assert.equal(registry.callsOf('GET', path).length, 3);
    // The registry down while the subjects are asked: a failed try (503), not a refusal.
    const late = registry.add('late-value', '{"type":"object","title":"late"}', 'JSON');
    await check.incoming('late', {
      data: {},
      dataVersion: 1,
      headers: { 'schema-id': String(late) },
    });
    registry.failure = 503;
    await assert.rejects(
      check.incoming(PAID, { data: {}, dataVersion: 1, headers: { 'schema-id': String(late) } }),
      BrokerSchemaRegistryUnavailableError,
    );
    await broker.close();
  });

  test('[broker-t550] a payload of broker.publish that does not fit the DTO of its declared event is ValidationError before anything is sent or asked; the validator is made once per event and checks the JSON form; shouldValidateOutgoing off sends it', async () => {
    const registry = registryOf();
    const { broker, check } = await open({}, [[CREATED, OrderCreated]]);
    await check.prepare();
    const asked = registry.asked.length;
    const refused = await rejectionOf(
      broker.publish(CREATED, { data: { orderId: 'a', amount: 'one' } }),
    );
    assert.ok(refused instanceof ValidationError);
    assert.equal(refused.params['$status'], 422);
    assert.equal(broker.native.get(CREATED), undefined);
    // One of several fails the whole call.
    await assert.rejects(
      broker.publishMany(CREATED, [
        { data: { orderId: 'a', amount: 1 } },
        { data: { orderId: 'b' } },
      ]),
      ValidationError,
    );
    assert.equal(broker.native.get(CREATED), undefined);
    // What is sent is checked: a field that is undefined is gone, a value with toJSON is its text.
    await broker.publish(CREATED, {
      data: { orderId: { toJSON: () => 'c' }, amount: 3, note: undefined },
    });
    await broker.publish(CREATED, { data: { orderId: 'd', amount: 4 } });
    assert.equal(broker.native.get(CREATED)?.length, 2);
    // No call of the registry for any of it: the schema is the service's own.
    assert.equal(registry.asked.length, asked);
    // The validator of the event is made at its first publish and kept.
    const kept = (): unknown =>
      [
        ...(
          check as unknown as { _declared: Map<string, { validator?: unknown }> }
        )._declared.values(),
      ][0]?.validator;
    const validator = kept();
    assert.ok(validator !== undefined && validator !== null);
    await broker.publish(CREATED, { data: { orderId: 'e', amount: 5 } });
    assert.equal(kept(), validator);
    // A topic without a declared event has no schema to check against.
    await broker.publish(PAID, { data: { anything: true } });
    assert.equal(broker.native.get(PAID)?.length, 1);
    const loose = await open({ shouldValidateOutgoing: false }, [[CREATED, OrderCreated]], 'loose');
    await loose.broker.publish(CREATED, { data: { orderId: 'a', amount: 'one' } });
    assert.equal(loose.broker.native.get(CREATED)?.length, 1);
    await broker.close();
    await loose.broker.close();
  });

  test('[broker-t551] the registry has a health check that is not critical: UP while it answers, DOWN with canPublish while every declared event has its id, canPublish false with an event left for its first publish, refused for credentials it does not take', async () => {
    const infra = testTool.infra();
    const registry = registryOf();
    const { broker, check } = await open({}, [
      [CREATED, OrderCreated],
      [PAID, OrderPlaced],
    ]);
    const spec = infra.checks.get('broker-schema-registry-main');
    assert.equal(spec?.critical, false);
    const run = async (): Promise<SchemaRegistryHealth> =>
      (await spec.check(new AbortController().signal)) as SchemaRegistryHealth;
    await check.prepare();
    assert.deepEqual(await run(), {
      status: 'UP',
      details: { registry: 'up', declared: 2, cached: 2, schemas: 0, canPublish: true },
    });
    assert.equal(registry.asked.at(-1)?.path, '/schemas/types');
    registry.failure = 503;
    assert.deepEqual(await run(), {
      status: 'DOWN',
      details: { registry: 'unreachable', declared: 2, cached: 2, schemas: 0, canPublish: true },
    });
    // Publishing goes on: the ids are kept.
    await broker.publish(CREATED, { data: { orderId: 'a', amount: 1 } });
    assert.equal(broker.native.get(CREATED)?.length, 1);
    // A registry that was down at start: one event has no id yet.
    const late = await open({}, [[CREATED, OrderCreated]], 'late');
    await late.check.prepare();
    assert.deepEqual((await late.check.health()).details, {
      registry: 'unreachable',
      declared: 1,
      cached: 0,
      schemas: 0,
      canPublish: false,
    });
    assert.equal(infra.checks.get('broker-schema-registry-late')?.critical, false);
    registry.failure = undefined;
    registry.authorization = 'Bearer right';
    assert.deepEqual((await run()).details.registry, 'refused');
    assert.equal((await run()).status, 'DOWN');
    // A setup that cannot call the registry is a developer error: the check fails as it is.
    const broken = BrokerSchemaRegistry.create('broken').configure({}).attach();
    assert.equal(await testTool.rejectionCodeOf(broken.health()), 'leyyo.broker.schema.no-address');
    await broker.close();
    await late.broker.close();
  });

  test('[broker-t552] the metrics are broker_schema_registry_*: lookups, registrations, cache hits, failures by kind and the duration of every call in seconds, with the broker, the call and the kind as their only labels', async () => {
    const infra = testTool.infra();
    const registry = registryOf();
    const { broker, check } = await open({ shouldValidate: true }, [[CREATED, OrderCreated]]);
    await check.prepare();
    await broker.subscribe({
      topics: [CREATED, PAID],
      purpose: 'billing',
      retries: 0,
      handler: () => Promise.resolve(),
    });
    await broker.publish(CREATED, { data: { orderId: 'a', amount: 1 } });
    await broker.publish(CREATED, { data: { orderId: 'b', amount: 2 } });
    await assert.rejects(broker.publish(CREATED, { data: { orderId: 'c' } }), ValidationError);
    const other = registry.add('billing.invoice-sent-value', '{"type":"object"}', 'JSON');
    await broker.publish(PAID, { data: {}, headers: { 'schema-id': '999' } });
    await broker.publish(PAID, { data: {}, headers: { 'schema-id': 'x' } });
    await broker.publish(PAID, { data: {}, headers: { 'schema-id': String(other) } });
    await broker.drain();
    registry.failure = 503;
    await check.health();
    const callsOf = (name: string): string[] =>
      (infra.metrics.get(name)?.calls ?? []).map((c) =>
        Object.entries(c.labels)
          .map(([k, v]) => `${k}=${v}`)
          .join(','),
      );
    assert.deepEqual(callsOf('broker_schema_registry_registrations_total'), ['connection=main']);
    assert.deepEqual(callsOf('broker_schema_registry_lookups_total'), [
      'connection=main,op=read',
      'connection=main,op=read',
      'connection=main,op=read',
      'connection=main,op=subjects',
    ]);
    assert.deepEqual(callsOf('broker_schema_registry_cache_hits_total'), [
      'connection=main,cache=id',
      'connection=main,cache=id',
      'connection=main,cache=schema',
    ]);
    assert.deepEqual(callsOf('broker_schema_registry_failures_total'), [
      'connection=main,kind=invalid-payload',
      'connection=main,kind=unknown',
      'connection=main,kind=invalid-id',
      'connection=main,kind=foreign',
      'connection=main,kind=unavailable',
    ]);
    const duration = infra.metrics.get('broker_schema_registry_request_duration_seconds');
    assert.equal(duration?.kind, 'histogram');
    assert.deepEqual(callsOf('broker_schema_registry_request_duration_seconds'), [
      'connection=main,op=register',
      'connection=main,op=read',
      'connection=main,op=read',
      'connection=main,op=read',
      'connection=main,op=subjects',
      'connection=main,op=ping',
    ]);
    assert.ok(duration.calls.every((c) => c.value >= 0 && c.value < 1));
    for (const [name, metric] of infra.metrics) {
      if (name.startsWith('broker_schema_registry_')) {
        assert.equal(metric.kind === 'counter', name.endsWith('_total'), name);
        assert.ok(
          metric.spec.labelNames.every((l) => ['connection', 'op', 'cache', 'kind'].includes(l)),
        );
      }
    }
    await broker.close();
  });

  test('[broker-t553] a nested DTO is written where it is used, so a renamed one gives the same schema and the same id, and a changed one another; a class that holds itself stays a definition named def1; register and lookup ask with normalize=true', async () => {
    const registry = registryOf();
    const first = await open({}, [[CREATED, OrderPlaced]]);
    await first.check.prepare();
    const renamed = await open({}, [[CREATED, OrderPlacedRenamed]], 'renamed');
    await renamed.check.prepare();
    assert.equal(renamed.check.idOf(CREATED), first.check.idOf(CREATED));
    assert.deepEqual(registry.idsOf(SUBJECT), [1]);
    const schema = registry.schemaOf(1);
    assert.equal('$defs' in schema, false);
    assert.equal(JSON.stringify(schema).includes('OrderLine'), false);
    const properties = schema['properties'] as Record<string, Record<string, unknown>>;
    assert.deepEqual(properties['first']?.['required'], ['sku', 'quantity']);
    assert.deepEqual((properties['lines']?.['items'] as Record<string, unknown>)['required'], [
      'sku',
      'quantity',
    ]);
    // A change inside the nested class is a change of the schema: another id.
    const changed = await open({}, [[CREATED, OrderPlacedChanged]], 'changed');
    await changed.check.prepare();
    assert.notEqual(changed.check.idOf(CREATED), first.check.idOf(CREATED));
    // A service that only looks its id up finds the schema under the renamed class too.
    const reader = await open({ shouldRegister: false }, [[CREATED, OrderPlacedRenamed]], 'reader');
    await reader.check.prepare();
    assert.equal(reader.check.idOf(CREATED), 1);
    assert.equal(
      registry.callsOf('POST', `/subjects/${SUBJECT}/versions`)[0]?.path,
      `/subjects/${SUBJECT}/versions?normalize=true`,
    );
    assert.equal(registry.asked.at(-1)?.path, `/subjects/${SUBJECT}?normalize=true`);
    // A class that holds itself cannot be written out: a definition, not named by its class.
    const tree = await open({}, [[PAID, CatalogChanged]], 'tree');
    await tree.check.prepare();
    const other = await open({}, [[PAID, CatalogChangedRenamed]], 'other');
    await other.check.prepare();
    assert.equal(other.check.idOf(PAID), tree.check.idOf(PAID));
    const held = registry.schemaOf(Number(tree.check.idOf(PAID)));
    assert.deepEqual(Object.keys(held['$defs'] as object), ['def1']);
    assert.equal(JSON.stringify(held).includes('Category'), false);
    assert.match(JSON.stringify(held), /"items":\{"\$ref":"#\/\$defs\/def1"\}/);
    // The payloads still check against the written-out schema.
    await tree.broker.publish(PAID, {
      data: { root: { name: 'a', children: [{ name: 'b', children: [] }] } },
    });
    await assert.rejects(
      tree.broker.publish(PAID, { data: { root: { name: 'a', children: [{ name: 1 }] } } }),
      ValidationError,
    );
    for (const opened of [first, renamed, changed, reader, tree, other]) {
      await opened.broker.close();
    }
  });

  test('[broker-t563] the publish of an event without a kept id, while the registry is down, fails with an error that names the registry of the broker, the call, the topic and the subject; an event with a kept id still goes', async () => {
    const registry = registryOf();
    const { broker, check } = await open({}, [
      [CREATED, OrderCreated],
      [PAID, OrderCreated],
    ]);
    // Only the first event gets its id before the registry goes down.
    await broker.publish(CREATED, { data: { orderId: 'a', amount: 1 } });
    registry.failure = 503;
    const down = await rejectionOf(broker.publish(PAID, { data: { orderId: 'p', amount: 1 } }));
    assert.ok(down instanceof BrokerSchemaRegistryUnavailableError);
    assert.equal(down.message, 'The schema registry of the main broker is unavailable (register)');
    assert.equal(down.params['$status'], 503);
    assert.equal(down.params['connection'], 'main');
    assert.equal(down.params['topic'], PAID);
    assert.equal(down.params['subject'], 'orders.order-paid-value');
    assert.equal(broker.native.get(PAID), undefined);
    assert.equal((await check.health()).details.canPublish, false);
    await broker.publish(CREATED, { data: { orderId: 'b', amount: 2 } });
    assert.equal(broker.native.get(CREATED)?.length, 2);
    await broker.close();
  });

  test('[broker-t566] a payload a @Publish method checked against the DTO of the event is not checked a second time on publish: no validator is made for it; broker.publish of the same event is still checked, and so is a method whose DTO is not the one of the declared schema', async () => {
    const registry = registryOf();
    const broker = BrokerMemory.create().configure({}).attach();
    await broker.connect();
    const check = BrokerSchemaRegistry.create()
      .configure({ url: URL })
      .event(PAID, OrderCreated)
      .attach();
    await check.prepare(producers.events());
    const validatorOf = (topic: string): unknown =>
      (
        check as unknown as { _declared: Map<string, { topic: string; validator?: unknown }> }
      )._declared
        .values()
        .find((d) => d.topic === topic)?.validator;
    const producer = new SecondProducer();
    await producer.created({ orderId: 'a', amount: 1 });
    await producer.created({ orderId: 'b', amount: 2 });
    assert.equal(broker.native.get(CREATED)?.length, 2);
    assert.equal(broker.native.get(CREATED)?.[1]?.headers[SCHEMA_ID_HEADER], '1');
    // The second check never ran: its validator was never made.
    assert.equal(validatorOf(CREATED), undefined);
    // Data the method refuses is refused once, by @Input, and nothing is sent.
    await assert.rejects(
      producer.created({ orderId: 'c', amount: 'one' } as unknown as OrderCreated),
      ValidationError,
    );
    assert.equal(validatorOf(CREATED), undefined);
    // A plain publish of the same event is checked as before.
    await assert.rejects(
      broker.publish(CREATED, { data: { orderId: 'c', amount: 'one' } }),
      ValidationError,
    );
    assert.notEqual(validatorOf(CREATED), undefined);
    assert.equal(broker.native.get(CREATED)?.length, 2);
    // A method without a type checked nothing, so the registry's check runs for its event.
    await assert.rejects(producer.loose({ orderId: 'd', amount: 'one' }), ValidationError);
    await producer.loose({ orderId: 'd', amount: 4 });
    assert.notEqual(validatorOf(PAID), undefined);
    assert.equal(broker.native.get(PAID)?.length, 1);
    assert.ok(registry.asked.length > 0);
    await broker.close();
  });

  test('[broker-t567] what a @Publish method lets through fits the schema the registry holds for its event: data that @Input casts is sent in its cast form, and that message passes the check a plain publish gets', async () => {
    registryOf();
    const broker = BrokerMemory.create().configure({}).attach();
    await broker.connect();
    const check = BrokerSchemaRegistry.create().configure({ url: URL }).attach();
    await check.prepare(producers.events());
    // A number where a text is asked: @Input casts it, so the text is what was checked and sent.
    await new SecondProducer().created({ orderId: 7, amount: 1 } as unknown as OrderCreated);
    const sent = broker.native.get(CREATED)?.[0]?.value ?? '';
    assert.equal(sent, '{"orderId":"7","amount":1}');
    // The same message, published plainly, passes the registry's own check of the schema.
    await broker.publish(CREATED, { data: JSON.parse(sent) as unknown });
    assert.equal(broker.native.get(CREATED)?.length, 2);
    // The data as the caller gave it would not have: only the cast form is ever sent.
    await assert.rejects(
      broker.publish(CREATED, { data: { orderId: 7, amount: 1 } }),
      ValidationError,
    );
    await broker.close();
  });
});
