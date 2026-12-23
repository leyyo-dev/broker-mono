import { afterAll, afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { randomBytes } from 'node:crypto';
import { config, logger, provider as providers, settings, testResets } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { brokers, listeners } from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';
import { httpClients } from '@leyyo/http';
import { FetchProvider } from '@leyyo/http-fetch';
import {
  BrokerSchemaIncompatibleError,
  BrokerSchemaRegistry,
  BrokerSchemaUnknownError,
  SCHEMA_ID_HEADER,
  type BrokerSchemaRegistryOptions,
  type SchemaRegistryCheck,
} from '@leyyo/broker-schema-registry';
import { OrderCreated, OrderCreatedChanged } from './fixtures/registry-memory.ts';
import { vitestKit } from '@leyyo/test/vitest';

// Runs against a real registry that serves the Confluent Schema Registry API when
// BROKER_SCHEMA_REGISTRY_URL is set (the ly-schema-registry container of leyyo/docker-compose:
// Apicurio Registry, http://127.0.0.1:38089/apis/ccompat/v7); skipped otherwise. Each run uses
// subjects of its own and deletes them at its end, so a shared server is fine.
const live = testTool.envOf('BROKER_SCHEMA_REGISTRY');
const liveUrl = live['url'];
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
  const response = await fetch(`${liveUrl ?? ''}${path}`, { method });
  const text = await response.text();
  return { status: response.status, body: text === '' ? undefined : (JSON.parse(text) as unknown) };
}

/** A connected memory broker with the real registry attached; the fetch provider sends the calls. */
async function open(
  name: string,
  options: BrokerSchemaRegistryOptions,
  events: readonly (readonly [string, typeof OrderCreated | typeof OrderCreatedChanged])[],
): Promise<{ broker: BrokerMemory; check: SchemaRegistryCheck }> {
  if (!hasProvider) {
    hasProvider = true;
    FetchProvider.create().client({ timeoutMs: 10_000 }).attach();
  }
  const broker = BrokerMemory.create(name).configure({}).attach();
  await broker.connect();
  const setup = BrokerSchemaRegistry.create(name).configure({ url: liveUrl, ...options });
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
      target:
        'Apicurio Registry 3.4.1, Confluent Schema Registry API /apis/ccompat/v7 (apicurio/apicurio-registry:3.4)',
      kind: 'container',
    });
    test('[broker-t530] the JSON Schema of a DTO is registered under <topic>-value and read back as JSON; the same schema again has the same id; a message carries the id, and a consumer checks the payload against the schema of that id', async () => {
      const { broker, check } = await open(
        'main',
        { shouldValidate: true, compatibility: 'backward' },
        [[CREATED, OrderCreated]],
      );
      await check.prepare();
      const id = check.idOf(CREATED);
      assert.ok(id !== undefined && id >= 1);
      const stored = await registry('GET', `/schemas/ids/${String(id)}`);
      assert.equal(stored.status, 200);
      const body = stored.body as { schema: string; schemaType: string };
      assert.equal(body.schemaType, 'JSON');
      assert.match(body.schema, /"orderId":\{"type":"string"/);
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
  },
);
