import { afterEach, describe, onTestFinished, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { Field, Input, NotFoundError, ServiceUnavailableError, ValidationError } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import {
  BrokerHost,
  brokerPayloadChecks,
  brokers,
  listeners,
  Producer,
  producers,
  Publish,
  published,
  type BrokerCheckedPayload,
  type BrokerPayloadCheck,
  type BrokerPublishedEvent,
} from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';

const TOPIC = 'checks.order-created';

class CheckedOrder {
  @Field('leyyo.core.PlainText')
  orderId!: string;
}

@Producer()
class CheckedProducer {
  @Publish(TOPIC, { dataVersion: 2 })
  @Input(CheckedOrder)
  created(data: CheckedOrder): Promise<void> {
    return published(data);
  }

  @Publish('checks.order-noted')
  noted(data: unknown): Promise<void> {
    return published(data);
  }
}

/** A check that records what it is asked and answers as its fields say. */
class RecordingCheck implements BrokerPayloadCheck {
  readonly prepared: (readonly BrokerPublishedEvent[])[] = [];
  readonly outgoingOf: { topic: string; payload: BrokerCheckedPayload }[] = [];
  readonly incomingOf: { topic: string; payload: BrokerCheckedPayload }[] = [];
  headers: Record<string, string> = {};
  refuseOutgoing: Error | undefined;
  /** The errors of the next `incoming` calls, in order; none once it is empty. */
  refuseIncoming: Error[] = [];

  prepare(events: readonly BrokerPublishedEvent[]): Promise<void> {
    this.prepared.push(events);
    return Promise.resolve();
  }

  outgoing(topic: string, payload: BrokerCheckedPayload): Promise<Record<string, string>> {
    this.outgoingOf.push({ topic, payload });
    return this.refuseOutgoing === undefined
      ? Promise.resolve(this.headers)
      : Promise.reject(this.refuseOutgoing);
  }

  incoming(topic: string, payload: BrokerCheckedPayload): Promise<void> {
    this.incomingOf.push({ topic, payload });
    const refused = this.refuseIncoming.shift();
    return refused === undefined ? Promise.resolve() : Promise.reject(refused);
  }
}

afterEach(async () => {
  await listeners.stop();
  listeners.$testReset();
  brokers.$testReset();
});

describe('payload checks of a broker (broker-11)', () => {
  test("[broker-t520] the headers of the check go with every message, the broker's own stay; a refused payload sends nothing of the call", async () => {
    const broker = BrokerMemory.create().configure({}).attach();
    await broker.connect();
    const check = new RecordingCheck();
    brokerPayloadChecks.attach('main', check);
    assert.equal(brokerPayloadChecks.find('main'), check);
    assert.deepEqual(brokerPayloadChecks.names(), ['main']);
    // A broker asks one check.
    assert.equal(
      testTool.codeOf(() => brokerPayloadChecks.attach('main', new RecordingCheck())),
      'leyyo.broker.payload-check-taken',
    );
    check.headers = { 'schema-id': '7', 'data-version': '99', 'Content-Type': 'text/plain' };
    await broker.publishMany(TOPIC, [
      { data: { orderId: 'a' }, headers: { 'schema-id': 'own', tenant: 't1' } },
      { data: { orderId: 'b' }, dataVersion: 3 },
    ]);
    const sent = broker.native.get(TOPIC) ?? [];
    assert.equal(sent.length, 2);
    // The check's header wins over the caller's own of the same name, never over the broker's.
    assert.equal(sent[0]?.headers['schema-id'], '7');
    assert.equal(sent[0].headers['tenant'], 't1');
    assert.equal(sent[0].headers['data-version'], '1');
    assert.equal(sent[0].headers['content-type'], 'application/json');
    assert.equal(sent[0].headers['Content-Type'], undefined);
    assert.equal(sent[1]?.headers['data-version'], '3');
    assert.deepEqual(
      check.outgoingOf.map((o) => [o.topic, o.payload.dataVersion, o.payload.data]),
      [
        [TOPIC, 1, { orderId: 'a' }],
        [TOPIC, 3, { orderId: 'b' }],
      ],
    );
    // The second message of a call is refused: the first is not sent either.
    check.refuseOutgoing = new NotFoundError({ reason: 'no schema' });
    await assert.rejects(
      broker.publishMany(TOPIC, [{ data: { orderId: 'c' } }, { data: { orderId: 'd' } }]),
      NotFoundError,
    );
    assert.equal(broker.native.get(TOPIC)?.length, 2);
    // Without a check of its name a broker asks nobody.
    const other = BrokerMemory.create('other').configure({}).attach();
    await other.connect();
    await other.publish(TOPIC, { data: {} });
    assert.equal(other.native.get(TOPIC)?.length, 1);
    await broker.close();
    await other.close();
  });

  test('[broker-t521] a received message is checked before every try: a refusal goes to the dead letters untried, an unavailable check is a failed try, a dead letter is not checked', async () => {
    const broker = BrokerMemory.create().configure({}).attach();
    await broker.connect();
    const check = new RecordingCheck();
    brokerPayloadChecks.attach('main', check);
    let runs = 0;
    await broker.subscribe({
      topics: TOPIC,
      purpose: 'billing',
      retries: 2,
      retryDelayMs: 1,
      retryMaxDelayMs: 1,
      handler: () => {
        runs++;
        return Promise.resolve();
      },
    });
    await broker.publish(TOPIC, {
      data: { orderId: 'a' },
      dataVersion: 2,
      headers: { tenant: 't1' },
    });
    await broker.drain();
    assert.equal(runs, 1);
    assert.equal(check.incomingOf.length, 1);
    assert.equal(check.incomingOf[0]?.topic, TOPIC);
    assert.deepEqual(check.incomingOf[0].payload.data, { orderId: 'a' });
    assert.equal(check.incomingOf[0].payload.dataVersion, 2);
    assert.equal(check.incomingOf[0].payload.headers['tenant'], 't1');
    // Refused for good: one check, no run of the handler, no further try.
    check.refuseIncoming = [new NotFoundError({ reason: 'unknown schema' })];
    await broker.publish(TOPIC, { data: { orderId: 'b' } });
    await broker.drain();
    assert.equal(runs, 1);
    assert.equal(check.incomingOf.length, 2);
    const letters = broker.native.get(`${TOPIC}.dlq`) ?? [];
    assert.equal(letters.length, 1);
    assert.equal(letters[0]?.headers['dlq-error'], 'leyyo.core.NotFoundError');
    assert.equal(letters[0].headers['dlq-attempts'], '1');
    // What the check asks is down twice (503): tried again, then handled.
    check.refuseIncoming = [new ServiceUnavailableError(), new ServiceUnavailableError()];
    await broker.publish(TOPIC, { data: { orderId: 'c' } });
    await broker.drain();
    assert.equal(runs, 2);
    assert.equal(check.incomingOf.length, 5);
    assert.equal(broker.native.get(`${TOPIC}.dlq`)?.length, 1);
    // A reader of the dead letters is asked nothing.
    let dead = 0;
    await broker.subscribe({
      topics: `${TOPIC}.dlq`,
      purpose: 'dead',
      fromBeginning: true,
      handler: () => {
        dead++;
        return Promise.resolve();
      },
    });
    await broker.drain();
    assert.equal(dead, 1);
    assert.equal(check.incomingOf.length, 5);
    await broker.close();
  });

  test('[broker-t522] the host tells each check the events of its broker at bootstrap: topic, data version, type and source', async () => {
    const broker = BrokerMemory.create().configure({}).attach();
    BrokerMemory.create('other').configure({}).attach();
    const main = new RecordingCheck();
    const other = new RecordingCheck();
    brokerPayloadChecks.attach('main', main);
    brokerPayloadChecks.attach('other', other);
    const lifecycle = testTool.lifecycle([BrokerHost, CheckedProducer]);
    onTestFinished(async () => {
      await lifecycle.stop();
    });
    await lifecycle.start();
    assert.equal(main.prepared.length, 1);
    assert.deepEqual(main.prepared[0], [
      {
        broker: 'main',
        topic: TOPIC,
        dataVersion: 2,
        type: CheckedOrder,
        source: 'CheckedProducer.created',
      },
      {
        broker: 'main',
        topic: 'checks.order-noted',
        dataVersion: 1,
        type: undefined,
        source: 'CheckedProducer.noted',
      },
    ]);
    // A broker without producers is told of none.
    assert.deepEqual(other.prepared, [[]]);
    // A producer method goes through the check like a direct publish.
    main.headers = { 'schema-id': '3' };
    await new CheckedProducer().created({ orderId: 'a' });
    assert.equal(broker.native.get(TOPIC)?.[0]?.headers['schema-id'], '3');
    assert.equal(producers.events().length, 2);
    // The reset of the pool forgets the checks.
    brokers.$testReset();
    assert.deepEqual(brokerPayloadChecks.names(), []);
  });

  test('[broker-t564] the check is told the type a @Publish method checked its data against, and of nothing else: not for publish or publishMany with any object, not for a method without a type, not for an input that claims it', async () => {
    const broker = BrokerMemory.create().configure({}).attach();
    await broker.connect();
    const check = new RecordingCheck();
    brokerPayloadChecks.attach('main', check);
    const producer = new CheckedProducer();
    await producer.created({ orderId: 'a' });
    assert.equal(check.outgoingOf[0]?.payload.checkedType, CheckedOrder);
    assert.equal(check.outgoingOf[0].payload.dataVersion, 2);
    // A method without @Input and without a recorded input checked nothing.
    await producer.noted({ orderId: 'b' });
    assert.equal('checkedType' in (check.outgoingOf[1]?.payload ?? {}), false);
    // A caller of publish cannot say it: the mark is kept by the broker, not read from the input.
    const forged = { data: { orderId: 1 }, dataVersion: 2, checkedType: CheckedOrder };
    await broker.publish(TOPIC, forged);
    await broker.publishMany(TOPIC, [Object.freeze({ ...forged })]);
    // The data a method checked, published again by hand, is a plain publish too.
    await broker.publish(TOPIC, { data: check.outgoingOf[0].payload.data, dataVersion: 2 });
    assert.deepEqual(
      check.outgoingOf.slice(2).map((o) => 'checkedType' in o.payload),
      [false, false, false],
    );
    // Data that fails @Input never reaches the check.
    await assert.rejects(producer.created({} as unknown as CheckedOrder), ValidationError);
    assert.equal(check.outgoingOf.length, 5);
    await broker.close();
  });

  test('[broker-t565] what a @Publish method sends is what it checked: data changed by the caller right after the call, before the publish settles, is not in the message', async () => {
    const broker = BrokerMemory.create().configure({}).attach();
    await broker.connect();
    const check = new RecordingCheck();
    brokerPayloadChecks.attach('main', check);
    const data: CheckedOrder = { orderId: 'a' };
    const sending = new CheckedProducer().created(data);
    // The same turn: the method has checked and the broker has written the message already.
    (data as { orderId: unknown }).orderId = 7;
    await sending;
    assert.equal(broker.native.get(TOPIC)?.[0]?.value, '{"orderId":"a"}');
    assert.equal(check.outgoingOf[0]?.payload.checkedType, CheckedOrder);
    await broker.close();
  });
});
