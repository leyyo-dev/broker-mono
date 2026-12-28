import { asl, DeveloperError, Fqn, Isolated, tracing } from '@leyyo/core';
import { FakeTracer } from '../fake-tracer.ts';
import {
  brokers,
  Producer,
  Publish,
  published,
  type ProduceOptions,
  type ReplayResult,
} from '@leyyo/broker';

/** A producer the isolated class publishes with. */
@Producer()
@Fqn('broker-test.RentalProducer')
export class RentalProducer {
  @Publish('rentals.bike-rented')
  rented(data: { bikeId: string }, options?: ProduceOptions): Promise<void> {
    return published(data, options);
  }
}

/** What the worker saw of the broker it took by hand. */
export interface ByHand {
  /** The brokers attached in the worker. */
  readonly attached: number;
  /** Whether the broker of `brokers.get` is open in the worker. */
  readonly isConnected: boolean;
  /** The code of the error of a `subscribe` there. */
  readonly subscribe: string;
  /** The code of the error of a `connect` there. */
  readonly connect: string;
  /** The code of the error of reading `native` there. */
  readonly native: string;
}

/** A class the tests run in an isolated worker: it publishes, and the main thread sends it. */
@Isolated()
@Fqn('broker-test.RentalReport')
export class RentalReport {
  /** Publishes one message and answers the correlation id of the worker's call. */
  async publish(bikeId: string): Promise<string> {
    await new RentalProducer().rented({ bikeId }, { key: bikeId });
    return asl.correlationId ?? '';
  }

  /** Publishes with a header only the broker writes; the main thread refuses it. */
  async publishReserved(): Promise<void> {
    await new RentalProducer().rented({ bikeId: 'b-0' }, { headers: { 'data-version': '9' } });
  }

  /**
   * Publishes on a broker taken by hand, which the worker never attached, and answers what the
   * worker saw of it.
   */
  async publishByHand(broker: string, bikeId: string): Promise<ByHand> {
    const events = brokers.get(broker);
    await events.publish('rentals.bike-rented', { key: bikeId, data: { bikeId } });
    await events.publishMany('rentals.bike-rented', [{ data: { bikeId: `${bikeId}-2` } }]);
    const subscribe = await events
      .subscribe({
        topics: 'rentals.bike-rented',
        purpose: 'worker',
        handler: () => Promise.resolve(),
      })
      .then(
        () => '',
        (e: unknown) => (e instanceof DeveloperError ? e.code : String(e)),
      );
    const codeOf = (e: unknown): string => (e instanceof DeveloperError ? e.code : String(e));
    const connect = await events.connect().then(() => '', codeOf);
    let native = '';
    try {
      Reflect.get(events, 'native');
    } catch (e) {
      native = codeOf(e);
    }
    return {
      attached: brokers.list().length,
      isConnected: events.isConnected,
      subscribe,
      connect,
      native,
    };
  }

  /** Starts `count` publishes at once, without awaiting one before the next. */
  async publishAtOnce(count: number): Promise<void> {
    const producer = new RentalProducer();
    await Promise.all(
      Array.from({ length: count }, (_, index) =>
        producer.rented({ bikeId: `b-${String(index)}` }),
      ),
    );
  }

  /** Publishes in a span of a trace of its own, as `@leyyo/app-otel` would in the worker. */
  async publishTraced(traceId: string): Promise<void> {
    const tracer = new FakeTracer(traceId);
    tracing.use(tracer);
    const span = tracer.start('report', 'internal', undefined);
    await span.within(() => new RentalProducer().rented({ bikeId: 'b-t' }));
  }

  /** Creates topics on the main thread's broker `main`. */
  async ensureTopics(topics: string[]): Promise<void> {
    await brokers.get().ensureTopics(topics);
  }

  /** Moves the dead letters of a topic back on the main thread's broker `main`. */
  /** Lists, discards the first letter and replays the second by its id. */
  async pickLetters(topic: string): Promise<{ left: number; moved: number }> {
    const broker = brokers.get();
    const [first, second] = (await broker.listDeadLetters(topic)).items;
    await broker.discardDeadLetter(topic, { id: first?.id ?? '' });
    const { moved } = await broker.replay(topic, { id: second?.id ?? '' });
    return { left: (await broker.listDeadLetters(topic)).items.length, moved };
  }

  async replay(topic: string, limit: number): Promise<ReplayResult> {
    return brokers.get().replay(topic, { limit, idleMs: 50 });
  }
}
