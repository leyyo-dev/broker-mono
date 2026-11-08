import { testResets } from '@leyyo/core';

/** A counter of `@leyyo/app-infra`, as far as the broker uses it. */
interface MetricCounter {
  inc(labels: Readonly<Record<string, string>>, value?: number): void;
}

/** A histogram of `@leyyo/app-infra`, as far as the broker uses it. */
interface MetricHistogram {
  observe(labels: Readonly<Record<string, string>>, value: number): void;
}

/** The part of `metrics` of `@leyyo/app-infra` the broker needs. */
export interface MetricFactory {
  createCounter(config: {
    name: string;
    help: string;
    labelNames: readonly string[];
  }): MetricCounter;
  createHistogram(config: {
    name: string;
    help: string;
    labelNames: readonly string[];
  }): MetricHistogram;
}

/** How a consumed message ended: at the first try, after retries, or in the dead letters. */
export type ConsumeResult = 'ok' | 'retried' | 'dead-letter' | 'dropped';

/**
 * The Prometheus metrics of the brokers. Nothing is measured until the host attaches them, which
 * it does only when the application has imported `@leyyo/app-infra`.
 */
export interface BrokerMetrics {
  /** Creates the metrics once; later calls do nothing. */
  attach(factory: MetricFactory): void;
  /** Counts messages published to a topic. */
  published(connection: string, topic: string, count: number): void;
  /** Counts a consumed message and how long its handling took, retries included. */
  consumed(connection: string, topic: string, result: ConsumeResult, seconds: number): void;
  /** Only for tests: forgets the metrics, so another factory can be attached. */
  $testReset(): void;
}

class BrokerMetricsImpl implements BrokerMetrics {
  private _published: MetricCounter | undefined;
  private _consumed: MetricCounter | undefined;
  private _duration: MetricHistogram | undefined;

  attach(factory: MetricFactory): void {
    if (this._published !== undefined) {
      return;
    }
    this._published = factory.createCounter({
      name: 'broker_messages_published_total',
      help: 'Messages published to a topic',
      labelNames: ['connection', 'topic'],
    });
    this._consumed = factory.createCounter({
      name: 'broker_messages_consumed_total',
      help: 'Messages consumed from a topic, by how their handling ended',
      labelNames: ['connection', 'topic', 'result'],
    });
    this._duration = factory.createHistogram({
      name: 'broker_message_duration_seconds',
      help: 'How long handling a consumed message took, retries included',
      labelNames: ['connection', 'topic'],
    });
  }

  published(connection: string, topic: string, count: number): void {
    this._published?.inc({ connection, topic }, count);
  }

  consumed(connection: string, topic: string, result: ConsumeResult, seconds: number): void {
    this._consumed?.inc({ connection, topic, result });
    this._duration?.observe({ connection, topic }, seconds);
  }

  $testReset(): void {
    this._published = undefined;
    this._consumed = undefined;
    this._duration = undefined;
  }
}

/** The metrics of the brokers of the process. */
export const brokerMetrics: BrokerMetrics = new BrokerMetricsImpl();

// Back to the start in a test: testResets.$testRun() of @leyyo/core.
testResets.register('leyyo.broker.metrics', () => {
  brokerMetrics.$testReset();
});
