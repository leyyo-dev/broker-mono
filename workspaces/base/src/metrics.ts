import {
  metricFactory,
  testResets,
  type MetricCounter,
  type MetricGauge,
  type MetricHistogram,
} from '@leyyo/core';
import type { ConsumeResult } from './consume-result.ts';

/**
 * The Prometheus metrics of the brokers, created through `metricFactory` of `@leyyo/core` at their
 * first use. Nothing is measured until the application plugs a metrics package into the core.
 */
export interface BrokerMetrics {
  /** Counts messages published to a topic. */
  published(connection: string, topic: string, count: number): void;
  /**
   * Counts a consumed message and how long its handling took, retries included. Without
   * `seconds` only the count: an `expired` message, whose handling never ended.
   */
  consumed(connection: string, topic: string, result: ConsumeResult, seconds?: number): void;
  /**
   * Counts a message dropped as a second copy of an event a listener of its group settled or
   * runs (`eventWindowMs`, outbox-65); its handler did not run, so it is not consumed.
   */
  duplicate(connection: string, topic: string): void;
  /**
   * Sets the messages waiting for a consumer group of this pod, as read at the health check
   * (`BrokerBase.consumers`). `group` is `<service>.<purpose>`, without the instance of a
   * broadcast, so the label stays bounded.
   */
  lag(connection: string, group: string, messages: number): void;
  /** Only for tests: forgets the metrics, so they are created again at their next use. */
  $testReset(): void;
}

class BrokerMetricsImpl implements BrokerMetrics {
  private _published: MetricCounter | undefined;
  private _consumed: MetricCounter | undefined;
  private _duration: MetricHistogram | undefined;
  private _lag: MetricGauge | undefined;
  private _duplicate: MetricCounter | undefined;
  /** The value each gauge of lag holds: a gauge of the core only goes up and down. */
  private readonly _lagValues = new Map<string, number>();

  published(connection: string, topic: string, count: number): void {
    this._published ??= metricFactory.createCounter({
      name: 'broker_messages_published_total',
      help: 'Messages published to a topic',
      labelNames: ['connection', 'topic'],
    });
    this._published.inc({ connection, topic }, count);
  }

  consumed(connection: string, topic: string, result: ConsumeResult, seconds?: number): void {
    this._consumed ??= metricFactory.createCounter({
      name: 'broker_messages_consumed_total',
      help: 'Messages consumed from a topic, by how their handling ended',
      labelNames: ['connection', 'topic', 'result'],
    });
    this._consumed.inc({ connection, topic, result });
    if (seconds === undefined) {
      return;
    }
    this._duration ??= metricFactory.createHistogram({
      name: 'broker_message_duration_seconds',
      help: 'How long handling a consumed message took, retries included',
      labelNames: ['connection', 'topic'],
    });
    this._duration.observe({ connection, topic }, seconds);
  }

  duplicate(connection: string, topic: string): void {
    this._duplicate ??= metricFactory.createCounter({
      name: 'broker_messages_duplicate_total',
      help: 'Messages dropped as a second copy of an event already settled or running',
      labelNames: ['connection', 'topic'],
    });
    this._duplicate.inc({ connection, topic });
  }

  lag(connection: string, group: string, messages: number): void {
    this._lag ??= metricFactory.createGauge({
      name: 'broker_consumer_lag_messages',
      help: 'Messages waiting for a consumer group, as read at the last health check',
      labelNames: ['connection', 'group'],
    });
    const key = `${connection}\u0000${group}`;
    const before = this._lagValues.get(key);
    const delta = messages - (before ?? 0);
    this._lagValues.set(key, messages);
    if (delta > 0) {
      this._lag.inc({ connection, group }, delta);
    } else if (delta < 0) {
      this._lag.dec({ connection, group }, -delta);
    } else if (before === undefined) {
      // The first read of 0 writes the sample too, so the series exists (nvl-t767).
      this._lag.inc({ connection, group }, 0);
    }
  }

  $testReset(): void {
    this._lag = undefined;
    this._lagValues.clear();
    this._published = undefined;
    this._consumed = undefined;
    this._duration = undefined;
    this._duplicate = undefined;
  }
}

/** The metrics of the brokers of the process. */
export const brokerMetrics: BrokerMetrics = new BrokerMetricsImpl();

// Back to the start in a test: testResets.$testRun() of @leyyo/core.
testResets.register('leyyo.broker.metrics', () => {
  brokerMetrics.$testReset();
});
