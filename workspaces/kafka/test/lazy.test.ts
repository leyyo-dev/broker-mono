import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { config, connections, testResets } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { BrokerHost, brokers, listeners } from '@leyyo/broker';
import { BROKER_KAFKA_CONFIG, BrokerKafka } from '@leyyo/broker-kafka';

/** Whether the library was loaded, and how many clients it made. */
const library = vi.hoisted(() => ({ isLoaded: false, clients: 0 }));

// A stand-in of the Confluent library that tells when it is loaded; no cluster is needed.
vi.mock('@confluentinc/kafka-javascript', () => {
  library.isLoaded = true;
  const client = () => ({
    connect: () => Promise.resolve(),
    disconnect: () => Promise.resolve(),
  });
  class Kafka {
    constructor() {
      library.clients += 1;
    }
    producer = client;
    admin = client;
  }
  return { default: { KafkaJS: { Kafka, logLevel: { NOTHING: 0 } } } };
});

afterEach(async () => {
  await listeners.stop();
  connections.$testReset();
  listeners.$testReset();
  brokers.$testReset();
  config.$testReset();
  await testResets.$testRun();
});

describe('a Kafka broker opened on its first use', () => {
  test('[broker-t324] the library loads only when the broker opens; BROKER_KAFKA_EAGER and _LISTENERS are read from its config', async () => {
    config.load({ sources: [testTool.source({ BROKER_KAFKA_BROKERS: 'localhost:39095' })] });
    const lazy = BrokerKafka.create().configure(BROKER_KAFKA_CONFIG).attach();
    const host = new BrokerHost();
    await host.connect();
    assert.equal(library.isLoaded, false);
    assert.equal(lazy.isConnected, false);
    await lazy.connect();
    assert.equal(library.isLoaded, true);
    assert.equal(library.clients, 1);
    await host.close();
    brokers.$testReset();
    connections.$testReset();
    config.$testReset();
    config.load({
      sources: [
        testTool.source({
          BROKER_KAFKA_BROKERS: 'localhost:39095',
          BROKER_KAFKA_EAGER: 'true',
          BROKER_KAFKA_LISTENERS: 'off',
        }),
      ],
    });
    const eager = BrokerKafka.create().configure(BROKER_KAFKA_CONFIG).attach();
    assert.equal(eager.$leyyo.isEager(), true);
    assert.equal(eager.$leyyo.isListening(), false);
    const again = new BrokerHost();
    await again.connect();
    assert.equal(eager.isConnected, true);
    assert.equal(library.clients, 2);
    await again.close();
  });
});
