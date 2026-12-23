import { afterAll, beforeAll, describe, test } from 'vitest';
import { Input } from '@leyyo/core';
import { Producer, producers, Publish, published } from '@leyyo/broker';
import { BrokerMemory } from '@leyyo/broker/testing';
import { MemoryHttpClientProvider } from '@leyyo/http/testing';
import { BrokerSchemaRegistry } from '@leyyo/broker-schema-registry';
import { RegistryMemory } from '../test/fixtures/registry-memory.ts';
import { BikeRented } from './fixtures/bike-rented.ts';

/** The publishes of one round. */
const COUNT = 5000;
const TOPIC = 'rentals.bike-rented';
const ROUNDS = { time: 0, iterations: 15, warmupIterations: 2 } as const;
const DATA: BikeRented = {
  rentalId: '0b6f2a4e-9d1c-4f6e-8a55-3d2f7c1e9b10',
  bikeId: 'bike-000412',
  riderId: 'rider-0098231',
  station: 'central-station-north',
  plan: 'day-pass',
  minutes: 42,
  priceCents: 1250,
  startedAt: '2026-12-23T09:15:00.000Z',
};

/** Drops what a round wrote, so a round does not measure a growing list. */
function forget(broker: BrokerMemory): void {
  broker.native.get(TOPIC)?.splice(0);
}

@Producer()
class RentalProducer {
  @Publish(TOPIC)
  @Input(BikeRented)
  rented(data: BikeRented): Promise<void> {
    return published(data);
  }
}

@Producer({ broker: 'unchecked' })
class UncheckedRentalProducer {
  @Publish(TOPIC)
  @Input(BikeRented)
  rented(data: BikeRented): Promise<void> {
    return published(data);
  }
}

@Producer({ broker: 'plain' })
class PlainRentalProducer {
  @Publish(TOPIC)
  @Input(BikeRented)
  rented(data: BikeRented): Promise<void> {
    return published(data);
  }
}

describe(`the checks of a published payload with a schema registry attached, ${String(COUNT)} publishes a round (memory broker, the id kept)`, () => {
  /** The registry checks payloads before they are sent (the default). */
  let main: BrokerMemory;
  /** The registry attached with `shouldValidateOutgoing: false`: it only adds the id. */
  let unchecked: BrokerMemory;
  /** No registry at all. */
  let plain: BrokerMemory;

  beforeAll(async () => {
    MemoryHttpClientProvider.create()
      .client({ timeoutMs: 1000 })
      .handle(new RegistryMemory().handler)
      .attach();
    main = BrokerMemory.create().configure({}).attach();
    unchecked = BrokerMemory.create('unchecked').configure({}).attach();
    plain = BrokerMemory.create('plain').configure({}).attach();
    await Promise.all([main.connect(), unchecked.connect(), plain.connect()]);
    const url = 'https://registry.test';
    const first = BrokerSchemaRegistry.create().configure({ url }).attach();
    const second = BrokerSchemaRegistry.create('unchecked')
      .configure({ url, shouldValidateOutgoing: false })
      .attach();
    await first.prepare(producers.events().filter((e) => e.broker === 'main'));
    await second.prepare(producers.events().filter((e) => e.broker === 'unchecked'));
  });

  afterAll(async () => {
    await Promise.all([main.close(), unchecked.close(), plain.close()]);
  });

  test('publish', async ({ bench }) => {
    const checked = new RentalProducer();
    const loose = new UncheckedRentalProducer();
    const bare = new PlainRentalProducer();
    await bench.compare(
      bench('@Publish, no registry (@Input only)', async () => {
        for (let index = 0; index < COUNT; index++) {
          await bare.rented(DATA);
        }
        forget(plain);
      }),
      bench('@Publish, registry without its outgoing check (@Input only)', async () => {
        for (let index = 0; index < COUNT; index++) {
          await loose.rented(DATA);
        }
        forget(unchecked);
      }),
      bench('@Publish, registry with its outgoing check', async () => {
        for (let index = 0; index < COUNT; index++) {
          await checked.rented(DATA);
        }
        forget(main);
      }),
      bench('broker.publish, registry with its outgoing check (no @Input)', async () => {
        for (let index = 0; index < COUNT; index++) {
          await main.publish(TOPIC, { data: DATA });
        }
        forget(main);
      }),
      ROUNDS,
    );
  });
});
