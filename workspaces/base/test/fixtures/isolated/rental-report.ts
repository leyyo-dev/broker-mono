import { asl, Fqn, Isolated } from '@leyyo/core';
import { Producer, Publish, published, type ProduceOptions } from '@leyyo/broker';

/** A producer the isolated class publishes with. */
@Producer()
@Fqn('broker-test.RentalProducer')
export class RentalProducer {
  @Publish('rentals.bike-rented')
  rented(data: { bikeId: string }, options?: ProduceOptions): Promise<void> {
    return published(data, options);
  }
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
}
