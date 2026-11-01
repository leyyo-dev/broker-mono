import { brokerSuite, MemoryBroker } from '@leyyo/broker/testing';

brokerSuite(2, async (prefix) => {
  const broker = MemoryBroker.create(prefix).attach();
  await broker.connect();
  return { broker };
});
