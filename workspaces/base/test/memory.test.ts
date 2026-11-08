import { brokerSuite, BrokerMemory } from '@leyyo/broker/testing';

brokerSuite(2, async (prefix) => {
  const broker = BrokerMemory.create(prefix).configure({}).attach();
  await broker.connect();
  return { broker };
});
