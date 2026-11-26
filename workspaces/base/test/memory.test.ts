import { BrokerMemory } from '@leyyo/broker/testing';
import { brokerSuite } from '@leyyo/broker/testing/suite';

brokerSuite(2, async (prefix) => {
  const broker = BrokerMemory.create(prefix).configure({}).attach();
  await broker.connect();
  return { broker };
});
