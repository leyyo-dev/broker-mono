import { guardSuite } from '@leyyo/test/vitest';

guardSuite(1, '@leyyo/broker-rabbitmq', () => import('@leyyo/broker-rabbitmq'));
