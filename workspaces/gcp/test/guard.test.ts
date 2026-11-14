import { guardSuite } from '@leyyo/test/vitest';

guardSuite(1, '@leyyo/broker-gcp', () => import('@leyyo/broker-gcp'));
