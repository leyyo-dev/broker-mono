// The literals of the package get their FQNs here (the literal files hold only their
// lists): their texts are under these FQNs, and they are `literal` stereotypes.
import { defineLiteral } from '@leyyo/core';
import { ConsumeResultItems } from './consume-result.ts';
import { ConsumerStatusItems } from './consumer-status.ts';

defineLiteral(ConsumeResultItems, 'leyyo.broker.ConsumeResult');
defineLiteral(ConsumerStatusItems, 'leyyo.broker.ConsumerStatus');
