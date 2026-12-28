// The literals of the package get their FQNs here (the literal files hold only their
// lists): their texts are under these FQNs, and they are `literal` stereotypes.
import { defineLiteral } from '@leyyo/core';
import { BrokerConnectionScopeItems } from './broker-connection-scope.ts';
import { ConsumeResultItems } from './consume-result.ts';
import { ConsumerStatusItems } from './consumer-status.ts';
import { CloudEventsModeItems } from './cloud-events-mode.ts';
import { DeliveryModeItems } from './delivery-mode.ts';
import { RetryModeItems } from './retry-mode.ts';
import { FQN } from './leyyo/namespace.ts';

defineLiteral(BrokerConnectionScopeItems, FQN.of('BrokerConnectionScope'));
defineLiteral(ConsumeResultItems, FQN.of('ConsumeResult'));
defineLiteral(ConsumerStatusItems, FQN.of('ConsumerStatus'));
defineLiteral(CloudEventsModeItems, FQN.of('CloudEventsMode'));
defineLiteral(DeliveryModeItems, FQN.of('DeliveryMode'));
defineLiteral(RetryModeItems, FQN.of('RetryMode'));
