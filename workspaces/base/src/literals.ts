// The literals of the package get their FQNs here (the literal files hold only their
// lists): their texts are under these FQNs, and they are `literal` stereotypes.
import { defineLiteral } from '@leyyo/core';
import { BrokerConnectionScopeItems } from './broker-connection-scope.ts';
import { ConsumeResultItems } from './consume-result.ts';
import { ConsumerStatusItems } from './consumer-status.ts';
import { CloudEventsModeItems } from './cloud-events-mode.ts';
import { DeliveryModeItems } from './delivery-mode.ts';
import { RetryModeItems } from './retry-mode.ts';

defineLiteral(BrokerConnectionScopeItems, 'leyyo.broker.BrokerConnectionScope');
defineLiteral(ConsumeResultItems, 'leyyo.broker.ConsumeResult');
defineLiteral(ConsumerStatusItems, 'leyyo.broker.ConsumerStatus');
defineLiteral(CloudEventsModeItems, 'leyyo.broker.CloudEventsMode');
defineLiteral(DeliveryModeItems, 'leyyo.broker.DeliveryMode');
defineLiteral(RetryModeItems, 'leyyo.broker.RetryMode');
