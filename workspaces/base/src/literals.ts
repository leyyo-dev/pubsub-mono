// The literals of the package get their FQNs here (the literal files hold only their
// lists): their texts are under these FQNs, and they are `literal` stereotypes.
import { defineLiteral } from '@leyyo/core';
import { DeliveryModeItems } from './delivery-mode.ts';
import { PubsubConnectionScopeItems } from './pubsub-connection-scope.ts';
import { SubscriberStatusItems } from './subscriber-status.ts';
import { FQN } from './leyyo/namespace.ts';

defineLiteral(DeliveryModeItems, FQN.of('DeliveryMode'));
defineLiteral(PubsubConnectionScopeItems, FQN.of('PubsubConnectionScope'));
defineLiteral(SubscriberStatusItems, FQN.of('SubscriberStatus'));
