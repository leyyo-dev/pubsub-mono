// The literals of the package get their FQNs here (the literal files hold only their
// lists): their texts are under these FQNs, and they are `literal` stereotypes.
import { defineLiteral } from '@leyyo/core';
import { DeliveryModeItems } from './delivery-mode.ts';
import { PubsubConnectionScopeItems } from './pubsub-connection-scope.ts';
import { SubscriberStatusItems } from './subscriber-status.ts';

defineLiteral(DeliveryModeItems, 'leyyo.pubsub.DeliveryMode');
defineLiteral(PubsubConnectionScopeItems, 'leyyo.pubsub.PubsubConnectionScope');
defineLiteral(SubscriberStatusItems, 'leyyo.pubsub.SubscriberStatus');
