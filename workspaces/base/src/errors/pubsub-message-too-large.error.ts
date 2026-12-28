import { ContentTooLargeError, ErrorDef } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';
import { PUBSUB_INTERNAL_PARAMS } from './internal-params.ts';

/** A message is over the size the pub/sub system takes; sending it again does not help. */
@ErrorDef(FQN, {
  message:
    'Pub/sub {{connection}} refused a message of {{bytes}} bytes: the limit is {{limitBytes}} bytes',
  internalParams: PUBSUB_INTERNAL_PARAMS,
})
export class PubsubMessageTooLargeError extends ContentTooLargeError {}
