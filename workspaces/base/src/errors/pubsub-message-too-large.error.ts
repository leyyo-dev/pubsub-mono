import { ContentTooLargeError, ErrorDef } from '@leyyo/core';

/** A message is over the size the pub/sub system takes; sending it again does not help. */
@ErrorDef({
  message: 'A message of {{bytes}} bytes is over the limit of {{limitBytes}} bytes of {{pubsub}}',
  fqn: 'leyyo.pubsub.PubsubMessageTooLargeError',
})
export class PubsubMessageTooLargeError extends ContentTooLargeError {}
