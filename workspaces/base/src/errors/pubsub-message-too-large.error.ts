import { ContentTooLargeError, ErrorDef } from '@leyyo/core';
import { FQN } from '../namespace.ts';

/** A message is over the size the pub/sub system takes; sending it again does not help. */
@ErrorDef(FQN, {
  message:
    'A message of {{bytes}} bytes is over the limit of {{limitBytes}} bytes of {{connection}}',
})
export class PubsubMessageTooLargeError extends ContentTooLargeError {}
