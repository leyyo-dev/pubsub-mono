import { ErrorDef, ServiceUnavailableError } from '@leyyo/core';

/** The pub/sub server could not be reached or refused a call; retrying later may help. */
@ErrorDef({
  message: 'Pub/sub {{pubsub}} is unavailable ({{op}})',
  fqn: 'leyyo.pubsub.PubsubUnavailableError',
})
export class PubsubUnavailableError extends ServiceUnavailableError {}
