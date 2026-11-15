import { ErrorDef, ServiceUnavailableError } from '@leyyo/core';

/**
 * The pub/sub server could not be reached, the connection broke or it failed a call; retrying
 * later may help. The only class of the area that marks an optional connection down (503,
 * `dsr.10.1`).
 */
@ErrorDef({
  message: 'Pub/sub {{pubsub}} is unavailable ({{op}})',
  fqn: 'leyyo.pubsub.PubsubUnavailableError',
})
export class PubsubUnavailableError extends ServiceUnavailableError {}
