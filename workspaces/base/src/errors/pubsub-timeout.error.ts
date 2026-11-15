import { ErrorDef, GatewayTimeoutError } from '@leyyo/core';

/**
 * One call of the pub/sub server ran out of time: a command or a statement timed out. Retrying
 * later may help (504, `dsr.10.2`); the connection stays up.
 */
@ErrorDef({
  message: 'Pub/sub {{pubsub}} did not finish the call in time ({{op}})',
  fqn: 'leyyo.pubsub.PubsubTimeoutError',
})
export class PubsubTimeoutError extends GatewayTimeoutError {}
