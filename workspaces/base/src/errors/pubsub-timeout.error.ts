import { ErrorDef, GatewayTimeoutError } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';
import { PUBSUB_INTERNAL_PARAMS } from './internal-params.ts';

/**
 * One call of the pub/sub server ran out of time: a command or a statement timed out. Retrying
 * later may help (504, `dsr.10.2`); the connection stays up.
 */
@ErrorDef(FQN, {
  message: 'Pub/sub {{connection}} did not finish the call in time ({{op}})',
  internalParams: PUBSUB_INTERNAL_PARAMS,
})
export class PubsubTimeoutError extends GatewayTimeoutError {}
