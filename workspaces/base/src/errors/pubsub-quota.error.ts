import { ErrorDef, TooManyRequestsError } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';
import { PUBSUB_INTERNAL_PARAMS } from './internal-params.ts';

/**
 * The pub/sub server throttled a call or a limit of it was reached: no memory left, too many
 * connections. Retrying later or slower may help (429, `dsr.10.2`); the connection stays up.
 */
@ErrorDef(FQN, {
  message: 'Pub/sub {{connection}} refused the call: a limit was reached ({{op}})',
  internalParams: PUBSUB_INTERNAL_PARAMS,
})
export class PubsubQuotaError extends TooManyRequestsError {}
