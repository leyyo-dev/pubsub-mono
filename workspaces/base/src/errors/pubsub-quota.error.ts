import { ErrorDef, TooManyRequestsError } from '@leyyo/core';

/**
 * The pub/sub server throttled a call or a limit of it was reached: no memory left, too many
 * connections. Retrying later or slower may help (429, `dsr.10.2`); the connection stays up.
 */
@ErrorDef({
  message: 'Pub/sub {{pubsub}} refused the call: a limit was reached ({{op}})',
  fqn: 'leyyo.pubsub.PubsubQuotaError',
})
export class PubsubQuotaError extends TooManyRequestsError {}
