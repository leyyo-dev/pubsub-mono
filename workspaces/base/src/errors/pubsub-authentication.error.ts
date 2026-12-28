import { BaseError, ErrorDef } from '@leyyo/core';
import { FQN } from '../leyyo/namespace.ts';
import { PUBSUB_INTERNAL_PARAMS } from './internal-params.ts';

/**
 * The pub/sub server refused the credentials or a grant the service needs (a channel or a command
 * it may not use): a problem of the setup (500), not of the connection, so it never marks the
 * connection down.
 */
@ErrorDef(FQN, {
  message: 'Pub/sub {{connection}} refused the credentials or a grant ({{op}})',
  internalParams: PUBSUB_INTERNAL_PARAMS,
})
export class PubsubAuthenticationError extends BaseError {}
