import { BaseError, ErrorDef } from '@leyyo/core';

/**
 * The pub/sub server refused the credentials or a grant the service needs (a channel or a command
 * it may not use): a problem of the setup (500), not of the connection, so it never marks the
 * connection down.
 */
@ErrorDef({
  message: 'Pub/sub {{pubsub}} refused the credentials or a grant ({{op}})',
  fqn: 'leyyo.pubsub.PubsubAuthenticationError',
})
export class PubsubAuthenticationError extends BaseError {}
