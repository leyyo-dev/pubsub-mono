import { Config, Field } from '@leyyo/core';

/**
 * Settings of the NATS pub/sub connection (`PUBSUB_NATS_*`). The servers may also be given in
 * code through `.nats({ servers })`; a second connection reads its own section (`forkConfig`) and
 * passes it there.
 */
@Config('leyyo.pubsub.nats.NatsPubSubConfig', { prefix: 'PUBSUB_NATS' })
export class NatsPubSubConfig {
  /** `host:port` of the servers, separated by `;` (`PUBSUB_NATS_SERVERS`). */
  @Field('List<text> | undefined') servers: string[] | undefined;
}
