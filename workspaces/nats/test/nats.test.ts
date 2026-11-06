import { describe } from 'vitest';
import { pubSubSuite } from '@leyyo/pubsub/testing';
import { NatsPubSub } from '@leyyo/pubsub-nats';

// Runs against a real server when PUBSUB_NATS_SERVERS is set (e.g. `localhost:4222`); skipped
// otherwise. Subjects of a run carry a prefix of their own.
const servers = process.env['PUBSUB_NATS_SERVERS'];

describe.skipIf(servers === undefined)('[2] nats', () => {
  pubSubSuite(2, async (prefix) => {
    const pubsub = NatsPubSub.create(prefix)
      .nats({ servers: (servers ?? '').split(';') })
      .attach();
    await pubsub.connect();
    return { pubsub };
  });
});
