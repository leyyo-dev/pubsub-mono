import { describe } from 'vitest';
import { pubsubSuite } from '@leyyo/pubsub/testing';
import { PubsubNats } from '@leyyo/pubsub-nats';

// Runs against a real server when PUBSUB_NATS_SERVERS is set (e.g. `localhost:4222`); skipped
// otherwise. Subjects of a run carry a prefix of their own.
const servers = process.env['PUBSUB_NATS_SERVERS'];

describe.skipIf(servers === undefined)('[2] nats', () => {
  pubsubSuite(2, async (prefix) => {
    const pubsub = PubsubNats.create(prefix)
      .configure({ servers: (servers ?? '').split(';') })
      .attach();
    await pubsub.connect();
    return { pubsub };
  });
});
