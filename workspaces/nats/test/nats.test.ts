import { describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { testTool } from '@leyyo/core/testing';
import { pubsubSuite } from '@leyyo/pubsub/testing/suite';
import { PubsubNats } from '@leyyo/pubsub-nats';

// Runs against a real server when PUBSUB_NATS_SERVERS is set (e.g. `127.0.0.1:44222`, ly-nats);
// skipped otherwise. Subjects of a run carry a prefix of their own.
const servers = testTool.envOf('PUBSUB_NATS')['servers'];

describe.skipIf(servers === undefined)('nats', () => {
  pubsubSuite(2, async (prefix) => {
    const pubsub = PubsubNats.create(prefix)
      .configure({ servers: (servers ?? '').split(';') })
      .attach();
    await pubsub.connect();
    return { pubsub };
  });

  describe('connection', () => {
    test('[pubsub-t96] the client reconnects without end; a connection that closed is opened again and its subscribers listen on it', async () => {
      const prefix = `r${String(process.pid)}x${String(Date.now())}`;
      const pubsub = PubsubNats.create(prefix)
        .configure({ servers: (servers ?? '').split(';'), channelPrefix: prefix })
        .attach();
      await pubsub.connect();
      const first = pubsub.native;
      assert.equal(
        (first as unknown as { options: { maxReconnectAttempts?: number } }).options
          .maxReconnectAttempts,
        -1,
      );
      const got: unknown[] = [];
      const sub = await pubsub.subscribe({
        channels: 'orders.order-placed',
        handler: (m) => {
          got.push(m.data);
          return Promise.resolve();
        },
      });
      try {
        // The connection closes for good, as when the server refuses its credentials.
        await first.close();
        assert.equal(pubsub.isConnected, false);
        await vi.waitFor(
          () => {
            assert.equal(pubsub.isConnected, true);
          },
          { timeout: 10_000, interval: 50 },
        );
        assert.notEqual(pubsub.native, first);
        await vi.waitFor(
          async () => {
            await pubsub.publish('orders.order-placed', { data: 1 });
            assert.ok(got.length > 0);
          },
          { timeout: 10_000, interval: 200 },
        );
      } finally {
        await sub.stop();
        await pubsub.close();
      }
    }, 30_000);
  });
});
