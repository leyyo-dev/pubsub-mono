import { describe, expect, it, vi } from 'vitest';
import { testTool } from '@leyyo/core/testing';
import { pubsubSuite } from '@leyyo/pubsub/testing';
import { PubsubNats } from '@leyyo/pubsub-nats';

// Runs against a real server when PUBSUB_NATS_SERVERS is set (e.g. `localhost:4222`); skipped
// otherwise. Subjects of a run carry a prefix of their own.
const servers = testTool.envOf('PUBSUB_NATS')['servers'];

describe.skipIf(servers === undefined)('[2] nats', () => {
  pubsubSuite(2, async (prefix) => {
    const pubsub = PubsubNats.create(prefix)
      .configure({ servers: (servers ?? '').split(';') })
      .attach();
    await pubsub.connect();
    return { pubsub };
  });

  describe('[2.4] connection', () => {
    it('[2.4.1] the client reconnects without end; a connection that closed is opened again and its subscribers listen on it', async () => {
      const prefix = `r${String(process.pid)}x${String(Date.now())}`;
      const pubsub = PubsubNats.create(prefix)
        .configure({ servers: (servers ?? '').split(';'), channelPrefix: prefix })
        .attach();
      await pubsub.connect();
      const first = pubsub.native;
      expect(
        (first as unknown as { options: { maxReconnectAttempts?: number } }).options
          .maxReconnectAttempts,
      ).toBe(-1);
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
        expect(pubsub.isConnected).toBe(false);
        await vi.waitFor(
          () => {
            expect(pubsub.isConnected).toBe(true);
          },
          { timeout: 10_000, interval: 50 },
        );
        expect(pubsub.native).not.toBe(first);
        await vi.waitFor(
          async () => {
            await pubsub.publish('orders.order-placed', { data: 1 });
            expect(got.length).toBeGreaterThan(0);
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
