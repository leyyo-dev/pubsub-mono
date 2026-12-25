import { once } from 'node:events';
import { connect, createServer, type AddressInfo, type Socket } from 'node:net';
import { describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { testTool } from '@leyyo/core/testing';
import { PubsubUnavailableError } from '@leyyo/pubsub';
import { pubsubSuite } from '@leyyo/pubsub-testing';
import { PubsubNats } from '@leyyo/pubsub-nats';
import { vitestKit } from '@leyyo/test/vitest';

// Runs against a real server when PUBSUB_NATS_SERVERS is set (e.g. `127.0.0.1:44222`, ly-nats);
// skipped otherwise. Subjects of a run carry a prefix of their own.
const servers = testTool.envOf('PUBSUB_NATS')['servers'];

describe.skipIf(servers === undefined)('nats', () => {
  vitestKit.useRealRun({
    package: '@leyyo/pubsub-nats',
    target: 'NATS 2 (nats:2)',
    kind: 'container',
  });
  pubsubSuite(2, async (prefix) => {
    const pubsub = PubsubNats.create(prefix)
      .configure({ servers: (servers ?? '').split(';') })
      .attach();
    await pubsub.connect();
    return { pubsub };
  });

  test('[pubsub-t215] startup messages are discarded and subsequent messages are delivered after activation', async () => {
    const prefix = 'activate' + String(process.pid) + 'x' + String(Date.now());
    const pubsub = PubsubNats.create(prefix)
      .configure({ servers: (servers ?? '').split(';'), channelPrefix: prefix })
      .attach();
    await pubsub.connect();
    const outcome = Promise.withResolvers<boolean>();
    const seen: unknown[] = [];
    const subscribe = (channel: string, activationOutcome?: Promise<boolean>) =>
      pubsub.subscribe({
        channels: channel,
        ...(activationOutcome === undefined ? {} : { activationOutcome }),
        handler: (message) => {
          seen.push(message.data);
          return Promise.resolve();
        },
      });
    try {
      await subscribe('orders.gated', outcome.promise);
      await pubsub.publish('orders.gated', { data: 'before activation' });
      await pubsub.publish('orders.late', { data: 'before subscribe' });
      await pubsub.native.flush();
      assert.deepEqual(seen, []);
      outcome.resolve(true);
      await subscribe('orders.late');
      await pubsub.publish('orders.gated', { data: 'after activation' });
      await pubsub.publish('orders.late', { data: 'after subscribe' });
      await pubsub.native.flush();
      await vi.waitFor(() => {
        assert.deepEqual(seen, ['after activation', 'after subscribe']);
      });
    } finally {
      outcome.resolve(false);
      await pubsub.close();
    }
  });

  describe('connection', () => {
    test('[pubsub-t288] while the server is gone a publish fails with PubsubUnavailableError instead of being dropped; it works again once the server is back', async () => {
      const [host = '', port = '4222'] = (servers ?? '').split(';')[0]?.split(':') ?? [];
      const sockets = new Set<Socket>();
      const proxy = createServer((client) => {
        const upstream = connect(Number(port), host);
        for (const [from, to] of [
          [client, upstream],
          [upstream, client],
        ] as const) {
          sockets.add(from);
          from.on('error', () => undefined).on('close', () => to.destroy());
          from.pipe(to);
        }
      });
      proxy.listen(0, '127.0.0.1');
      await once(proxy, 'listening');
      const address = proxy.address() as AddressInfo;
      const pubsub = PubsubNats.create('gone')
        .configure({ servers: [`127.0.0.1:${String(address.port)}`] })
        .native({ reconnectTimeWait: 100 })
        .attach();
      const got: unknown[] = [];
      try {
        await pubsub.connect();
        const original = pubsub.native;
        await pubsub.subscribe<number>({
          channels: 'orders.gone',
          handler: (m) => {
            got.push(m.data);
            return Promise.resolve();
          },
        });
        proxy.close();
        sockets.forEach((s) => s.destroy());
        await vi.waitFor(() => {
          assert.equal(pubsub.isConnected, false);
        });
        await assert.rejects(pubsub.publish('orders.gone', { data: 1 }), PubsubUnavailableError);
        await assert.rejects(pubsub.ping(), PubsubUnavailableError);
        assert.equal(pubsub.subscribers()[0]?.status === 'running', false);
        proxy.listen(address.port, '127.0.0.1');
        await vi.waitFor(
          () => {
            assert.equal(pubsub.isConnected, true);
          },
          { timeout: 5000 },
        );
        // The same connection, with its subscriptions.
        assert.equal(pubsub.native, original);
        await pubsub.publish('orders.gone', { data: 2 });
        await vi.waitFor(() => {
          assert.deepEqual(got, [2]);
        });
      } finally {
        await pubsub.close();
        proxy.close();
        sockets.forEach((s) => s.destroy());
      }
    }, 15_000);

    test('[pubsub-t213] retries after a replacement socket opens but restoring subscriptions fails', async () => {
      const prefix = 'restore' + String(process.pid) + 'x' + String(Date.now());
      const pubsub = PubsubNats.create(prefix)
        .configure({ servers: (servers ?? '').split(';'), channelPrefix: prefix })
        .attach();
      await pubsub.connect();
      const original = pubsub.native;
      const seen = new Set<string>();
      const subscriptions = await Promise.all(
        ['orders.first', 'orders.second'].map((channel) =>
          pubsub.subscribe({
            channels: channel,
            handler: () => {
              seen.add(channel);
              return Promise.resolve();
            },
          }),
        ),
      );
      const driver = pubsub as unknown as { open(): Promise<void> };
      const open = driver.open.bind(driver);
      let rejectedSocket: typeof original | undefined;
      const opening = vi.spyOn(driver, 'open').mockImplementation(async () => {
        await open();
        if (rejectedSocket === undefined) {
          rejectedSocket = pubsub.native;
          vi.spyOn(rejectedSocket, 'flush').mockRejectedValueOnce(
            new Error('restore flush failed'),
          );
        }
      });
      try {
        await original.close();
        await vi.waitFor(
          () => {
            assert.ok(rejectedSocket?.isClosed());
            assert.ok(pubsub.isConnected);
            assert.notEqual(pubsub.native, rejectedSocket);
          },
          { timeout: 6_000 },
        );
        await vi.waitFor(
          async () => {
            await pubsub.publish('orders.first', { data: 1 });
            await pubsub.publish('orders.second', { data: 2 });
            assert.equal(seen.size, 2);
          },
          { timeout: 3_000 },
        );
      } finally {
        opening.mockRestore();
        await Promise.all(subscriptions.map((sub) => sub.stop()));
        await pubsub.close();
      }
    }, 15_000);

    test('[pubsub-t214] ping stays unavailable until a replacement socket restores its listeners', async () => {
      const prefix = 'health' + String(process.pid) + 'x' + String(Date.now());
      const pubsub = PubsubNats.create(prefix)
        .configure({ servers: (servers ?? '').split(';') })
        .attach();
      await pubsub.connect();
      const original = pubsub.native;
      const restoring = Promise.withResolvers<undefined>();
      const release = Promise.withResolvers<undefined>();
      const driver = pubsub as unknown as { open(): Promise<void> };
      const open = driver.open.bind(driver);
      const opening = vi.spyOn(driver, 'open').mockImplementationOnce(async () => {
        await open();
        const socket = pubsub.native;
        const flush = socket.flush.bind(socket);
        vi.spyOn(socket, 'flush').mockImplementationOnce(async () => {
          restoring.resolve(undefined);
          await release.promise;
          await flush();
        });
      });
      const sub = await pubsub.subscribe({
        channels: 'orders.health',
        handler: () => Promise.resolve(),
      });
      try {
        await original.close();
        await restoring.promise;
        assert.ok(pubsub.isConnected);
        await assert.rejects(pubsub.ping(), PubsubUnavailableError);
        release.resolve(undefined);
        await vi.waitFor(() => pubsub.ping());
      } finally {
        release.resolve(undefined);
        opening.mockRestore();
        await sub.stop();
        await pubsub.close();
      }
    }, 10_000);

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

    test('[pubsub-t233] a connection opened by another path while the loop retries still gets its subscribers (pubsub-2)', async () => {
      const prefix = `o${String(process.pid)}x${String(Date.now())}`;
      const pubsub = PubsubNats.create(prefix)
        .configure({ servers: (servers ?? '').split(';'), channelPrefix: prefix })
        .attach();
      await pubsub.connect();
      const first = pubsub.native;
      const driver = pubsub as unknown as { open(): Promise<void> };
      const open = driver.open.bind(driver);
      // The loop's open fails, but the connection is open by then: as when the probe of the core
      // opened it in the meantime.
      const opening = vi.spyOn(driver, 'open').mockImplementationOnce(async () => {
        await open();
        throw new Error('opened by another path');
      });
      const got: unknown[] = [];
      const sub = await pubsub.subscribe({
        channels: 'orders.order-placed',
        handler: (m) => {
          got.push(m.data);
          return Promise.resolve();
        },
      });
      try {
        await first.close();
        await vi.waitFor(
          async () => {
            await pubsub.publish('orders.order-placed', { data: 1 });
            assert.ok(got.length > 0);
          },
          { timeout: 10_000, interval: 200 },
        );
        assert.equal(opening.mock.calls.length > 1, true);
      } finally {
        opening.mockRestore();
        await sub.stop();
        await pubsub.close();
      }
    }, 30_000);
  });
});
