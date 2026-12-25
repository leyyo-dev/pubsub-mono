import { once } from 'node:events';
import { connect, createServer, type AddressInfo, type Socket } from 'node:net';
import { strict as assert } from 'node:assert';
import { afterEach, beforeEach, describe, test, vi } from 'vitest';
import { cache } from '@leyyo/cache';
import { testMatch, testTool } from '@leyyo/core/testing';
import { vitestKit } from '@leyyo/test/vitest';
import { pubsubs, PubsubUnavailableError } from '@leyyo/pubsub';
import { PubsubRedis } from '@leyyo/pubsub-redis';

const url = testTool.envOf('PUBSUB_REDIS')['url'];

/** A proxy to the test server whose open connections can go silent while new ones pass. */
class SilentProxy {
  private readonly _pairs: { readonly client: Socket; readonly upstream: Socket }[] = [];
  private readonly _server = createServer((client) => {
    const target = new URL(url ?? 'redis://localhost');
    const upstream = connect(Number(target.port || '6379'), target.hostname);
    this._pairs.push({ client, upstream });
    client.on('error', () => undefined).on('close', () => upstream.destroy());
    upstream.on('error', () => undefined).on('close', () => client.destroy());
    client.pipe(upstream);
    upstream.pipe(client);
  });

  /** The connection of the test server, through the proxy. */
  async listen(): Promise<string> {
    this._server.listen(0, '127.0.0.1');
    await once(this._server, 'listening');
    const through = new URL(url ?? 'redis://localhost');
    through.hostname = '127.0.0.1';
    through.port = String((this._server.address() as AddressInfo).port);
    return through.href;
  }

  /** The connections open now pass nothing any more, and stay open. */
  silence(): void {
    for (const { client, upstream } of this._pairs) {
      client.unpipe(upstream);
      upstream.unpipe(client);
      client.resume();
      upstream.resume();
    }
  }

  close(): void {
    this._server.close();
    for (const { client } of this._pairs) {
      client.destroy();
    }
  }
}

describe.skipIf(url === undefined)('redis connections that fall silent', () => {
  vitestKit.useRealRun({
    package: '@leyyo/pubsub-redis',
    target: 'Redis 8 (redis:8)',
    kind: 'container',
  });
  let proxy: SilentProxy;
  beforeEach(() => {
    proxy = new SilentProxy();
  });
  afterEach(() => {
    proxy.close();
    pubsubs.$testReset();
    cache.$testReset();
  });

  test('[pubsub-t286] a publish without an answer is PubsubUnavailableError after 5 s, not after callTimeoutMs, and the client is replaced', async () => {
    const pubsub = PubsubRedis.create('silent-publish')
      .configure({ url: await proxy.listen() })
      .attach();
    try {
      await pubsub.connect();
      const old = pubsub.native;
      proxy.silence();
      const startedAt = Date.now();
      const error = await testTool.rejectionOf(pubsub.publish('silent.sent', { data: 1 }));
      assert.ok(Date.now() - startedAt < 7000);
      assert.ok(error instanceof PubsubUnavailableError);
      testMatch.like(error.params, { op: 'publish', reason: 'no-answer' });
      await vi.waitFor(
        () => {
          assert.notEqual(pubsub.native, old);
        },
        { timeout: 5000 },
      );
      await pubsub.publish('silent.sent', { data: 2 });
    } finally {
      await pubsub.close(500);
    }
  }, 20_000);

  test('[pubsub-t287] a listener whose server fell silent reconnects and subscribes again by itself', async () => {
    const through = await proxy.listen();
    const pubsub = PubsubRedis.create('silent-listener')
      .configure({ url: through })
      .native({ client: { pingInterval: 200 } })
      .attach();
    const got: unknown[] = [];
    try {
      await pubsub.connect();
      await pubsub.subscribe<number>({
        channels: 'silent.heard',
        handler: (m) => {
          got.push(m.data);
          return Promise.resolve();
        },
      });
      // Idle, but answered: it stays.
      await testTool.settle(1000);
      assert.equal(pubsub.isConnected, true);
      proxy.silence();
      await vi.waitFor(
        async () => {
          await pubsub.publish('silent.heard', { data: 1 });
          assert.ok(got.length > 0);
        },
        { timeout: 18_000, interval: 200 },
      );
    } finally {
      await pubsub.close(500);
    }
  }, 30_000);

  test('[pubsub-t289] without options the listener pings every 10 s and gives its server 10 s more', async () => {
    const pubsub = PubsubRedis.create('listener-defaults')
      .configure({ url: await proxy.listen() })
      .attach();
    try {
      await pubsub.connect();
      const { subscriber } = (
        pubsub as unknown as {
          _connected: { subscriber: { options: { pingInterval: number; socket: object } } };
        }
      )._connected;
      assert.equal(subscriber.options.pingInterval, 10_000);
      testMatch.like(subscriber.options.socket, { socketTimeout: 20_000 });
    } finally {
      await pubsub.close(500);
    }
  });
});
