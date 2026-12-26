import { once } from 'node:events';
import { connect, createServer, type AddressInfo, type Socket } from 'node:net';
import { strict as assert } from 'node:assert';
import { afterEach, describe, test, vi } from 'vitest';
import { testTool } from '@leyyo/core/testing';
import { vitestKit } from '@leyyo/test/vitest';
import { pubsubs, PubsubTimeoutError } from '@leyyo/pubsub';
import { PubsubPostgres } from '@leyyo/pubsub-postgres';
import { sqls } from '@leyyo/sql';
import { server } from './server.ts';

const options = server ?? { host: '', port: 0, database: '', user: '' };

/** A proxy to the test server whose open connections can go silent while new ones pass. */
class HalfOpenProxy {
  private readonly _pairs: { readonly client: Socket; readonly upstream: Socket }[] = [];
  private readonly _server = createServer((client) => {
    const upstream = connect(options.port ?? 5432, options.host);
    const pair = { client, upstream };
    this._pairs.push(pair);
    client.on('error', () => undefined).on('close', () => upstream.destroy());
    upstream.on('error', () => undefined).on('close', () => client.destroy());
    client.pipe(upstream);
    upstream.pipe(client);
  });

  async listen(): Promise<number> {
    this._server.listen(0, '127.0.0.1');
    await once(this._server, 'listening');
    return (this._server.address() as AddressInfo).port;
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

afterEach(() => {
  pubsubs.$testReset();
  sqls.$testReset();
});

describe.skipIf(server === undefined)('postgres half-open connections', () => {
  vitestKit.useRealRun({
    package: '@leyyo/pubsub-postgres',
    target: 'PostgreSQL 16 (postgres:16-alpine)',
    kind: 'container',
  });

  test('[pubsub-t282] a publish or a ping that gets no answer drops its connection from the pool, so the next calls pass on new ones', async () => {
    const proxy = new HalfOpenProxy();
    const port = await proxy.listen();
    const pubsub = PubsubPostgres.create('half-open')
      .configure({ ...options, host: '127.0.0.1', port, pool: { max: 5 }, callTimeoutMs: 300 })
      .attach();
    try {
      await pubsub.connect();
      const publish = (): Promise<unknown> =>
        pubsub.publish('prices.price-changed', { data: 1 }).then(
          () => 'sent',
          (e: unknown) => e,
        );
      // The listener has one connection; the other four are idle in the pool now.
      await Promise.all(Array.from({ length: 4 }, publish));
      assert.equal(pubsub.native.totalCount, 5);
      proxy.silence();
      const results: unknown[] = [];
      for (let i = 0; i < 7; i++) {
        results.push(await publish());
      }
      assert.ok(results.slice(0, 4).every((r) => r === 'sent' || r instanceof PubsubTimeoutError));
      assert.deepEqual(results.slice(4), ['sent', 'sent', 'sent']);
      assert.equal(pubsub.native.waitingCount, 0);
      await pubsub.ping();
    } finally {
      await pubsub.close(500);
      proxy.close();
    }
  });

  test('[pubsub-t284] a listener whose server fell silent is noticed and taken again, and its messages arrive', async () => {
    const proxy = new HalfOpenProxy();
    const port = await proxy.listen();
    vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] });
    const pubsub = PubsubPostgres.create('half-open')
      .configure({ ...options, host: '127.0.0.1', port, pool: { max: 5 }, callTimeoutMs: 300 })
      .attach();
    try {
      const got: unknown[] = [];
      await pubsub.connect();
      await pubsub.subscribe<number>({
        channels: 'silent.listener-lost',
        handler: (m) => {
          got.push(m.data);
          return Promise.resolve();
        },
      });
      // A healthy listener answers and stays.
      vi.advanceTimersByTime(30_000);
      await testTool.settle(100);
      assert.equal(pubsub.isConnected, true);
      proxy.silence();
      vi.advanceTimersByTime(30_000);
      await testTool.settle(400);
      assert.equal(pubsub.isConnected, false);
      await testTool.settle(1000);
      assert.equal(pubsub.isConnected, true);
      await pubsub.publish('silent.listener-lost', { data: 1 });
      await testTool.settle(200);
      assert.deepEqual(got, [1]);
    } finally {
      vi.useRealTimers();
      await pubsub.close(500);
      proxy.close();
    }
  });
});

test('[pubsub-t283] an open to a server that accepts and stays silent is left after it was given up, and a later connect reaches the server again', async () => {
  const sockets: Socket[] = [];
  const silent = createServer((socket) => {
    sockets.push(socket);
    socket.on('error', () => undefined).resume();
  });
  silent.listen(0, '127.0.0.1');
  await once(silent, 'listening');
  const { port } = silent.address() as AddressInfo;
  const pubsub = PubsubPostgres.create('silent')
    .configure({ host: '127.0.0.1', port, database: 'app', user: 'user', callTimeoutMs: 50 })
    .attach();
  try {
    await assert.rejects(pubsub.connect(), PubsubTimeoutError);
    // The open may be given up before this process has seen its connection.
    await testTool.until(() => sockets.length === 1);
    await testTool.settle(60);
    await assert.rejects(pubsub.connect(), PubsubTimeoutError);
    await testTool.until(() => sockets.length === 2);
  } finally {
    await pubsub.close(100);
    for (const socket of sockets) {
      socket.destroy();
    }
    silent.close();
  }
});
