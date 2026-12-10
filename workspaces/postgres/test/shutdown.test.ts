import { EventEmitter, once } from 'node:events';
import { createServer, type Socket } from 'node:net';
import { strict as assert } from 'node:assert';
import { afterEach, test, vi } from 'vitest';
import { PubsubUnavailableError, pubsubs } from '@leyyo/pubsub';
import { PubsubPostgres } from '@leyyo/pubsub-postgres';
import { sqls } from '@leyyo/sql';
import { SqlPostgres } from '@leyyo/sql-postgres';
import { pg } from '@leyyo/sql-postgres/sdk';

afterEach(() => {
  vi.restoreAllMocks();
  pubsubs.$testReset();
  sqls.$testReset();
});

test('[pubsub-t223] shutdown destroys a checked-out PostgreSQL client blocked replaying LISTEN', async () => {
  const request = Promise.withResolvers<Socket>();
  const sockets = new Set<Socket>();
  const server = createServer((socket) => {
    sockets.add(socket);
    socket.once('close', () => {
      sockets.delete(socket);
    });
    socket.once('data', () => {
      socket.on('data', (data) => {
        if (data.includes('LISTEN')) {
          request.resolve(socket);
        }
      });
      // AuthenticationOk and ReadyForQuery. Leave the next LISTEN unanswered.
      socket.write(Buffer.from('5200000008000000005a0000000549', 'hex'));
    });
  });
  const listening = once(server, 'listening');
  server.listen(0, '127.0.0.1');
  await listening;
  const address = server.address();
  assert.ok(address !== null && typeof address !== 'string');
  const options = { host: '127.0.0.1', port: address.port, database: 'app', user: 'user' };
  const pool = new pg.Pool(options);
  vi.spyOn(SqlPostgres.prototype, 'connect').mockResolvedValue(undefined);
  vi.spyOn(SqlPostgres.prototype, 'native', 'get').mockReturnValue(pool);
  const closePool = vi.spyOn(SqlPostgres.prototype, 'close').mockResolvedValue(undefined);
  const source = PubsubPostgres.create()
    .configure({ ...options, callTimeoutMs: 0 })
    .attach();
  const channels = (source as unknown as { _channels: Map<string, Set<unknown>> })._channels;
  channels.set('events', new Set());
  const connecting = source.connect().catch((e: unknown) => e);
  try {
    const socket = await request.promise;
    await source.close(80);
    await vi.waitFor(
      () => {
        assert.equal(socket.destroyed, true);
      },
      { timeout: 500 },
    );
    assert.ok((await connecting) instanceof PubsubUnavailableError);
    assert.equal(closePool.mock.calls.length, 1);
    assert.equal(pool.totalCount, 0);
    assert.equal(source.isConnected, false);
  } finally {
    for (const socket of sockets) {
      socket.destroy();
    }
    await pool.end();
    await new Promise<void>((resolve) => {
      server.close(() => {
        resolve();
      });
    });
  }
});

test('[pubsub-t224] a checkout returning after shutdown is destroyed without closing the shared pool', async () => {
  const options = { host: '127.0.0.1', port: 1, database: 'app', user: 'user' };
  const shared = SqlPostgres.create('shared').configure(options).attach();
  const pool = new pg.Pool(options);
  vi.spyOn(shared, 'connect').mockResolvedValue(undefined);
  vi.spyOn(shared, 'native', 'get').mockReturnValue(pool);
  const closePool = vi.spyOn(shared, 'close').mockResolvedValue(undefined);
  const release = vi.fn();
  const client = Object.assign(new EventEmitter(), { release });
  const requested = Promise.withResolvers<undefined>();
  const gate = Promise.withResolvers<typeof client>();
  vi.spyOn(pool, 'connect').mockImplementation((() => {
    requested.resolve(undefined);
    return gate.promise;
  }) as never);
  const source = PubsubPostgres.create()
    .configure({ ...options, callTimeoutMs: 0 })
    .attach();
  const connecting = source.connect().catch((e: unknown) => e);
  try {
    await requested.promise;
    await source.close(80);
    assert.ok((await connecting) instanceof PubsubUnavailableError);
    assert.equal(closePool.mock.calls.length, 0);
    gate.resolve(client);
    await vi.waitFor(() => {
      assert.deepEqual(release.mock.calls, [[true]]);
    });
    assert.equal(source.isConnected, false);
  } finally {
    gate.resolve(client);
  }
});

test('[pubsub-t229] a close aborts the listener work with PubsubUnavailableError, never a bare abort', async () => {
  const options = { host: '127.0.0.1', port: 1, database: 'app', user: 'user' };
  const shared = SqlPostgres.create('shared').configure(options).attach();
  const pool = new pg.Pool(options);
  vi.spyOn(shared, 'connect').mockResolvedValue(undefined);
  vi.spyOn(shared, 'native', 'get').mockReturnValue(pool);
  vi.spyOn(shared, 'close').mockResolvedValue(undefined);
  const requested = Promise.withResolvers<undefined>();
  const gate = Promise.withResolvers<never>();
  vi.spyOn(pool, 'connect').mockImplementation((() => {
    requested.resolve(undefined);
    return gate.promise;
  }) as never);
  const source = PubsubPostgres.create()
    .configure({ ...options, callTimeoutMs: 0 })
    .attach();
  const connecting = source.connect().catch((e: unknown) => e);
  const lifetime = (source as unknown as { _listenerAbort: AbortController })._listenerAbort.signal;
  await requested.promise;
  await source.close(80);
  assert.ok((await connecting) instanceof PubsubUnavailableError);
  assert.ok(lifetime.reason instanceof PubsubUnavailableError);
});
