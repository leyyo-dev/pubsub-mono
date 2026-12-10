import { once } from 'node:events';
import { createServer, type Socket } from 'node:net';
import { strict as assert } from 'node:assert';
import { afterEach, onTestFinished, test, vi } from 'vitest';
import { CacheRedis, type RedisClient } from '@leyyo/cache-redis';
import { createClient } from '@leyyo/cache-redis/sdk';
import { PubsubUnavailableError, pubsubs } from '@leyyo/pubsub';
import { PubsubRedis } from '@leyyo/pubsub-redis';

afterEach(() => {
  vi.restoreAllMocks();
  pubsubs.$testReset();
});

test('[pubsub-t221] shutdown tears down the duplicate Redis client during opening', async () => {
  const request = Promise.withResolvers<Socket>();
  const sockets = new Set<Socket>();
  const server = createServer((socket) => {
    sockets.add(socket);
    socket.once('data', () => {
      request.resolve(socket);
    });
  });
  // The open under way, settled before the server goes.
  const opening: Promise<unknown>[] = [];
  // Registered before anything can fail: the server never outlives the test.
  onTestFinished(async () => {
    for (const socket of sockets) {
      socket.destroy();
    }
    await new Promise<void>((resolve) => {
      server.close(() => {
        resolve();
      });
    });
    await Promise.all(opening);
  });
  const listening = once(server, 'listening');
  server.listen(0, '127.0.0.1');
  await listening;
  const address = server.address();
  assert.ok(address !== null && typeof address !== 'string');
  const url = `redis://127.0.0.1:${String(address.port)}`;
  const subscriber = createClient({ url, socket: { reconnectStrategy: false } });
  // A named duplicate sends CLIENT SETNAME as part of opening, before it becomes ready.
  const named = subscriber.duplicate({ name: 'pubsub-audit' });
  const root = createClient({ url });
  vi.spyOn(root, 'duplicate').mockReturnValue(
    named as unknown as ReturnType<typeof root.duplicate>,
  );
  vi.spyOn(CacheRedis.prototype, 'connect').mockResolvedValue(undefined);
  vi.spyOn(CacheRedis.prototype, 'native', 'get').mockReturnValue(root as unknown as RedisClient);
  const closeRoot = vi.spyOn(CacheRedis.prototype, 'close').mockResolvedValue(undefined);
  const source = PubsubRedis.create().configure({ url, callTimeoutMs: 0 }).attach();
  const connecting = source.connect().catch((e: unknown) => e);
  opening.push(connecting);
  const socket = await request.promise;
  await source.close(80);
  await vi.waitFor(
    () => {
      assert.equal(socket.destroyed, true);
    },
    { timeout: 500 },
  );
  assert.ok((await connecting) instanceof PubsubUnavailableError);
  assert.equal(closeRoot.mock.calls.length, 1);
  assert.equal(source.isConnected, false);
});

test('[pubsub-t222] shutdown force-closes a Redis subscriber draining an unanswered command', async () => {
  const request = Promise.withResolvers<Socket>();
  const sockets = new Set<Socket>();
  let silent = false;
  const server = createServer((socket) => {
    sockets.add(socket);
    socket.once('close', () => {
      sockets.delete(socket);
    });
    let pending = '';
    socket.on('data', (data) => {
      if (silent) {
        request.resolve(socket);
        return;
      }
      pending += data.toString('utf8');
      const lines = pending.split('\r\n');
      pending = lines.pop() ?? '';
      for (const line of lines) {
        if (line.startsWith('*')) {
          socket.write('+OK\r\n');
        }
      }
    });
  });
  // Registered before anything can fail: the server never outlives the test.
  onTestFinished(async () => {
    for (const socket of sockets) {
      socket.destroy();
    }
    await new Promise<void>((resolve) => {
      server.close(() => {
        resolve();
      });
    });
  });
  const listening = once(server, 'listening');
  server.listen(0, '127.0.0.1');
  await listening;
  const address = server.address();
  assert.ok(address !== null && typeof address !== 'string');
  const url = `redis://127.0.0.1:${String(address.port)}`;
  const subscriber = createClient({
    url,
    name: 'pubsub-audit',
    socket: { reconnectStrategy: false },
  });
  const root = createClient({ url });
  vi.spyOn(root, 'duplicate').mockReturnValue(
    subscriber as unknown as ReturnType<typeof root.duplicate>,
  );
  vi.spyOn(CacheRedis.prototype, 'connect').mockResolvedValue(undefined);
  vi.spyOn(CacheRedis.prototype, 'native', 'get').mockReturnValue(root as unknown as RedisClient);
  const closeRoot = vi.spyOn(CacheRedis.prototype, 'close').mockResolvedValue(undefined);
  const source = PubsubRedis.create().configure({ url, callTimeoutMs: 0 }).attach();
  await source.connect();
  silent = true;
  const answered = subscriber.ping().catch((e: unknown) => e);
  const socket = await request.promise;
  await source.close(80);
  await vi.waitFor(
    () => {
      assert.equal(socket.destroyed, true);
    },
    { timeout: 500 },
  );
  assert.ok((await answered) instanceof Error);
  assert.equal(closeRoot.mock.calls.length, 1);
});

test('[pubsub-t230] a close past its budget force-closes the own root Redis client whose close stalls', async () => {
  const sockets = new Set<Socket>();
  const server = createServer((socket) => {
    sockets.add(socket);
    socket.once('close', () => {
      sockets.delete(socket);
    });
    let pending = '';
    socket.on('data', (data) => {
      pending += data.toString('utf8');
      const lines = pending.split('\r\n');
      pending = lines.pop() ?? '';
      for (const line of lines) {
        if (line.startsWith('*')) {
          socket.write('+OK\r\n');
        }
      }
    });
  });
  onTestFinished(async () => {
    for (const socket of sockets) {
      socket.destroy();
    }
    await new Promise<void>((resolve) => {
      server.close(() => {
        resolve();
      });
    });
  });
  const listening = once(server, 'listening');
  server.listen(0, '127.0.0.1');
  await listening;
  const address = server.address();
  assert.ok(address !== null && typeof address !== 'string');
  const url = `redis://127.0.0.1:${String(address.port)}`;
  const subscriber = createClient({ url, socket: { reconnectStrategy: false } });
  const root = createClient({ url });
  vi.spyOn(root, 'duplicate').mockReturnValue(
    subscriber as unknown as ReturnType<typeof root.duplicate>,
  );
  vi.spyOn(root, 'isOpen', 'get').mockReturnValue(true);
  const destroyRoot = vi.spyOn(root, 'destroy').mockReturnValue(undefined);
  vi.spyOn(CacheRedis.prototype, 'connect').mockResolvedValue(undefined);
  vi.spyOn(CacheRedis.prototype, 'native', 'get').mockReturnValue(root as unknown as RedisClient);
  vi.spyOn(CacheRedis.prototype, 'close').mockReturnValue(new Promise(() => undefined));
  const source = PubsubRedis.create().configure({ url, callTimeoutMs: 0 }).attach();
  await source.connect();
  await source.close(80);
  assert.equal(destroyRoot.mock.calls.length, 1);
  assert.equal(subscriber.isOpen, false);
});
