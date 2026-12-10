import { once } from 'node:events';
import { createServer, type Socket } from 'node:net';
import { strict as assert } from 'node:assert';
import { afterEach, test, vi } from 'vitest';
import { PubsubUnavailableError, pubsubs } from '@leyyo/pubsub';
import { PubsubNats } from '@leyyo/pubsub-nats';

afterEach(() => {
  pubsubs.$testReset();
});

test('[pubsub-t225] a NATS client returned after shutdown is closed before recovery watches it', async () => {
  const started = Promise.withResolvers<undefined>();
  const gate = Promise.withResolvers<object>();
  const closed = vi.fn(() => new Promise<undefined>(() => undefined));
  const close = vi.fn(() => Promise.resolve());
  const source = PubsubNats.create()
    .configure({ servers: ['127.0.0.1:1'], callTimeoutMs: 0 })
    .attach();
  const driver = source as unknown as { _transport: unknown };
  driver._transport = {
    connect: () => {
      started.resolve(undefined);
      return gate.promise;
    },
  };
  const connecting = source.connect().catch((e: unknown) => e);
  try {
    await started.promise;
    await source.close(80);
    assert.ok((await connecting) instanceof PubsubUnavailableError);
    gate.resolve({ close, closed, isClosed: () => false });
    await vi.waitFor(() => {
      assert.equal(close.mock.calls.length, 1);
    });
    assert.equal(closed.mock.calls.length, 0);
    assert.equal(source.isConnected, false);
  } finally {
    gate.resolve({ close, closed, isClosed: () => false });
  }
});

test('[pubsub-t226] shutdown closes the NATS socket during an unanswered subscription flush', async () => {
  const request = Promise.withResolvers<Socket>();
  const sockets = new Set<Socket>();
  const server = createServer((socket) => {
    sockets.add(socket);
    socket.once('close', () => {
      sockets.delete(socket);
    });
    socket.write(
      'INFO {"server_id":"test","version":"2.10.0","proto":1,"headers":true,"max_payload":1048576}\r\n',
    );
    let pending = '';
    let subscribed = false;
    socket.on('data', (data) => {
      pending += data.toString('utf8');
      const lines = pending.split('\r\n');
      pending = lines.pop() ?? '';
      for (const line of lines) {
        if (line.startsWith('SUB ')) {
          subscribed = true;
          request.resolve(socket);
        }
        if (line === 'PING' && !subscribed) {
          socket.write('PONG\r\n');
        }
      }
    });
  });
  const listening = once(server, 'listening');
  server.listen(0, '127.0.0.1');
  await listening;
  const address = server.address();
  assert.ok(address !== null && typeof address !== 'string');
  const source = PubsubNats.create()
    .configure({ servers: [`127.0.0.1:${String(address.port)}`], callTimeoutMs: 0 })
    .attach();
  try {
    await source.connect();
    const subscribing = source
      .subscribe({
        channels: 'orders.created',
        handler: () => Promise.resolve(),
      })
      .catch((e: unknown) => e);
    const socket = await request.promise;
    await source.close(80);
    await vi.waitFor(
      () => {
        assert.equal(socket.destroyed, true);
      },
      { timeout: 500 },
    );
    assert.ok((await subscribing) instanceof PubsubUnavailableError);
    assert.equal(source.isConnected, false);
  } finally {
    for (const socket of sockets) {
      socket.destroy();
    }
    await new Promise<void>((resolve) => {
      server.close(() => {
        resolve();
      });
    });
  }
});
