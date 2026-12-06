import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { asl, logger, messaging, NoInput } from '@leyyo/core';
import { testMatch } from '@leyyo/core/testing';
import { OnChannel, pubsubs, Subscriber, subscribers, type WireMessage } from '@leyyo/pubsub';
import { PubsubMemory } from '@leyyo/pubsub/testing';

/** A connected memory pub/sub. */
async function open(channelPrefix?: string): Promise<PubsubMemory> {
  const pubsub = PubsubMemory.create()
    .configure(channelPrefix === undefined ? {} : { channelPrefix })
    .attach();
  await pubsub.connect();
  return pubsub;
}

/** A message as a platform hands it in, with a correlation id. */
function wire(data: unknown, headers: Record<string, string> = {}): WireMessage {
  return {
    value: JSON.stringify(data),
    headers: { 'content-type': 'application/json', 'correlation-id': 'push-1', ...headers },
  };
}

const pushed: {
  data: unknown;
  destination: string | undefined;
  correlationId: string | undefined;
}[] = [];

@Subscriber()
class PushedSubscriber {
  @OnChannel('caches.*')
  @NoInput()
  changed(): Promise<void> {
    pushed.push({
      data: undefined,
      destination: messaging.destination,
      correlationId: asl.correlationId,
    });
    return Promise.resolve();
  }
}

afterEach(async () => {
  await subscribers.stop();
  subscribers.$testReset();
  pubsubs.$testReset();
  logger.$testReset();
  pushed.length = 0;
});

describe('push delivery', () => {
  test('[pubsub-t216] Pub/Sub push does not invoke the handler before activation', async () => {
    const connection = await open();
    const activation = Promise.withResolvers<boolean>();
    let handled = 0;
    const subscription = await connection.subscribe({
      channels: 'orders.order-created',

      mode: 'push',
      activationOutcome: activation.promise,
      handler: () => {
        handled++;
        return Promise.resolve();
      },
    });
    const deliver = () => connection.deliver('orders.order-created', [wire(1)]);
    try {
      assert.deepEqual(await deliver(), ['dropped']);
      assert.equal(handled, 0);
      activation.resolve(true);
      await activation.promise;
      assert.deepEqual(await deliver(), ['ok']);
      assert.equal(handled, 1);
    } finally {
      activation.resolve(false);
      await subscription.stop();
    }
  });

  test('[pubsub-t159] a push subscriber never listens; deliver hands it the messages in their event context and answers per message', async () => {
    const pubsub = await open();
    const lines = logger.$testCapture();
    const got: { data: unknown; correlationId: string | undefined; kind: string | undefined }[] =
      [];
    await pubsub.subscribe<number>({
      channels: 'orders.order-created',
      mode: 'push',
      handler: (m) => {
        got.push({ data: m.data, correlationId: asl.correlationId, kind: asl.kind });
        return m.data === 2 ? Promise.reject(new Error('broken')) : Promise.resolve();
      },
    });
    const pulled: unknown[] = [];
    await pubsub.subscribe({
      channels: 'orders.order-created',
      handler: (m) => {
        pulled.push(m.data);
        return Promise.resolve();
      },
    });
    // A publish reaches the pulling subscriber only: the push subscriber listens on nothing.
    await pubsub.publish('orders.order-created', { data: 0 });
    await pubsub.drain();
    testMatch.same(pulled, [0]);
    assert.equal(got.length, 0);

    const results = await pubsub.deliver('orders.order-created', [wire(1), wire(2), wire(3)]);
    testMatch.same(results, ['ok', 'failed', 'ok']);
    testMatch.same(
      got.map((g) => g.data),
      [1, 2, 3],
    );
    assert.ok(got.every((g) => g.correlationId === 'push-1' && g.kind === 'event'));
    // The pulling subscriber never gets what deliver hands in.
    testMatch.same(pulled, [0]);
    const failed = lines.find((l) => l.message === 'a pub/sub message could not be handled');
    assert.equal(failed?.context?.correlationId, 'push-1');
    testMatch.same(await pubsub.deliver('orders.order-paid', [wire(4)]), ['unmatched']);
  });

  test('[pubsub-t160] deliver takes the channel with its prefix; another prefix is unmatched, a bad data-version invalid', async () => {
    const pubsub = await open('dev');
    const got: unknown[] = [];
    await pubsub.subscribe({
      channels: 'orders.*',
      mode: 'push',
      handler: (m) => {
        got.push(m.data);
        return Promise.resolve();
      },
    });
    testMatch.same(await pubsub.deliver('dev.orders.order-created', [wire(1)]), ['ok']);
    testMatch.same(await pubsub.deliver('prod.orders.order-created', [wire(2)]), ['unmatched']);
    testMatch.same(
      await pubsub.deliver('dev.orders.order-created', [
        wire(3, { 'data-version': 'x' }),
        { value: '{', headers: {} },
      ]),
      ['invalid', 'invalid'],
    );
    testMatch.same(got, [1]);
  });

  test('[pubsub-t161] subscribers.mount with mode push subscribes the @OnChannel methods for deliver', async () => {
    const pubsub = await open();
    await subscribers.mount({ subscribers: [PushedSubscriber], mode: 'push' });
    await pubsub.publish('caches.entry-changed', { data: 1 });
    await pubsub.drain();
    assert.equal(pushed.length, 0);
    testMatch.same(await pubsub.deliver('caches.entry-changed', [wire(2)]), ['ok']);
    testMatch.same(pushed, [
      { data: undefined, destination: 'caches.entry-changed', correlationId: 'push-1' },
    ]);
  });

  test('[pubsub-t207] a push subscriber never opens its connection, and deliver needs none', async () => {
    const pubsub = PubsubMemory.create().configure({ eager: false }).attach();
    const got: unknown[] = [];
    await pubsub.subscribe<number>({
      channels: 'orders.order-created',
      mode: 'push',
      handler: (m) => {
        got.push(m.data);
        return Promise.resolve();
      },
    });
    assert.equal(pubsub.isConnected, false);
    testMatch.same(await pubsub.deliver('orders.order-created', [wire(1)]), ['ok']);
    testMatch.same(got, [1]);
    assert.equal(pubsub.isConnected, false);
  });
});
