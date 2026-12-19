import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  asl,
  connections,
  DeveloperError,
  isolated,
  testResets,
  tracing,
  type IsolatedRunOptions,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { PubsubHost, pubsubs, subscribers, type PubsubMessage } from '@leyyo/pubsub';
import { PubsubMemory } from '@leyyo/pubsub/testing';
import type { ChatReport } from './fixtures/isolated/chat-report.ts';
import type { StockReport } from './fixtures/isolated/stock-report.ts';
import { FakeTracer } from './fixtures/fake-tracer.ts';

afterEach(async () => {
  await subscribers.stop();
  subscribers.$testReset();
  connections.$testReset();
  pubsubs.$testReset();
  await testResets.$testRun();
});

/** The worker loads the TypeScript sources, as the test process does. */
const OPTIONS: IsolatedRunOptions = {
  execArgv: ['--conditions=@leyyo/pubsub-mono', '--import', 'tsx'],
};
const report = isolated.entry<StockReport>(
  'pubsub-test.StockReport',
  new URL('./fixtures/isolated/stock-report.ts', import.meta.url),
);
const chat = isolated.entry<ChatReport>(
  'pubsub-test.ChatReport',
  new URL('./fixtures/isolated/chat-report.ts', import.meta.url),
);

/** What a promise rejects with; `undefined` when it resolves. */
const rejectionOf = (promise: Promise<unknown>): Promise<unknown> =>
  promise.then(
    () => undefined,
    (e: unknown) => e,
  );

describe('isolated workers', { timeout: 30_000 }, () => {
  /** A memory connection the workers publish through, and the messages it delivered. */
  async function served(): Promise<{ received: PubsubMessage[]; close: () => Promise<void> }> {
    const pubsub = PubsubMemory.create().configure({}).attach();
    await pubsub.connect();
    const host = new PubsubHost();
    await host.connect();
    const received: PubsubMessage[] = [];
    const subscription = await pubsub.subscribe({
      channels: 'stock.level-changed',
      handler: (message) => {
        received.push(message);
        return Promise.resolve();
      },
    });
    return {
      received,
      close: async () => {
        await subscription.stop();
        await host.close();
      },
    };
  }

  test('[pubsub-t231] the publishes a worker starts at once leave the main thread in the order it made them', async () => {
    const { received, close } = await served();
    await report.run('publishAtOnce', [20], OPTIONS);
    await testTool.until(() => received.length === 20);
    assert.deepEqual(
      received.map((m) => (m.data as { sku: string }).sku),
      Array.from({ length: 20 }, (_, index) => `s-${String(index)}`),
    );
    await close();
  });

  test('[pubsub-t232] the trace of the worker reaches the publish of the main thread (traceparent)', async () => {
    tracing.use(new FakeTracer());
    const { received, close } = await served();
    const traceId = '4bf92f3577b34da6a3ce929d0e0e4736';
    await report.run('publishTraced', [traceId], OPTIONS);
    await testTool.until(() => received.length === 1);
    assert.match(String(received[0]?.headers['traceparent']), new RegExp(`^00-${traceId}-`));
    await close();
  });

  test('[pubsub-t251] the deadline a worker gives its message, a Date, is written by the main thread as it was given', async () => {
    const { received, close } = await served();
    const at = Date.now() + 600_000;
    await report.run('publishWithDeadline', [at], OPTIONS);
    await testTool.until(() => received.length === 1);
    assert.equal(received[0]?.headers['Deadline'], new Date(at).toISOString());
    await close();
  });

  test('[pubsub-t184] a publish in an isolated worker goes out on the main thread connection with the call context; its error comes back', async () => {
    const pubsub = PubsubMemory.create().configure({}).attach();
    await pubsub.connect();
    const host = new PubsubHost();
    await host.connect();
    const received: PubsubMessage[] = [];
    const subscription = await pubsub.subscribe({
      channels: 'stock.level-changed',
      handler: (message) => {
        received.push(message);
        return Promise.resolve();
      },
    });
    const { workerId, callerId } = await asl.run('cron', async () => ({
      workerId: await report.run('publish', ['s-7'], OPTIONS),
      callerId: asl.correlationId,
    }));
    assert.equal(workerId, callerId);
    await testTool.until(() => received.length === 1);
    const [message] = received;
    assert.deepEqual(message?.data, { sku: 's-7' });
    assert.equal(message.headers['correlation-id'], callerId);

    const refused = await report.run('publishReserved', [], OPTIONS).then(
      () => undefined,
      (e: unknown) => e,
    );
    assert.ok(refused instanceof DeveloperError);
    assert.equal(refused.code, 'leyyo.pubsub.reserved-header');
    assert.match(refused.stack ?? '', /<isolated main thread> \(relay leyyo\.pubsub\.publish\)/);
    await subscription.stop();
    await host.close();
    assert.equal(isolated.relay.has('leyyo.pubsub.publish'), false);
  });

  test('[pubsub-t196] pubsubs.get(name).publish in a worker goes out on the main thread connection, with nothing attached in the worker', async () => {
    const pubsub = PubsubMemory.create('chat').configure({}).attach();
    const host = new PubsubHost();
    await host.connect();
    try {
      const received: PubsubMessage[] = [];
      const subscription = await pubsub.subscribe({
        channels: 'chat.message-sent',
        handler: (message) => {
          received.push(message);
          return Promise.resolve();
        },
      });
      const { attached, callerId } = await asl.run('cron', async () => ({
        attached: await chat.run('publish', ['hello'], OPTIONS),
        callerId: asl.correlationId,
      }));
      // The worker attached no connection: the pool answered a relaying one.
      assert.equal(attached, 0);
      await testTool.until(() => received.length === 1);
      assert.deepEqual(received[0]?.data, { text: 'hello' });
      assert.equal(received[0].headers['correlation-id'], callerId);
      await subscription.stop();
    } finally {
      await host.close();
    }
    assert.equal(isolated.relay.has('leyyo.pubsub.publish'), false);
  });

  test('[pubsub-t197] pubsubs.get(name).ping in a worker pings the main thread connection; a name it lacks comes back as its error', async () => {
    PubsubMemory.create('chat').configure({}).attach();
    const host = new PubsubHost();
    await host.connect();
    try {
      assert.equal(isolated.relay.has('leyyo.pubsub.ping'), true);
      assert.equal(await chat.run('ping', ['chat'], OPTIONS), 0);
      const missing = await rejectionOf(chat.run('ping', ['absent'], OPTIONS));
      assert.ok(missing instanceof DeveloperError);
      assert.equal(missing.code, 'leyyo.pubsub.not-found');
      assert.match(missing.stack ?? '', /<isolated main thread> \(relay leyyo\.pubsub\.ping\)/);
    } finally {
      await host.close();
    }
    assert.equal(isolated.relay.has('leyyo.pubsub.ping'), false);
  });

  test('[pubsub-t198] a subscribe in a worker is refused: a worker opens no connection and ends with its call', async () => {
    PubsubMemory.create('chat').configure({}).attach();
    const host = new PubsubHost();
    await host.connect();
    try {
      const refused = await rejectionOf(chat.run('subscribe', [], OPTIONS));
      assert.ok(refused instanceof DeveloperError);
      assert.equal(refused.code, 'leyyo.pubsub.subscribe-in-worker');
      testMatch.like(refused.params, { connection: 'chat', driver: 'relay', call: 'subscribe' });
    } finally {
      await host.close();
    }
  });
});
