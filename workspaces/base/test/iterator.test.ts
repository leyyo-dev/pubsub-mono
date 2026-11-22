import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { asl, config, DeveloperError, logger, testResets, type MetricLabels } from '@leyyo/core';
import { testMatch, testTool, type RecordingInfra } from '@leyyo/core/testing';
import { pubsubMetrics, pubsubs, type PubsubMessage } from '@leyyo/pubsub';
import { PubsubMemory } from '@leyyo/pubsub/testing';

afterEach(async () => {
  pubsubMetrics.$testReset();
  pubsubs.$testReset();
  logger.$testReset();
  config.$testReset();
  await testResets.$testRun();
});

/** A connected memory pub/sub. */
async function open(maxPending?: number): Promise<PubsubMemory> {
  const pubsub = PubsubMemory.create()
    .configure(maxPending === undefined ? {} : { maxPending })
    .attach();
  await pubsub.connect();
  return pubsub;
}

/** How many listeners the memory connection has: a stopped subscription leaves none. */
function listenersOf(pubsub: PubsubMemory): number {
  return (Reflect.get(pubsub, '_listeners') as Set<unknown>).size;
}

/** The sum of what `name` counted under exactly `labels`. */
function counted(infra: RecordingInfra, name: string, labels: MetricLabels): number {
  return (infra.metrics.get(name)?.calls ?? [])
    .filter(
      (c) =>
        Object.keys(c.labels).length === Object.keys(labels).length &&
        Object.entries(labels).every(([k, v]) => c.labels[k] === v),
    )
    .reduce((total, c) => total + c.value, 0);
}

describe('iterate', () => {
  test('[pubsub-t81] yields the messages in order and ends quietly when the signal aborts', async () => {
    const pubsub = await open();
    const controller = new AbortController();
    const events = await pubsub.iterate<number>(['orders.order-created', 'orders.order-paid'], {
      signal: controller.signal,
    });
    testMatch.same(events.channels, ['orders.order-created', 'orders.order-paid']);
    await pubsub.publish('orders.order-created', { data: 1 });
    await pubsub.publish('orders.order-paid', { data: 2, dataVersion: 3 });
    const got: PubsubMessage<number>[] = [];
    for await (const message of events) {
      got.push(message);
      if (got.length === 2) {
        controller.abort();
      }
    }
    testMatch.like(got, [
      { channel: 'orders.order-created', data: 1, dataVersion: 1 },
      { channel: 'orders.order-paid', data: 2, dataVersion: 3 },
    ]);
    await testTool.until(() => listenersOf(pubsub) === 0, { timeoutMs: 1000, intervalMs: 5 });
    await pubsub.close();
  });

  test('[pubsub-t82] leaving the loop stops the subscription; a waiting loop ends on abort', async () => {
    const pubsub = await open();
    const events = await pubsub.iterate<number>('orders.order-created');
    await pubsub.publish('orders.order-created', { data: 1 });
    for await (const message of events) {
      assert.equal(message.data, 1);
      break;
    }
    assert.equal(listenersOf(pubsub), 0);
    testMatch.same(await events.next(), { value: undefined, done: true });

    const controller = new AbortController();
    const waiting = await pubsub.iterate('orders.order-created', { signal: controller.signal });
    const next = waiting.next();
    controller.abort();
    testMatch.same(await next, { value: undefined, done: true });
    await testTool.until(() => listenersOf(pubsub) === 0, { timeoutMs: 1000, intervalMs: 5 });
    await pubsub.close();
  });

  test('[pubsub-t83] holds at most maxHeld messages; newer ones are dropped, counted and logged once', async () => {
    config.load({ sources: [testTool.source()] });
    const infra = testTool.infra();
    const pubsub = await open(3);
    const lines = logger.$testCapture();
    const events = await pubsub.iterate<number>('orders.*', { maxHeld: 2 });
    for (const n of [1, 2, 3, 4, 5]) {
      await pubsub.publish('orders.order-created', { data: n });
    }
    await pubsub.drain();
    const first = await events.next();
    const second = await events.next();
    testMatch.same([first.value?.data, second.value?.data], [1, 2]);
    assert.equal(
      lines.filter((l) => l.message === 'an iterator holds too many messages; new ones are dropped')
        .length,
      1,
    );
    const labels = { connection: 'main', channel: 'orders.*' };
    const total = 'pubsub_messages_received_total';
    assert.equal(counted(infra, total, { ...labels, result: 'ok' }), 2);
    assert.equal(counted(infra, total, { ...labels, result: 'dropped' }), 3);
    // Held when the iteration ends: dropped too.
    await pubsub.publish('orders.order-created', { data: 6 });
    await pubsub.drain();
    await events.stop();
    assert.equal(counted(infra, total, { ...labels, result: 'dropped' }), 4);
    await pubsub.close();
  });

  test('[pubsub-t84] the close of the connection ends the iteration', async () => {
    const pubsub = await open();
    const events = await pubsub.iterate('orders.order-created');
    const next = events.next();
    await pubsub.close();
    testMatch.same(await next, { value: undefined, done: true });
  });

  test('[pubsub-t85] await using stops it; message.signal aborts when the iteration ends', async () => {
    const pubsub = await open();
    let signal: AbortSignal | undefined;
    {
      await using events = await pubsub.iterate('orders.order-created');
      await pubsub.publish('orders.order-created', { data: 1 });
      const first = await events.next();
      assert.ok(first.done === false);
      signal = first.value.signal;
      assert.equal(signal.aborted, false);
    }
    assert.equal(signal.aborted, true);
    assert.equal(listenersOf(pubsub), 0);
    await pubsub.close();
  });

  test('[pubsub-t86] an aborted signal ends at once; maxHeld out of its limits is refused', async () => {
    const pubsub = await open();
    const events = await pubsub.iterate('orders.order-created', { signal: AbortSignal.abort() });
    testMatch.same(await events.next(), { value: undefined, done: true });
    assert.equal(listenersOf(pubsub), 0);
    for (const maxHeld of [0, 100_001, 1.5]) {
      await assert.rejects(pubsub.iterate('orders.order-created', { maxHeld }), DeveloperError);
    }
    await assert.rejects(pubsub.iterate([]), DeveloperError);
    await pubsub.close();
  });

  test('[pubsub-t87] the loop runs in the caller context; the correlation id is in the headers', async () => {
    const pubsub = await open();
    const events = await pubsub.iterate('orders.order-created');
    await asl.run('test', () => pubsub.publish('orders.order-created', { data: 1 }), {
      correlationId: 'corr-1',
    });
    await asl.run(
      'test',
      async () => {
        const first = await events.next();
        assert.equal(first.value?.headers['correlation-id'], 'corr-1');
        assert.equal(asl.correlationId, 'mine');
      },
      { correlationId: 'mine' },
    );
    await events.stop();
    await pubsub.close();
  });
});
