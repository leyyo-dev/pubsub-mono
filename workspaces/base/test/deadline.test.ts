import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  asl,
  callDeadline,
  config,
  DeveloperError,
  logger,
  testResets,
  type MetricLabels,
} from '@leyyo/core';
import { testMatch, testTool, type RecordingInfra } from '@leyyo/core/testing';
import { pubsubMetrics, pubsubs, RESERVED_HEADERS, type WireMessage } from '@leyyo/pubsub';
import { PubsubMemory } from '@leyyo/pubsub/testing';

afterEach(async () => {
  pubsubMetrics.$testReset();
  pubsubs.$testReset();
  logger.$testReset();
  config.$testReset();
  await testResets.$testRun();
});

/** A connected memory pub/sub named `main`. */
async function open(): Promise<PubsubMemory> {
  const pubsub = PubsubMemory.create('main').configure({}).attach();
  await pubsub.connect();
  return pubsub;
}

/** The sum of what `name` measured under exactly `labels`. */
function measured(infra: RecordingInfra, name: string, labels: MetricLabels): number {
  return (infra.metrics.get(name)?.calls ?? [])
    .filter(
      (c) =>
        Object.keys(c.labels).length === Object.keys(labels).length &&
        Object.entries(labels).every(([k, v]) => c.labels[k] === v),
    )
    .reduce((total, c) => total + c.value, 0);
}

/** Whether `e` is a developer error of `code`. */
function isCode(code: string): (e: unknown) => boolean {
  return (e) => e instanceof DeveloperError && e.code === code;
}

const WARNING = 'a pub/sub message past its deadline is not handled and dropped';

describe('the deadline of a message', () => {
  test('[pubsub-t245] a message past its deadline is not handled: a warning in its own context, counted expired and dropped under the subscribed pattern', async () => {
    config.load({ sources: [testTool.source()] });
    const infra = testTool.infra();
    const pubsub = await open();
    const lines = logger.$testCapture();
    const got: number[] = [];
    await pubsub.subscribe<number>({
      channels: 'orders.*',
      handler: (m) => {
        got.push(m.data);
        return Promise.resolve();
      },
    });
    const at = new Date(Date.now() - 1000);
    await asl.run(
      'test',
      async () => {
        await pubsub.publish('orders.order-created', { data: 1, deadline: at });
        await pubsub.publish('orders.order-created', { data: 2, deadline: Date.now() + 60_000 });
      },
      { correlationId: 'corr-245' },
    );
    await pubsub.drain();
    testMatch.same(got, [2]);
    const warned = lines.filter((l) => l.message === WARNING);
    assert.equal(warned.length, 1);
    testMatch.like(warned[0]?.fields, {
      pubsub: 'main',
      driver: 'memory',
      channel: 'orders.order-created',
      deadline: at.toISOString(),
    });
    assert.equal(warned[0]?.context?.correlationId, 'corr-245');
    const labels = { connection: 'main', channel: 'orders.*' };
    assert.equal(measured(infra, 'pubsub_messages_expired_total', labels), 1);
    assert.equal(
      measured(infra, 'pubsub_messages_received_total', { ...labels, result: 'dropped' }),
      1,
    );
    assert.equal(measured(infra, 'pubsub_messages_received_total', { ...labels, result: 'ok' }), 1);
    await pubsub.close();
  });

  test('[pubsub-t246] the deadline is the message own: the publishing call gives none, and the context that delivers gets none', async () => {
    const pubsub = await open();
    const seen: (number | undefined)[] = [];
    await pubsub.subscribe({
      channels: 'orders.order-created',
      handler: () => {
        seen.push(callDeadline.remainingMs);
        return Promise.resolve();
      },
    });
    const publisher = await asl.run('test', async () => {
      // The call that publishes has two seconds left; its message has no deadline.
      callDeadline.set(2000);
      await pubsub.publish('orders.order-created', { data: 1 });
      await pubsub.drain();
      return callDeadline.remainingMs;
    });
    const [plain] = pubsub.native.get('orders.order-created') ?? [];
    assert.equal(
      Object.keys(plain?.headers ?? {}).some((k) => /deadline|request-timeout/i.test(k)),
      false,
    );
    assert.equal(seen[0], undefined);
    assert.ok(publisher !== undefined && publisher > 1000 && publisher <= 2000, String(publisher));

    // A message with ten minutes: its handler has them, the context that published it does not.
    const outside = await asl.run('test', async () => {
      await pubsub.publish('orders.order-created', { data: 2, deadline: Date.now() + 600_000 });
      await pubsub.drain();
      return callDeadline.remainingMs;
    });
    assert.equal(outside, undefined);
    const left = seen[1];
    assert.ok(left !== undefined && left > 590_000 && left <= 600_000, String(left));
    await pubsub.close();
  });

  test('[pubsub-t247] the Deadline header is the connection own, and a deadline that is no time is refused before anything is sent', async () => {
    const pubsub = await open();
    assert.ok(RESERVED_HEADERS.includes('deadline'));
    for (const name of ['Deadline', 'deadline', 'DEADLINE']) {
      await assert.rejects(
        pubsub.publish('orders.order-created', {
          data: 1,
          headers: { [name]: '2026-12-19T10:15:00Z' },
        }),
        isCode('leyyo.pubsub.reserved-header'),
      );
    }
    for (const deadline of [Number.NaN, Number.POSITIVE_INFINITY, new Date('never')]) {
      await assert.rejects(
        pubsub.publish('orders.order-created', { data: 1, deadline }),
        isCode('leyyo.core.call-deadline.invalid-time'),
      );
    }
    assert.equal(pubsub.native.get('orders.order-created'), undefined);
    const at = new Date('2030-01-02T03:04:05.678Z');
    await pubsub.publish('orders.order-created', { data: 1, deadline: at });
    await pubsub.publish('orders.order-created', { data: 2, deadline: at.getTime() });
    const sent = pubsub.native.get('orders.order-created') ?? [];
    testMatch.same(
      sent.map((m) => m.headers['Deadline']),
      ['2030-01-02T03:04:05.678Z', '2030-01-02T03:04:05.678Z'],
    );
    await pubsub.close();
  });

  test('[pubsub-t248] a pushed message past its deadline answers dropped, whatever the case of its header; a header that is no time is no deadline', async () => {
    const pubsub = await open();
    const seen: [number, number | undefined][] = [];
    await pubsub.subscribe<number>({
      channels: 'caches.entry-changed',
      mode: 'push',
      handler: (m) => {
        seen.push([m.data, callDeadline.remainingMs]);
        return Promise.resolve();
      },
    });
    const wire = (data: number, headers: Record<string, string>): WireMessage => ({
      value: JSON.stringify(data),
      headers,
    });
    const past = new Date(Date.now() - 5000).toISOString();
    const ahead = new Date(Date.now() + 600_000).toISOString();
    const results = await asl.run('test', () =>
      pubsub.deliver('caches.entry-changed', [
        wire(1, { deadline: past }),
        wire(2, { 'X-Deadline': past }),
        wire(3, { deadline: ahead }),
        wire(4, { deadline: 'tomorrow' }),
        wire(5, {}),
      ]),
    );
    testMatch.same(results, ['dropped', 'dropped', 'ok', 'ok', 'ok']);
    testMatch.same(
      seen.map(([data]) => data),
      [3, 4, 5],
    );
    const left = seen[0]?.[1];
    assert.ok(left !== undefined && left > 590_000 && left <= 600_000, String(left));
    assert.equal(seen[1]?.[1], undefined);
    assert.equal(seen[2]?.[1], undefined);
    await pubsub.close();
  });

  test('[pubsub-t249] an iterator never yields a message that came after its deadline', async () => {
    const pubsub = await open();
    const events = await pubsub.iterate<number>('orders.order-created');
    await pubsub.publish('orders.order-created', { data: 1, deadline: Date.now() - 1 });
    await pubsub.publish('orders.order-created', { data: 2, deadline: Date.now() + 60_000 });
    const first = await events.next();
    assert.equal(first.done, false);
    assert.equal(first.value.data, 2);
    await events.return?.();
    await pubsub.close();
  });

  test('[pubsub-t253] a message that waited behind a slow handler past its deadline is dropped when its turn comes', async () => {
    const pubsub = await open();
    const lines = logger.$testCapture();
    const got: number[] = [];
    await pubsub.subscribe<number>({
      channels: 'orders.order-created',
      handler: async (m) => {
        got.push(m.data);
        if (m.data === 1) {
          await testTool.settle(150);
        }
      },
    });
    await pubsub.publish('orders.order-created', { data: 1 });
    // In time when it is published and received; late once the first handler ended.
    await pubsub.publish('orders.order-created', { data: 2, deadline: Date.now() + 40 });
    await pubsub.publish('orders.order-created', { data: 3 });
    await pubsub.drain();
    testMatch.same(got, [1, 3]);
    assert.equal(lines.filter((l) => l.message === WARNING).length, 1);
    await pubsub.close();
  });
});
