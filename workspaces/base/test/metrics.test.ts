import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { config, testResets, type MetricLabels } from '@leyyo/core';
import { testTool, type RecordingInfra } from '@leyyo/core/testing';
import { pubsubMetrics, pubsubs } from '@leyyo/pubsub';
import { PubsubMemory } from '@leyyo/pubsub/testing';

afterEach(async () => {
  pubsubMetrics.$testReset();
  pubsubs.$testReset();
  config.$testReset();
  await testResets.$testRun();
});

/** The sum of what `name` measured under exactly `labels`, and how many measurements it took. */
function measured(
  infra: RecordingInfra,
  name: string,
  labels: MetricLabels,
): { sum: number; count: number } {
  const calls = (infra.metrics.get(name)?.calls ?? []).filter(
    (c) =>
      Object.keys(c.labels).length === Object.keys(labels).length &&
      Object.entries(labels).every(([k, v]) => c.labels[k] === v),
  );
  return { sum: calls.reduce((total, c) => total + c.value, 0), count: calls.length };
}

describe('metrics', () => {
  test('[pubsub-t88] published messages are counted by channel, received ones by the subscribed pattern and how their handling ended', async () => {
    config.load({ sources: [testTool.source()] });
    const infra = testTool.infra();
    const pubsub = PubsubMemory.create('main').configure({}).attach();
    await pubsub.connect();
    let calls = 0;
    await pubsub.subscribe({
      channels: 'orders.*',
      handler: () => {
        calls++;
        return calls === 1 ? Promise.reject(new Error('once')) : Promise.resolve();
      },
    });
    await pubsub.publish('orders.order-created', { data: 1 });
    await pubsub.publish('orders.order-created', { data: 2 });
    await pubsub.drain();
    assert.equal(
      measured(infra, 'pubsub_messages_published_total', {
        connection: 'main',
        channel: 'orders.order-created',
      }).sum,
      2,
    );
    assert.equal(
      measured(infra, 'pubsub_messages_received_total', {
        connection: 'main',
        channel: 'orders.*',
        result: 'failed',
      }).sum,
      1,
    );
    assert.equal(
      measured(infra, 'pubsub_messages_received_total', {
        connection: 'main',
        channel: 'orders.*',
        result: 'ok',
      }).sum,
      1,
    );
    assert.equal(
      measured(infra, 'pubsub_message_duration_seconds', {
        connection: 'main',
        channel: 'orders.*',
      }).count,
      2,
    );
    await pubsub.close();
  });
  test('[pubsub-t89] channels a pattern matches share its label', async () => {
    config.load({ sources: [testTool.source()] });
    const infra = testTool.infra();
    const pubsub = PubsubMemory.create('main').configure({}).attach();
    await pubsub.connect();
    await pubsub.subscribe({
      channels: ['orders.*', 'stock.item-changed'],
      handler: () => Promise.resolve(),
    });
    await pubsub.publish('orders.order-created', { data: 1 });
    await pubsub.publish('orders.order-paid', { data: 2 });
    await pubsub.publish('stock.item-changed', { data: 3 });
    await pubsub.drain();
    assert.equal(
      measured(infra, 'pubsub_messages_received_total', {
        connection: 'main',
        channel: 'orders.*',
        result: 'ok',
      }).sum,
      2,
    );
    assert.equal(
      measured(infra, 'pubsub_messages_received_total', {
        connection: 'main',
        channel: 'stock.item-changed',
        result: 'ok',
      }).sum,
      1,
    );
    const received = infra.metrics.get('pubsub_messages_received_total')?.calls ?? [];
    assert.ok(received.every((c) => !(c.labels['channel'] ?? '').startsWith('orders.order-')));
    await pubsub.close();
  });
});
