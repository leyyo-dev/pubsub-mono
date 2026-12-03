import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import fs from 'node:fs';
import { config, testResets, type MetricLabels } from '@leyyo/core';
import { testMatch, testTool, type RecordingInfra } from '@leyyo/core/testing';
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

/** An import of `@leyyo/app-infra`, static or dynamic. */
const IMPORT = /(?:from|import\()\s*['"]@leyyo\/app-infra/;

describe('without @leyyo/app-infra', () => {
  test('[pubsub-t209] the package never depends on @leyyo/app-infra nor imports it', () => {
    const pkg = JSON.parse(
      fs.readFileSync(new URL('../package.json', import.meta.url), 'utf8'),
    ) as Record<string, Record<string, string> | undefined>;
    for (const section of [
      'dependencies',
      'peerDependencies',
      'optionalDependencies',
      'devDependencies',
    ]) {
      assert.equal(pkg[section]?.['@leyyo/app-infra'], undefined, section);
    }
    for (const folder of ['../src/', './']) {
      const root = new URL(folder, import.meta.url);
      const importers = fs
        .readdirSync(root, { recursive: true, encoding: 'utf8' })
        .filter((f) => f.endsWith('.ts'))
        .filter((f) => IMPORT.test(fs.readFileSync(new URL(f, root), 'utf8')));
      testMatch.same(importers, []);
    }
  });
});
