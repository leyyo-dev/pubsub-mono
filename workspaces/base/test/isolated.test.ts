import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  asl,
  connections,
  DeveloperError,
  isolated,
  testResets,
  type IsolatedRunOptions,
} from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { PubsubHost, pubsubs, subscribers, type PubsubMessage } from '@leyyo/pubsub';
import { PubsubMemory } from '@leyyo/pubsub/testing';
import type { StockReport } from './fixtures/isolated/stock-report.ts';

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

describe('isolated workers', { timeout: 30_000 }, () => {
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
});
