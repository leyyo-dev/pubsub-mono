import { afterAll, beforeAll, describe, test } from 'vitest';
import { isolated, type IsolatedRunOptions } from '@leyyo/core';
import { PubsubHost } from '@leyyo/pubsub';
import { PubsubMemory } from '@leyyo/pubsub/testing';
import type { RelayReport } from './fixtures/relay-report.ts';

/**
 * The publishes of one round. A round of the worker also starts the worker: the time of
 * `worker start` is taken off before dividing by the publishes.
 */
const COUNT = 5000;
/** The worker loads the TypeScript sources, as the bench process does. */
const OPTIONS: IsolatedRunOptions = {
  execArgv: ['--conditions=@leyyo/pubsub-mono', '--import', 'tsx'],
};
const report = isolated.entry<RelayReport>(
  'pubsub-bench.RelayReport',
  new URL('./fixtures/relay-report.ts', import.meta.url),
);
const ROUNDS = { time: 0, iterations: 15, warmupIterations: 2 } as const;

describe(`a publish of an isolated worker against one on the main thread, ${String(COUNT)} a round (memory pub/sub)`, () => {
  let main: PubsubMemory;
  const host = new PubsubHost();

  beforeAll(async () => {
    main = PubsubMemory.create().configure({}).attach();
    await main.connect();
    await host.connect();
  });

  afterAll(async () => {
    await host.close();
    await main.close();
  });

  test('publish', async ({ bench }) => {
    await bench.compare(
      bench('main thread, awaited one by one', async () => {
        for (let index = 0; index < COUNT; index++) {
          await main.publish('rentals.bike-rented', { data: { index } });
        }
      }),
      bench('worker start, no publish', () => report.run('idle', [], OPTIONS)),
      bench('worker, relayed, awaited one by one', () =>
        report.run('publishOneByOne', [COUNT], OPTIONS),
      ),
      bench('worker, relayed, many at once', () => report.run('publishAtOnce', [COUNT], OPTIONS)),
      ROUNDS,
    );
  });
});
