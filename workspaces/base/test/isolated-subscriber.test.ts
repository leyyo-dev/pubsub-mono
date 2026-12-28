import { afterEach, beforeEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  asl,
  catalog,
  config,
  connections,
  findByFqn,
  isolated,
  lazyRecords,
  logger,
  testResets,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { PubsubHost, pubsubs, subscribers } from '@leyyo/pubsub';
import { PubsubMemory } from '@leyyo/pubsub/testing';

const FQN = 'pubsub-test.IsolatedReportSubscriber';
const CHANNEL = 'reports.isolated-built';
const URL_OF = new URL('./fixtures/isolated/report.subscriber.ts', import.meta.url).href;
const DATA = { options: {}, methods: [{ member: 'built', args: [CHANNEL] }] };

beforeEach(() => {
  // Worker threads of the tests load the TypeScript sources of the packages, as this process does.
  isolated.$testUseExecArgv(['--conditions=@leyyo/pubsub-mono', '--import', 'tsx']);
});

afterEach(async () => {
  await subscribers.stop();
  connections.$testReset();
  subscribers.$testReset();
  pubsubs.$testReset();
  config.$testReset();
  catalog.$testReset();
  logger.$testReset();
  await testResets.$testRun();
});

/** The record `leyyo extract` writes for the subscriber; `loads` counts imports on this thread. */
const register = (): { loads: number } => {
  const counter = { loads: 0 };
  lazyRecords.register({
    fqn: FQN,
    kind: 'subscriber',
    file: 'test/fixtures/isolated/report.subscriber.ts',
    data: DATA,
    hash: lazyRecords.hashOf('subscriber', DATA),
    load: () => {
      counter.loads++;
      return Promise.resolve();
    },
    url: URL_OF,
    isolated: true,
  });
  return counter;
};

/** A started host with the memory connection `main` and the isolated subscriber registered. */
const start = async (): Promise<{
  readonly host: PubsubHost;
  readonly main: PubsubMemory;
  readonly counter: { loads: number };
}> => {
  config.load({ sources: [testTool.source()] });
  const counter = register();
  const main = PubsubMemory.create().configure({}).attach();
  const host = new PubsubHost();
  await host.connect();
  return { host, main, counter };
};

describe('a subscriber of @Lazy() @Isolated()', { timeout: 60_000 }, () => {
  test('[pubsub-t199] handles each message in a worker thread of its own with its context, never loading the class here', async () => {
    const lines = logger.$testCapture();
    const { host, main, counter } = await start();
    try {
      const callerId = await asl.run('cron', async () => {
        await main.publish(CHANNEL, { data: 'r-1' });
        return asl.correlationId;
      });
      await testTool.until(() => lines.some((l) => l.message === 'message handled'), {
        timeoutMs: 20_000,
      });
      const handled = lines.find((l) => l.message === 'message handled');
      testMatch.like(handled?.fields, { data: 'r-1', isWorker: true, channel: CHANNEL });
      // The worker thread ran the method in the event context the connection opened, with the
      // correlation id the message carried.
      assert.ok(callerId !== undefined);
      testMatch.like(handled?.fields, { header: callerId, correlationId: callerId });
      assert.equal(handled?.context?.correlationId, callerId);
      assert.equal(counter.loads, 0);
      assert.equal(findByFqn(FQN), undefined);
    } finally {
      await host.close();
    }
  });

  test('[pubsub-t252] the worker thread of a message with a deadline has the time left as the deadline of its call; one past it starts no worker', async () => {
    const lines = logger.$testCapture();
    const { host, main } = await start();
    try {
      await main.publish(CHANNEL, { data: 'late', deadline: Date.now() - 1000 });
      await main.publish(CHANNEL, { data: 'r-2', deadline: Date.now() + 600_000 });
      await main.publish(CHANNEL, { data: 'r-3' });
      await testTool.until(
        () => lines.filter((l) => l.message === 'message handled').length === 2,
        { timeoutMs: 40_000 },
      );
      const handled = lines.filter((l) => l.message === 'message handled').map((l) => l.fields);
      testMatch.same(
        handled.map((f) => f?.['data']),
        ['r-2', 'r-3'],
      );
      const leftMs = Number(handled[0]?.['leftMs']);
      assert.ok(leftMs > 500_000 && leftMs <= 600_000, String(leftMs));
      assert.equal(handled[1]?.['leftMs'], -1);
    } finally {
      await host.close();
    }
  });

  test('[pubsub-t200] an error of the handler is revived as its class and fails the message as on the main thread', async () => {
    const lines = logger.$testCapture();
    const { host, main } = await start();
    try {
      await main.publish(CHANNEL, { data: 'missing' });
      await testTool.until(
        () => lines.some((l) => l.message === 'a pub/sub message could not be handled'),
        { timeoutMs: 20_000 },
      );
      // The error of the worker thread, as its class, with its params and the worker's stack.
      const failed = lines.find((l) => l.message === 'a pub/sub message could not be handled');
      testMatch.like(failed?.error, {
        name: 'leyyo.core.NotFoundError',
        params: { entity: 'report', id: 'missing' },
      });
      assert.ok(failed?.error?.stack?.includes('<isolated worker>'));
      testMatch.like(failed?.fields, { driver: 'memory', channel: CHANNEL });
    } finally {
      await host.close();
    }
  });

  test('[pubsub-t201] the stop of the subscriber aborts the signal of the worker thread', async () => {
    const lines = logger.$testCapture();
    const { host, main } = await start();
    try {
      await main.publish(CHANNEL, { data: 'wait' });
      await testTool.until(() => lines.some((l) => l.message === 'message waiting'), {
        timeoutMs: 20_000,
      });
      assert.equal(isolated.running, 1);
      await subscribers.stop();
      await testTool.until(() => lines.some((l) => l.message === 'message aborted'), {
        timeoutMs: 20_000,
      });
      await testTool.until(() => isolated.running === 0, { timeoutMs: 20_000 });
      assert.equal(lines.filter((l) => l.message === 'message aborted').length, 1);
    } finally {
      await host.close();
    }
  });

  test('[pubsub-t299] a message whose handler ends its work after the stop is done, and the calls it makes are not cut', async () => {
    const lines = logger.$testCapture();
    const { host, main } = await start();
    try {
      await main.publish(CHANNEL, { data: 'finish' });
      await testTool.until(() => lines.some((l) => l.message === 'message waiting'), {
        timeoutMs: 20_000,
      });
      await subscribers.stop();
      // The stop waited for the rest of the work.
      testMatch.like(lines.find((l) => l.message === 'message finished')?.fields, { isCut: false });
      assert.equal(lines.filter((l) => l.level === 'error').length, 0);
    } finally {
      await host.close();
    }
  });
});
