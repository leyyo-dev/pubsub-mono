import { afterEach, describe, onTestFinished, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import { Injectable, OnVerify, type AnyClass } from '@leyyo/core';
import {
  Emit,
  emitted,
  OnChannel,
  Publisher,
  PubsubHost,
  pubsubs,
  Subscriber,
  subscribers,
} from '@leyyo/pubsub';
import { PubsubMemory } from '@leyyo/pubsub/testing';

import { RefusingPubsub } from './fixtures/flaky.ts';

const heard: string[] = [];

@Subscriber()
class FirstSubscriber {
  @OnChannel('scopes.first-seen')
  seen(): Promise<void> {
    heard.push('first');
    return Promise.resolve();
  }
}

@Subscriber()
class SecondSubscriber {
  @OnChannel('scopes.first-seen')
  seen(): Promise<void> {
    heard.push('second');
    return Promise.resolve();
  }
}

// Loaded by the test file, but part of no application: its connection is never attached.
@Subscriber({ pubsub: 'elsewhere' })
class StraySubscriber {
  @OnChannel('scopes.stray-seen')
  seen(): Promise<void> {
    heard.push('stray');
    return Promise.resolve();
  }
}

@Publisher({ pubsub: 'elsewhere' })
class StrayPublisher {
  @Emit('scopes.stray-seen')
  seen(data: unknown): Promise<void> {
    return emitted(data);
  }
}

afterEach(async () => {
  await subscribers.stop();
  subscribers.$testReset();
  pubsubs.$testReset();
  heard.length = 0;
});

/** Starts an application that sees only `classes`, on a fresh memory pub/sub. */
async function start(...classes: AnyClass[]) {
  const pubsub = PubsubMemory.create().configure({}).attach();
  const lifecycle = testTool.lifecycle([PubsubHost, ...classes]);
  onTestFinished(async () => {
    await lifecycle.stop();
  });
  await lifecycle.start();
  return { pubsub, lifecycle };
}

describe('handlers of the application', () => {
  test('[pubsub-t218] subscribe cancellation releases a late listener with call timeout disabled', async () => {
    const pubsub = RefusingPubsub.refusing().configure({ callTimeoutMs: 0 }).attach();
    await pubsub.connect();
    const entered = Promise.withResolvers<undefined>();
    const release = Promise.withResolvers<undefined>();
    const completed = Promise.withResolvers<undefined>();
    pubsub.listenGate = release.promise;
    const driver = pubsub as unknown as { listen(...args: unknown[]): Promise<unknown> };
    const listen = driver.listen.bind(driver);
    const calls = vi.spyOn(driver, 'listen').mockImplementation(async (...args) => {
      entered.resolve(undefined);
      const listener = await listen(...args);
      completed.resolve(undefined);
      return listener;
    });
    const abort = new AbortController();
    const pending = pubsub.subscribe({
      channels: 'orders.activation',
      signal: abort.signal,
      handler: () => Promise.resolve(),
    });
    const rejected = assert.rejects(pending, { name: 'AbortError' });
    try {
      await entered.promise;
      abort.abort();
      await rejected;
      assert.equal(pubsub.isConnected, true);
      release.resolve(undefined);
      await completed.promise;
      await vi.waitFor(() => {
        assert.equal(pubsub.running, 0);
      });
      await pubsub.ping();
    } finally {
      release.resolve(undefined);
      calls.mockRestore();
      await pubsub.close();
    }
  });

  test('[pubsub-t211] a failed verification never starts decorated message delivery', async () => {
    const connection = PubsubMemory.create().configure({}).attach();
    let deliveries = 0;
    let verified = false;

    @Subscriber()
    class EarlyConsumer {
      @OnChannel('scopes.early-startup')
      receive(): void {
        deliveries++;
      }
    }

    @Injectable()
    class FailingVerification {
      @OnVerify()
      async verify(): Promise<void> {
        await connection.publish('scopes.early-startup', { data: {} });
        await connection.drain();
        verified = true;
        throw new Error('injected verification failure');
      }
    }

    await assert.rejects(
      testTool.lifecycle([PubsubHost, EarlyConsumer, FailingVerification]).start(),
    );
    assert.equal(verified, true);
    assert.equal(deliveries, 0);
    assert.equal(connection.isConnected, false);
  });

  test('[pubsub-t210] stuck subscriptions and wire stops do not hold shutdown open', async () => {
    const connection = RefusingPubsub.refusing().configure({}).attach();
    const lifecycle = testTool.lifecycle([PubsubHost, FirstSubscriber]);
    const stopGate = Promise.withResolvers<undefined>();
    try {
      await lifecycle.start();
      await connection.subscribe({
        channels: 'scopes.manual',
        handler: () => Promise.resolve(),
      });
      assert.equal(connection.running, 2);
      connection.stopGate = stopGate.promise;
      vi.useFakeTimers();

      const shutdown = lifecycle.stop({ deadlineMs: 180 });
      await vi.advanceTimersByTimeAsync(180);
      await shutdown;
      assert.equal(connection.isConnected, false);
      assert.equal(connection.running, 2);
    } finally {
      stopGate.resolve(undefined);
      vi.useRealTimers();
      await lifecycle.stop();
      await testTool.until(() => connection.running === 0);
    }
  });

  test('[pubsub-t32] subscribers and publishers loaded but not in the application are never started', async () => {
    assert.ok(StraySubscriber.name !== '' && StrayPublisher.name !== '');
    await start(FirstSubscriber);
    testMatch.same(
      subscribers.list().map((s) => s.channels),
      [['scopes.first-seen']],
    );
  });

  test('[pubsub-t33] two applications in one process do not share their subscribers', async () => {
    const first = await start(FirstSubscriber);
    await first.pubsub.publish('scopes.first-seen', { data: {} });
    await testTool.until(() => heard.length === 1);
    await first.lifecycle.stop();
    await subscribers.stop();
    pubsubs.$testReset();

    const second = await start(SecondSubscriber);
    await second.pubsub.publish('scopes.first-seen', { data: {} });
    await testTool.until(() => heard.length === 2);
    await testTool.settle(20);
    testMatch.same(heard, ['first', 'second']);
  });
});
