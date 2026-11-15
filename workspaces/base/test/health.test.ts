import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { config, connections, ServiceUnavailableError, tasks } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import '@leyyo/app-infra';
import { health } from '@leyyo/app-infra';
import {
  Emit,
  emitted,
  OnChannel,
  Publisher,
  PubsubHost,
  PubsubQuotaError,
  pubsubs,
  PubsubTimeoutError,
  PubsubUnavailableError,
  Subscriber,
  subscribers,
} from '@leyyo/pubsub';
import { PubsubMemory } from '@leyyo/pubsub/testing';
import { FlakyPubsub, RefusingPubsub } from './fixtures/flaky.ts';

afterEach(async () => {
  vi.useRealTimers();
  await subscribers.stop();
  connections.$testReset();
  subscribers.$testReset();
  pubsubs.$testReset();
  health.$testReset();
  config.$testReset();
});

describe('[8.1] health checks', () => {
  // Last: its subscriber and publisher stay in the registry, bound to the connection `events`.
  test('[8.1.3] an optional connection that cannot open lets the start go on, fails fast, comes back and subscribes its subscribers', async () => {
    vi.useFakeTimers();
    config.load({ sources: [testTool.source()] });
    const got: unknown[] = [];
    @Subscriber({ pubsub: 'events' })
    class PriceSubscriber {
      @OnChannel('prices.price-changed')
      changed(data: unknown): Promise<void> {
        got.push(data);
        return Promise.resolve();
      }
    }
    @Publisher({ pubsub: 'events' })
    class PricePublisher {
      @Emit('prices.price-changed')
      changed(data: unknown): Promise<void> {
        return emitted(data);
      }
    }
    const events = FlakyPubsub.flaky('events').configure({}).optional().attach();
    events.failOpen = new PubsubUnavailableError({ pubsub: 'events', op: 'connect' });
    const host = new PubsubHost();
    await host.connect();
    assert.equal(subscribers.list().length, 0);
    testMatch.like((await health.check()).components['pubsub-events'], {
      status: 'DOWN',
      critical: false,
      required: false,
      usedBy: [PricePublisher.name, PriceSubscriber.name],
    });
    await assert.rejects(
      events.publish('prices.price-changed', { data: 1 }),
      PubsubUnavailableError,
    );
    events.failOpen = undefined;
    await vi.advanceTimersByTimeAsync(1000);
    assert.equal(connections.find('pubsub', 'events')?.isUp, true);
    assert.equal(subscribers.list().length, 1);
    await events.publish('prices.price-changed', { data: 2 });
    await events.drain();
    testMatch.same(got, [2]);
    await host.close();
  });
});

describe('[8.2] tasks of leyyo run', () => {
  // After [8.1.3]: its subscriber and publisher stay in the registry, bound to the connection `events`.
  test('[8.2.1] a task run opens the connection and declares the publishers but subscribes no subscriber', async () => {
    config.load({ sources: [testTool.source()] });
    const got: unknown[] = [];
    @Subscriber({ pubsub: 'events' })
    class StockSubscriber {
      @OnChannel('stocks.stock-changed')
      changed(data: unknown): Promise<void> {
        got.push(data);
        return Promise.resolve();
      }
    }
    assert.equal(StockSubscriber.name, 'StockSubscriber');
    const events = PubsubMemory.create('events').configure({}).attach();
    const declare = vi.spyOn(events, 'declare');
    tasks.$testRequest('pubsub.replay');
    try {
      const host = new PubsubHost();
      await host.connect();
      assert.equal(events.isConnected, true);
      testMatch.same(declare.mock.calls, testMatch.someOf([['prices.price-changed']]));
      assert.equal(subscribers.list().length, 0);
      await events.publish('stocks.stock-changed', { data: 1 });
      await events.drain();
      testMatch.same(got, []);
      await host.close();
    } finally {
      tasks.$testReset();
    }
  });
});

describe('[8.3] what a failed call tells of the connection', () => {
  // After [8.2.1]: its subscribers stay in the registry, bound to the connection `events`.
  test('[8.3.1] a throttled or timed-out publish fails that call only; a failed ping or another error marks the connection down', async () => {
    config.load({ sources: [testTool.source()] });
    const events = RefusingPubsub.refusing('events').configure({}).optional().attach();
    const host = new PubsubHost();
    await host.connect();
    try {
      events.failSend = Object.assign(new Error('OOM'), { code: 'quota' });
      const busy = await events
        .publish('prices.price-changed', { data: 1 })
        .catch((e: unknown) => e);
      assert.ok(busy instanceof PubsubQuotaError);
      assert.equal(busy.params['$status'], 429);
      assert.ok(!(busy instanceof ServiceUnavailableError));
      events.failSend = Object.assign(new Error('timed out'), { code: 'timeout' });
      const late = await events
        .publish('prices.price-changed', { data: 1 })
        .catch((e: unknown) => e);
      assert.ok(late instanceof PubsubTimeoutError);
      assert.equal(late.params['$status'], 504);
      assert.equal(connections.find('pubsub', 'events')?.isUp, true);
      // The ping tells whether the server answers: a ping that times out is unavailable.
      await assert.rejects(events.ping(), PubsubUnavailableError);
      assert.equal(connections.find('pubsub', 'events')?.isUp, false);
    } finally {
      await host.close();
    }
  });
});
