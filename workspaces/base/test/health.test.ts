import { afterEach, describe, expect, it, vi } from 'vitest';
import { config, connections, tasks } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import '@leyyo/app-infra';
import { health } from '@leyyo/app-infra';
import {
  Emit,
  emitted,
  OnChannel,
  Publisher,
  PubsubHost,
  pubsubs,
  PubsubUnavailableError,
  Subscriber,
  subscribers,
} from '@leyyo/pubsub';
import { PubsubMemory } from '@leyyo/pubsub/testing';
import { FlakyPubsub } from './fixtures/flaky.ts';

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
  it('[8.1.3] an optional connection that cannot open lets the start go on, fails fast, comes back and subscribes its subscribers', async () => {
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
    expect(subscribers.list()).toHaveLength(0);
    expect((await health.check()).components['pubsub-events']).toMatchObject({
      status: 'DOWN',
      critical: false,
      required: false,
      usedBy: [PricePublisher.name, PriceSubscriber.name],
    });
    await expect(events.publish('prices.price-changed', { data: 1 })).rejects.toBeInstanceOf(
      PubsubUnavailableError,
    );
    events.failOpen = undefined;
    await vi.advanceTimersByTimeAsync(1000);
    expect(connections.find('pubsub', 'events')?.isUp).toBe(true);
    expect(subscribers.list()).toHaveLength(1);
    await events.publish('prices.price-changed', { data: 2 });
    await events.drain();
    expect(got).toEqual([2]);
    await host.close();
  });
});

describe('[8.2] tasks of leyyo run', () => {
  // After [8.1.3]: its subscriber and publisher stay in the registry, bound to the connection `events`.
  it('[8.2.1] a task run opens the connection and declares the publishers but subscribes no subscriber', async () => {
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
    expect(StockSubscriber.name).toBe('StockSubscriber');
    const events = PubsubMemory.create('events').configure({}).attach();
    const declare = vi.spyOn(events, 'declare');
    tasks.$testRequest('pubsub.replay');
    try {
      const host = new PubsubHost();
      await host.connect();
      expect(events.isConnected).toBe(true);
      expect(declare).toHaveBeenCalledWith('prices.price-changed');
      expect(subscribers.list()).toHaveLength(0);
      await events.publish('stocks.stock-changed', { data: 1 });
      await events.drain();
      expect(got).toEqual([]);
      await host.close();
    } finally {
      tasks.$testReset();
    }
  });
});
