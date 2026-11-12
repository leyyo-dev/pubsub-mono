import { afterEach, describe, expect, it, vi } from 'vitest';
import { config, connections, tasks } from '@leyyo/core';
import '@leyyo/app-infra';
import { health } from '@leyyo/app-infra';
import {
  Emit,
  emitted,
  OnChannel,
  Publisher,
  PubsubHost,
  pubsubs,
  PubsubSetup,
  PubsubUnavailableError,
  Subscriber,
  subscribers,
} from '@leyyo/pubsub';
import { PubsubMemory, type PubsubMemoryOptions } from '@leyyo/pubsub/testing';

/** A memory pub/sub whose open fails while `failOpen` is set. */
class FlakyPubsub extends PubsubMemory {
  failOpen: Error | undefined;

  /** The setup of a flaky pub/sub. */
  static flaky(name: string): PubsubSetup<FlakyPubsub, PubsubMemoryOptions> {
    return new PubsubSetup<FlakyPubsub, PubsubMemoryOptions>(
      name,
      (settings, n, _library, hooks) => new FlakyPubsub(n, settings, hooks),
      undefined,
    );
  }

  protected override open(): Promise<void> {
    return this.failOpen === undefined ? super.open() : Promise.reject(this.failOpen);
  }
}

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
  it('[8.1.1] every connection gets a non-critical check once @leyyo/app-infra is loaded', async () => {
    config.load({ sources: [{ name: 'test', keys: () => [], get: () => undefined }] });
    const main = PubsubMemory.create('main').configure({}).attach();
    const host = new PubsubHost();
    await host.connect();
    const report = await health.check();
    expect(report.components['pubsub-main']).toMatchObject({ status: 'UP', critical: false });
    await main.close();
    await host.close();
  });

  it('[8.1.2] a required connection that cannot open stops the start', async () => {
    config.load({ sources: [{ name: 'test', keys: () => [], get: () => undefined }] });
    const main = FlakyPubsub.flaky('main').configure({}).attach();
    main.failOpen = new PubsubUnavailableError({ pubsub: 'main', op: 'connect' });
    await expect(new PubsubHost().connect()).rejects.toBeInstanceOf(PubsubUnavailableError);
  });

  // Last: its subscriber and publisher stay in the registry, bound to the connection `events`.
  it('[8.1.3] an optional connection that cannot open lets the start go on, fails fast, comes back and subscribes its subscribers', async () => {
    vi.useFakeTimers();
    config.load({ sources: [{ name: 'test', keys: () => [], get: () => undefined }] });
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
    config.load({ sources: [{ name: 'test', keys: () => [], get: () => undefined }] });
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
