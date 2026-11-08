import { afterEach, describe, expect, it } from 'vitest';
import {
  asl,
  container,
  DeveloperError,
  Field,
  Input,
  logger,
  messaging,
  stereotypes,
  ValidationError,
  type HandlerContext,
} from '@leyyo/core';
import {
  CHANNEL_MESSAGE,
  Emit,
  emitted,
  OnChannel,
  Publisher,
  pubsubs,
  Subscriber,
  subscribers,
  type EmitOptions,
  type PubsubMessage,
} from '@leyyo/pubsub';
import { PubsubMemory } from '@leyyo/pubsub/testing';

class EntryChanged {
  @Field('text')
  key!: string;

  @Field('integer')
  revision!: number;
}

const got: { data: unknown; message: PubsubMessage; correlationId: string | undefined }[] = [];
const seen: Record<string, unknown>[] = [];

@Subscriber()
class LocalCacheSubscriber {
  @OnChannel('caches.entry-changed')
  @Input(EntryChanged)
  changed(data: EntryChanged, ctx: HandlerContext): Promise<void> {
    got.push({ data, message: ctx.get(CHANNEL_MESSAGE), correlationId: asl.correlationId });
    return Promise.resolve();
  }

  @OnChannel('settings.*')
  setting(_data: unknown, ctx: HandlerContext): Promise<void> {
    seen.push({
      system: messaging.system,
      destination: messaging.destination,
      inContext: asl.find(CHANNEL_MESSAGE) !== undefined,
      inHandler: ctx.find(CHANNEL_MESSAGE)?.channel,
    });
    return Promise.resolve();
  }
}

@Subscriber({ pubsub: 'other' })
class ElsewhereSubscriber {
  @OnChannel('caches.entry-changed')
  changed(): Promise<void> {
    return Promise.resolve();
  }
}

@Subscriber()
class TwiceSubscriber {
  @OnChannel('caches.entry-changed')
  one(): Promise<void> {
    return Promise.resolve();
  }

  @OnChannel('caches.entry-changed')
  two(): Promise<void> {
    return Promise.resolve();
  }
}

@Publisher()
class LocalCachePublisher {
  @Emit('caches.entry-changed', { dataVersion: 2 })
  @Input(EntryChanged)
  changed(data: EntryChanged, options?: EmitOptions): Promise<void> {
    return emitted(data, options);
  }
}

/** A connected memory pub/sub named `main`. */
async function open(): Promise<PubsubMemory> {
  const pubsub = PubsubMemory.create().configure({}).attach();
  await pubsub.connect();
  return pubsub;
}

afterEach(async () => {
  await subscribers.stop();
  subscribers.$testReset();
  pubsubs.$testReset();
  logger.$testReset();
  got.length = 0;
  seen.length = 0;
});

describe('[7.1] subscriber', () => {
  it('[7.1.1] handles a message with its input, message and correlation id', async () => {
    const pubsub = await open();
    await subscribers.mount({ subscribers: [LocalCacheSubscriber] });
    await asl.run(
      'test',
      () => pubsub.publish('caches.entry-changed', { data: { key: 'order:1', revision: 1 } }),
      { correlationId: 'c-1' },
    );
    await pubsub.drain();
    expect(got).toHaveLength(1);
    expect(got[0]?.data).toBeInstanceOf(EntryChanged);
    expect(got[0]?.message.channel).toBe('caches.entry-changed');
    expect(got[0]?.correlationId).toBe('c-1');
  });

  it('[7.1.2] one subscription per method; patterns work', async () => {
    const pubsub = await open();
    await subscribers.mount({ subscribers: [LocalCacheSubscriber] });
    expect(subscribers.list().map((s) => s.channels)).toEqual([
      ['caches.entry-changed'],
      ['settings.*'],
    ]);
    await pubsub.publish('settings.level-changed', { data: {} });
    await pubsub.drain();
    expect(seen).toEqual([
      {
        system: 'memory',
        destination: 'settings.level-changed',
        inContext: false,
        inHandler: 'settings.level-changed',
      },
    ]);
  });

  it('[7.1.3] data that does not pass its input is logged and dropped', async () => {
    const pubsub = await open();
    const lines = logger.$testCapture();
    await subscribers.mount({ subscribers: [LocalCacheSubscriber] });
    await pubsub.publish('caches.entry-changed', { data: { key: 'order:3', revision: 'many' } });
    await pubsub.drain();
    expect(got).toHaveLength(0);
    expect(lines.map((l) => l.message)).toContain('a pub/sub message could not be handled');
  });

  it('[7.1.4] a subscriber class is a `subscriber` and is injectable', () => {
    expect(stereotypes.of(LocalCacheSubscriber)?.kind).toBe('subscriber');
    expect(container.get(LocalCacheSubscriber)).toBeInstanceOf(LocalCacheSubscriber);
  });

  it('[7.1.5] a missing connection stops the mount', async () => {
    await open();
    await expect(subscribers.mount({ subscribers: [ElsewhereSubscriber] })).rejects.toThrow(
      DeveloperError,
    );
  });

  it('[7.1.6] a channel handled by two methods of a class stops the mount', async () => {
    await open();
    await expect(subscribers.mount({ subscribers: [TwiceSubscriber] })).rejects.toThrow(
      expect.objectContaining({ code: 'leyyo.pubsub.duplicate-channel' }),
    );
  });
});

describe('[7.2] publisher', () => {
  it('[7.2.1] publishes its data with the version and headers', async () => {
    const pubsub = await open();
    await container
      .get(LocalCachePublisher)
      .changed({ key: 'order:2', revision: 2 }, { headers: { tenant: 't-1' } });
    const [sent] = pubsub.native.get('caches.entry-changed') ?? [];
    expect(JSON.parse(sent?.value ?? '')).toEqual({ key: 'order:2', revision: 2 });
    expect(sent?.headers['data-version']).toBe('2');
    expect(sent?.headers['tenant']).toBe('t-1');
  });

  it('[7.2.2] data that does not pass its input is not sent', async () => {
    const pubsub = await open();
    await expect(
      container
        .get(LocalCachePublisher)
        .changed({ key: 'order:4', revision: 'many' } as unknown as EntryChanged),
    ).rejects.toThrow(ValidationError);
    expect(pubsub.native.get('caches.entry-changed')).toBeUndefined();
  });

  it('[7.2.3] a publisher class is a `publisher`', () => {
    expect(stereotypes.of(LocalCachePublisher)?.kind).toBe('publisher');
  });

  it('[7.2.4] an @Emit method outside a publisher throws', () => {
    expect(() => emitted()).toThrow(DeveloperError);
  });
});
