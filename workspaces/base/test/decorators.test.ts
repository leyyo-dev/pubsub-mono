import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch } from '@leyyo/core/testing';
import {
  asl,
  container,
  DeveloperError,
  Field,
  Input,
  logger,
  messaging,
  NoInput,
  Output,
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
  @Field('leyyo.core.PlainText')
  key!: string;

  @Field('leyyo.core.Integer')
  revision!: number;
}

const got: { data: unknown; message: PubsubMessage; correlationId: string | undefined }[] = [];
const seen: Record<string, unknown>[] = [];

@Subscriber()
class LocalCacheSubscriber {
  @OnChannel('caches.entry-changed')
  @Input(EntryChanged)
  @Output('undefined')
  changed(data: EntryChanged, ctx: HandlerContext): Promise<void> {
    got.push({ data, message: ctx.get(CHANNEL_MESSAGE), correlationId: asl.correlationId });
    return Promise.resolve();
  }

  @OnChannel('settings.*')
  @NoInput()
  setting(_input: undefined, ctx: HandlerContext): Promise<void> {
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

describe('subscriber', () => {
  test('[pubsub-t53] handles a message with its input, message and correlation id', async () => {
    const pubsub = await open();
    await subscribers.mount({ subscribers: [LocalCacheSubscriber] });
    await asl.run(
      'test',
      () => pubsub.publish('caches.entry-changed', { data: { key: 'order:1', revision: 1 } }),
      { correlationId: 'c-1' },
    );
    await pubsub.drain();
    assert.equal(got.length, 1);
    assert.ok(got[0]?.data instanceof EntryChanged);
    assert.equal(got[0].message.channel, 'caches.entry-changed');
    assert.equal(got[0].correlationId, 'c-1');
  });

  test('[pubsub-t54] one subscription per method; patterns work', async () => {
    const pubsub = await open();
    await subscribers.mount({ subscribers: [LocalCacheSubscriber] });
    testMatch.same(
      subscribers.list().map((s) => s.channels),
      [['caches.entry-changed'], ['settings.*']],
    );
    await pubsub.publish('settings.level-changed', { data: {} });
    await pubsub.drain();
    testMatch.same(seen, [
      {
        system: 'memory',
        destination: 'settings.level-changed',
        inContext: false,
        inHandler: 'settings.level-changed',
      },
    ]);
  });

  test('[pubsub-t55] data that does not pass its input is logged and dropped', async () => {
    const pubsub = await open();
    const lines = logger.$testCapture();
    await subscribers.mount({ subscribers: [LocalCacheSubscriber] });
    await pubsub.publish('caches.entry-changed', { data: { key: 'order:3', revision: 'many' } });
    await pubsub.drain();
    assert.equal(got.length, 0);
    assert.ok(lines.map((l) => l.message).includes('a pub/sub message could not be handled'));
  });

  test('[pubsub-t56] a subscriber class is a `subscriber` and is injectable', () => {
    assert.equal(stereotypes.of(LocalCacheSubscriber)?.kind, 'subscriber');
    assert.ok(container.get(LocalCacheSubscriber) instanceof LocalCacheSubscriber);
  });

  test('[pubsub-t57] a missing connection stops the mount', async () => {
    await open();
    await assert.rejects(subscribers.mount({ subscribers: [ElsewhereSubscriber] }), DeveloperError);
  });

  test('[pubsub-t58] a channel handled by two methods of a class stops the mount', async () => {
    await open();
    await assert.rejects(
      subscribers.mount({ subscribers: [TwiceSubscriber] }),
      testMatch.error({ code: 'leyyo.pubsub.duplicate-channel' }),
    );
  });
});

describe('publisher', () => {
  test('[pubsub-t59] publishes its data with the version and headers', async () => {
    const pubsub = await open();
    await container
      .get(LocalCachePublisher)
      .changed({ key: 'order:2', revision: 2 }, { headers: { tenant: 't-1' } });
    const [sent] = pubsub.native.get('caches.entry-changed') ?? [];
    testMatch.same(JSON.parse(sent?.value ?? ''), { key: 'order:2', revision: 2 });
    assert.equal(sent?.headers['data-version'], '2');
    assert.equal(sent.headers['tenant'], 't-1');
  });

  test('[pubsub-t250] a caller of an @Emit method gives the deadline of its message', async () => {
    const pubsub = await open();
    await container
      .get(LocalCachePublisher)
      .changed({ key: 'order:3', revision: 3 }, { deadline: new Date('2030-01-02T03:04:05Z') });
    const [sent] = pubsub.native.get('caches.entry-changed') ?? [];
    assert.equal(sent?.headers['Deadline'], '2030-01-02T03:04:05.000Z');
  });

  test('[pubsub-t60] data that does not pass its input is not sent', async () => {
    const pubsub = await open();
    await assert.rejects(
      container
        .get(LocalCachePublisher)
        .changed({ key: 'order:4', revision: 'many' } as unknown as EntryChanged),
      ValidationError,
    );
    assert.equal(pubsub.native.get('caches.entry-changed'), undefined);
  });

  test('[pubsub-t61] a publisher class is a `publisher`', () => {
    assert.equal(stereotypes.of(LocalCachePublisher)?.kind, 'publisher');
  });

  test('[pubsub-t62] an @Emit method outside a publisher throws', () => {
    assert.throws(() => emitted(), DeveloperError);
  });
});
