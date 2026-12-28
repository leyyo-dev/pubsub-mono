import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  catalog,
  config,
  connections,
  developerWarnings,
  Fqn,
  Input,
  Lazy,
  lazyRecords,
  logger,
  Output,
  testResets,
  type AnyClass,
  type LazyRecord,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  OnChannel,
  PubsubHost,
  pubsubs,
  Subscriber,
  subscribers,
  type SubscriberOptions,
} from '@leyyo/pubsub';
import { PubsubMemory } from '@leyyo/pubsub/testing';

/**
 * Sets up the connection `other` too: the class of [pubsub-t180], loaded, stays in the registry and
 * mounts as a decorated subscriber on it in the later tests.
 */
const attachOther = (): void => {
  PubsubMemory.create('other').configure({}).attach();
};

afterEach(async () => {
  await subscribers.stop();
  connections.$testReset();
  subscribers.$testReset();
  pubsubs.$testReset();
  config.$testReset();
  catalog.$testReset();
  developerWarnings.$testReset();
  logger.$testReset();
  await testResets.$testRun();
});

/** The log line of a message whose handler failed. */
const FAILED = 'a pub/sub message could not be handled';

/** What the recorded subscribers of this file got. */
const got: string[] = [];

/** The declaration of a subscriber class: the options of `@Subscriber` and its one channel. */
interface Declaration {
  readonly options: SubscriberOptions;
  readonly channel: string;
}

/** Defines the class of a `@Lazy()` subscriber under an FQN, as its module would when imported. */
const defineSubscriber = (fqn: string, { options, channel }: Declaration): AnyClass => {
  @Fqn(fqn)
  @Lazy()
  @Subscriber(options)
  class ReportSubscriber {
    @OnChannel(channel)
    @Input('string')
    @Output('undefined')
    changed(data: string): Promise<void> {
      got.push(data);
      return Promise.resolve();
    }
  }
  return ReportSubscriber;
};

/** The `data` of a subscriber's record, as `leyyo extract` writes it. */
const dataOf = ({ options, channel }: Declaration): LazyRecord['data'] => ({
  options,
  methods: [{ member: 'changed', args: [channel] }],
});

interface RecordedSubscriber {
  readonly fqn: string;
  readonly channel: string;
  /** How many times its file was imported. */
  loads: number;
}

let sequence = 0;

/**
 * Registers the record of a `@Lazy()` subscriber, as `src/leyyo/gen/lazy.ts` does: `recorded` is
 * what `leyyo extract` read from the class, `declared` what the class declares when it is imported
 * (they differ for a stale record). Every call gives a new FQN and channel: the catalog and the
 * registry are global.
 */
const recordedSubscriber = (
  recorded: (channel: string) => Declaration,
  declared: (channel: string) => Declaration = recorded,
): RecordedSubscriber => {
  sequence++;
  const fqn = `test.lazy-record.Report${String(sequence)}Subscriber`;
  const channel = `reports.report${String(sequence)}-changed`;
  const subscriber: RecordedSubscriber = { fqn, channel, loads: 0 };
  let isDefined = false;
  const data = dataOf(recorded(channel));
  lazyRecords.register({
    fqn,
    kind: 'subscriber',
    file: `src/report-${String(sequence)}.subscriber.ts`,
    data,
    hash: lazyRecords.hashOf('subscriber', data),
    load: async () => {
      subscriber.loads++;
      await testTool.settle(5);
      // A module evaluates once.
      if (!isDefined) {
        defineSubscriber(fqn, declared(channel));
        isDefined = true;
      }
    },
  });
  return subscriber;
};

/** The stale-record warnings about the FQN among the captured lines. */
const staleOf = (lines: ReturnType<typeof logger.$testCapture>, fqn: string): number =>
  lines.filter(
    (l) => l.error?.code === 'leyyo.core.lazy.stale.record' && l.error.params?.['fqn'] === fqn,
  ).length;

describe('a subscriber of @Lazy()', () => {
  test('[pubsub-t180] subscribes from its record at start on the connection of its class, and its file loads once on its first message', async () => {
    config.load({ sources: [testTool.source()] });
    const lines = logger.$testCapture();
    const subscriber = recordedSubscriber((channel) => ({ options: { pubsub: 'other' }, channel }));
    const main = PubsubMemory.create().configure({ eager: false }).attach();
    const other = PubsubMemory.create('other').configure({ eager: false }).attach();
    const host = new PubsubHost();
    await host.connect();
    try {
      // The connection of its @Subscriber opened at start for it; the main one has no subscriber.
      assert.equal(other.isConnected, true);
      assert.equal(connections.find('pubsub', 'other')?.hasInbound, true);
      assert.equal(main.isConnected, false);
      testMatch.same(
        subscribers.list().map((s) => s.channels),
        [[subscriber.channel]],
      );
      assert.equal(subscriber.loads, 0);

      await Promise.all(['a', 'b', 'c'].map((data) => other.publish(subscriber.channel, { data })));
      await other.drain();
      testMatch.same(got.slice(-3).sort(), ['a', 'b', 'c']);
      assert.equal(subscriber.loads, 1);
      assert.equal(lines.filter((l) => l.message === 'lazy subscriber loaded').length, 1);
      assert.equal(staleOf(lines, subscriber.fqn), 0);
    } finally {
      await host.close();
    }
  });

  test('[pubsub-t181] a stale record warns and fails the messages of a channel its class no longer handles; a class loaded at start is mounted eagerly; a second declaration or a record without a channel stops the start', async () => {
    config.load({ sources: [testTool.source()] });
    const lines = logger.$testCapture();
    // `leyyo extract` was not run after the channel of the class changed.
    const stale = recordedSubscriber(
      (channel) => ({ options: {}, channel }),
      () => ({ options: {}, channel: 'reports.other-changed' }),
    );
    const main = PubsubMemory.create().configure({}).attach();
    attachOther();
    const host = new PubsubHost();
    await host.connect();
    try {
      await main.publish(stale.channel, { data: 'x' });
      await main.drain();
      assert.equal(stale.loads, 1);
      assert.equal(staleOf(lines, stale.fqn), 1);
      // Not passed unhandled: a failed message, logged and dropped.
      const failed = lines.filter((l) => l.message === FAILED);
      assert.equal(failed.length, 1);
      assert.equal(failed[0]?.error?.code, 'leyyo.pubsub.lazy-channels-mismatch');
    } finally {
      await host.close();
    }

    // Loaded at start (`LEYYO_LAZY=off`, or imported by other code): mounted from its class, with
    // the channel of the class, and its record compared with it there.
    await subscribers.stop();
    connections.$testReset();
    subscribers.$testReset();
    pubsubs.$testReset();
    const loaded = recordedSubscriber(
      (channel) => ({ options: {}, channel }),
      (channel) => ({ options: {}, channel: `${channel}-declared` }),
    );
    await catalog.resolve(loaded.fqn);
    const second = PubsubMemory.create().configure({}).attach();
    attachOther();
    const again = new PubsubHost();
    await again.connect();
    try {
      const channels = subscribers.list().flatMap((s) => s.channels);
      assert.equal(channels.includes(`${loaded.channel}-declared`), true, channels.join());
      assert.equal(channels.includes(loaded.channel), false, channels.join());
      assert.equal(staleOf(lines, loaded.fqn), 1);
      await second.publish(`${loaded.channel}-declared`, { data: 'eager' });
      await second.drain();
      assert.equal(got.at(-1), 'eager');
      assert.equal(loaded.loads, 1);
    } finally {
      await again.close();
    }

    await subscribers.stop();
    connections.$testReset();
    subscribers.$testReset();
    pubsubs.$testReset();
    const twice = recordedSubscriber((channel) => ({ options: {}, channel }));
    subscribers.lazy(twice.fqn, { channels: [twice.channel] });
    PubsubMemory.create().configure({}).attach();
    attachOther();
    assert.equal(
      await testTool.rejectionCodeOf(new PubsubHost().connect()),
      'leyyo.pubsub.duplicate-subscriber',
    );
    assert.equal(twice.loads, 0);

    await subscribers.stop();
    connections.$testReset();
    subscribers.$testReset();
    pubsubs.$testReset();
    catalog.$testReset();
    const data = { options: {}, methods: [] };
    lazyRecords.register({
      fqn: 'test.lazy-record.EmptySubscriber',
      kind: 'subscriber',
      file: 'src/empty.subscriber.ts',
      data,
      hash: lazyRecords.hashOf('subscriber', data),
      load: () => Promise.resolve(),
    });
    PubsubMemory.create().configure({}).attach();
    attachOther();
    assert.equal(
      await testTool.rejectionCodeOf(new PubsubHost().connect()),
      'leyyo.pubsub.no-channels',
    );
  });
});
