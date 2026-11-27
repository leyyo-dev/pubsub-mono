import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  config,
  connections,
  defineUnit,
  Fqn,
  Input,
  lazyEntry,
  logger,
  Output,
  testResets,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import { OnChannel, PubsubHost, pubsubs, Subscriber, subscribers } from '@leyyo/pubsub';
import { PubsubMemory } from '@leyyo/pubsub/testing';

afterEach(async () => {
  await subscribers.stop();
  connections.$testReset();
  subscribers.$testReset();
  pubsubs.$testReset();
  config.$testReset();
  logger.$testReset();
  await testResets.$testRun();
});

/** What the lazy subscribers of this file got. */
const got: string[] = [];

/** The log line of a message whose handler failed. */
const FAILED = 'a pub/sub message could not be handled';

/** How a lazy unit's entry behaves when it is imported. */
type Define = (fqn: string, channel: string) => void;

/** Defines the subscriber class of a lazy subscriber, as its module would when imported. */
const defineSubscriber: Define = (fqn, channel) => {
  @Fqn(fqn)
  @Subscriber()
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

interface LazyUnit {
  readonly fqn: string;
  readonly channel: string;
  /** How many times the unit's entry was imported. */
  imports: number;
  /** Whether its module defined the class (it evaluates once, like a module). */
  isDefined: boolean;
}

let sequence = 0;

/**
 * Defines a unit whose entry defines the subscriber when it is imported, counting the imports.
 * Every call gives a new FQN and channel: the catalog and the registry are global.
 */
const lazyUnit = (define: Define = defineSubscriber): LazyUnit => {
  sequence++;
  const fqn = `test.lazy.Report${String(sequence)}Subscriber`;
  const channel = `reports.report${String(sequence)}-changed`;
  const unit: LazyUnit = { fqn, channel, imports: 0, isDefined: false };
  defineUnit(`test.lazy.Report${String(sequence)}Unit`, {
    entries: {
      [fqn]: async () => {
        unit.imports++;
        // A real import resolves later; the messages that come meanwhile share it.
        await testTool.settle(5);
        // A module evaluates once: a later import() finds it, as one imported before the start.
        if (!unit.isDefined) {
          define(fqn, channel);
          unit.isDefined = true;
        }
      },
    },
  });
  return unit;
};

describe('a lazy subscriber', () => {
  test('[pubsub-t175] subscribes at start without importing its class, which loads once on its first message; its declaration is checked where it is made and at start', async () => {
    config.load({ sources: [testTool.source()] });
    const lines = logger.$testCapture();
    const unit = lazyUnit();
    const byEntry = lazyUnit();
    subscribers.lazy(unit.fqn, { channels: [unit.channel] });
    subscribers.lazy(lazyEntry<object>(byEntry.fqn), { channels: [byEntry.channel] });
    const main = PubsubMemory.create().configure({ eager: false }).attach();
    const host = new PubsubHost();
    await host.connect();
    try {
      // An inbound user: the connection opened at start and both subscriptions run.
      assert.equal(main.isConnected, true);
      assert.equal(connections.find('pubsub', 'main')?.hasInbound, true);
      testMatch.same(
        subscribers
          .list()
          .map((s) => s.channels)
          .filter((c) => c[0]?.startsWith('reports.')),
        [[unit.channel], [byEntry.channel]],
      );
      testMatch.same([unit.imports, byEntry.imports], [0, 0]);

      await Promise.all(['a', 'b', 'c'].map((data) => main.publish(unit.channel, { data })));
      await main.drain();
      testMatch.same(got, ['a', 'b', 'c']);
      assert.equal(unit.imports, 1);
      assert.equal(lines.filter((l) => l.message === 'lazy subscriber loaded').length, 1);

      await main.publish(byEntry.channel, { data: 'd' });
      await main.drain();
      assert.equal(got.at(-1), 'd');
      testMatch.same([unit.imports, byEntry.imports], [1, 1]);
    } finally {
      await host.close();
    }

    // The checks of the declaration.
    await subscribers.stop();
    connections.$testReset();
    subscribers.$testReset();
    pubsubs.$testReset();
    const checked = lazyUnit();
    assert.equal(
      testTool.codeOf(() => {
        subscribers.lazy('not a fqn', { channels: ['caches.entry-changed'] });
      }),
      'leyyo.pubsub.invalid-subscriber',
    );
    assert.equal(
      testTool.codeOf(() => {
        subscribers.lazy(checked.fqn, { channels: [] });
      }),
      'leyyo.pubsub.no-channels',
    );
    subscribers.lazy(checked.fqn, { channels: [checked.channel] });
    assert.equal(
      testTool.codeOf(() => {
        subscribers.lazy(checked.fqn, { channels: [checked.channel] });
      }),
      'leyyo.pubsub.duplicate-subscriber',
    );
    subscribers.lazy('test.lazy.TypoSubscriber', { channels: ['reports.typo-changed'] });
    PubsubMemory.create().configure({}).attach();
    assert.equal(
      await testTool.rejectionCodeOf(new PubsubHost().connect()),
      'leyyo.pubsub.lazy-without-unit',
    );
    assert.equal(
      testTool.codeOf(() => {
        subscribers.lazy(lazyUnit().fqn, { channels: ['reports.late-changed'] });
      }),
      'leyyo.pubsub.lazy-after-start',
    );
    assert.equal(checked.imports, 0);
  });

  test('[pubsub-t176] a load that fails fails its message and the next one loads again; a wrong class fails its messages; one imported early is not mounted eagerly; options on its class stop the start', async () => {
    config.load({ sources: [testTool.source()] });
    const lines = logger.$testCapture();
    let isGone = true;
    const flaky = lazyUnit((fqn, channel) => {
      if (isGone) {
        throw new Error('Cannot find module ./report.subscriber.ts');
      }
      defineSubscriber(fqn, channel);
    });
    const noSubscriber = lazyUnit((fqn) => {
      @Fqn(fqn)
      class ReportBuilder {}
      return ReportBuilder;
    });
    const otherChannel = lazyUnit((fqn) => {
      defineSubscriber(fqn, 'reports.other-changed');
    });
    const early = lazyUnit();
    for (const unit of [flaky, noSubscriber, otherChannel, early]) {
      subscribers.lazy(unit.fqn, { channels: [unit.channel] });
    }
    // Imported before the start by other code: the lazy declaration still holds.
    defineSubscriber(early.fqn, early.channel);
    early.isDefined = true;
    const main = PubsubMemory.create().configure({}).attach();
    const host = new PubsubHost();
    await host.connect();
    try {
      // The early class subscribes once, as the lazy subscriber it is declared as.
      const channels = subscribers.list().flatMap((s) => s.channels);
      for (const unit of [flaky, noSubscriber, otherChannel, early]) {
        assert.equal(channels.filter((c) => c === unit.channel).length, 1, unit.fqn);
      }

      // At most once: a failed load is a failed message, logged and dropped.
      await main.publish(flaky.channel, { data: 'lost' });
      await main.drain();
      assert.equal(lines.filter((l) => l.message === FAILED).length, 1);
      assert.equal(flaky.imports, 1);
      isGone = false;
      await main.publish(flaky.channel, { data: 'kept' });
      await main.drain();
      assert.equal(got.at(-1), 'kept');
      assert.equal(flaky.imports, 2);

      for (const unit of [noSubscriber, otherChannel]) {
        await main.publish(unit.channel, { data: 'x' });
      }
      await main.drain();
      assert.equal(lines.filter((l) => l.message === FAILED).length, 3);
      assert.ok(!got.includes('x'));

      await main.publish(early.channel, { data: 'early' });
      await main.drain();
      assert.equal(got.at(-1), 'early');
    } finally {
      await host.close();
    }

    // A class with options on @Subscriber, imported before the start, stops it.
    await subscribers.stop();
    connections.$testReset();
    subscribers.$testReset();
    pubsubs.$testReset();
    const declaring = lazyUnit();
    @Fqn(declaring.fqn)
    @Subscriber({ pubsub: 'main' })
    class DeclaringSubscriber {
      @OnChannel(declaring.channel)
      @Input('string')
      @Output('undefined')
      changed(): Promise<void> {
        return Promise.resolve();
      }
    }
    assert.equal(DeclaringSubscriber.name, 'DeclaringSubscriber');
    subscribers.lazy(declaring.fqn, { channels: [declaring.channel] });
    PubsubMemory.create().configure({}).attach();
    assert.equal(
      await testTool.rejectionCodeOf(new PubsubHost().connect()),
      'leyyo.pubsub.lazy-declared-twice',
    );
  });
});
