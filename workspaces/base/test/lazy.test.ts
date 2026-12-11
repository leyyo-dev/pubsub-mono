import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  Config,
  ConfigLoadError,
  config,
  connections,
  type ConnectionDirection,
  Field,
  type HookSet,
  Input,
  logger,
  Output,
  testResets,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  OnChannel,
  type PubsubHook,
  PubsubHost,
  type PubsubOptions,
  pubsubs,
  type PubsubSettings,
  PubsubSetup,
  PubsubUnavailableError,
  Subscriber,
  subscribers,
} from '@leyyo/pubsub';
import { PubsubMemory, type PubsubMemoryOptions } from '@leyyo/pubsub/testing';
import { FlakyPubsub, RefusingPubsub } from './fixtures/flaky.ts';

afterEach(async () => {
  await reset();
});

/** Back to a process without connections, subscribers or config. */
async function reset(): Promise<void> {
  vi.useRealTimers();
  await subscribers.stop();
  connections.$testReset();
  subscribers.$testReset();
  pubsubs.$testReset();
  config.$testReset();
  await testResets.$testRun();
}

/** What the subscribers of this file got. */
const got: string[] = [];

@Config('pubsub.test.LazyMemoryConfig', { prefix: 'PUBSUB_LAZY_MEMORY', onDemand: true })
class LazyMemoryConfig implements PubsubOptions {
  @Field('leyyo.core.Integer')
  maxPending!: number;
}

/** A memory pub/sub that reads `PUBSUB_LAZY_MEMORY_*`, like a driver with a config class. */
class LazyMemory extends PubsubMemory {
  static createLazy(name?: string): PubsubSetup<LazyMemory, PubsubMemoryOptions> {
    return new PubsubSetup<LazyMemory, PubsubMemoryOptions>(
      name,
      (settings, n, _library, hooks) => new LazyMemory(n, settings, hooks),
      LazyMemoryConfig,
    );
  }

  protected constructor(
    name: string,
    settings: PubsubSettings<PubsubMemoryOptions, PubsubMemoryOptions>,
    hooks?: HookSet<PubsubHook>,
  ) {
    super(name, settings, hooks);
  }
}

/** A memory pub/sub of a driver that only publishes. */
class SendOnlyMemory extends PubsubMemory {
  static override direction: ConnectionDirection = 'outbound';

  static createSendOnly(name?: string): PubsubSetup<SendOnlyMemory, PubsubMemoryOptions> {
    return new PubsubSetup<SendOnlyMemory, PubsubMemoryOptions>(
      name,
      (settings, n, _library, hooks) => new SendOnlyMemory(n, settings, hooks),
      undefined,
    );
  }

  protected constructor(
    name: string,
    settings: PubsubSettings<PubsubMemoryOptions, PubsubMemoryOptions>,
    hooks?: HookSet<PubsubHook>,
  ) {
    super(name, settings, hooks);
  }
}

describe('connections opened on their first use', () => {
  test('[pubsub-t164] a connection without subscribers stays closed at start, healthy while optional, and opens on its first publish, once for concurrent ones; a required one is opened by its check', async () => {
    config.load({ sources: [testTool.source()] });
    const infra = testTool.infra();
    const main = RefusingPubsub.refusing().configure({ eager: false }).optional().attach();
    const needed = PubsubMemory.create('needed').configure({ eager: false }).attach();
    const host = new PubsubHost();
    await host.connect();
    try {
      assert.equal(main.isConnected, false);
      assert.equal(connections.find('pubsub', 'main')?.isIdle, true);
      const check = infra.checks.get('pubsub-main');
      assert.ok(check !== undefined);
      testMatch.same(await check.check(new AbortController().signal), {
        status: 'UP',
        details: { connection: 'idle' },
      });
      let release = (): void => undefined;
      main.openGate = new Promise<void>((resolve) => {
        release = resolve;
      });
      const open = vi.spyOn(main, 'connect');
      const sends = [1, 2, 3].map((i) => main.publish('orders.order-created', { data: i }));
      release();
      await Promise.all(sends);
      assert.equal(main.isConnected, true);
      // One open of the connection: `connect` is called by its first use only.
      assert.equal(open.mock.calls.length, 1);
      assert.equal(main.native.get('orders.order-created')?.length, 3);
      assert.equal(connections.find('pubsub', 'main')?.isIdle, false);
      await check.check(new AbortController().signal);
      // A required connection left idle is opened by its check, so a server that is down reads
      // DOWN before the first call.
      assert.equal(needed.isConnected, false);
      // A ping resolves with nothing: the check holds.
      assert.equal(
        await infra.checks.get('pubsub-needed')?.check(new AbortController().signal),
        undefined,
      );
      assert.equal(needed.isConnected, true);
    } finally {
      await host.close();
    }
  });

  test('[pubsub-t165] a wrong config still stops the start of a connection that would open later; a subscriber on a driver that only publishes is a developer error at start', async () => {
    config.load({ sources: [testTool.source({ PUBSUB_LAZY_MEMORY_MAX_PENDING: 'many' })] });
    const lazy = LazyMemory.createLazy().configure(LazyMemoryConfig).attach();
    await assert.rejects(new PubsubHost().connect(), ConfigLoadError);
    assert.equal(lazy.isConnected, false);
    await reset();
    config.load({ sources: [testTool.source()] });
    @Subscriber({ pubsub: 'events' })
    class AuditSubscriber {
      @OnChannel('audits.entry-written')
      @Input('string')
      @Output('undefined')
      written(data: string): Promise<void> {
        got.push(data);
        return Promise.resolve();
      }
    }
    assert.equal(AuditSubscriber.name, 'AuditSubscriber');
    const events = SendOnlyMemory.createSendOnly('events').configure({}).attach();
    assert.equal(events.direction, 'outbound');
    assert.equal(PubsubMemory.create('other').configure({}).attach().direction, 'mixed');
    assert.equal(
      await testTool.rejectionCodeOf(new PubsubHost().connect()),
      'leyyo.core.connections.inbound-on-outbound',
    );
    assert.equal(events.isConnected, false);
  });

  // After pubsub-t165: its subscriber stays in the registry, bound to the connection `events`.
  test('[pubsub-t166] a connection with a subscriber opens at start, so does an eager one; PUBSUB_EAGER wins over the connection', async () => {
    config.load({ sources: [testTool.source()] });
    const events = PubsubMemory.create('events').configure({}).attach();
    const eager = PubsubMemory.create('eager').configure({ eager: true }).attach();
    const lazy = PubsubMemory.create('lazy').configure({ eager: false }).attach();
    const host = new PubsubHost();
    await host.connect();
    testMatch.same([events.isConnected, eager.isConnected, lazy.isConnected], [true, true, false]);
    assert.equal(subscribers.list().length, 1);
    assert.equal(connections.find('pubsub', 'events')?.hasInbound, true);
    await events.publish('audits.entry-written', { data: 'first' });
    await events.drain();
    testMatch.same(got, ['first']);
    await host.close();
    await reset();
    config.load({ sources: [testTool.source({ PUBSUB_EAGER: 'false' })] });
    const forced = PubsubMemory.create('eager').configure({ eager: true }).attach();
    const area = PubsubMemory.create('events').configure({}).attach();
    const off = new PubsubHost();
    await off.connect();
    // `events` has a subscriber, so it opens; `eager` gave way to PUBSUB_EAGER=false.
    testMatch.same([area.isConnected, forced.isConnected], [true, false]);
    await off.close();
    await reset();
    config.load({ sources: [testTool.source({ PUBSUB_EAGER: 'on' })] });
    PubsubMemory.create('events').configure({}).attach();
    const every = PubsubMemory.create('lazy').configure({ eager: false }).attach();
    const on = new PubsubHost();
    await on.connect();
    assert.equal(every.isConnected, true);
    await on.close();
  });

  // After pubsub-t166: the subscriber of pubsub-t165 is still bound to the connection `events`.
  test('[pubsub-t167] held-back subscribers do not start at start, are logged once and shown in the health check until subscribers.start; PUBSUB_LISTENERS=off wins', async () => {
    config.load({ sources: [testTool.source()] });
    const infra = testTool.infra();
    const lines = logger.$testCapture();
    const events = PubsubMemory.create('events')
      .configure({ listeners: false, eager: false })
      .optional()
      .attach();
    const host = new PubsubHost();
    await host.connect();
    try {
      assert.equal(events.isConnected, false);
      assert.equal(subscribers.list().length, 0);
      testMatch.same(subscribers.held(), ['AuditSubscriber']);
      testMatch.same(subscribers.held('other'), []);
      const held = lines.filter((l) => l.message.startsWith('subscribers held back'));
      assert.equal(held.length, 1);
      const [line] = held;
      assert.ok(line !== undefined);
      assert.equal(line.level, 'info');
      testMatch.like(line.fields, { pubsub: 'events', subscribers: ['AuditSubscriber'] });
      const check = infra.checks.get('pubsub-events');
      assert.ok(check !== undefined);
      testMatch.same(await check.check(new AbortController().signal), {
        status: 'UP',
        details: { connection: 'idle', held: ['AuditSubscriber'] },
      });
      await subscribers.start('events');
      assert.equal(events.isConnected, true);
      assert.equal(subscribers.list().length, 1);
      testMatch.same(subscribers.held(), []);
      assert.equal(connections.find('pubsub', 'events')?.hasInbound, true);
      await events.publish('audits.entry-written', { data: 'held' });
      await events.drain();
      testMatch.same(got.at(-1), 'held');
    } finally {
      await host.close();
    }
    await reset();
    // PUBSUB_LISTENERS=off holds the subscribers of every connection back, over its own setting.
    config.load({ sources: [testTool.source({ PUBSUB_LISTENERS: 'off' })] });
    const area = testTool.infra();
    const listening = PubsubMemory.create('events')
      .configure({ listeners: true, eager: false })
      .attach();
    const offHost = new PubsubHost();
    await offHost.connect();
    try {
      assert.equal(listening.isConnected, false);
      testMatch.same(subscribers.held('events'), ['AuditSubscriber']);
      // Opened by a publish, the connection is checked as usual; the held subscriber is in the details.
      await listening.publish('audits.entry-written', { data: 'sent' });
      const check = area.checks.get('pubsub-events');
      assert.ok(check !== undefined);
      testMatch.same(await check.check(new AbortController().signal), {
        status: 'UP',
        details: { held: ['AuditSubscriber'] },
      });
      await subscribers.start();
      assert.equal(subscribers.list().length, 1);
    } finally {
      await offHost.close();
    }
  });

  // After pubsub-t167: the subscriber of pubsub-t165 is still bound to the connection `events`.
  test('[pubsub-t171] a first open that fails: a required connection fails the call as unavailable and opens again on its next use; an optional one is marked down, fails at once and is opened again in the background', async () => {
    config.load({ sources: [testTool.source()] });
    const main = FlakyPubsub.flaky().configure({ eager: false }).attach();
    PubsubMemory.create('events').configure({}).attach();
    const open = vi.spyOn(main, 'connect');
    const host = new PubsubHost();
    await host.connect();
    try {
      assert.equal(main.isConnected, false);
      main.failOpen = new Error('connection refused');
      await assert.rejects(
        main.publish('orders.order-created', { data: 1 }),
        PubsubUnavailableError,
      );
      assert.equal(main.isConnected, false);
      // A required connection is not failed at once: its next use reaches the server again.
      await assert.rejects(
        main.publish('orders.order-created', { data: 2 }),
        PubsubUnavailableError,
      );
      assert.equal(open.mock.calls.length, 2);
      main.failOpen = undefined;
      await main.publish('orders.order-created', { data: 3 });
      assert.equal(main.isConnected, true);
      assert.equal(open.mock.calls.length, 3);
      assert.equal(connections.find('pubsub', 'main')?.isUp, true);
      // Only the last publish reached the server.
      assert.equal(main.native.get('orders.order-created')?.length, 1);
    } finally {
      await host.close();
    }
    await reset();
    config.load({ sources: [testTool.source()] });
    vi.useFakeTimers();
    const audit = FlakyPubsub.flaky('audit').configure({ eager: false }).optional().attach();
    PubsubMemory.create('events').configure({}).attach();
    const opens = vi.spyOn(audit, 'connect');
    const optionalHost = new PubsubHost();
    await optionalHost.connect();
    try {
      assert.equal(audit.isConnected, false);
      assert.equal(connections.find('pubsub', 'audit')?.isIdle, true);
      audit.failOpen = new Error('connection refused');
      await assert.rejects(
        audit.publish('audits.entry-written', { data: 1 }),
        PubsubUnavailableError,
      );
      const connection = connections.find('pubsub', 'audit');
      assert.equal(connection?.isUp, false);
      // Known to be down: the next use fails at once, without an open.
      await assert.rejects(
        audit.publish('audits.entry-written', { data: 2 }),
        PubsubUnavailableError,
      );
      assert.equal(opens.mock.calls.length, 1);
      audit.failOpen = undefined;
      await vi.advanceTimersByTimeAsync(1000);
      assert.equal(connection.isUp, true);
      assert.equal(audit.isConnected, true);
      await audit.publish('audits.entry-written', { data: 3 });
      assert.equal(audit.native.get('audits.entry-written')?.length, 1);
    } finally {
      await optionalHost.close();
    }
  });

  test('[pubsub-t172] a first ping opens a connection left for its first use, once for concurrent pings', async () => {
    config.load({ sources: [testTool.source()] });
    const main = RefusingPubsub.refusing().configure({ eager: false }).attach();
    PubsubMemory.create('events').configure({}).attach();
    const host = new PubsubHost();
    await host.connect();
    try {
      assert.equal(main.isConnected, false);
      assert.equal(connections.find('pubsub', 'main')?.isIdle, true);
      const open = vi.spyOn(main, 'connect');
      let release = (): void => undefined;
      main.openGate = new Promise<void>((resolve) => {
        release = resolve;
      });
      const pings = [main.ping(), main.ping()];
      release();
      await Promise.all(pings);
      assert.equal(main.isConnected, true);
      assert.equal(open.mock.calls.length, 1);
      assert.equal(connections.find('pubsub', 'main')?.isIdle, false);
      assert.equal(connections.find('pubsub', 'main')?.isUp, true);
    } finally {
      await host.close();
    }
  });

  test('[pubsub-t173] a memory connection opens at start, so its native reads at once; eager: false or PUBSUB_EAGER=false leave it for its first use', async () => {
    config.load({ sources: [testTool.source()] });
    const memory = PubsubMemory.create('memory').configure({}).attach();
    const lazy = PubsubMemory.create('lazy').configure({ eager: false }).attach();
    // The subscriber of pubsub-t165 is still bound to the connection `events`.
    PubsubMemory.create('events').configure({}).attach();
    assert.equal(memory.$leyyo.isEager(), true);
    assert.equal(lazy.$leyyo.isEager(), false);
    const host = new PubsubHost();
    await host.connect();
    try {
      assert.equal(memory.isConnected, true);
      assert.equal(connections.find('pubsub', 'memory')?.isIdle, false);
      assert.equal(memory.native.size, 0);
      assert.equal(lazy.isConnected, false);
    } finally {
      await host.close();
    }
    await reset();

    // The area's key still wins over the default of the memory driver.
    config.load({ sources: [testTool.source({ PUBSUB_EAGER: 'false' })] });
    const held = PubsubMemory.create('held').configure({}).attach();
    assert.equal(held.$leyyo.isEager(), false);
  });

  test('[pubsub-t174] the native store of a memory connection is a developer error while it is not open, before the first open and after the close', async () => {
    config.load({ sources: [testTool.source()] });
    const lazy = PubsubMemory.create('lazy').configure({ eager: false }).attach();
    PubsubMemory.create('events').configure({}).attach();
    const host = new PubsubHost();
    await host.connect();
    try {
      assert.equal(lazy.isConnected, false);
      assert.equal(
        testTool.codeOf(() => lazy.native),
        'leyyo.pubsub.not-open',
      );
      await lazy.publish('orders.order-created', { data: 1 });
      assert.equal(lazy.native.size, 1);
    } finally {
      await host.close();
    }
    assert.equal(
      testTool.codeOf(() => lazy.native),
      'leyyo.pubsub.not-open',
    );
  });
});
