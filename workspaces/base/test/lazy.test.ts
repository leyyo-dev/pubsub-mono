import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  Config,
  ConfigLoadError,
  config,
  connections,
  Field,
  type HookSet,
  testResets,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  type PubsubHook,
  PubsubHost,
  type PubsubOptions,
  pubsubs,
  type PubsubSettings,
  PubsubSetup,
  PubsubUnavailableError,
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

describe('connections opened on their first use', () => {
  test('[pubsub-t165] a wrong config still stops the start of a connection that would open later', async () => {
    config.load({ sources: [testTool.source({ PUBSUB_LAZY_MEMORY_MAX_PENDING: 'many' })] });
    const lazy = LazyMemory.createLazy().configure(LazyMemoryConfig).attach();
    await assert.rejects(new PubsubHost().connect(), ConfigLoadError);
    assert.equal(lazy.isConnected, false);
  });

  test('[pubsub-t166] an eager connection opens at start; PUBSUB_EAGER wins over the connection either way', async () => {
    config.load({ sources: [testTool.source()] });
    const eager = PubsubMemory.create('eager').configure({ eager: true }).attach();
    const lazy = PubsubMemory.create('lazy').configure({ eager: false }).attach();
    const host = new PubsubHost();
    await host.connect();
    testMatch.same([eager.isConnected, lazy.isConnected], [true, false]);
    await host.close();
    await reset();
    config.load({ sources: [testTool.source({ PUBSUB_EAGER: 'false' })] });
    const forced = PubsubMemory.create('eager').configure({ eager: true }).attach();
    const off = new PubsubHost();
    await off.connect();
    assert.equal(forced.isConnected, false);
    await off.close();
    await reset();
    config.load({ sources: [testTool.source({ PUBSUB_EAGER: 'on' })] });
    const every = PubsubMemory.create('lazy').configure({ eager: false }).attach();
    const on = new PubsubHost();
    await on.connect();
    assert.equal(every.isConnected, true);
    await on.close();
  });

  test('[pubsub-t171] an optional connection whose first open fails is marked down, fails at once and is opened again in the background', async () => {
    config.load({ sources: [testTool.source()] });
    vi.useFakeTimers();
    const audit = FlakyPubsub.flaky('audit').configure({ eager: false }).optional().attach();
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

  test('[pubsub-t174] the native store of a memory connection opened on its first use is a developer error again after the close', async () => {
    config.load({ sources: [testTool.source()] });
    const lazy = PubsubMemory.create('lazy').configure({ eager: false }).attach();
    const host = new PubsubHost();
    await host.connect();
    try {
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
