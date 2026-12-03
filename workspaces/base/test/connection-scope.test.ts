import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { Config, config, connections, Field, testResets, type HookSet } from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  OnChannel,
  PubsubConnectionScopeItems,
  PubsubHost,
  PubsubSetup,
  pubsubs,
  Subscriber,
  subscribers,
  type PubsubConnectionScope,
  type PubsubHook,
  type PubsubSettings,
} from '@leyyo/pubsub';
import { PubsubMemory, type PubsubMemoryOptions } from '@leyyo/pubsub/testing';
import en from '../src/assets/i18n/en.json' with { type: 'json' };

afterEach(async () => {
  await reset();
});

/** Back to a process without pubsubs, connections, subscribers or config. */
async function reset(): Promise<void> {
  await subscribers.stop();
  connections.$testReset();
  subscribers.$testReset();
  pubsubs.$testReset();
  config.$testReset();
  await testResets.$testRun();
}

@Config('pubsub.test.ScopedMemoryConfig', { prefix: 'PUBSUB_SCOPED_MEMORY', onDemand: true })
class ScopedMemoryConfig implements PubsubMemoryOptions {
  @Field('boolean')
  eager!: boolean;
}

/**
 * A memory pub/sub with a config whose options ask for a client per request, as a driver that turns
 * its config's values (`toOptions`) might.
 */
class ScopedMemory extends PubsubMemory {
  static scoped(name?: string): PubsubSetup<ScopedMemory, PubsubMemoryOptions, ScopedMemoryConfig> {
    return new PubsubSetup<ScopedMemory, PubsubMemoryOptions, ScopedMemoryConfig>(
      name,
      (settings, n, _library, hooks) => new ScopedMemory(n, settings, hooks),
      ScopedMemoryConfig,
    );
  }

  protected constructor(
    name: string,
    settings: PubsubSettings<PubsubMemoryOptions, ScopedMemoryConfig>,
    hooks?: HookSet<PubsubHook>,
  ) {
    super(name, settings, hooks);
  }

  protected override toOptions(values: ScopedMemoryConfig): PubsubMemoryOptions {
    return { eager: values.eager, connectionScope: 'request' };
  }
}

/** A memory pub/sub with a config whose driver runs per request, as an edge driver would. */
class ScopedEdgeMemory extends ScopedMemory {
  static scopedEdge(
    name?: string,
  ): PubsubSetup<ScopedEdgeMemory, PubsubMemoryOptions, ScopedMemoryConfig> {
    return new PubsubSetup<ScopedEdgeMemory, PubsubMemoryOptions, ScopedMemoryConfig>(
      name,
      (settings, n, _library, hooks) => new ScopedEdgeMemory(n, settings, hooks),
      ScopedMemoryConfig,
    );
  }

  protected override get connectionScopes(): readonly PubsubConnectionScope[] {
    return ['process', 'request'];
  }
}

/** A memory pub/sub that opens a client per request, as an edge driver would. */
class EdgeMemory extends PubsubMemory {
  static edge(name?: string): PubsubSetup<EdgeMemory, PubsubMemoryOptions> {
    return new PubsubSetup<EdgeMemory, PubsubMemoryOptions>(
      name,
      (settings, n, _library, hooks) => new EdgeMemory(n, settings, hooks),
      undefined,
    );
  }

  protected override get connectionScopes(): readonly PubsubConnectionScope[] {
    return ['process', 'request'];
  }
}

describe('connection scope', () => {
  test('[pubsub-t187] a connection runs for the process; a driver without request refuses it at attach, or at start from a config; the lazy open stays', async () => {
    config.load({ sources: [testTool.source()] });
    const main = PubsubMemory.create('main').configure({}).attach();
    const given = PubsubMemory.create('given')
      .configure({ connectionScope: 'process', eager: false })
      .attach();
    assert.equal(main.connectionScope, 'process');
    assert.equal(given.connectionScope, 'process');
    // The scope does not change when a connection opens (dsr.3.8): read at start, opened on use.
    const host = new PubsubHost();
    await host.connect();
    assert.equal(main.isConnected, true);
    assert.equal(given.isConnected, false);
    await given.publish('orders.order-created', { data: 1 });
    assert.equal(given.isConnected, true);
    await host.close();
    assert.equal(
      testTool.codeOf(() =>
        PubsubMemory.create('edge').configure({ connectionScope: 'request' }).attach(),
      ),
      'leyyo.pubsub.unsupported-scope',
    );

    await reset();
    ScopedMemory.scoped().configure(ScopedMemoryConfig).attach();
    config.load({ sources: [testTool.source({ PUBSUB_SCOPED_MEMORY_EAGER: 'false' })] });
    assert.equal(
      await testTool.rejectionCodeOf(new PubsubHost().connect()),
      'leyyo.pubsub.unsupported-scope',
    );
  });

  test('[pubsub-t188] a driver that runs per request takes the request scope, never eager (not even by default) nor under a subscriber, subscribe or iterate; every scope has a text', async () => {
    config.load({ sources: [testTool.source()] });
    const edge = EdgeMemory.edge('edge')
      .configure({ connectionScope: 'request', eager: false })
      .attach();
    assert.equal(edge.connectionScope, 'request');
    const host = new PubsubHost();
    await host.connect();
    assert.equal(edge.isConnected, false);
    await edge.publish('orders.order-created', { data: 1 });
    assert.equal(edge.isConnected, true);
    await host.close();

    const texts = (en as Record<string, Record<string, string> | undefined>)[
      'leyyo.pubsub.PubsubConnectionScope'
    ];
    testMatch.same(Object.keys(texts ?? {}).sort(), [...PubsubConnectionScopeItems].sort());

    // Eager with request: refused at attach, and at start from the driver's key or PUBSUB_EAGER.
    await reset();
    assert.equal(
      testTool.codeOf(() =>
        EdgeMemory.edge('edge').configure({ connectionScope: 'request', eager: true }).attach(),
      ),
      'leyyo.pubsub.eager-request',
    );
    await reset();
    ScopedEdgeMemory.scopedEdge().configure(ScopedMemoryConfig).attach();
    config.load({ sources: [testTool.source({ PUBSUB_SCOPED_MEMORY_EAGER: 'true' })] });
    assert.equal(
      await testTool.rejectionCodeOf(new PubsubHost().connect()),
      'leyyo.pubsub.eager-request',
    );
    await reset();
    EdgeMemory.edge('edge').configure({ connectionScope: 'request' }).attach();
    config.load({ sources: [testTool.source({ PUBSUB_EAGER: 'true' })] });
    assert.equal(
      await testTool.rejectionCodeOf(new PubsubHost().connect()),
      'leyyo.pubsub.eager-request',
    );

    // The driver's default eagerness (on for the memory driver) is ignored under request: the
    // connection never opens at start.
    await reset();
    config.load({ sources: [testTool.source()] });
    const lazy = EdgeMemory.edge('edge').configure({ connectionScope: 'request' }).attach();
    const lazyHost = new PubsubHost();
    await lazyHost.connect();
    assert.equal(lazy.isConnected, false);
    // Listening on it directly: subscribe in pull mode and iterate are refused like the subscriber
    // pool; a subscription in push mode never listens, so it stays.
    const handler = (): Promise<void> => Promise.resolve();
    assert.equal(
      await testTool.rejectionCodeOf(lazy.subscribe({ channels: 'orders.order-created', handler })),
      'leyyo.pubsub.request-inbound',
    );
    assert.equal(
      await testTool.rejectionCodeOf(lazy.iterate('orders.order-created')),
      'leyyo.pubsub.request-inbound',
    );
    const pushed = await lazy.subscribe({
      channels: 'orders.order-created',
      mode: 'push',
      handler,
    });
    assert.deepEqual(pushed.channels, ['orders.order-created']);
    await pushed.stop();
    await lazyHost.close();

    // A subscriber on a connection of the request scope: refused at start. Last: the class
    // stays registered.
    await reset();
    config.load({ sources: [testTool.source()] });
    EdgeMemory.edge('edge').configure({ connectionScope: 'request', eager: false }).attach();
    @Subscriber({ pubsub: 'edge' })
    class EdgeSubscriber {
      @OnChannel('orders.order-created')
      seen(): Promise<void> {
        return Promise.resolve();
      }
    }
    assert.equal(
      await testTool.rejectionCodeOf(new PubsubHost().connect()),
      'leyyo.pubsub.request-inbound',
    );
    assert.equal(EdgeSubscriber.name, 'EdgeSubscriber');
  });
});
