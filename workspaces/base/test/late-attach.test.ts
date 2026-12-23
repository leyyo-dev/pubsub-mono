import { afterEach, describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  type BaseError,
  Config,
  ConfigLoadError,
  config,
  type ConnectionDirection,
  connections,
  type DeveloperError,
  Field,
  type HookSet,
  Injectable,
  Input,
  logger,
  OnBootstrap,
  OnReady,
  Output,
  testResets,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  Emit,
  emitted,
  OnChannel,
  Publisher,
  type PubsubHook,
  PubsubHost,
  type PubsubOptions,
  type PubsubSettings,
  PubsubSetup,
  PubsubUnavailableError,
  pubsubs,
  Subscriber,
  subscribers,
} from '@leyyo/pubsub';
import { PubsubMemory, type PubsubMemoryOptions } from '@leyyo/pubsub/testing';
import { FlakyPubsub, RefusingPubsub } from './fixtures/flaky.ts';

afterEach(async () => {
  await subscribers.stop();
  connections.$testReset();
  subscribers.$testReset();
  pubsubs.$testReset();
  config.$testReset();
  await testResets.$testRun();
  heard.length = 0;
  steps.bootstrap = () => undefined;
  steps.ready = () => undefined;
});

/** A connection left for its first use, as a driver of a real server is by default. */
const COLD = { eager: false };

/** What the subscribers of this file got. */
const heard: string[] = [];

/** What the application's hooks of a test do; set by the test before the start. */
const steps: { bootstrap: () => Promise<void> | void; ready: () => Promise<void> | void } = {
  bootstrap: () => undefined,
  ready: () => undefined,
};

/** An application class whose bootstrap hook runs after `PubsubHost` opened the connections. */
@Injectable()
class AppSetup {
  @OnBootstrap({ after: [PubsubHost] })
  async attach(): Promise<void> {
    await steps.bootstrap();
  }

  @OnReady({ after: [PubsubHost] })
  async use(): Promise<void> {
    await steps.ready();
  }
}

/** An application class whose bootstrap hook says it runs before `PubsubHost`. */
@Injectable()
class EarlySetup {
  @OnBootstrap({ before: [PubsubHost] })
  attach(): void {
    PubsubMemory.create('early').configure(COLD).attach();
  }
}

/** A subscriber of the connection `late`, which no test attaches before the host's bootstrap hook. */
@Subscriber({ pubsub: 'late' })
class LateSubscriber {
  @OnChannel('lates.entry-written')
  @Input('string')
  @Output('undefined')
  written(data: string): Promise<void> {
    heard.push(data);
    return Promise.resolve();
  }
}

/** A publisher of the connection `late`. */
@Publisher({ pubsub: 'late' })
class LatePublisher {
  @Emit('lates.entry-written')
  @Input('string')
  written(data: string): Promise<void> {
    return emitted(data);
  }
}

@Config('pubsub.test.LateMemoryConfig', { prefix: 'PUBSUB_LATE_MEMORY', onDemand: true })
class LateMemoryConfig implements PubsubOptions {
  @Field('leyyo.core.Integer')
  maxPending!: number;
}

/** A memory pub/sub that reads `PUBSUB_LATE_MEMORY_*`, like a driver with a config class. */
class LateMemory extends PubsubMemory {
  static createLate(name?: string): PubsubSetup<LateMemory, PubsubMemoryOptions> {
    return new PubsubSetup<LateMemory, PubsubMemoryOptions>(
      name,
      (settings, n, _library, hooks) => new LateMemory(n, settings, hooks),
      LateMemoryConfig,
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

/** A memory pub/sub that only publishes, like a driver without a way to listen. */
class OutboundMemory extends PubsubMemory {
  static override direction: ConnectionDirection = 'outbound';

  static createOutbound(name?: string): PubsubSetup<OutboundMemory, PubsubMemoryOptions> {
    return new PubsubSetup<OutboundMemory, PubsubMemoryOptions>(
      name,
      (settings, n, _library, hooks) => new OutboundMemory(n, settings, hooks),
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

function load(env: Record<string, string> = {}): void {
  config.load({ sources: [testTool.source(env, 'env')] });
}

describe('connections attached inside a bootstrap hook (record-39)', () => {
  test('[pubsub-t258] a connection attached in a bootstrap hook after the host opens on its first publish, has its health check and closes at shutdown', async () => {
    const infra = testTool.infra();
    load();
    let late: PubsubMemory | undefined;
    steps.bootstrap = () => {
      late = PubsubMemory.create('late').configure(COLD).attach();
    };
    const lifecycle = testTool.lifecycle([PubsubHost, AppSetup]);
    await lifecycle.start();
    try {
      assert.ok(late !== undefined);
      assert.equal(late.isConnected, false);
      assert.equal(connections.find('pubsub', 'late')?.isIdle, true);
      assert.ok(infra.checks.has('pubsub-late'));
      await late.publish('lates.entry-written', { data: 'a' });
      assert.equal(late.isConnected, true);
    } finally {
      await lifecycle.stop();
    }
    assert.equal(late.isConnected, false);
  });

  test('[pubsub-t259] an eager connection attached in a bootstrap hook is open before the ready hooks use it, opened once', async () => {
    load();
    let late: RefusingPubsub | undefined;
    let wasOpenAtReady: boolean | undefined;
    steps.bootstrap = () => {
      late = RefusingPubsub.refusing('late').configure({ eager: true }).attach();
    };
    steps.ready = async () => {
      wasOpenAtReady = late?.isConnected;
      await late?.publish('lates.entry-written', { data: 'a' });
    };
    const lifecycle = testTool.lifecycle([PubsubHost, AppSetup]);
    await lifecycle.start();
    try {
      assert.equal(wasOpenAtReady, true);
      assert.equal(late?.opensBegun, 1);
    } finally {
      await lifecycle.stop();
    }
    assert.equal(late.isConnected, false);
  });

  test('[pubsub-t260] an eager connection attached in a bootstrap hook that cannot open fails the start with PubsubUnavailableError', async () => {
    load({ CONNECTIONS_START_TRIES: '1' });
    steps.bootstrap = () => {
      const late = FlakyPubsub.flaky('late').configure({ eager: true }).attach();
      late.failOpen = new PubsubUnavailableError({ connection: 'late', op: 'connect' });
    };
    const lifecycle = testTool.lifecycle([PubsubHost, AppSetup]);
    const error = (await testTool.rejectionOf(lifecycle.start())) as BaseError;
    testMatch.like(error.params, { target: 'PubsubHost', member: 'connectLate' });
    assert.ok(error.$causes[0] instanceof PubsubUnavailableError, String(error.$causes[0]));
    assert.equal(lifecycle.state, 'failed');
  });

  test('[pubsub-t261] a wrong config of a connection attached in a bootstrap hook fails the start', async () => {
    load({ PUBSUB_LATE_MEMORY_MAX_PENDING: 'many' });
    steps.bootstrap = () => {
      LateMemory.createLate('late').configure(LateMemoryConfig).attach();
    };
    const lifecycle = testTool.lifecycle([PubsubHost, AppSetup]);
    const error = (await testTool.rejectionOf(lifecycle.start())) as BaseError;
    assert.ok(error.$causes[0] instanceof ConfigLoadError, String(error.$causes[0]));
  });

  test('[pubsub-t262] the subscribers and publishers of a connection attached in a bootstrap hook are prepared, declared and take messages like those of one attached in time', async () => {
    const infra = testTool.infra();
    load();
    let late: RefusingPubsub | undefined;
    steps.bootstrap = () => {
      // Left for its first use: its subscriber opens it at start.
      late = RefusingPubsub.refusing('late').configure(COLD).attach();
    };
    let wasOpenAtReady: boolean | undefined;
    steps.ready = () => {
      wasOpenAtReady = late?.isConnected;
    };
    const lifecycle = testTool.lifecycle([PubsubHost, AppSetup, LateSubscriber, LatePublisher]);
    await lifecycle.start();
    try {
      assert.ok(late !== undefined);
      assert.equal(wasOpenAtReady, true);
      assert.equal(late.opensBegun, 1);
      const connection = infra.checks.get('pubsub-late')?.connection;
      // The subscribers first, then the publishers, as at bootstrap.
      testMatch.same(connection?.users, [LateSubscriber.name, LatePublisher.name]);
      assert.equal(connection?.hasInbound, true);
      assert.equal(subscribers.list().length, 1);
      assert.equal(late.running, 1);
      await new LatePublisher().written('a');
      await testTool.until(() => heard.length === 1);
      testMatch.same(heard, ['a']);
    } finally {
      await lifecycle.stop();
    }
    assert.equal(late.running, 0);
    assert.equal(late.isConnected, false);
  });

  test('[pubsub-t263] a subscriber or a publisher whose connection is never attached still fails the start with leyyo.pubsub.not-found', async () => {
    load();
    PubsubMemory.create().configure({}).attach();
    for (const cls of [LateSubscriber, LatePublisher]) {
      const lifecycle = testTool.lifecycle([PubsubHost, AppSetup, cls]);
      const error = (await testTool.rejectionOf(lifecycle.start())) as BaseError;
      assert.equal((error as DeveloperError).code, 'leyyo.pubsub.not-found');
      testMatch.like(error.params, { name: 'late' });
      assert.equal(lifecycle.state, 'failed');
      assert.equal(subscribers.list().length, 0);
    }
  });

  test('[pubsub-t264] a connection attached while the application runs opens on its first publish and closes at shutdown; an eager one that cannot open is logged as an error', async () => {
    const infra = testTool.infra();
    load({ CONNECTIONS_START_TRIES: '1' });
    const lifecycle = testTool.lifecycle([PubsubHost, AppSetup]);
    await lifecycle.start();
    const lines = logger.$testCapture();
    const late = PubsubMemory.create('runtime').configure(COLD).attach();
    try {
      assert.equal(connections.find('pubsub', 'runtime')?.isIdle, true);
      assert.ok(infra.checks.has('pubsub-runtime'));
      await late.publish('lates.entry-written', { data: 'a' });
      assert.equal(late.isConnected, true);
      const failing = FlakyPubsub.flaky('failing').configure({ eager: true }).attach();
      failing.failOpen = new PubsubUnavailableError({ connection: 'failing', op: 'connect' });
      await testTool.until(() =>
        lines.some(
          (line) => line.message === 'A pub/sub connection attached after the start failed',
        ),
      );
      assert.ok(
        (await testTool.rejectionOf(
          failing.publish('lates.entry-written', { data: 'a' }),
        )) instanceof PubsubUnavailableError,
      );
    } finally {
      await lifecycle.stop();
    }
    assert.equal(late.isConnected, false);
  });

  test('[pubsub-t265] a subscriber of a connection attached in a bootstrap hook that only publishes fails the start with its own error, as at bootstrap', async () => {
    load();
    let late: OutboundMemory | undefined;
    steps.bootstrap = () => {
      late = OutboundMemory.createOutbound('late').configure(COLD).attach();
    };
    const lifecycle = testTool.lifecycle([PubsubHost, AppSetup, LateSubscriber]);
    const error = (await testTool.rejectionOf(lifecycle.start())) as BaseError;
    // A developer error reaches the caller as it is, as the one of a connection attached in time.
    assert.equal((error as DeveloperError).code, 'leyyo.core.connections.inbound-on-outbound');
    testMatch.like(error.params, { connection: 'late' });
    assert.equal(lifecycle.state, 'failed');
    assert.equal(late?.isConnected, false);
    assert.equal(subscribers.list().length, 0);
  });

  test('[pubsub-t266] a bootstrap hook that says before: [PubsubHost] attaches in time; a connection attached after the shutdown is not opened', async () => {
    load();
    const lifecycle = testTool.lifecycle([PubsubHost, EarlySetup]);
    await lifecycle.start();
    try {
      assert.equal(connections.find('pubsub', 'early')?.isIdle, true);
      await pubsubs.get('early').publish('lates.entry-written', { data: 'a' });
    } finally {
      await lifecycle.stop();
    }
    const after = RefusingPubsub.refusing('after').configure({ eager: true }).attach();
    await testTool.flush();
    assert.equal(after.isConnected, false);
    assert.equal(after.opensBegun, 0);
  });

  test('[pubsub-t267] the subscribers of a connection attached in a bootstrap hook with its listeners off are held back, and subscribers.start subscribes them', async () => {
    const infra = testTool.infra();
    load();
    let late: PubsubMemory | undefined;
    steps.bootstrap = () => {
      late = PubsubMemory.create('late')
        .configure({ ...COLD, listeners: false })
        .attach();
    };
    const lifecycle = testTool.lifecycle([PubsubHost, AppSetup, LateSubscriber]);
    await lifecycle.start();
    try {
      assert.ok(late !== undefined);
      assert.equal(late.isConnected, false);
      testMatch.same(subscribers.held('late'), [LateSubscriber.name]);
      testMatch.same(infra.checks.get('pubsub-late')?.connection?.users, [LateSubscriber.name]);
      assert.equal(subscribers.list().length, 0);
      await subscribers.start('late');
      assert.equal(subscribers.list().length, 1);
      await late.publish('lates.entry-written', { data: 'b' });
      await testTool.until(() => heard.length === 1);
      testMatch.same(heard, ['b']);
    } finally {
      await lifecycle.stop();
    }
    assert.equal(late.isConnected, false);
  });

  test('[pubsub-t268] a setup left without attach() in a bootstrap hook, attached by the check of the named connections at verify, fails the start with its wrong config', async () => {
    load({ PUBSUB_LATE_MEMORY_MAX_PENDING: 'many' });
    steps.bootstrap = () => {
      // No `.attach()`: the host's own check at `verify` attaches it, after it waited for the others.
      LateMemory.createLate('late').configure(LateMemoryConfig);
    };
    const lifecycle = testTool.lifecycle([PubsubHost, AppSetup, LatePublisher]);
    const error = (await testTool.rejectionOf(lifecycle.start())) as BaseError;
    testMatch.like(error.params, { target: 'PubsubHost', member: 'connectLate' });
    assert.ok(error.$causes[0] instanceof ConfigLoadError, String(error.$causes[0]));
    assert.equal(lifecycle.state, 'failed');
  });
});
