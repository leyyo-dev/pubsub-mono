import { afterEach, beforeEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  config,
  ConfigLoadError,
  envSource,
  registry,
  Sealed,
  sourceHookTool,
  type SourceOpened,
  stereotypes,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  PubsubAuthenticationError,
  pubsubs,
  PubsubTimeoutError,
  PubsubUnavailableError,
} from '@leyyo/pubsub';
import { PUBSUB_NATS_CONFIG, PubsubNats, PubsubNatsConfig } from '@leyyo/pubsub-nats';
import { ClosedConnectionError, TimeoutError } from '@nats-io/transport-node';

afterEach(() => {
  pubsubs.$testReset();
  config.$testReset();
  vi.unstubAllEnvs();
});

describe('setup without a server', () => {
  test('[pubsub-t97] the connection does not exist before connecting', () => {
    const nats = PubsubNats.create('early')
      .configure({ servers: ['localhost:1'] })
      .attach();
    assert.equal(nats.isConnected, false);
    assert.throws(() => nats.native, testMatch.error({ code: 'leyyo.pubsub.not-open' }));
  });

  test('[pubsub-t98] connecting without the servers of the config fails on the config', async () => {
    config.load({ sources: [testTool.source()] });
    const nats = PubsubNats.create('no-servers').configure(PUBSUB_NATS_CONFIG).attach();
    await assert.rejects(nats.connect(), ConfigLoadError);
  });

  test('[pubsub-t99] closing a connection that never opened does nothing', async () => {
    const nats = PubsubNats.create('idle')
      .configure({ servers: ['localhost:1'] })
      .attach();
    await assert.doesNotReject(nats.close());
  });

  test('[pubsub-t100] an empty list of servers is a developer error', async () => {
    const nats = PubsubNats.create('empty').configure({ servers: [] }).attach();
    await assert.rejects(
      nats.connect(),
      testMatch.error({
        code: 'leyyo.pubsub.nats.missing-servers',
      }),
    );
  });

  test('[pubsub-t101] the connection pings every 20 s and drops after 2 unanswered pings; .native(...) wins', () => {
    const optionsOf = (pubsub: PubsubNats): Record<string, unknown> =>
      (pubsub as unknown as { _connectOptions(): Record<string, unknown> })._connectOptions();
    const own = optionsOf(
      PubsubNats.create('pinging')
        .configure({ servers: ['localhost:1'] })
        .attach(),
    );
    assert.equal(own['pingInterval'], 20_000);
    assert.equal(own['maxPingOut'], 2);
    assert.equal(own['maxReconnectAttempts'], -1);
    const native = optionsOf(
      PubsubNats.create('tuned')
        .configure({ servers: ['localhost:1'] })
        .native({ pingInterval: 5_000, maxPingOut: 3 })
        .attach(),
    );
    assert.equal(native['pingInterval'], 5_000);
    assert.equal(native['maxPingOut'], 3);
  });
});

describe('stereotype', () => {
  test('[pubsub-t102] an attached NATS connection is a `pubsub:nats`', () => {
    const nats = PubsubNats.create('typed')
      .configure({ servers: ['localhost:1'] })
      .attach();
    assert.equal(stereotypes.of(nats)?.kind, 'pubsub');
    assert.equal(stereotypes.of(nats)?.sub, 'nats');
  });
});

describe('config', () => {
  test('[pubsub-t103] the main connection reads PUBSUB_NATS_*, another name its own keys', () => {
    vi.stubEnv('PUBSUB_NATS_SERVERS', 'localhost:1;127.0.0.1:2');
    vi.stubEnv('PUBSUB_NATS_EVENTS_SERVERS', 'localhost:3');
    vi.stubEnv('PUBSUB_NATS_EVENTS_CHANNEL_PREFIX', 'dev');
    const main = PubsubNats.create().configure(PUBSUB_NATS_CONFIG).attach();
    const events = PubsubNats.create('events').configure(PUBSUB_NATS_CONFIG).attach();
    config.load({ sources: [envSource()] });
    testMatch.same(main.$leyyo.options().servers, ['localhost:1', '127.0.0.1:2']);
    testMatch.like(events.$leyyo.options(), { servers: ['localhost:3'], channelPrefix: 'dev' });
  });
});

describe('hooks', () => {
  const key = { id: 'k1', secret: 'hook-key' };
  beforeEach(() => {
    // No server: the driver's own open and close are replaced.
    const proto = PubsubNats.prototype as unknown as {
      open(): Promise<void>;
      disconnect(): Promise<void>;
    };
    vi.spyOn(proto, 'open').mockResolvedValue(undefined);
    vi.spyOn(proto, 'disconnect').mockResolvedValue(undefined);
  });

  afterEach(() => {
    pubsubs.$testReset();

    vi.restoreAllMocks();
    vi.unstubAllEnvs();
  });

  test('[pubsub-t104] the password given in options reaches a hook as a digest, never in clear', async () => {
    const events: SourceOpened[] = [];
    pubsubs.hook({ opened: (e) => void events.push(e) }, { digestKey: key });
    const db = PubsubNats.create()
      .configure({ servers: ['localhost:4222'], user: 'app', password: 'the-password' })
      .attach();
    await db.connect();
    await testTool.flush();
    testMatch.like(events[0], {
      area: 'pubsub',
      tech: 'nats',
      name: 'main',
      given: 'options',
      fields: { servers: ['localhost:4222'], user: 'app' },
    });
    testMatch.same(events[0]?.fields['password'], sourceHookTool.digest('the-password', key));
    assert.ok(!JSON.stringify(events).includes('the-password'));
    await db.close();
  });

  test('[pubsub-t105] a hook without a key leaves the secret out and names it in omitted', async () => {
    const transport = testTool.transport();
    pubsubs.hook(transport);
    const db = PubsubNats.create()
      .configure({ servers: ['localhost:4222'], user: 'app', password: 'the-password' })
      .attach();
    await db.connect();
    await testTool.flush();
    testMatch.like(transport.sent[0]?.data, { omitted: ['password'] });
    assert.ok(!JSON.stringify(transport.sent).includes('the-password'));
    await db.close();
  });
});

describe('sealed fields', () => {
  test('[pubsub-t106] the connection fields are sealed, so a change while running never touches them; tuning fields stay open', () => {
    const sealed = registry
      .decoratorsOf(PubsubNatsConfig, { def: registry.get(Sealed) })
      .map((e) => e.member)
      .sort();
    testMatch.same(sealed, ['channelPrefix', 'insecure', 'password', 'servers', 'token', 'user']);
  });
});

describe('failures of the server', () => {
  test('[pubsub-t107] a timeout of the client fails the call only; a failed ping marks the connection down', () => {
    const pubsub = PubsubNats.create('limits')
      .configure({ servers: ['localhost:1'] })
      .attach();
    const map = (e: unknown, op = 'publish'): unknown =>
      (pubsub as unknown as { mapError(e: unknown, op: string): unknown }).mapError(e, op);
    const late = map(new TimeoutError());
    assert.ok(late instanceof PubsubTimeoutError);
    assert.equal(late.params['$status'], 504);
    assert.ok(map(new TimeoutError(), 'ping') instanceof PubsubUnavailableError);
    assert.ok(map(new ClosedConnectionError()) instanceof PubsubUnavailableError);
  });
});

describe('refused credentials', () => {
  test('[pubsub-t108] refused credentials or a subject the user may not use are PubsubAuthenticationError and fail the call only', () => {
    const pubsub = PubsubNats.create('refused')
      .configure({ servers: ['localhost:1'] })
      .attach();
    const map = (e: unknown, op = 'publish'): unknown =>
      (pubsub as unknown as { mapError(e: unknown, op: string): unknown }).mapError(e, op);
    for (const name of [
      'AuthorizationError',
      'PermissionViolationError',
      'UserAuthenticationExpiredError',
    ]) {
      const refused = map(Object.assign(new Error('refused'), { name }));
      assert.ok(refused instanceof PubsubAuthenticationError, name);
      assert.ok(!(refused instanceof PubsubUnavailableError), name);
    }
  });
});

describe('a listener that cannot start', () => {
  test('[pubsub-t219] cancellation unsubscribes a subject without waiting for NATS flush', async () => {
    const pubsub = PubsubNats.create('cancelled')
      .configure({ servers: ['localhost:1'] })
      .attach();
    const flushing = Promise.withResolvers<undefined>();
    const unsubscribe = vi.fn();
    const inner = pubsub as unknown as {
      _connection: unknown;
      _listening: Set<unknown>;
      listen(options: object): Promise<unknown>;
    };
    inner._connection = {
      isClosed: () => false,
      subscribe: () => ({ unsubscribe }),
      flush: () => flushing.promise,
    };
    const abort = new AbortController();
    const pending = inner.listen({
      signal: abort.signal,
      channels: ['orders.cancelled'],
      patterns: [],
      onMessage: () => undefined,
    });
    const rejected = assert.rejects(pending, { name: 'AbortError' });
    try {
      abort.abort();
      await rejected;
      assert.equal(unsubscribe.mock.calls.length, 1);
      assert.equal(inner._listening.size, 0);
    } finally {
      flushing.resolve(undefined);
      inner._connection = undefined;
    }
  });

  test('[pubsub-t212] a subscription failure rolls back the subjects registered before it', async () => {
    const pubsub = PubsubNats.create('partial')
      .configure({ servers: ['localhost:1'] })
      .attach();
    const failure = new Error('injected subscribe failure');
    const left: string[] = [];
    const inner = pubsub as unknown as {
      _connection: unknown;
      _listening: Set<unknown>;
      listen(options: object): Promise<unknown>;
    };
    inner._connection = {
      subscribe: (subject: string) => {
        if (subject === 'orders.*') throw failure;
        return { unsubscribe: () => left.push(subject) };
      },
    };
    try {
      await assert.rejects(
        inner.listen({
          channels: ['orders.order-placed'],
          patterns: ['orders.*'],
          onMessage: () => undefined,
        }),
        (error) => error === failure,
      );
      assert.deepEqual(left, ['orders.order-placed']);
      assert.equal(inner._listening.size, 0);
    } finally {
      inner._connection = undefined;
    }
  });

  test('[pubsub-t109] a listener whose flush fails leaves its subscriptions and is never subscribed again', async () => {
    const pubsub = PubsubNats.create('unflushed')
      .configure({ servers: ['localhost:1'] })
      .attach();
    const left: string[] = [];
    const inner = pubsub as unknown as {
      _connection: unknown;
      _listening: Set<unknown>;
      listen(options: object): Promise<unknown>;
    };
    inner._connection = {
      isClosed: () => false,
      subscribe: (subject: string) => ({
        unsubscribe: () => {
          left.push(subject);
        },
      }),
      flush: () => Promise.reject(new TimeoutError()),
    };
    try {
      await assert.rejects(
        inner.listen({
          channels: ['orders.order-placed'],
          patterns: ['orders.*'],
          onMessage: () => undefined,
        }),
        TimeoutError,
      );
      testMatch.same(left, ['orders.order-placed', 'orders.*']);
      assert.equal(inner._listening.size, 0);
    } finally {
      inner._connection = undefined;
    }
  });
});
