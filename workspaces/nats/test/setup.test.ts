import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { DeveloperError } from '@leyyo/core';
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
import { pubsubs } from '@leyyo/pubsub';
import { PUBSUB_NATS_CONFIG, PubsubNats, PubsubNatsConfig } from '@leyyo/pubsub-nats';

afterEach(() => {
  pubsubs.$testReset();
  config.$testReset();
  vi.unstubAllEnvs();
});

describe('[3.1] setup without a server', () => {
  it('[3.1.1] the connection does not exist before connecting', () => {
    const nats = PubsubNats.create('early')
      .configure({ servers: ['localhost:1'] })
      .attach();
    expect(nats.isConnected).toBe(false);
    expect(() => nats.native).toThrow(
      expect.objectContaining({ code: 'leyyo.pubsub.not-open' }) as DeveloperError,
    );
  });

  it('[3.1.2] connecting without the servers of the config fails on the config', async () => {
    config.load({ sources: [{ name: 'test', keys: () => [], get: () => undefined }] });
    const nats = PubsubNats.create('no-servers').configure(PUBSUB_NATS_CONFIG).attach();
    await expect(nats.connect()).rejects.toBeInstanceOf(ConfigLoadError);
  });

  it('[3.1.3] closing a connection that never opened does nothing', async () => {
    const nats = PubsubNats.create('idle')
      .configure({ servers: ['localhost:1'] })
      .attach();
    await expect(nats.close()).resolves.toBeUndefined();
  });

  it('[3.1.4] an empty list of servers is a developer error', async () => {
    const nats = PubsubNats.create('empty').configure({ servers: [] }).attach();
    await expect(nats.connect()).rejects.toMatchObject({
      code: 'leyyo.pubsub.nats.missing-servers',
    });
  });
});

describe('[3.2] stereotype', () => {
  it('[3.2.1] an attached NATS connection is a `pubsub:nats`', () => {
    const nats = PubsubNats.create('typed')
      .configure({ servers: ['localhost:1'] })
      .attach();
    expect(stereotypes.of(nats)?.kind).toBe('pubsub');
    expect(stereotypes.of(nats)?.sub).toBe('nats');
  });
});

describe('[3.3] config', () => {
  it('[3.3.1] the main connection reads PUBSUB_NATS_*, another name its own keys', () => {
    vi.stubEnv('PUBSUB_NATS_SERVERS', 'a:1;b:2');
    vi.stubEnv('PUBSUB_NATS_EVENTS_SERVERS', 'c:3');
    vi.stubEnv('PUBSUB_NATS_EVENTS_CHANNEL_PREFIX', 'dev');
    const main = PubsubNats.create().configure(PUBSUB_NATS_CONFIG).attach();
    const events = PubsubNats.create('events').configure(PUBSUB_NATS_CONFIG).attach();
    config.load({ sources: [envSource()] });
    expect(main.$leyyo.options().servers).toEqual(['a:1', 'b:2']);
    expect(events.$leyyo.options()).toMatchObject({ servers: ['c:3'], channelPrefix: 'dev' });
  });
});

describe('[3.4] hooks', () => {
  const key = { id: 'k1', secret: 'hook-key' };
  /** Lets the hooks, which run after the work without being awaited, finish. */
  const flush = (): Promise<void> => new Promise((resolve) => setImmediate(resolve));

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

  it('[3.4.1] the password given in options reaches a hook as a digest, never in clear', async () => {
    const events: SourceOpened[] = [];
    pubsubs.hook({ opened: (e) => void events.push(e) }, { digestKey: key });
    const db = PubsubNats.create()
      .configure({ servers: ['nats:4222'], user: 'app', password: 'the-password' })
      .attach();
    await db.connect();
    await flush();
    expect(events[0]).toMatchObject({
      area: 'pubsub',
      tech: 'nats',
      name: 'main',
      given: 'options',
      fields: { servers: ['nats:4222'], user: 'app' },
    });
    expect(events[0]?.fields['password']).toEqual(sourceHookTool.digest('the-password', key));
    expect(JSON.stringify(events)).not.toContain('the-password');
    await db.close();
  });

  it('[3.4.2] a hook without a key leaves the secret out and names it in omitted', async () => {
    const sent: object[] = [];
    pubsubs.hook({
      send: (_channel, data) => {
        sent.push(data);
        return Promise.resolve();
      },
      request: () => Promise.reject(new Error('not used')),
      consume: () => Promise.resolve(() => Promise.resolve()),
    });
    const db = PubsubNats.create()
      .configure({ servers: ['nats:4222'], user: 'app', password: 'the-password' })
      .attach();
    await db.connect();
    await flush();
    expect(sent[0]).toMatchObject({ omitted: ['password'] });
    expect(JSON.stringify(sent)).not.toContain('the-password');
    await db.close();
  });
});

describe('[3.5] sealed fields', () => {
  it('[3.5.1] the connection fields are sealed, so a change while running never touches them; tuning fields stay open', () => {
    const sealed = registry
      .decoratorsOf(PubsubNatsConfig, { def: registry.get(Sealed) })
      .map((e) => e.member)
      .sort();
    expect(sealed).toEqual(['channelPrefix', 'password', 'servers', 'token', 'user']);
  });
});
