import { afterEach, describe, expect, it, vi } from 'vitest';
import type { DeveloperError } from '@leyyo/core';
import { config, ConfigLoadError, envSource, stereotypes } from '@leyyo/core';
import { pubsubs } from '@leyyo/pubsub';
import { PUBSUB_NATS_CONFIG, PubsubNats } from '@leyyo/pubsub-nats';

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
