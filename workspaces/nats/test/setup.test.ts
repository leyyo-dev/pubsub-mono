import { afterEach, describe, expect, it } from 'vitest';
import { config, DeveloperError, stereotypes } from '@leyyo/core';
import { pubSubs } from '@leyyo/pubsub';
import { NatsPubSub } from '@leyyo/pubsub-nats';

afterEach(() => {
  pubSubs.$testReset();
  config.$testReset();
});

describe('[3.1] setup without a server', () => {
  it('[3.1.1] the connection does not exist before connecting', () => {
    const nats = NatsPubSub.create('early').attach();
    expect(nats.isConnected).toBe(false);
    expect(() => nats.native).toThrow(DeveloperError);
  });

  it('[3.1.2] connecting without servers in code or PUBSUB_NATS_SERVERS is a developer error', async () => {
    config.load({ sources: [{ name: 'test', keys: () => [], get: () => undefined }] });
    const error = await NatsPubSub.create('no-servers')
      .attach()
      .connect()
      .then(
        () => undefined,
        (e: unknown) => e,
      );
    expect((error as DeveloperError).code).toBe('leyyo.pubsub.nats.missing-servers');
  });

  it('[3.1.3] closing a connection that never opened does nothing', async () => {
    await expect(NatsPubSub.create('idle').attach().close()).resolves.toBeUndefined();
  });
});

describe('[3.2] stereotype', () => {
  it('[3.2.1] an attached NATS connection is a `pubsub:nats`', () => {
    const nats = NatsPubSub.create('typed').attach();
    expect(stereotypes.of(nats)?.kind).toBe('pubsub');
    expect(stereotypes.of(nats)?.sub).toBe('nats');
  });
});
