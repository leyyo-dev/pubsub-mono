import { afterEach, describe, expect, it } from 'vitest';
import { container, DeveloperError, stereotypes, token } from '@leyyo/core';
import { pubSubs } from '@leyyo/pubsub';
import { PostgresPubSub } from '@leyyo/pubsub-postgres';
import { sqls } from '@leyyo/sql';
import type { PostgresDatabase } from '@leyyo/sql-postgres';

afterEach(() => {
  pubSubs.$testReset();
  sqls.$testReset();
});

describe('[3.1] setup without a server', () => {
  it('[3.1.1] nothing works before connecting', () => {
    const postgres = PostgresPubSub.create('early').attach();
    expect(postgres.isConnected).toBe(false);
    expect(postgres.hasPatterns).toBe(false);
    expect(() => postgres.native).toThrow(DeveloperError);
  });

  it('[3.1.2] connecting without a database of the name is a developer error', async () => {
    const error = await PostgresPubSub.create('none')
      .database('missing')
      .attach()
      .connect()
      .then(
        () => undefined,
        (e: unknown) => e,
      );
    expect(error).toBeInstanceOf(DeveloperError);
  });

  it('[3.1.3] closing a connection that never opened does nothing', async () => {
    await expect(PostgresPubSub.create('idle').attach().close()).resolves.toBeUndefined();
  });
});

describe('[3.3] token', () => {
  it('[3.3.1] a DI token of something else than a PostgreSQL database is refused at connect', async () => {
    const key = token<PostgresDatabase>('test.pubsub.postgres.NotADatabase');
    container.provide(key, { useValue: {} as PostgresDatabase });
    const error = await PostgresPubSub.create('by-token')
      .database(key)
      .attach()
      .connect()
      .then(
        () => undefined,
        (e: unknown) => e,
      );
    expect((error as DeveloperError).code).toBe('leyyo.pubsub.postgres.not-a-postgres-database');
  });
});

describe('[3.2] stereotype', () => {
  it('[3.2.1] an attached PostgreSQL connection is a `pubsub:postgres`', () => {
    const postgres = PostgresPubSub.create('typed').attach();
    expect(stereotypes.of(postgres)?.kind).toBe('pubsub');
    expect(stereotypes.of(postgres)?.sub).toBe('postgres');
  });
});
