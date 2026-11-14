import { afterEach, describe, expect, it, vi } from 'vitest';
import type { DeveloperError } from '@leyyo/core';
import { config, ConfigLoadError, envSource, registry, Sealed, stereotypes } from '@leyyo/core';
import { testTool } from '@leyyo/core/testing';
import { pubsubs } from '@leyyo/pubsub';
import {
  PUBSUB_POSTGRES_CONFIG,
  PubsubPostgres,
  PubsubPostgresConfig,
} from '@leyyo/pubsub-postgres';
import { sqls } from '@leyyo/sql';
import { SqlPostgres } from '@leyyo/sql-postgres';

// Nothing listens here, so a connection the pub/sub opens itself fails.
const NOWHERE = { host: '127.0.0.1', port: 1, database: 'app', user: 'u', connectTimeoutMs: 500 };

afterEach(() => {
  pubsubs.$testReset();
  sqls.$testReset();
  config.$testReset();
  vi.unstubAllEnvs();
});

describe('[3.1] setup without a server', () => {
  it('[3.1.1] nothing works before connecting', () => {
    const postgres = PubsubPostgres.create('early').configure(NOWHERE).attach();
    expect(postgres.isConnected).toBe(false);
    expect(postgres.hasPatterns).toBe(false);
    expect(() => postgres.native).toThrow(
      expect.objectContaining({ code: 'leyyo.pubsub.not-open' }) as DeveloperError,
    );
  });

  it('[3.1.2] connecting without the keys of the config fails on the config', async () => {
    config.load({ sources: [testTool.source()] });
    const postgres = PubsubPostgres.create('none').configure(PUBSUB_POSTGRES_CONFIG).attach();
    await expect(postgres.connect()).rejects.toBeInstanceOf(ConfigLoadError);
  });

  it('[3.1.3] closing a connection that never opened does nothing', async () => {
    const postgres = PubsubPostgres.create('idle').configure(NOWHERE).attach();
    await expect(postgres.close()).resolves.toBeUndefined();
  });
});

describe('[3.2] stereotype', () => {
  it('[3.2.1] an attached PostgreSQL connection is a `pubsub:postgres`', () => {
    const postgres = PubsubPostgres.create('typed').configure(NOWHERE).attach();
    expect(stereotypes.of(postgres)?.kind).toBe('pubsub');
    expect(stereotypes.of(postgres)?.sub).toBe('postgres');
  });
});

describe('[3.4] config and sharing (dsr.5)', () => {
  it('[3.4.1] the config falls back to SQL_POSTGRES_*, except the secret password', () => {
    vi.stubEnv('SQL_POSTGRES_HOST', 'db');
    vi.stubEnv('SQL_POSTGRES_DATABASE', 'app');
    vi.stubEnv('SQL_POSTGRES_USER', 'app');
    vi.stubEnv('SQL_POSTGRES_PASSWORD', 'not-read');
    vi.stubEnv('PUBSUB_POSTGRES_CHANNEL_PREFIX', 'dev');
    for (const key of ['PGHOST', 'PGDATABASE', 'PGUSER']) {
      vi.stubEnv(key, undefined);
    }
    for (const field of ['HOST', 'DATABASE', 'USER', 'PASSWORD']) {
      vi.stubEnv(`PUBSUB_POSTGRES_${field}`, undefined);
    }
    const postgres = PubsubPostgres.create().configure(PUBSUB_POSTGRES_CONFIG).attach();
    config.load({ sources: [envSource()] });
    const options = postgres.$leyyo.options();
    expect(options).toMatchObject({
      host: 'db',
      database: 'app',
      user: 'app',
      channelPrefix: 'dev',
    });
    expect(options.password).toBeUndefined();
  });

  it('[3.4.2] an attached PostgreSQL connection with the same parameters is shared', async () => {
    const root = SqlPostgres.create('app').configure(NOWHERE).attach();
    const opened = vi.spyOn(root, 'connect').mockResolvedValue();
    const postgres = PubsubPostgres.create()
      .configure({ ...NOWHERE, channelPrefix: 'dev' })
      .attach();
    // Shared: the pub/sub opens the root and no pool of its own; taking a listening client then
    // fails on the root, which the stub left closed.
    await expect(postgres.connect()).rejects.toMatchObject({ code: 'leyyo.sql.not-open' });
    expect(opened).toHaveBeenCalledOnce();
  });

  it('[3.4.3] several matching connections stop the start', async () => {
    SqlPostgres.create('one').configure(NOWHERE).attach();
    SqlPostgres.create('two').configure(NOWHERE).attach();
    const postgres = PubsubPostgres.create().configure(NOWHERE).attach();
    await expect(postgres.connect()).rejects.toMatchObject({
      code: 'leyyo.pubsub.ambiguous-share',
    });
  });
});

describe('[3.5] sealed fields', () => {
  it('[3.5.1] the connection fields are sealed, so a change while running never touches them; tuning fields stay open', () => {
    const sealed = registry
      .decoratorsOf(PubsubPostgresConfig, { def: registry.get(Sealed) })
      .map((e) => e.member)
      .sort();
    expect(sealed).toEqual(expect.arrayContaining(['channelPrefix']));
    expect(
      sealed.filter((f) => ['isBaggageTrusted', 'maxPending', 'stopTimeoutMs'].includes(f ?? '')),
    ).toEqual([]);
  });
});
