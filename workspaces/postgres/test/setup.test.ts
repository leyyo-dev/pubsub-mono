import { afterEach, describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  config,
  ConfigLoadError,
  envSource,
  registry,
  Sealed,
  stereotypes,
  transportPolicy,
} from '@leyyo/core';
import { testMatch, testTool } from '@leyyo/core/testing';
import {
  PubsubAuthenticationError,
  PubsubQuotaError,
  pubsubs,
  PubsubTimeoutError,
  PubsubUnavailableError,
} from '@leyyo/pubsub';
import {
  PUBSUB_POSTGRES_CONFIG,
  PubsubPostgres,
  PubsubPostgresConfig,
} from '@leyyo/pubsub-postgres';
import { sqls } from '@leyyo/sql';
import { SqlPostgres } from '@leyyo/sql-postgres';
import { pg } from '@leyyo/sql-postgres/sdk';

// Nothing listens here, so a connection the pub/sub opens itself fails.
const NOWHERE = { host: '127.0.0.1', port: 1, database: 'app', user: 'u', connectTimeoutMs: 500 };

afterEach(() => {
  pubsubs.$testReset();
  sqls.$testReset();
  config.$testReset();
  transportPolicy.$testReset();
  vi.unstubAllEnvs();
  vi.restoreAllMocks();
});

describe('setup without a server', () => {
  test('[pubsub-t112] nothing works before connecting', () => {
    const postgres = PubsubPostgres.create('early').configure(NOWHERE).attach();
    assert.equal(postgres.isConnected, false);
    assert.equal(postgres.hasPatterns, false);
    assert.throws(() => postgres.native, testMatch.error({ code: 'leyyo.pubsub.not-open' }));
  });

  test('[pubsub-t113] connecting without the keys of the config fails on the config', async () => {
    config.load({ sources: [testTool.source()] });
    const postgres = PubsubPostgres.create('none').configure(PUBSUB_POSTGRES_CONFIG).attach();
    await assert.rejects(postgres.connect(), ConfigLoadError);
  });

  test('[pubsub-t114] closing a connection that never opened does nothing', async () => {
    const postgres = PubsubPostgres.create('idle').configure(NOWHERE).attach();
    await assert.doesNotReject(postgres.close());
  });
});

describe('stereotype', () => {
  test('[pubsub-t115] an attached PostgreSQL connection is a `pubsub:postgres`', () => {
    const postgres = PubsubPostgres.create('typed').configure(NOWHERE).attach();
    assert.equal(stereotypes.of(postgres)?.kind, 'pubsub');
    assert.equal(stereotypes.of(postgres)?.sub, 'postgres');
  });
});

describe('config and sharing (dsr.5)', () => {
  test('[pubsub-t116] the config falls back to SQL_POSTGRES_*, except the secret password', () => {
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
    testMatch.like(options, {
      host: 'db',
      database: 'app',
      user: 'app',
      channelPrefix: 'dev',
    });
    assert.equal(options.password, undefined);
  });

  test('[pubsub-t117] an attached PostgreSQL connection with the same parameters is shared', async () => {
    const root = SqlPostgres.create('app').configure(NOWHERE).attach();
    const opened = vi.spyOn(root, 'connect').mockResolvedValue();
    const postgres = PubsubPostgres.create()
      .configure({ ...NOWHERE, channelPrefix: 'dev' })
      .attach();
    // Shared: the pub/sub opens the root and no pool of its own; taking a listening client then
    // fails on the root, which the stub left closed.
    await assert.rejects(postgres.connect(), testMatch.error({ code: 'leyyo.sql.not-open' }));
    assert.equal(opened.mock.calls.length, 1);
  });

  test('[pubsub-t177] when a connection opens is no connection parameter: an eager root is shared all the same, as one that names the process scope', async () => {
    // `eager` of SQL_POSTGRES_EAGER, set here as options (the options type of an older
    // @leyyo/sql-postgres lacks it, its config has it).
    const eagerRoot = { ...NOWHERE, eager: true };
    const root = SqlPostgres.create('app').configure(eagerRoot).attach();
    const opened = vi.spyOn(root, 'connect').mockResolvedValue();
    const postgres = PubsubPostgres.create()
      .configure({ ...NOWHERE, eager: false, listeners: true })
      .attach();
    await assert.rejects(postgres.connect(), testMatch.error({ code: 'leyyo.sql.not-open' }));
    assert.equal(opened.mock.calls.length, 1);

    // `connectionScope: 'process'` is the default: named on one side only, still shared (sql-22).
    pubsubs.$testReset();
    sqls.$testReset();
    const scoped = SqlPostgres.create('app')
      .configure({ ...NOWHERE, connectionScope: 'process' })
      .attach();
    const scopedOpened = vi.spyOn(scoped, 'connect').mockResolvedValue();
    const second = PubsubPostgres.create().configure(NOWHERE).attach();
    await assert.rejects(second.connect(), testMatch.error({ code: 'leyyo.sql.not-open' }));
    assert.equal(scopedOpened.mock.calls.length, 1);
  });

  test('[pubsub-t118] several matching connections stop the start', async () => {
    SqlPostgres.create('one').configure(NOWHERE).attach();
    SqlPostgres.create('two').configure(NOWHERE).attach();
    const postgres = PubsubPostgres.create().configure(NOWHERE).attach();
    await assert.rejects(
      postgres.connect(),
      testMatch.error({
        code: 'leyyo.pubsub.ambiguous-share',
      }),
    );
  });
});

describe('sealed fields', () => {
  test('[pubsub-t119] the connection fields are sealed, so a change while running never touches them; tuning fields stay open', () => {
    const sealed = registry
      .decoratorsOf(PubsubPostgresConfig, { def: registry.get(Sealed) })
      .map((e) => e.member)
      .sort();
    testMatch.same(sealed, testMatch.someOf(['channelPrefix']));
    testMatch.same(
      sealed.filter((f) => ['isBaggageTrusted', 'maxPending', 'stopTimeoutMs'].includes(f ?? '')),
      [],
    );
  });
});

describe('failures of the server', () => {
  test('[pubsub-t120] a limit of the server and a timed-out statement fail the call only, by SQLSTATE', () => {
    const pubsub = PubsubPostgres.create('limits').configure(NOWHERE).attach();
    const map = (e: unknown, op = 'publish'): unknown =>
      (pubsub as unknown as { mapError(e: unknown, op: string): unknown }).mapError(e, op);
    const failure = (code: string): Error => Object.assign(new Error(code), { code });
    const busy = map(failure('53300'));
    assert.ok(busy instanceof PubsubQuotaError);
    assert.equal(busy.params['$status'], 429);
    assert.ok(map(failure('54000')) instanceof PubsubQuotaError);
    assert.ok(map(failure('57014')) instanceof PubsubTimeoutError);
    assert.ok(map(failure('08006')) instanceof PubsubUnavailableError);
  });
});

describe('refused credentials', () => {
  test('[pubsub-t121] SQLSTATE 28000, 28P01 and 42501 are PubsubAuthenticationError and fail the call only', () => {
    const pubsub = PubsubPostgres.create('refused').configure(NOWHERE).attach();
    const map = (e: unknown, op = 'publish'): unknown =>
      (pubsub as unknown as { mapError(e: unknown, op: string): unknown }).mapError(e, op);
    for (const code of ['28000', '28P01', '42501']) {
      assert.ok(
        map(Object.assign(new Error(code), { code })) instanceof PubsubAuthenticationError,
        code,
      );
    }
  });
});

describe('a listening client taken again during a LISTEN', () => {
  test('[pubsub-t122] a channel LISTENed while the client was taken again is LISTENed on the new client too', async () => {
    const pubsub = PubsubPostgres.create('retaken').configure(NOWHERE).attach();
    const queries: string[] = [];
    const inner = pubsub as unknown as {
      _database: unknown;
      _client: unknown;
      listen(options: object): Promise<{ stop(): Promise<void> }>;
    };
    const fresh = {
      query: ({ text }: { text: string }) => {
        queries.push(`new: ${text}`);
        return Promise.resolve();
      },
    };
    const old = {
      query: ({ text }: { text: string }) => {
        queries.push(`old: ${text}`);
        // The old client broke meanwhile; another one, taken before the channel was known, listens.
        inner._client = fresh;
        return Promise.resolve();
      },
    };
    inner._database = {};
    inner._client = old;
    try {
      const listener = await inner.listen({
        channels: ['orders_created'],
        patterns: [],
        onMessage: () => undefined,
      });
      testMatch.same(queries, ['old: LISTEN "orders_created"', 'new: LISTEN "orders_created"']);
      await listener.stop();
      assert.equal(queries.at(-1), 'new: UNLISTEN "orders_created"');
    } finally {
      inner._client = undefined;
      inner._database = undefined;
    }
  });
});

describe('the transport policy', () => {
  test('[pubsub-t202] the insecure exception of the options reaches the PostgreSQL connection the pub/sub opens', async () => {
    config.load({ sources: [testTool.source({ DEPLOY_ENV: 'production' })] });
    vi.spyOn(pg, 'Pool').mockImplementation(function () {
      throw new Error('no server in this test');
    });
    const pubsub = PubsubPostgres.create('legacy')
      .configure({
        host: 'db.internal',
        database: 'app',
        user: 'u',
        ssl: false,
        insecure: { reason: 'legacy server on a closed network' },
      })
      .attach();
    // pg fails to open here, after the policy let the connection through
    const code = await testTool.rejectionCodeOf(pubsub.connect());
    assert.ok(code?.startsWith('not-developer-error'), String(code));
    testMatch.like(transportPolicy.exceptions(), [
      {
        kind: 'postgres',
        name: 'legacy',
        tls: 'none',
        reason: 'legacy server on a closed network',
      },
    ]);
  });
});
