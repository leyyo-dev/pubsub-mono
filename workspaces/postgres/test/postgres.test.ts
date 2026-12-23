import { describe, test, vi } from 'vitest';
import { strict as assert } from 'node:assert';
import { testMatch, testTool } from '@leyyo/core/testing';
import { pubsubSuite } from '@leyyo/pubsub-testing';
import { PubsubPostgres } from '@leyyo/pubsub-postgres';
import { sqls } from '@leyyo/sql';
import { SqlPostgres } from '@leyyo/sql-postgres';
import { server } from './server.ts';
import { vitestKit } from '@leyyo/test/vitest';

// Runs against a real server when PUBSUB_POSTGRES_HOST (or SQL_POSTGRES_HOST) is set, with
// PUBSUB_POSTGRES_PASSWORD; skipped otherwise. Channels of a run carry a prefix of their own.
const options = server ?? { host: '', database: '', user: '' };

describe.skipIf(server === undefined)('postgres', () => {
  vitestKit.useRealRun({
    package: '@leyyo/pubsub-postgres',
    target: 'PostgreSQL 16 (postgres:16-alpine)',
    kind: 'container',
  });
  pubsubSuite(2, async (prefix) => {
    const database = SqlPostgres.create(`${prefix}-db`).configure(options).attach();
    await database.connect();
    const pubsub = PubsubPostgres.create(prefix).configure(options).attach();
    await pubsub.connect();
    return {
      pubsub,
      dispose: async () => {
        await database.close();
        // The next test attaches a database of the same parameters; only one may match.
        sqls.$testReset();
      },
    };
  });
});

describe.skipIf(server === undefined)('postgres listener', () => {
  vitestKit.useRealRun({
    package: '@leyyo/pubsub-postgres',
    target: 'PostgreSQL 16 (postgres:16-alpine)',
    kind: 'container',
  });
  test('[pubsub-t110] a broken listener is taken again and listens on the same channels', async () => {
    const prefix = `r${String(process.pid)}x${String(Date.now())}`;
    const channel = `${prefix}.order-created`;
    const database = SqlPostgres.create(`${prefix}-db`).configure(options).attach();
    await database.connect();
    const pubsub = PubsubPostgres.create(prefix).configure(options).attach();
    await pubsub.connect();
    const got: number[] = [];
    try {
      await pubsub.subscribe<number>({
        channels: channel,
        handler: (m) => {
          got.push(m.data);
          return Promise.resolve();
        },
      });
      await database.execute(
        'SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query = $1',
        [`LISTEN "${channel}"`],
      );
      await vi.waitFor(
        () => {
          assert.equal(pubsub.isConnected, false);
        },
        { timeout: 5000 },
      );
      await vi.waitFor(
        () => {
          assert.equal(pubsub.isConnected, true);
        },
        { timeout: 10_000 },
      );
      await pubsub.publish(channel, { data: 7 });
      await vi.waitFor(
        () => {
          testMatch.same(got, [7]);
        },
        { timeout: 5000 },
      );
    } finally {
      await pubsub.close();
      await database.close();
    }
  }, 30_000);

  test('[pubsub-t111] an open while the listener is taken again shares that take: one client, each message once', async () => {
    // The database of pubsub-t110 has the same parameters; only one may be attached to share.
    sqls.$testReset();
    const prefix = `t${String(process.pid)}x${String(Date.now())}`;
    const channel = `${prefix}.order-created`;
    const database = SqlPostgres.create(`${prefix}-db`).configure(options).attach();
    await database.connect();
    const pubsub = PubsubPostgres.create(prefix).configure(options).attach();
    await pubsub.connect();
    const got: number[] = [];
    try {
      await pubsub.subscribe<number>({
        channels: channel,
        handler: (m) => {
          got.push(m.data);
          return Promise.resolve();
        },
      });
      await database.execute(
        'SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query = $1',
        [`LISTEN "${channel}"`],
      );
      await vi.waitFor(
        () => {
          assert.equal(pubsub.isConnected, false);
        },
        { timeout: 5000 },
      );
      // The host's probe of a connection that is down opens it while the retake waits.
      await Promise.all([pubsub.connect(), pubsub.connect()]);
      assert.equal(pubsub.isConnected, true);
      // Let the pending retake fire; it must not take a second client.
      await testTool.settle(1500);
      const listening = await database.execute<{ count: string }>(
        'SELECT count(*)::text AS count FROM pg_stat_activity WHERE query = $1 AND state = $2',
        [`LISTEN "${channel}"`, 'idle'],
      );
      assert.equal(listening.rows[0]?.count, '1');
      await pubsub.publish(channel, { data: 7 });
      await vi.waitFor(
        () => {
          testMatch.same(got, [7]);
        },
        { timeout: 5000 },
      );
      await testTool.settle(300);
      testMatch.same(got, [7]);
    } finally {
      await pubsub.close();
      await database.close();
    }
  }, 30_000);
});
