import { describe, expect, it } from 'vitest';
import { pubsubSuite } from '@leyyo/pubsub/testing';
import { PubsubPostgres } from '@leyyo/pubsub-postgres';
import { sqls } from '@leyyo/sql';
import { SqlPostgres } from '@leyyo/sql-postgres';
import { server } from './server.ts';

// Runs against a real server when PUBSUB_POSTGRES_HOST (or SQL_POSTGRES_HOST) is set, with
// PUBSUB_POSTGRES_PASSWORD; skipped otherwise. Channels of a run carry a prefix of their own.
const options = server ?? { host: '', database: '', user: '' };

describe.skipIf(server === undefined)('[2] postgres', () => {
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

describe.skipIf(server === undefined)('[4.1] postgres listener', () => {
  it('[4.1.1] a broken listener is taken again and listens on the same channels', async () => {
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
      await expect.poll(() => pubsub.isConnected, { timeout: 5000 }).toBe(false);
      await expect.poll(() => pubsub.isConnected, { timeout: 10_000 }).toBe(true);
      await pubsub.publish(channel, { data: 7 });
      await expect.poll(() => got, { timeout: 5000 }).toEqual([7]);
    } finally {
      await pubsub.close();
      await database.close();
    }
  }, 30_000);

  it('[4.1.2] an open while the listener is taken again shares that take: one client, each message once', async () => {
    // The database of [4.1.1] has the same parameters; only one may be attached to share.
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
      await expect.poll(() => pubsub.isConnected, { timeout: 5000 }).toBe(false);
      // The host's probe of a connection that is down opens it while the retake waits.
      await Promise.all([pubsub.connect(), pubsub.connect()]);
      expect(pubsub.isConnected).toBe(true);
      // Let the pending retake fire; it must not take a second client.
      await new Promise((resolve) => setTimeout(resolve, 1500));
      const listening = await database.execute<{ count: string }>(
        'SELECT count(*)::text AS count FROM pg_stat_activity WHERE query = $1 AND state = $2',
        [`LISTEN "${channel}"`, 'idle'],
      );
      expect(listening.rows[0]?.count).toBe('1');
      await pubsub.publish(channel, { data: 7 });
      await expect.poll(() => got, { timeout: 5000 }).toEqual([7]);
      await new Promise((resolve) => setTimeout(resolve, 300));
      expect(got).toEqual([7]);
    } finally {
      await pubsub.close();
      await database.close();
    }
  }, 30_000);
});
