import { describe, expect, it } from 'vitest';
import { pubSubSuite } from '@leyyo/pubsub/testing';
import { PostgresPubSub } from '@leyyo/pubsub-postgres';
import { PostgresDatabase } from '@leyyo/sql-postgres';

// Runs against a real server when PUBSUB_PG_URL is set (`postgres://user:password@host:5432/db`);
// skipped otherwise. Channels of a run carry a prefix of their own.
const url = process.env['PUBSUB_PG_URL'];

describe.skipIf(url === undefined)('[2] postgres', () => {
  pubSubSuite(2, async (prefix) => {
    const { hostname, port, pathname, username, password } = new URL(url ?? '');
    const database = PostgresDatabase.create(`${prefix}-db`)
      .sql({
        host: hostname,
        port: Number(port || '5432'),
        database: pathname.slice(1),
        user: decodeURIComponent(username),
        password: decodeURIComponent(password),
      })
      .attach();
    const pubsub = PostgresPubSub.create(prefix).database(database).attach();
    await pubsub.connect();
    return {
      pubsub,
      dispose: async () => {
        await database.close();
      },
    };
  });
});

describe.skipIf(url === undefined)('[4.1] postgres listener', () => {
  it('[4.1.1] a broken listener is taken again and listens on the same channels', async () => {
    const prefix = `r${String(process.pid)}x${String(Date.now())}`;
    const channel = `${prefix}.order-created`;
    const { hostname, port, pathname, username, password } = new URL(url ?? '');
    const database = PostgresDatabase.create(`${prefix}-db`)
      .sql({
        host: hostname,
        port: Number(port || '5432'),
        database: pathname.slice(1),
        user: decodeURIComponent(username),
        password: decodeURIComponent(password),
      })
      .attach();
    const pubsub = PostgresPubSub.create(prefix).database(database).attach();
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
});
