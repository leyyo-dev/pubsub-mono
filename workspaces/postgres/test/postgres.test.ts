import { describe } from 'vitest';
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
