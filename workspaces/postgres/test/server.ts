import { testTool } from '@leyyo/core/testing';
import type { SqlPostgresOptions } from '@leyyo/sql-postgres';

const env = testTool.envOf('PUBSUB_POSTGRES');
const fallback = testTool.envOf('SQL_POSTGRES');

/** A key of the tests: `PUBSUB_POSTGRES_*`, else `SQL_POSTGRES_*`, as the config falls back. */
const key = (field: string): string | undefined => env[field] ?? fallback[field];

const host = key('host');

/**
 * The server of the tests, from `PUBSUB_POSTGRES_*` (`dsr.7.1`) with the fallback of the config to
 * `SQL_POSTGRES_*`; the password is read only from `PUBSUB_POSTGRES_PASSWORD`, like a secret of the
 * config. `undefined` without a host, and the suites against a server are skipped.
 */
export const server: SqlPostgresOptions | undefined =
  host === undefined
    ? undefined
    : {
        host,
        port: Number(key('port') ?? '35432'),
        database: key('database') ?? 'postgres',
        user: key('user') ?? 'postgres',
        password: env['password'],
      };
