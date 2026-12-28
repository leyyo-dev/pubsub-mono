<!-- prettier-ignore-start -->
<!-- banner:start -->
```text
                    ░██                           ░██
                    ░██                           ░██
░████████ ░██    ░██░████████  ░███████ ░██    ░██░████████
░██    ░██░██    ░██░██    ░██░██       ░██    ░██░██    ░██
░██    ░██░██    ░██░██    ░██ ░███████ ░██    ░██░██    ░██
░███   ░██░██   ░███░███   ░██       ░██░██   ░███░███   ░██
░██░█████  ░█████░██░██░█████  ░███████  ░█████░██░██░█████
░██
░██

                                ░██
                                ░██
░████████  ░███████  ░███████░████████░████████░██░████░███████  ░███████
░██    ░██░██    ░██░██         ░██  ░██    ░██░███   ░██    ░██░██
░██    ░██░██    ░██ ░███████   ░██  ░██    ░██░██    ░█████████ ░███████
░███   ░██░██    ░██       ░██  ░██  ░██   ░███░██    ░██              ░██
░██░█████  ░███████  ░███████    ░████░█████░██░██     ░███████  ░███████
░██                                         ░██
░██                                   ░███████
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

🟩 leyyo
🟩 pubsub
🟩 postgres
🟩 experimental

🟦 typescript

🟥 x-be-component
🟥 x-mr-child

Stability: experimental, no stability promise yet.

# @leyyo/pubsub-postgres

The PostgreSQL driver of the Leyyo pub/sub: LISTEN / NOTIFY on a database of `@leyyo/sql-postgres`,
for services that have PostgreSQL and no Redis. It installs no PostgreSQL client of its own.

```bash
npm install @leyyo/core @leyyo/util-retry @leyyo/sql @leyyo/sql-postgres @leyyo/pubsub @leyyo/pubsub-postgres
```

```ts
PubsubPostgres.configure(PUBSUB_POSTGRES_CONFIG); // PUBSUB_POSTGRES_*, or SQL_POSTGRES_*
PubsubPostgres.named('events').configure({ host, database, user, password });
```

- `PUBSUB_POSTGRES_*` (`PubsubPostgresConfig`) is the config of `@leyyo/sql-postgres` under its
  own prefix, with `PUBSUB_POSTGRES_CHANNEL_PREFIX`. A key that is not set falls back to
  `SQL_POSTGRES_*`, except the password (a secret).
- The connection opens at bootstrap when a subscriber uses it or it is eager (`eager: true`,
  `PUBSUB_POSTGRES_EAGER`, `PUBSUB_EAGER`), else on its first publish (the base's "When a
  connection opens"). `PUBSUB_POSTGRES_LISTENERS=off` holds its subscribers back until
  `subscribers.start(...)`. `.native` before it opened throws `leyyo.pubsub.not-open`: await
  `pubsub.connect()` first, read it after a publish, or make the connection eager.
- When it opens it shares an attached `SqlPostgres` with the same connection parameters (and no
  `.native(...)`); when a connection opens is no parameter, so an eager SQL connection
  (`SQL_POSTGRES_EAGER`) is shared all the same, and so is a pub/sub connection that is eager or
  holds its listeners back; otherwise it opens one of its own with the code of `@leyyo/sql-postgres` and
  closes it with the pub/sub. A shared one stays its own host's.
- The connection goes through the transport policy of `@leyyo/core` (`transportPolicy`), as in
  `@leyyo/sql-postgres`: off loopback it needs TLS with the server's certificate verified, else it
  is refused with `leyyo.core.transport.refused`; on loopback (`localhost`, `127.0.0.1`, `::1`, a
  Unix socket) nothing is needed, and a host of the trusted network (`TRANSPORT_TRUSTED_HOSTS`)
  passes too. A connection that is protected another way (a legacy server on a closed network)
  takes an exception with its reason, `.configure({ ..., ssl: false, insecure: { reason } })` or
  `PUBSUB_POSTGRES_INSECURE_REASON` (else `SQL_POSTGRES_INSECURE_REASON`). The pub/sub passes it to the
  connection it opens; the exception is listed in the health output (`transport-exceptions`,
  pubsub-t202). The reason is required in `staging` and `production`.
- It publishes with `pg_notify` through the pool and listens on one client taken from it (one
  connection of the pool less); closing the pub/sub gives the client back.
- **Behaviour change (2026-12-24):** a statement that gets no answer within `callTimeoutMs` (a
  half-open connection behind a firewall or NAT) ends with its connection taken out of the pool, also
  of a pool it shares, so the next call gets a new one. Until then each such call kept a place of
  the pool until none was left (pubsub-t282).
- **Behaviour change (2026-12-25):** the listening client is asked every 30 s whether its server still
  answers; without an answer within 10 s (`callTimeoutMs` when that is shorter) it counts as broken and
  another one is taken, so a server that fell silent stops the messages for about 40 s at most, not
  until TCP notices (pubsub-t284). Its `LISTEN` and `UNLISTEN` have the limit of a call too.
- When the listening client breaks (the server restarts, the connection is killed), another one is
  taken, after 0.5 s and then twice as long each time up to 30 s (spread by ±20 %, `@leyyo/util-retry`; the wait is planned on `backgroundWork` of `@leyyo/core`, and the stop of the application does not wait for a retake of a listener it is about to close), and listens on the same channels
  again; `isConnected` is `false` meanwhile, and what was sent then is lost. An open meanwhile
  (the host's probe) joins that take: there is only ever one listening client, a client taken
  when one listens already goes back to the pool, and only the listening client delivers, so a
  message never comes twice (pubsub-t111). A channel is known before its LISTEN, so a client taken during the
  LISTEN listens on it too.
- Channels are exact: PostgreSQL has no patterns, so a pattern is refused when it subscribes. A
  channel, the prefix included, is at most 63 bytes.
- NOTIFY has no headers, so a message travels as a JSON envelope (`{ h, v }`, `pubsubEnvelope` of the base), under 8000 bytes;
  a larger one fails with `PubsubMessageTooLargeError`.
- A notification sent inside a transaction is delivered when the transaction commits.
- A limit of the server (SQLSTATE 53300, 53400, 53200, 54000) is `PubsubQuotaError` (429), a
  statement that ran out of time (57014, 55P03) `PubsubTimeoutError` (504); neither marks the
  connection down.

<!-- lists:start -->

## Environment variables

| Key                                       | Type                 | Default                                              | Secret | Aliases      |
| ----------------------------------------- | -------------------- | ---------------------------------------------------- | ------ | ------------ |
| `PUBSUB_POSTGRES_HOST`                    | text                 | (required), else `SQL_POSTGRES_HOST`                 |        | `PGHOST`     |
| `PUBSUB_POSTGRES_PORT`                    | integer \| undefined | (optional), else `SQL_POSTGRES_PORT`                 |        | `PGPORT`     |
| `PUBSUB_POSTGRES_DATABASE`                | text                 | (required), else `SQL_POSTGRES_DATABASE`             |        | `PGDATABASE` |
| `PUBSUB_POSTGRES_USER`                    | text                 | (required), else `SQL_POSTGRES_USER`                 |        | `PGUSER`     |
| `PUBSUB_POSTGRES_PASSWORD`                | text \| undefined    | (optional)                                           | secret |              |
| `PUBSUB_POSTGRES_POOL_MIN`                | integer \| undefined | (optional), else `SQL_POSTGRES_POOL_MIN`             |        |              |
| `PUBSUB_POSTGRES_POOL_MAX`                | integer \| undefined | (optional), else `SQL_POSTGRES_POOL_MAX`             |        |              |
| `PUBSUB_POSTGRES_POOL_IDLE_TIMEOUT_MS`    | integer \| undefined | (optional), else `SQL_POSTGRES_POOL_IDLE_TIMEOUT_MS` |        |              |
| `PUBSUB_POSTGRES_POOL_ACQUIRE_TIMEOUT_MS` | integer              | `15000`, else `SQL_POSTGRES_POOL_ACQUIRE_TIMEOUT_MS` |        |              |
| `PUBSUB_POSTGRES_CONNECT_TIMEOUT_MS`      | integer              | `10000`, else `SQL_POSTGRES_CONNECT_TIMEOUT_MS`      |        |              |
| `PUBSUB_POSTGRES_STATEMENT_TIMEOUT_MS`    | integer              | `300000`, else `SQL_POSTGRES_STATEMENT_TIMEOUT_MS`   |        |              |
| `PUBSUB_POSTGRES_STREAM_IDLE_TIMEOUT_MS`  | integer              | `60000`, else `SQL_POSTGRES_STREAM_IDLE_TIMEOUT_MS`  |        |              |
| `PUBSUB_POSTGRES_SSL`                     | boolean \| undefined | (optional), else `SQL_POSTGRES_SSL`                  |        |              |
| `PUBSUB_POSTGRES_INSECURE_REASON`         | text \| undefined    | (optional), else `SQL_POSTGRES_INSECURE_REASON`      |        |              |
| `PUBSUB_POSTGRES_CHANNEL_PREFIX`          | text \| undefined    | (optional), else `SQL_POSTGRES_CHANNEL_PREFIX`       |        |              |
| `PUBSUB_POSTGRES_IS_BAGGAGE_TRUSTED`      | boolean \| undefined | (optional), else `SQL_POSTGRES_IS_BAGGAGE_TRUSTED`   |        |              |
| `PUBSUB_POSTGRES_MAX_PENDING`             | integer \| undefined | (optional), else `SQL_POSTGRES_MAX_PENDING`          |        |              |
| `PUBSUB_POSTGRES_STOP_TIMEOUT_MS`         | integer \| undefined | (optional), else `SQL_POSTGRES_STOP_TIMEOUT_MS`      |        |              |
| `PUBSUB_POSTGRES_HANDLER_TIMEOUT_MS`      | integer \| undefined | (optional), else `SQL_POSTGRES_HANDLER_TIMEOUT_MS`   |        |              |
| `PUBSUB_POSTGRES_HANDLER_GRACE_MS`        | integer \| undefined | (optional), else `SQL_POSTGRES_HANDLER_GRACE_MS`     |        |              |
| `PUBSUB_POSTGRES_CALL_TIMEOUT_MS`         | integer \| undefined | (optional), else `SQL_POSTGRES_CALL_TIMEOUT_MS`      |        |              |
| `PUBSUB_POSTGRES_MAX_CHANNELS`            | integer \| undefined | (optional), else `SQL_POSTGRES_MAX_CHANNELS`         |        |              |
| `PUBSUB_POSTGRES_EAGER`                   | boolean \| undefined | (optional), else `SQL_POSTGRES_EAGER`                |        |              |
| `PUBSUB_POSTGRES_LISTENERS`               | boolean \| undefined | (optional), else `SQL_POSTGRES_LISTENERS`            |        |              |

Read only when an instance is configured with the config of the driver (on demand); an instance named other than `main` reads the same keys with its name after the prefix.

## Errors

The package defines no error classes.

## Developer error codes

The codes of the `DeveloperError`s the package throws: a mistake in the code or its setup, never a runtime failure.

| Code                                     | Message                                                       |
| ---------------------------------------- | ------------------------------------------------------------- |
| `leyyo.pubsub.not-open`                  | The PostgreSQL pub/sub works once it is connected             |
| `leyyo.pubsub.postgres.channel-too-long` | A PostgreSQL channel is at most 63 bytes, the prefix included |

## Literals

The package defines no literals.

<!-- lists:end -->
