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

# @leyyo/pubsub-postgres

The PostgreSQL driver of the Leyyo pub/sub: LISTEN / NOTIFY on a database of `@leyyo/sql-postgres`,
for services that have PostgreSQL and no Redis. It installs no PostgreSQL client of its own.

```bash
npm install @leyyo/core @leyyo/sql @leyyo/sql-postgres @leyyo/pubsub @leyyo/pubsub-postgres
```

```ts
PostgresDatabase.create('main').sql({ host, database, user, password }).attach();
PostgresPubSub.create().database('main').attach(); // the `default` database when left out
```

- It publishes with `pg_notify` through the database's pool and listens on one client taken from
  the pool for its whole life (one connection of the pool less). The database is opened first when
  it is not; closing the pub/sub gives the client back and leaves the database open.
- Channels are exact: PostgreSQL has no patterns, so a pattern is refused when it subscribes. A
  channel, the prefix included, is at most 63 bytes.
- NOTIFY has no headers, so a message travels as a JSON envelope (`{ h, v }`), under 8000 bytes;
  a larger one fails with `PubSubMessageTooLargeError`.
- A notification sent inside a transaction is delivered when the transaction commits.
