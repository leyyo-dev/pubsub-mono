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

░█████████████  ░███████ ░████████  ░███████
░██   ░██   ░██░██    ░██░██    ░██░██    ░██
░██   ░██   ░██░██    ░██░██    ░██░██    ░██
░██   ░██   ░██░██    ░██░██    ░██░██    ░██
░██   ░██   ░██ ░███████ ░██    ░██ ░███████
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

_Pub/Sub adapters for publishing messages to topics and subscribing to them._

🟩 leyyo
🟩 monorepo

🟦 typescript

🟥 x-monorepo

# @leyyo/pubsub-mono

Pub/sub of the Leyyo platform for Node.js: the pub/sub base and its drivers. A pub/sub connection
is named, opens at bootstrap when a subscriber uses it (or it is eager, as the memory connection
of the tests is by default), else on its first publish, and closes at shutdown. Every subscriber receives every message
published while it listens, at most once; nothing is kept for later (pubsub-t21, pubsub-t25). Publishing writes the
correlation id and the data version as headers; every received message runs in a context of its
own. A message may carry a deadline (`deadline` of `publish`); a subscriber that comes to it
later does not handle it (pubsub-t243, pubsub-t244). Work that must not be lost goes through a broker (leyyo/broker-mono) instead. Each workspace
versions on its own.

| Workspace                                                                          | Package                                                                          | What it is                                                         |
| ---------------------------------------------------------------------------------- | -------------------------------------------------------------------------------- | ------------------------------------------------------------------ |
| [base](https://github.com/leyyo-dev/pubsub-mono/tree/main/workspaces/base)         | [`@leyyo/pubsub`](https://www.npmjs.com/package/@leyyo/pubsub)                   | the pub/sub base and a memory pub/sub                              |
| [testing](https://github.com/leyyo-dev/pubsub-mono/tree/main/workspaces/testing)   | [`@leyyo/pubsub-testing`](https://www.npmjs.com/package/@leyyo/pubsub-testing)   | the shared driver tests, on Vitest; a dev dependency of tests only |
| [redis](https://github.com/leyyo-dev/pubsub-mono/tree/main/workspaces/redis)       | [`@leyyo/pubsub-redis`](https://www.npmjs.com/package/@leyyo/pubsub-redis)       | the Redis driver, on the node-redis of `@leyyo/cache-redis`        |
| [nats](https://github.com/leyyo-dev/pubsub-mono/tree/main/workspaces/nats)         | [`@leyyo/pubsub-nats`](https://www.npmjs.com/package/@leyyo/pubsub-nats)         | the NATS driver (core NATS), through the official client           |
| [postgres](https://github.com/leyyo-dev/pubsub-mono/tree/main/workspaces/postgres) | [`@leyyo/pubsub-postgres`](https://www.npmjs.com/package/@leyyo/pubsub-postgres) | LISTEN / NOTIFY on a database of `@leyyo/sql-postgres`             |

The reasons behind the design of the base and of each driver are in `docs/design.md`.

## Commands

| Command                    | What it does                                                                    |
| -------------------------- | ------------------------------------------------------------------------------- |
| `npm run check`            | typecheck, lint, format check, knip and the tests                               |
| `npm run build`            | builds every workspace into its `dist/`                                         |
| `npm test`                 | runs the tests; a driver's suite runs only when its server is given (see below) |
| `npm run fix`              | formats and fixes lint problems                                                 |
| `leyyo commit "<message>"` | commits everything, raising the version of every workspace when needed          |
| `leyyo publish`            | pushes, tests, builds and publishes every workspace the registry lacks          |

The Redis suite runs when `PUBSUB_REDIS_URL` is set (the refusal of a Redis Cluster and a proxy
when `CACHE_REDIS_CLUSTER_URL` and `CACHE_REDIS_PROXY_URL` are), the NATS suite when `PUBSUB_NATS_SERVERS` is, the PostgreSQL suite
when `PUBSUB_POSTGRES_HOST` (or `SQL_POSTGRES_HOST`) is, with `PUBSUB_POSTGRES_PASSWORD`.
