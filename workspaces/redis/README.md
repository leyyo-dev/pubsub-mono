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

                        ░██░██
                        ░██
░██░████░███████  ░████████░██ ░███████
░███   ░██    ░██░██    ░██░██░██
░██    ░█████████░██    ░██░██ ░███████
░██    ░██       ░██   ░███░██       ░██
░██     ░███████  ░█████░██░██ ░███████
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

# @leyyo/pubsub-redis

The Redis driver of the Leyyo pub/sub. It builds on `@leyyo/cache-redis` (`dsr.5`): its
node-redis, its config and its connections; it installs no Redis client of its own.

```bash
npm install @leyyo/core @leyyo/cache @leyyo/cache-redis @leyyo/pubsub @leyyo/pubsub-redis
```

```ts
PubsubRedis.configure(PUBSUB_REDIS_CONFIG); // PUBSUB_REDIS_*, or CACHE_REDIS_*
PubsubRedis.create('events')
  .configure({ url, channelPrefix: 'prod' })
  .native({ client: { socket: { tls: true } } })
  .attach();
```

- `PUBSUB_REDIS_*` (`PubsubRedisConfig`) is the config of `@leyyo/cache-redis` under its own
  prefix, with `PUBSUB_REDIS_CHANNEL_PREFIX` and `PUBSUB_REDIS_IS_CLUSTER`. A key that is not set
  falls back to `CACHE_REDIS_*`, except the URL (a secret).
- At bootstrap it shares an attached `CacheRedis` with the same `url` and `prefix` (and no
  `.native(...)`): it publishes on the cache's client and listens on a copy of it. Otherwise it
  opens a cache connection of its own with the code of `@leyyo/cache-redis` and closes it with the
  pub/sub.
- Two connections: one publishes, one listens (a connection in subscriber mode takes no other
  commands). Commands fail at once while the connection is down (no offline queue).
- Redis pub/sub has no headers, so a message travels as a JSON envelope (`{ h, v }`); messages of
  other publishers are logged and dropped.
- Redis's `*` matches dots too; the base keeps only the channels a pattern matches by segment.

## Redis Cluster

```ts
PubsubRedis.create('events')
  .configure({ url, isCluster: true }) // url is one node; its user and password go to every node
  .native({ cluster: { nodeAddressMap } })
  .attach();
```

- Sharded channels (`SPUBLISH` / `SSUBSCRIBE`): a channel lives on the shard of its slot, so a
  message never travels the whole cluster. Sharded channels have no patterns, so a pattern is
  refused when it subscribes.
- `.native({ cluster })` passes node-redis's `createCluster` options through (`defaults`,
  `nodeAddressMap`); the root node is the `url` of the options, and Leyyo sets
  `disableOfflineQueue` in `defaults`.

<!-- lists:start -->

## Environment variables

| Key                           | Type                 | Default                               | Secret | Aliases |
| ----------------------------- | -------------------- | ------------------------------------- | ------ | ------- |
| `PUBSUB_REDIS_URL`            | text                 | (required)                            | secret |         |
| `PUBSUB_REDIS_PREFIX`         | text \| undefined    | (optional), else `CACHE_REDIS_PREFIX` |        |         |
| `PUBSUB_REDIS_CHANNEL_PREFIX` | text \| undefined    | (optional)                            |        |         |
| `PUBSUB_REDIS_IS_CLUSTER`     | boolean \| undefined | (optional)                            |        |         |

Read only when an instance is configured with the config of the driver (on demand); an instance named other than `main` reads the same keys with its name after the prefix.

## Errors

The package defines no error classes.

## Developer error codes

The codes of the `DeveloperError`s the package throws: a mistake in the code or its setup, never a runtime failure.

| Code                         | Message                                                                               |
| ---------------------------- | ------------------------------------------------------------------------------------- |
| `leyyo.pubsub.not-open`      | The Redis clients exist once the connection is opened                                 |
| `leyyo.pubsub.cluster-cache` | A pub/sub connection on one server cannot share a cache connection of a Redis Cluster |

## Literals

The package defines no literals.

<!-- lists:end -->
