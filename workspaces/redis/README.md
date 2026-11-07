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

The Redis driver of the Leyyo pub/sub. It builds on `@leyyo/cache-redis`: its node-redis, its
`REDIS_URL`, and its connections when one is shared; it installs no Redis client of its own.

```bash
npm install @leyyo/core @leyyo/cache @leyyo/cache-redis @leyyo/pubsub @leyyo/pubsub-redis
```

```ts
RedisPubSub.create().attach(); // REDIS_URL, the RedisConfig of @leyyo/cache-redis
RedisPubSub.create('events')
  .redis({ url, socket: { tls: true } })
  .pubsub({ prefix: 'prod' })
  .attach();
RedisPubSub.create('shared').share('main').attach(); // the server of the Redis cache `main`
```

- The URL comes from `.redis({ url })`, else from `.share(cache)`, else from `REDIS_URL` when the
  connection opens. `.share` takes the cache by its name, a DI token or itself (`prv.6.3`),
  duplicates its client (same URL, credentials and TLS) and opens
  the cache first when it is not; `.redis` and `.share` together are refused.
- Two connections: one publishes, one listens (a connection in subscriber mode takes no other
  commands). Commands fail at once while the connection is down (no offline queue).
- Redis pub/sub has no headers, so a message travels as a JSON envelope (`{ h, v }`); messages of
  other publishers are logged and dropped.
- Redis's `*` matches dots too; the base keeps only the channels a pattern matches by segment.
