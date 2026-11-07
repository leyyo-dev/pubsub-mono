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
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

# @leyyo/pubsub

The pub/sub base of the Leyyo platform for Node.js: named connections, channels and patterns,
at-most-once delivery to every subscriber, a memory pub/sub and the shared driver tests.

```bash
npm install @leyyo/core @leyyo/cache @leyyo/cache-redis @leyyo/pubsub @leyyo/pubsub-redis
```

```ts
RedisPubSub.create().attach(); // REDIS_URL; opens at bootstrap, closes at shutdown

const pubsub = pubSubs.get();
await pubsub.subscribe<{ key: string }>({
  channels: 'caches.entry-changed',
  handler: async (m) => localCache.delete(m.data.key),
});
await pubsub.publish('caches.entry-changed', { data: { key: 'order:42' } });
```

- Every subscriber receives every message published while it listens, at most once. A failing
  handler is logged and its message dropped; nothing is tried again or kept. Use a broker for work
  that must not be lost.
- Channels are `<domain>.<event-name>` in kebab-case. A subscriber may give patterns where `*`
  stands for one segment (`orders.*`).
- Messages of one subscription are handled one after the other, in the order they came, each in an
  `event` context with the publisher's correlation id and the `messaging` fields of `@leyyo/core`
  (`system`, `destination`, `attempt` 1).
- The context fields marked `propagate` travel in the W3C `baggage` header and are set again in
  the subscriber's context (`propagation` of `@leyyo/core`); the correlation id travels in
  `correlation-id` (`correlation.toEvent`).
- `.pubsub({ prefix: 'dev' })` writes a first segment before every channel on the wire, so several
  environments can share one server.
- `drain()` waits for the messages received so far; `close()` stops the subscribers, waits for them
  and closes the connection. `ping()` asks the server for an answer.
- A message over the limit of the system fails with `PubSubMessageTooLargeError` (413).

## Health and metrics

When the application has imported `@leyyo/app-infra`, `PubSubHost` gives every connection a
non-critical health check, `pubsub-<name>` (`PubSub.ping`), and `pubSubMetrics` measures the
messages on the metrics endpoint:

| Metric                            | Labels                            |
| --------------------------------- | --------------------------------- |
| `pubsub_messages_published_total` | `connection`, `channel`           |
| `pubsub_messages_received_total`  | `connection`, `channel`, `result` |
| `pubsub_message_duration_seconds` | `connection`, `channel`           |

`channel` is the channel the message was published to, also for a subscriber with a pattern.
`result` is `ok`, `failed` (the handler threw, `@Input` included) or `invalid` (not JSON; it has
no duration). Without `@leyyo/app-infra` nothing is measured.

## Subscribers and publishers

```ts
@Subscriber() // { pubsub: 'events' } for another connection
export class LocalCacheSubscriber {
  @OnChannel('caches.entry-changed')
  @Input(EntryChangedDto)
  async changed(data: EntryChangedDto, ctx: HandlerContext): Promise<void> {
    localCache.delete(data.key); // ctx.get(CHANNEL_MESSAGE) has the channel and the headers
  }
}

@Publisher()
export class LocalCachePublisher {
  @Emit('caches.entry-changed')
  @Input(EntryChangedDto)
  changed(data: EntryChangedDto, options?: EmitOptions): Promise<void> {
    return emitted(data, options);
  }
}
```

- `@Subscriber` classes are subscribed at bootstrap, one subscription per `@OnChannel` method, and
  stopped at shutdown; data that does not pass `@Input` is logged and dropped.
- `@Publisher` replaces the body of every `@Emit` method: the data goes through `@Input`, then to
  the channel. Both classes are injectable, stereotypes `subscriber` and `publisher`.

## Tests

`@leyyo/pubsub/testing` has `MemoryPubSub` for tests of code that publishes or subscribes
(`native` keeps every published message) and `pubSubSuite`, the tests every driver passes.
