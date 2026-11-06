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
░████████  ░██████░████████░███████
░██    ░██      ░██  ░██  ░██
░██    ░██ ░███████  ░██   ░███████
░██    ░██░██   ░██  ░██         ░██
░██    ░██ ░█████░██  ░████░███████
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

# @leyyo/pubsub-nats

The NATS driver of the Leyyo pub/sub (core NATS, without JetStream), through the official client
(`@nats-io/transport-node`).

```bash
npm install @leyyo/core @leyyo/pubsub @leyyo/pubsub-nats
```

```ts
NatsPubSub.create().attach(); // PUBSUB_NATS_SERVERS=nats-1:4222;nats-2:4222
NatsPubSub.create('events').nats({ servers, user, pass, tls: {} }).attach();
```

- `PUBSUB_NATS_SERVERS` (`NatsPubSubConfig`) is read when the connection opens, unless
  `.nats({ servers })` gives them.
- Channels are NATS subjects, and a NATS `*` is one token as in the base. Headers travel as NATS
  headers.
- A message over the server's `max_payload` (1 MB by default) fails with
  `PubSubMessageTooLargeError`.
