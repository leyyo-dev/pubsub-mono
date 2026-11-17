# Later phases

## From the notes (user, 2026-11-17)

- [2][low] NATS reconnect loop (`nats/src/nats.ts` near 183): when `open()` is reached by another
  path (the core probe) while the loop waits, the loop sees `isConnected` and exits without
  subscribing the listeners again (deep audit).

## Docs out of date (user, 2026-11-17)

Found while writing `docs/use-cases.md`; the code is right, the docs follow it.

- [3][mid] The README of `@leyyo/pubsub` names `MESSAGING_COMMANDS`; the hub reads
  `HUB_MESSAGING_COMMANDS` (`app-mono/workspaces/hub/src/config/hub-messaging.config.ts`).
