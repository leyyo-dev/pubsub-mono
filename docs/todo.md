# Later phases

## From the notes (user, 2026-11-17)

- [2][low] NATS reconnect loop (`nats/src/nats.ts` near 183): when `open()` is reached by another
  path (the core probe) while the loop waits, the loop sees `isConnected` and exits without
  subscribing the listeners again (deep audit).
