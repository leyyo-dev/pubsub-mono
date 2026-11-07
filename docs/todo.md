# Later phases

- **Instances by token**: `.share(...)` and `.database(...)` take a name or the instance; a DI
  token is the third form of `prv.6.3`.
- **Reconnecting listeners**: a PostgreSQL listening client that breaks is not taken again, and
  its LISTENs are not repeated; Redis and NATS clients reconnect on their own.
- **Redis Cluster**: sharded channels (`SPUBLISH` / `SSUBSCRIBE`); today a cluster delivers through
  plain `PUBLISH`.
- **Not here**: the cloud systems, JetStream and NATS queue groups keep or share out messages,
  which is broker work; leyyo/broker-mono plans them (`workspaces.md`).
