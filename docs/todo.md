# Later phases

- **Redis Cluster**: sharded channels (`SPUBLISH` / `SSUBSCRIBE`); today a cluster delivers through
  plain `PUBLISH`.
- **Not here**: the cloud systems, JetStream and NATS queue groups keep or share out messages,
  which is broker work; leyyo/broker-mono plans them (`workspaces.md`).
