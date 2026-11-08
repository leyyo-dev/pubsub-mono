# Later phases

- **Not here**: the cloud systems, JetStream and NATS queue groups keep or share out messages,
  which is broker work; leyyo/broker-mono plans them (`workspaces.md`).
- **Redis Cluster suite** (2026-11-08): `PubsubRedis` with `isCluster` (the Cluster driver folded
  into it) has passed only its tests without a server; `my-redis-cluster` does not start on the
  developer Mac, where macOS's AirPlay Receiver holds port 7000. Run the suite with
  `PUBSUB_REDIS_CLUSTER_URL` once the cluster runs.
