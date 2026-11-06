# Later phases

- **Propagated context fields**: carry the context fields marked `propagate` in headers, like the
  correlation id (together with leyyo/broker-mono, leyyo/server-mono and leyyo/http-mono).
- **Instances by token**: `.share(...)` and `.database(...)` take a name or the instance; a DI
  token is the third form of `prv.6.3`.
- **Reconnecting listeners**: a PostgreSQL listening client that breaks is not taken again, and
  its LISTENs are not repeated; Redis and NATS clients reconnect on their own.
- **More drivers**: the clouds of `workspaces.md`. GCP Pub/Sub, SNS + SQS and Service Bus keep
  messages and acknowledge them, so they may fit leyyo/broker-mono better; decide when they come.
- **Redis Cluster**: sharded channels (`SPUBLISH` / `SSUBSCRIBE`); today a cluster delivers through
  plain `PUBLISH`.
- **NATS queue groups**: one subscriber of a group gets each message; that is broker work, so it
  waits for a decision. JetStream stays with leyyo/broker-mono, if ever.
