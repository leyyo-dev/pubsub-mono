# Workspaces

- @leyyo/pubsub-redis
- @leyyo/pubsub-nats
- @leyyo/pubsub-postgres

The clouds (GCP Pub/Sub, SNS + SQS, Service Bus) keep messages and acknowledge them: they are
brokers, planned in leyyo/broker-mono as `@leyyo/broker-gcp`, `-aws` and `-azure`. JetStream and
NATS queue groups go there too (`@leyyo/broker-nats`); plain NATS stays here.
