import { pubSubSuite, MemoryPubSub } from '@leyyo/pubsub/testing';

pubSubSuite(2, async (prefix) => {
  const pubsub = MemoryPubSub.create(prefix).attach();
  await pubsub.connect();
  return { pubsub };
});
