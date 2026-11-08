import { pubsubSuite, PubsubMemory } from '@leyyo/pubsub/testing';

pubsubSuite(2, async (prefix) => {
  const pubsub = PubsubMemory.create(prefix).configure({}).attach();
  await pubsub.connect();
  return { pubsub };
});
