import { PubsubMemory } from '@leyyo/pubsub/testing';
import { pubsubSuite } from '@leyyo/pubsub-testing';

pubsubSuite(2, async (prefix) => {
  const pubsub = PubsubMemory.create(prefix).configure({}).attach();
  await pubsub.connect();
  return { pubsub };
});
