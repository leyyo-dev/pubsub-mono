// The shared tests of the pubsub packages. They need Vitest, so they live in this test-only
// package (a dev dependency); the fakes that need no Vitest stay in `@leyyo/pubsub/testing`.
import './leyyo/guard.ts';

export { pubsubSuite, type PubsubSuiteFactory, type PubsubSuiteTarget } from './suite.ts';
