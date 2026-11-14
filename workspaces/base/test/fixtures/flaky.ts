// A memory pub/sub that can fail to open, for the tests of this package.
import { PubsubSetup } from '@leyyo/pubsub';
import { PubsubMemory, type PubsubMemoryOptions } from '@leyyo/pubsub/testing';

/** A memory pub/sub whose open fails while `failOpen` is set. */
export class FlakyPubsub extends PubsubMemory {
  failOpen: Error | undefined;

  /** The setup of a flaky pub/sub. */
  static flaky(name?: string): PubsubSetup<FlakyPubsub, PubsubMemoryOptions> {
    return new PubsubSetup<FlakyPubsub, PubsubMemoryOptions>(
      name,
      (settings, n, _library, hooks) => new FlakyPubsub(n, settings, hooks),
      undefined,
    );
  }

  protected override open(): Promise<void> {
    return this.failOpen === undefined ? super.open() : Promise.reject(this.failOpen);
  }
}
