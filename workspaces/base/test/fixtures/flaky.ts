// A memory pub/sub that can fail to open, for the tests of this package.
import {
  type PubsubErrorClass,
  PubsubQuotaError,
  PubsubSetup,
  PubsubTimeoutError,
  type WireMessage,
} from '@leyyo/pubsub';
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

/** A memory pub/sub whose publishes and pings fail with `failSend`, mapped by `code`. */
export class RefusingPubsub extends PubsubMemory {
  failSend: Error | undefined;

  /** The setup of a refusing pub/sub. */
  static refusing(name?: string): PubsubSetup<RefusingPubsub, PubsubMemoryOptions> {
    return new PubsubSetup<RefusingPubsub, PubsubMemoryOptions>(
      name,
      (settings, n, _library, hooks) => new RefusingPubsub(n, settings, hooks),
      undefined,
    );
  }

  protected override send(channel: string, message: WireMessage): Promise<void> {
    return this.failSend === undefined
      ? super.send(channel, message)
      : Promise.reject(this.failSend);
  }

  protected override sendPing(): Promise<void> {
    return this.failSend === undefined ? super.sendPing() : Promise.reject(this.failSend);
  }

  protected override errorClassOf(e: unknown): PubsubErrorClass | undefined {
    const code = (e as { code?: unknown }).code;
    return code === 'quota'
      ? PubsubQuotaError
      : code === 'timeout'
        ? PubsubTimeoutError
        : undefined;
  }
}
