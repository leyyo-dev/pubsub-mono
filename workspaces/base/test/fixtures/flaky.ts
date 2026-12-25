// A memory pub/sub that can fail to open, for the tests of this package.
import {
  PubsubAuthenticationError,
  PubsubUnavailableError,
  type PubsubErrorClass,
  PubsubQuotaError,
  PubsubSetup,
  PubsubTimeoutError,
  type WireListener,
  type WireListenOptions,
  type WireMessage,
} from '@leyyo/pubsub';
import { PubsubMemory, type PubsubMemoryOptions } from '@leyyo/pubsub/testing';

/**
 * A memory pub/sub whose open fails while `failOpen` is set, and whose pings, publishes and
 * listeners fail while `isDropped` is set, like a server cut off after it opened.
 */
export class FlakyPubsub extends PubsubMemory {
  failOpen: Error | undefined;
  isDropped = false;
  /** The error its listeners fail to start with while set (another than `isDropped`'s). */
  failListen: Error | undefined;
  /** Holds the next open until it settles, so first operations surely meet while it opens. */
  openGate: Promise<void> | undefined;

  /** The setup of a flaky pub/sub. */
  static flaky(name?: string): PubsubSetup<FlakyPubsub, PubsubMemoryOptions> {
    return new PubsubSetup<FlakyPubsub, PubsubMemoryOptions>(
      name,
      (settings, n, _library, hooks) => new FlakyPubsub(n, settings, hooks),
      undefined,
    );
  }

  protected override async open(): Promise<void> {
    if (this.failOpen !== undefined) {
      throw this.failOpen;
    }
    const gate = this.openGate;
    this.openGate = undefined;
    await gate;
    return super.open();
  }

  protected override sendPing(): Promise<void> {
    return this.isDropped ? this._dropped('ping') : super.sendPing();
  }

  protected override send(channel: string, message: WireMessage): Promise<void> {
    return this.isDropped ? this._dropped('publish') : super.send(channel, message);
  }

  protected override listen(options: WireListenOptions): Promise<WireListener> {
    if (this.failListen !== undefined) {
      return Promise.reject(this.failListen);
    }
    return this.isDropped ? this._dropped('subscribe') : super.listen(options);
  }

  private _dropped(op: string): Promise<never> {
    return Promise.reject(
      new PubsubUnavailableError({ connection: this.name, driver: this.tech, op }),
    );
  }
}

/**
 * A memory pub/sub whose publishes and pings fail with `failSend`, mapped by `code`; its sends,
 * pings, opens and listeners may also wait for a gate, and its listeners may fail (`failListen`).
 */
export class RefusingPubsub extends PubsubMemory {
  failSend: Error | undefined;
  /** When set, a send and a ping wait for it. */
  sendGate: Promise<void> | undefined;
  /** When set, an open waits for it. */
  openGate: Promise<void> | undefined;
  /** When set, a listener starts once it settles. */
  listenGate: Promise<void> | undefined;
  /** When set, closing the connection waits for it (the connection counts as closed meanwhile). */
  closeGate: Promise<void> | undefined;
  /** When set, stopping a wire subscription waits for it. */
  stopGate: Promise<undefined> | undefined;
  /** How many of the next listeners fail to start, as a lost connection would. */
  failListens = 0;
  /** Listeners started and not stopped. */
  running = 0;

  /** The setup of a refusing pub/sub. */
  static refusing(name?: string): PubsubSetup<RefusingPubsub, PubsubMemoryOptions> {
    return new PubsubSetup<RefusingPubsub, PubsubMemoryOptions>(
      name,
      (settings, n, _library, hooks) => new RefusingPubsub(n, settings, hooks),
      undefined,
    );
  }

  protected override async send(channel: string, message: WireMessage): Promise<void> {
    await this.sendGate;
    if (this.failSend !== undefined) {
      throw this.failSend;
    }
    await super.send(channel, message);
  }

  protected override async sendPing(): Promise<void> {
    await this.sendGate;
    if (this.failSend !== undefined) {
      throw this.failSend;
    }
    await super.sendPing();
  }

  /** Opens begun, counted before they wait for `openGate`. */
  opensBegun = 0;

  /** The signals of its opens, in order. */
  readonly openSignals: (AbortSignal | undefined)[] = [];

  protected override async open(signal?: AbortSignal): Promise<void> {
    this.opensBegun++;
    this.openSignals.push(signal);
    await this.openGate;
    await super.open();
  }

  /** The signal of the last close of the connection. */
  closeSignal: AbortSignal | undefined;

  /** Forgets the connection at once, as a driver does, then waits for `closeGate`. */
  protected override async disconnect(signal?: AbortSignal): Promise<void> {
    this.closeSignal = signal;
    await super.disconnect();
    await this.closeGate;
  }

  protected override async listen(options: WireListenOptions): Promise<WireListener> {
    await this.listenGate;
    if (this.failListens > 0) {
      this.failListens--;
      throw new Error('connection reset');
    }
    const listener = await super.listen(options);
    this.running++;
    return {
      stop: async () => {
        await this.stopGate;
        this.running--;
        await listener.stop();
      },
    };
  }

  protected override errorClassOf(e: unknown): PubsubErrorClass | undefined {
    const code = (e as { code?: unknown }).code;
    return code === 'quota'
      ? PubsubQuotaError
      : code === 'timeout'
        ? PubsubTimeoutError
        : code === 'auth'
          ? PubsubAuthenticationError
          : undefined;
  }
}
