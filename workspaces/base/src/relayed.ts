import { type ConnectionDirection, DeveloperError } from '@leyyo/core';
import { PubsubBase, type PubsubOptions, type WireListener } from './base.ts';

/**
 * What `pubsubs.get(name)` answers in an isolated worker for a connection the worker did not
 * attach (common-1683): a connection that opens nothing in the worker. Its `publish` and `ping` go
 * to the main thread's open connection of the same name (the relays `leyyo.pubsub.publish` and
 * `leyyo.pubsub.ping`, through `PubsubBase`); `subscribe` and `iterate` are refused
 * (`leyyo.pubsub.subscribe-in-worker`), and `native` has no client. `connect` and `close` do
 * nothing: the connection belongs to the main thread.
 * @internal
 */
export class PubsubRelayed extends PubsubBase<never> {
  /** It only publishes, through the main thread. */
  static override direction: ConnectionDirection = 'outbound';

  /**
   * A relaying connection of the name.
   * @throws {DeveloperError} `leyyo.pubsub.invalid-name`.
   */
  constructor(name: string) {
    super('relay', name, { options: {} satisfies PubsubOptions });
  }

  /**
   * There is no client in a worker.
   * @throws {DeveloperError} `leyyo.pubsub.worker-connection`.
   */
  get native(): never {
    return this._refuse('native');
  }

  /** Always `false`: nothing is open in the worker; the main thread's connection publishes. */
  // eslint-disable-next-line @typescript-eslint/class-literal-property-style -- implements the abstract accessor of PubsubBase
  get isConnected(): boolean {
    return false;
  }

  /** Does nothing: the connection of the main thread opens with its lifecycle. */
  override connect(): Promise<void> {
    return Promise.resolve();
  }

  protected open(): Promise<void> {
    return Promise.resolve();
  }

  protected disconnect(): Promise<void> {
    return Promise.resolve();
  }

  // The base relays publishes and pings in a worker, so these are never reached there.
  protected sendPing(): Promise<void> {
    return Promise.reject(this._failure('ping'));
  }

  protected send(): Promise<void> {
    return Promise.reject(this._failure('send'));
  }

  protected listen(): Promise<WireListener> {
    return Promise.reject(this._failure('listen'));
  }

  /**
   * Refuses a call that needs a client of the worker's own.
   * @throws {DeveloperError} `leyyo.pubsub.worker-connection`.
   */
  private _refuse(call: string): never {
    throw this._failure(call);
  }

  /** The developer error of a call that needs a client of the worker's own. */
  private _failure(call: string): DeveloperError {
    return new DeveloperError(
      'leyyo.pubsub.worker-connection',
      `An isolated worker has no client of the pub/sub connection ${this.name}`,
      {
        connection: this.name,
        driver: this.tech,
        call,
        hint: 'An isolated worker opens no pub/sub connection; pubsubs.get(name) answers a connection whose publish and ping go to the main thread, and nothing else reaches a server.',
        fix: `Publish or ping through pubsubs.get('${this.name}'), and make the other calls on the main thread (a class that is not @Isolated()).`,
      },
    );
  }
}
