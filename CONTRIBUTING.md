# Contributing

Leyyo monorepo of pub/sub systems (the leyyo `mon` rules). The base package `@leyyo/pubsub` lives
in `workspaces/base`; every driver is `@leyyo/pubsub-{role}` in `workspaces/{role}`. The root
`workspaces` field lists them in build order. The developer tools (version, commit, publish,
banner) come from the global leyyo CLI (`npm i -g @leyyo/cli-runner`); nothing a CI runs needs it.
`workspaces.md` lists the drivers planned; `docs/design.md` gathers the decisions and their reasons.

## Pub/sub or broker

A pub/sub connection delivers a message to every subscriber listening at that moment, at most
once: no consumer groups, no acknowledgements, no retries, no dead letters, no history. It is for
signals every instance must see and that may be lost: clearing a local cache, fanning a WebSocket
message out to every pod, a changed setting. Work that must not be lost goes through a broker of
leyyo/broker-mono. MQTT is a monorepo of its own.

Not here: the cloud systems, JetStream and NATS queue groups keep or share out messages, which is
broker work; leyyo/broker-mono plans them (`workspaces.md`).

## Dependencies

- `@leyyo/core` comes from the registry (leyyo/common-mono publishes it). It is a peer dependency
  of every package, and a dev dependency for its own tests.
- `@leyyo/pubsub` is a peer dependency of every driver, linked with `"*"` as a dev dependency.
- The library of a driver is installed by that driver only. A driver on a system another Leyyo
  package already connects to builds on that package instead, as a peer dependency:
  `pubsub-redis` on `@leyyo/cache-redis`, `pubsub-postgres` on `@leyyo/sql-postgres` (`dsr.5`):
  their configs extend the root's under their own prefix with a `fallback`, and
  `PubsubBase.shareOf` finds an attached root connection with the same parameters to share,
  when the connection opens; `eager` and `listeners` say when a connection opens, not where it
  connects, so they are left out of the comparison (an eager root is shared too).
- A driver loads its own library with `await import(...)` in `open()` (types with `import type`),
  so importing the driver loads no library: NATS does (`@nats-io/transport-node`). None of the
  drivers re-exports its library, so none has a `/sdk` entry.
- There is no `pubsub-contracts` and no `pubsub-types`.
- Inside this repository packages resolve to their source through the `@leyyo/pubsub-mono`
  condition (tsconfig `customConditions`, Vitest `resolve.conditions`), in builds to `dist/`.

## Code

The code rules of leyyo/common-mono's `CONTRIBUTING.md` apply here as they are: English, JSDoc on
every export, `.ts` extensions in relative imports, `import type`, full strictness, no `any`,
standard TC39 decorators, `@leyyo/core` imported first.

- Pub/sub connections are data sources (the leyyo `dsr` rule), not providers (`prv.6.1`): a
  driver `Pubsub{Driver}` extends `PubsubBase` and its setup `PubsubSetup` (`.configure(...)`,
  `.native(...)`, `.attach()`); its config `Pubsub{Driver}Config` (`PUBSUB_{DRIVER}_*`) is on
  demand. `.attach()` adds the connection to the pool (`pubsubs.get(name)`, `main` by default), and
  `PubsubHost` opens and closes them with the lifecycle: it reads every connection's config at
  bootstrap, prepares the subscribers (`subscribers.prepare`), opens a connection with a `pull`
  subscriber (or an eager one) then, and leaves any other for its first use
  (`connections.register` / `start` / `ensureOpen` of `@leyyo/core`; `_run` of `PubsubBase` opens
  it). A driver's `static direction` is `mixed` unless it only publishes. Its
  `static defaultEager` is `false` unless it opens nothing real: `PubsubMemory` sets `true`, so it
  opens at bootstrap when nothing else decides. `PubsubConfig`
  (`PUBSUB_EAGER`, `PUBSUB_LISTENERS`) wins over the `eager` and `listeners` of every
  connection.
- A connection attached after the host's bootstrap hook (record-39): the pool tells its watch
  (`pubsubs.$leyyo.watch`, `createAttachWatch` of `@leyyo/core`), the host registers it with `connections` and its
  health check at once and runs the rest of bootstrap for it in the background (`_joinLate`:
  config, `subscribers.prepareLate`, `connections.start`, `publishers.declare(container, name)`);
  `connectLate` (`ready`, `verify`) waits for it and refuses the subscribers and publishers whose
  connection is still missing (`docs/design.md`, decision 21). Drivers need no code for it.
- Channels follow the topic names of `nam.9`: `<domain>.<event-name>`, kebab-case segments;
  `dataVersion` travels in a header, and only a breaking change that subscribers cannot read side
  by side moves to a channel ending in `v2`, `v3`, ... (`nam.9.2`, 2026-12-16; the first version
  has none). The base checks no version segment: unlike broker, which warns about a misplaced one,
  it takes any kebab-case segment. A subscriber may give patterns where
  `*` stands for one segment; a driver whose system matches wider (Redis) leaves the rest to the
  base.
- The `prefix` of a connection is a first segment on the wire only; handlers never see it.
- The fields of a config class that say where and as whom a driver connects (servers,
  credentials, the channel prefix; Redis and PostgreSQL inherit theirs from the cache and SQL
  drivers) are `@Sealed()` (`dsr.9.1`): they never change while running; only the pending limit,
  the stop timeout and the baggage trust stay open. Each driver's `setup.test.ts` checks them.
- A driver says what it cannot do (`hasPatterns`), and the base refuses it when it is asked for.
- `@Subscriber` / `@OnChannel` and `@Publisher` / `@Emit` are stereotypes (`subscriber`,
  `publisher`), the pub/sub side of the broker's `@Listener` and `@Producer`.
- `PubsubHost` registers a non-critical health check per connection (`pubsub-<name>`) through
  `healthChecks` of `@leyyo/core`, and `pubsubMetrics` creates its metrics through `metricFactory`
  at their first use (`inf.8`); `@leyyo/app-infra` plugs into these contracts when the application
  imports it. The package never depends on it or imports it, not even in its tests: they plug
  `testTool.infra()` of `@leyyo/core/testing` (`infra: true` of the contract suite).
- Hooks (`docs/hooks.md` of leyyo/common-mono): `pubsubs.hook(...)` attaches a `PubsubHook`
  (`SourceHook` of `@leyyo/core`) or a transport to `pubsubHooks` (`src/hooks.ts`, not exported).
  `PubsubBase.connect()` calls `sourceHookTool.opened(...)` after a successful open and `close()`
  calls `sourceHookTool.closed(...)`, so every driver and the memory implementation report;
  `pubsubs.$testReset()` forgets the hooks too. A connection's own hooks (`.hook(...)` of
  `PubsubSetup`, a `HookSet` per setup) travel like `.native(...)`: the factory and every driver's
  constructor pass them on to `PubsubBase`, which gives them as `own` to `sourceHookTool`. The pool's
  `hook(...)` takes `HookAddOptions` (`override`). A driver that builds a root connection of another
  repo (`SqlPostgres`, `CacheRedis`) does not pass its own hooks to that root.
  A driver built on another repo's driver passes the root's area to `shareOf(own, attached, area)`
  (`sql` for postgres, `cache` for redis); the shared connection goes out as `sharedWith`.
- Endpoints for a hook attached late (2026-12-23): `src/pool.ts` registers the area's source
  (`messagingHookTool.registerSource(pubsubHooks, ...)`), which reads `$leyyo.endpoints()` of the
  attached connections: the endpoints of the living subscribers and of the writers `declare`
  marked in the writers cache. A new place that calls `messagingHookTool.declared` must be
  readable there too, with the same input. Drivers need no code for it.
  A driver implements `open()` (does nothing when open) and `disconnect()`; `connect()` is the
  base's.
- A handler may stop its own subscription, drain or close its own connection (`[n.4]` of
  `pubsubSuite`, last since it closes the suite's connection): the base knows from an
  `AsyncLocalStorage` which subscriber's handler calls and never waits for that subscriber's
  chain, which holds the calling handler (until 2026-11-16 it waited `stopTimeoutMs` and dropped
  the messages held). A call from anywhere else still waits.
- `PubsubBase.iterate` (2026-11-22, for the subscriptions `leyyo convert nest` writes for
  leyyo/graphql-mono) is a subscriber whose handler only holds the message in a
  `PubsubIteratorImpl` (`src/iterator.ts`, not exported) and answers `held` or `dropped`; the base
  counts `dropped` at once and leaves `held` to the iterator, which counts `ok` when the loop takes
  a message and `dropped` for those it holds when it ends. The handler never waits, so
  `maxPending` and `handlerTimeoutMs` never come into play; the iterator's own bound is `maxHeld`.
  A full iterator drops the newest message, like a subscriber (the user, 2026-11-22: the same rule
  everywhere, not "drop the oldest"), and an abort ends the loop quietly. It subscribes before it
  resolves (not lazily on the first `next()`), so nothing published after the `await` is missed. A
  stop or a close tells the iterator through `onEnd` of the running subscriber, so a waiting loop
  never hangs on a closed connection.
- Push delivery (2026-11-27, `docs/edge.md` E10 of leyyo/common-mono, in the shape of broker-30
  and queue-27): a subscription in `push` mode (`SubscribeOptions.mode`, the `mode` of
  `subscribers.mount`) starts no driver listener; `PubsubBase.deliver(channel, WireMessage[])`
  puts each message into the chain of every push subscription that matches (the `accept` of
  `Running`, which the pulling listener's `onMessage` uses too) and answers a `DeliverResult` per
  message, the worst of its subscribers. The broker's `single-try` retry mode has no pub/sub side:
  a message always has one attempt. The registry has the broker's `listeners` shape too
  (pubsub-186, 2026-12-17): `subscribers.useMode('push')` sets the mode `PubsubHost` mounts with,
  and `subscribers.deliver({ pubsub, channel, messages })` adds the prefix and hands the messages
  to the connection's `deliver`, refusing a channel no push subscriber reads
  (`no-push-subscriber`, `not-push`) and answering `dropped` after a shutdown.
- `subscribers.lazy(entry, { channels, pubsub })` (broker-309, the twin of the broker's
  `listeners.lazy`) declares a subscriber by the FQN of a unit entry through `lazyHost` of
  `@leyyo/core`: `prepare` subscribes one subscription per declared channel at start (an inbound
  user, so the connection opens), and each handler loads the class on its first message, then runs
  the method naming its channel. Pub/sub has no retries or dead letters: a failed load, a class
  that is no subscriber or names other channels (`lazy-not-a-subscriber`,
  `lazy-channels-mismatch`) fail that message like any handler (logged, counted `failed`, dropped),
  and the next message loads again. A decorated class whose FQN is declared lazily is not mounted
  eagerly; options on its `@Subscriber` stop the start (`lazy-declared-twice`).
  A `@Lazy() @Subscriber` class (common-1475) keeps its declaration on the class: `prepare`
  subscribes it from its record (`lazyRecords.of('subscriber')`,
  `{ options, methods: [{ member, args }] }`) through the same path and compares the loaded class
  with it (`lazyRecords.verify` of `lazyRecords.hostDataOf`); a message of a recorded channel the
  class no longer handles fails (`lazy-channels-mismatch`). One loaded at start is mounted eagerly
  and compared there; a record that `subscribers.lazy` declares too stops the start.
  A record marked `isolated` (`@Lazy() @Isolated()`, common-1682) handles each message in a
  worker thread through the invoker `leyyo.pubsub.message` (`subscribers.runIsolated` in the
  worker, the queue's `leyyo.queue.job` in shape); the class never loads on the main thread.
- In an isolated worker `pubsubs.get` / `find` answer a `PubsubRelayed` (`src/relayed.ts`, not
  exported) for a name the worker did not attach (common-1683); `PubsubBase.publish` and `ping`
  relay (`leyyo.pubsub.publish`, `leyyo.pubsub.ping`), `subscribe` and `iterate` refuse
  (`leyyo.pubsub.subscribe-in-worker`).
- The deadline of a message (server-441, `docs/design.md` decision 20) is the base's: `_wire`
  writes `deadline` of `PublishInput` with `callDeadline.toMessage` (`deadline` is in
  `RESERVED_HEADERS`), `_handle` reads it with `callDeadline.fromMessage` in the message's `event`
  context and drops a message past it (`pubsubMetrics.expired`). A driver only carries the
  headers as they are; `pubsubSuite` checks it (`deadlines`).
- Every package registers itself with `packageGuard` in `src/leyyo/guard.ts`, the first import of its
  `index.ts`.

## Rules shared by the messaging areas

broker, pubsub, queue and mqtt follow the same rules (decided 2026-11-16, audit wave 4); a change
to one of them is made in all four:

- Grace of a timed-out handler or job: 5 % of its timeout, at least 1 s, when not given
  (`handlerGraceMs`, queue's `jobGraceMs`). 10 % would push the broker's defaults (4 tries of 60 s)
  past Kafka's poll interval of 300 s.
- Time limit of a call (`dsr.10.3`): `callTimeoutMs`, 120000 by default, `0` turns it off, a tuning
  field of every driver's config (`PUBSUB_{DRIVER}_CALL_TIMEOUT_MS`). The base runs every call of
  a driver within it (`bounded`); past it the call fails with `PubsubTimeoutError` (504), which
  never marks the connection down (a ping past it is `PubsubUnavailableError`), and what the call
  makes later (a listener) is stopped.
- Fencing (2026-11-16): a driver whose server lends a message or a job for a while (a visibility,
  a lock, an ack deadline, a claim) and that cannot keep it (no extension worked for the lease
  less one interval, or the library says the lease is gone) aborts the `leaseLost` signal of the
  wire message; the base aborts the handler's signal with that reason, stops waiting like at the
  timeout and fails the try back without retrying it here, so it never runs next to the consumer
  that has it now. SQS (broker and queue), NATS `working()`, RabbitMQ (the channel of the
  message closed), BullMQ (`lockRenewalFailed`, or no `locksRenewed` in time) and the pg-boss
  claim do it; GCP, Service Bus and Kafka keep their leases inside the library; pub/sub and MQTT
  lend nothing.
- A close gives the driver's close of the connection `callTimeoutMs` too: past it the close is
  given up with one warning, so a half-open socket never holds the shutdown. A call a driver makes
  on its own, outside the base (a receive, a delete or a visibility change of an SQS loop), gets
  the same limit through its library's abort signal; a library without one is bounded by the base.
- Health check (`inf.8.2`, `inf.3.4`): `ping` asks the server one cheap question (`sendPing`)
  that reads and writes no data. The host probes a connection known to be down with
  `isConnected ? ping() : connect()`. Past the ping the check looks at the readers of the pod
  (2026-11-26, broker and queue; 2026-12-16, pubsub and mqtt): a reader that should take messages
  and does not (its loop ended by itself, a resume failed, its subscription was lost and not
  restored) makes the check `DOWN` with the readers in its details, so the service turns
  `DEGRADED`; a paused one is not down. What waits for a reader (the lag) is read only where the
  driver asks it in one cheap call, at the check, and set on a gauge; never a failure of the
  check. pubsub and mqtt check their readers without a lag: they have no backlog to read. Here
  `PubsubBase.subscribers()` lists them; a driver's `WireListener.isRunning` says whether its
  subscriptions are in place (Redis: the subscriber client is ready; NATS: they are on the current
  connection, flushed; PostgreSQL: a client listens).
- Pause and resume of readers: a reader is registered before it starts, so a pause or a close
  that comes while it starts reaches it; a resume that fails is logged, the reader stays paused
  and is tried again in the background with the waits of `@leyyo/util-retry` (1 s doubled up to
  30 s, ±20 %) until it runs, a pause holds it, it stops or the connection closes (2026-11-18), and
  the other readers still resume.
- A running handler on a stop, a close and a pause (2026-11-24): a stop of a reader (its
  `stop()`) or a close of the connection aborts the signal of every running handler of it with the
  area's 503 error, so a shutdown is as short as the handlers allow; the handler that asked for it
  (it stops its own reader or closes its own connection) keeps its signal and ends by itself. What
  follows is the area's own:
  - queue: `QueueWorkerStoppedError`; the stop waits for each handler at most `jobGraceMs`. One
    that ended by then answers as it ended; one still running fails its try, which is tried again
    while tries are left. A pause aborts nothing.
  - broker: `BrokerUnavailableError` (`op: 'stop'`), also on a pause, which stops the consumer. The
    try is not tried again in the process and never goes to the dead letters: it fails back to the
    driver and comes again. The stop waits for a handler that ignores its signal up to its timeout.
    The messages not begun are given back at once: the rest of a batch (SQS, Service Bus), a
    message waiting for a slot (NATS `nak`), the messages queued behind the one in hand (Pub/Sub
    `nack`).
  - pubsub: `PubsubUnavailableError` (`op: 'stop'`), for the running handler and those of the
    messages held. A failure then is counted `dropped`, not logged as failed; the message is gone
    (at most once). The stop waits at most `stopTimeoutMs`. A pause aborts nothing.
  - mqtt: `MqttUnavailableError` (`op: 'stop'`), for the running handler and those of the messages
    held. A failure then is counted `dropped`, not logged as failed. After a stop the message is
    acknowledged; after a close it is not, so the server sends it again to the next session. A
    handler that ignores its signal is waited for up to its time limit. A pause aborts nothing.
- Errors of the library: Unavailable (503, marks the connection down), Quota (429), Timeout (504),
  a refused message (413), and `PubsubAuthenticationError` (500, refused credentials or grants,
  never marks the connection down), per driver in `errorClassOf`.
- Per-channel caches and backlogs are bounded (`prd.6.1`): `maxChannels` (1000) for the publisher
  markers, `maxPending` for what a subscriber holds.
- Isolated workers (common-1463, decided 2026-11-28): inside an isolated worker of `@leyyo/core`
  (`isolated.isWorker`) the producers open no connection of their own. broker `publish`, queue
  `add` / `addFlow`, pubsub `publish` and mqtt `publish` (and the `@Publish`, `@Enqueue`, `@Emit`,
  `@PublishTopic` methods) go to the main thread through `isolated.relay` of `@leyyo/core`
  (`src/relay.ts`: `leyyo.{area}.publish`, queue `leyyo.queue.add`) with the call's context; the
  main thread publishes on its connection of the same name and answers the result or the error,
  revived by FQN. JSON data crosses as the JSON that would be sent. The host registers the main
  thread's side at bootstrap and removes it at shutdown; in a worker the host does nothing (no
  connection, no listener, worker, subscriber or embedded broker). The cost is measured by
  `workspaces/base/bench/relay.bench.ts` of each area (`npm run bench`, tst.3; Apple M3 Max, Node.js 26.12.1, 2026-12-16; the
  worker's start taken off): a relayed call takes about 27 to 43 µs awaited one by one and about
  22 to 30 µs when many go at once, against about 1.3 to 3.6 µs on the main thread; each base
  README gives its area's numbers.
- Connection scope (sql-22, 2026-11-28): `connectionScope` of the options (`{Area}ConnectionScope`,
  `process` or `request`), given in code only; `connectionScopes` of the driver says which it runs,
  and the base refuses another at attach (options in code) or at the config read
  (`leyyo.{area}.unsupported-scope`). Every driver runs `process` only. With `request` the base
  refuses `eager` (the option, the driver's key or `PUBSUB_EAGER`; `leyyo.pubsub.eager-request`)
  and, at start, a reader that pulls from the connection (`leyyo.pubsub.request-inbound`), as a
  reader lives past any request; the direct calls that listen (`subscribe` in pull mode, `iterate`)
  throw the same error. Under `request` the driver's default eagerness is ignored: the connection
  never opens at start. A driver built on another area's connection compares
  `connectionScope: 'process'` as no value in `shareOf`, so naming the default on one side still
  shares.
- Readers of an optional connection that was down (common-1590, 2026-12-02): the listeners,
  workers and subscribers that wait for it are mounted by the restore of the connection
  (`ConnectionSpec.restore` of `@leyyo/core`), which the core runs each time the connection is back
  and again with backoff while it fails, whatever the error; `mountWaiting` keeps a reader that
  fails and throws the first error, drops one only on a developer error, and the health check is
  `DOWN` (`waiting`, `connection: 'restoring'`) until all are mounted. The host's probe only asks
  the server (`connections.probe`).
- Waits between tries come from `@leyyo/util-retry` (`retryTool.delayOf`, `retryTool.wait`), never
  a local copy (`prd.5.4`); reconnects spread their waits by ±20 %.

## Tests

- Vitest; tests live in each package's `test/` folder as `*.test.ts`, named by their id
  (`[pubsub-t12] ...`, numbers from `commands/next-id.cjs` of leyyo/common-mono).
- `describe`/`test` are imported from `vitest` (never `it`); assertions use `node:assert`
  (`import { strict as assert } from 'node:assert'`), and `testMatch` of `@leyyo/core/testing`
  where it has no form (`same`, `like`, `error`, `anyOf`, `text`, `someOf`). Never Vitest's
  `expect`; ESLint asks for `test` and for an assertion in every test.
- Every driver runs the shared suite of `@leyyo/pubsub-testing` (`pubsubSuite`) against a real
  server when its own keys are set (`dsr.7.1`): `PUBSUB_REDIS_URL` (`ly-redis`),
  `CACHE_REDIS_CLUSTER_URL` (`ly-redis-cluster`) and `CACHE_REDIS_PROXY_URL` (`ly-twemproxy`) for
  the refusal of a cluster and a proxy, `PUBSUB_NATS_SERVERS` (`ly-nats`),
  `PUBSUB_POSTGRES_HOST` (or `SQL_POSTGRES_HOST`) with `PUBSUB_POSTGRES_PASSWORD` (`ly-postgres`);
  it is skipped otherwise. The channels of a run start with a prefix of its own, so a shared server is fine.
- A suite gated on a real server says what it runs against, first in its `describe`:
  `vitestKit.useRealRun({ package, target, kind })` of `@leyyo/test/vitest`. A full run with the
  server keys set and `LEYYO_REAL_RUNS=1` (`LEYYO_REAL_RUNS=1 npm test`) records it in
  `docs/real-runs.json`; never with a filter (`-t`, one file), which would be recorded as the run
  of the package.
- The contract of every data source area (pool, setup, host, attach guard, optional connections,
  closed and dropped connections, health checks, hooks, metrics) runs from `dataSourceContractSuite` of `@leyyo/test/vitest` in
  `workspaces/base/test/contract.test.ts`, through the memory connection; the guard tests of
  every package are `guardSuite(...)`. Config sources, thrown errors, waits, recording transports
  and the keys of a server suite come from `testTool` of `@leyyo/core/testing`.

## Before committing

`npm run check` must pass. Packages version on their own: every commit raises the version of each
package it changes and leaves the others as they are. Stage the files (`git add`), then
`leyyo commit "<message>"` raises the build number of the changed packages when needed
(`leyyo bump minor -w <workspace>` and the like for a bigger step). The pre-commit hook
(`leyyo guard`) refuses a commit that leaves a changed package at its version in `HEAD` or moves the
version of a package that did not change.
