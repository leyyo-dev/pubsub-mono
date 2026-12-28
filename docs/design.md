# Design

Pub/sub of the Leyyo platform: Redis, core NATS and PostgreSQL's LISTEN / NOTIFY, in the same
shape as the other leyyo data-source repos (`dsr`): a named connection set up with
`.configure(...)`, opened at bootstrap when a subscriber needs it (or it is eager), else on its
first use, closed by the lifecycle, in a pool and in DI, with a health check, metrics and mapped
errors. The READMEs keep the reference of each package; this file gathers the reasons.

## 1. Goals

- Signals every instance must see and that may be lost: clearing a local cache, fanning a WebSocket
  message out to every pod, a changed setting.
- Every subscriber listening at the moment gets every message, at most once: no consumer groups, no
  acknowledgements, no retries, no dead letters, no history. Work that must not be lost goes through
  a broker of leyyo/broker-mono; jobs through leyyo/queue-mono; MQTT is a monorepo of its own.
- One API over every system, on the servers a service has already (a Redis cache, a PostgreSQL
  database), so a signal needs no new server.
- Every received message runs in an `event` context with the publisher's correlation id and the
  `messaging` fields of `@leyyo/core`.

## 2. Packages

| Folder                | Package                  | Class            | Library                                |
| --------------------- | ------------------------ | ---------------- | -------------------------------------- |
| `workspaces/base`     | `@leyyo/pubsub`          | `PubsubBase`     | none                                   |
| `workspaces/redis`    | `@leyyo/pubsub-redis`    | `PubsubRedis`    | the node-redis of `@leyyo/cache-redis` |
| `workspaces/nats`     | `@leyyo/pubsub-nats`     | `PubsubNats`     | `@nats-io/transport-node`              |
| `workspaces/postgres` | `@leyyo/pubsub-postgres` | `PubsubPostgres` | a database of `@leyyo/sql-postgres`    |

- `@leyyo/core` is a peer dependency of every package; `@leyyo/pubsub` of every driver.
- A driver on a system another Leyyo package already connects to builds on that package, as a peer
  dependency (`dsr.5`): `pubsub-redis` on `@leyyo/cache-redis`, `pubsub-postgres` on
  `@leyyo/sql-postgres`. Their configs extend the root's under their own prefix with a `fallback`
  (secrets excepted), and `PubsubBase.shareOf` finds an attached root connection with the same
  parameters to share when the connection opens, so nothing is configured or connected twice;
  `eager` and `listeners` say when a connection opens, not where it connects, so they are left out
  of the comparison and an eager root is shared too.
- NATS loads its library with `await import(...)` in `open()`. No driver re-exports its library, so
  none has a `/sdk` entry.
- There is no `pubsub-contracts` and no `pubsub-types`.
- `@leyyo/pubsub/testing` holds `PubsubMemory`, `@leyyo/pubsub-testing` the shared
  `pubsubSuite`, so `/testing` loads without Vitest.

## 3. Lifecycle

- `.attach()` adds the connection to the pool (`pubsubs.get(name)`, `main` by default);
  `PubsubHost` reads every connection's config at bootstrap (a wrong value stops the start, also for
  a connection that opens later), prepares the subscribers (`subscribers.prepare`) and opens the
  connections through `connections` of `@leyyo/core`.
- **Lazy open.** A connection with a `pull` subscriber opens at bootstrap, before its subscribers
  subscribe; any other opens on its first publish (or `subscribe`, `iterate`, a `ping`), and
  concurrent first calls share one open. A publish-only service that never publishes never
  connects; the first publish pays the connect, and a wrong secret shows there. A `push`
  subscriber never opens a connection.
- **Eager.** `.configure({ eager: true })`, `PUBSUB_{DRIVER}_EAGER` or `PUBSUB_EAGER` opens it at
  bootstrap; `PUBSUB_EAGER` (`PubsubConfig`) wins over both.
- **The memory default.** `static defaultEager` is `false` on `PubsubBase` and `true` on
  `PubsubMemory`, which loads no library and opens nothing real, so a test finds it open right after
  the start. `eager: false` or `PUBSUB_EAGER=false` leaves it for its first use. `.native` of a
  connection that is not open throws `leyyo.pubsub.not-open`, `PubsubMemory` included.
- **Subscribers held.** `listeners: false` (`PUBSUB_{DRIVER}_LISTENERS=off`, `PUBSUB_LISTENERS=off`,
  which wins) compiles and checks the subscribers at bootstrap but does not subscribe them;
  `subscribers.start(connection?)` subscribes them later. Messages published before they start are
  not received, since pub/sub keeps none.
- **Attached late.** A connection attached after the host's bootstrap hook (in a later bootstrap
  hook, a ready hook, or while the application runs) joins as it is attached: `connections`, its
  health check, its config, its subscribers and publishers, the open of an eager one;
  `connectLate` (at `ready` and `verify`) fails the start on a failure of it (decision 21).
- In a task of `leyyo run` no subscriber is mounted; the publishers are declared, which opens no
  connection.
- `static direction` is `mixed`; a subscriber on an `outbound` driver stops the start with
  `leyyo.core.connections.inbound-on-outbound`.
- A required connection whose first open fails fails that call and is not marked down, so its next
  use tries again; an optional one (`.optional()`) is marked down, fails its calls at once and is
  opened again in the background. Its subscribers subscribe once it is back; messages published
  meanwhile are lost.
  The subscribers come back through `ConnectionSpec.restore` of `@leyyo/core` (common-1590, 2026-12-02): the
  core runs the host's restore each time the connection is back, by a background try or by an
  operation's success, and runs it again with backoff while it fails, whatever the error; before,
  the probe mounted them and one error other than a 503 dropped them for good while the health
  check said `UP` (review 2: 10a-01, 10b-02, 10c-01, 10d-03). The check is `DOWN` while one waits
  (`waiting`, `connection: 'restoring'`); a developer error is dropped and logged.
- Drivers implement `open()` and `disconnect()`; `connect()` is the base's. The close of the driver
  is bounded by `callTimeoutMs`, so a half-open socket never holds the shutdown.
- The fields that say where and as whom a driver connects (servers, credentials, the channel
  prefix) are `@Sealed()` (`dsr.9.1`); the pending limit, the stop timeout and the baggage trust
  stay open.

## 4. Channels and delivery

- Channels follow the topic names of `nam.9`: `<domain>.<event-name>`, kebab-case;
  `dataVersion` travels in a header, and only a breaking change that subscribers cannot read side
  by side moves to a channel ending in `v2`, `v3`, ... (`nam.9.2`). A pattern's `*` stands for one segment; a driver whose system
  matches wider (Redis's `*` matches dots too) leaves the rest to the base.
- `channelPrefix` writes a first segment on the wire only, so several environments can share one
  server; handlers never see it.
- A failing handler is logged in the message's `event` context and its message dropped; nothing is
  tried again or kept.
- Messages of one subscription are handled one after the other, in the order they came. A
  subscriber holds at most `maxPending` (1000); one more is dropped and counted, so a slow handler
  never fills the memory.
- A handler takes at most `handlerTimeoutMs` (60000); past it its signal is aborted and the
  subscriber waits `handlerGraceMs` (5 % of the timeout, at least 1 s), then leaves a hung handler
  behind, so one hung handler never blocks its subscriber nor makes it drop every new message once
  `maxPending` is full.
- The calls a handler makes follow a second signal (`callSignal`, 2026-12-25, the owner's decision):
  the time limit cuts them, a stop never does, so a deploy does not cut a payment in flight.
  `message.signal` aborts at a stop too, so it could not be the one.
- A stop or a close aborts the signal of the running handler and of the messages held with
  `PubsubUnavailableError` (`op: 'stop'`) and waits at most `stopTimeoutMs`; a failure then is
  counted `dropped`. A handler that stops its own subscription, or drains or closes its own
  connection, never waits for its own subscriber's chain, which holds that handler (the base knows
  it from an `AsyncLocalStorage`).
- `pubsubEnvelope` packs a message as `{ h, v }` for the systems that carry no headers (Redis,
  NOTIFY); `unpack` keeps only text header values.
- A message may carry a deadline (`deadline` of `publish`, the `Deadline` header of
  `callDeadline` of `@leyyo/core`): the base writes it in `_wire` and reads it in `_handle`, in the
  message's `event` context, when its turn comes; past it the handler is not run (decision 20).
- A message that is not JSON is logged with its channel, the error's FQN and its size, never with
  the parse error's text, which quotes the payload. A bad `data-version` is dropped as `invalid`.
- The baggage fields are taken only when the connection trusts it (`isBaggageTrusted`, else
  `PROPAGATION_TRUSTED_KINDS`), since whoever can publish to a channel could set them otherwise.
- `iterate` (2026-11-22, for GraphQL subscriptions) answers the messages as an async iterator. It
  subscribes before it resolves, so nothing published after the `await` is missed. A loop that
  falls behind loses the newest messages, never memory (`maxHeld`), the same rule as a subscriber.
- Push delivery (2026-11-27): where nothing can listen between requests (an edge runtime),
  `deliver(channel, messages)` hands the platform's messages to the `push` subscribers and answers a
  `DeliverResult` per message, the worst of its subscribers. Nothing is tried again in the process;
  the platform decides what a failed message is worth.

## 5. Errors

- One class per kind: `PubsubUnavailableError` (503, the only one that marks the connection down),
  `PubsubQuotaError` (429), `PubsubTimeoutError` (504), `PubsubMessageTooLargeError` (413),
  `PubsubAuthenticationError` (500). Each driver maps its library's errors in `errorClassOf`.
- `callTimeoutMs` (120000, `0` off) bounds every call (`dsr.10.3`); a call past it fails with
  `PubsubTimeoutError` and leaves the connection up, a ping past it is `PubsubUnavailableError`.
- An open its callers gave up runs on, because a slow server may still answer; a `connect` 50 s
  later (`callTimeoutMs` when shorter) aborts its signal and opens anew, so a driver ends an
  aborted open, or at least does not join it (`PubsubPostgres.open`).
- A driver says what it cannot do (`hasPatterns`), and the base refuses it when it is asked for.
- The markers of the channels a connection published to are bounded (`maxChannels`, 1000,
  `prd.6.1`).

## 6. Health and metrics

- `PubsubHost` gives every connection a non-critical check, `pubsub-<name>`, through
  `healthChecks` of `@leyyo/core`; `pubsubMetrics` creates its metrics through `metricFactory` at
  their first use. `@leyyo/app-infra` plugs into these contracts; the package never imports it,
  not even in its tests (`testTool.infra()`).
- A connection not opened yet is `UP` with `connection: 'idle'`, without asking the server, so a
  connection nobody used yet never takes a pod out of traffic. Once open, the check asks one cheap
  question: Redis `PING`, NATS a PING answered with a PONG, PostgreSQL `SELECT 1`.
- Pub/sub has no backlog to read; its subscribers are not checked yet.
- Metrics: `pubsub_messages_published_total`, `pubsub_messages_received_total{result}`,
  `pubsub_message_duration_seconds`, `pubsub_messages_expired_total`. A received message is labelled with the channel or pattern it
  was subscribed with, never the channel a pattern matched, so the label values stay bounded.
- Tracing (2026-11-27, broker-329): with a tracer plugged into the core (`@leyyo/app-otel`), each
  message a subscriber handles runs in a span `process <channel>`, a child of its `traceparent`,
  set in the base around the handler as in leyyo/broker-mono, so the handler's span is its child,
  the lines after it carry the trace, and every driver gets it without code of its own.

## 7. Hooks

- `pubsubs.hook(...)` attaches a `PubsubHook` (`SourceHook`) or a transport; `connect()` tells it
  after the open, `close()` after the close. Hooks run after the work, never awaited by it, and
  nothing is built while none is attached.
- A connection's own hooks (`.hook(...)` of `PubsubSetup`) travel like `.native(...)`. A driver that
  builds a root connection of another repo does not pass its own hooks to that root; a shared
  connection goes out as `sharedWith`.
- The endpoints, the channel policies and the pauses of the hub follow `docs/hooks.md` of
  leyyo/common-mono. A pause unsubscribes, so messages published while paused are never delivered.
- Endpoints for a late hook (2026-12-23, `@leyyo/core` 2.0.271; the agent's own decisions): the
  core keeps no endpoint while no hook takes it, so the pool gives it a source
  (`messagingHookTool.registerSource(pubsubHooks, ...)` in `src/pool.ts`), read once when a hook
  of the area comes. It reads what the connections keep anyway, with the inputs `declared` got:
  `$leyyo.endpoints()` of every attached connection (`pubsubs.$leyyo.attached()`, which attaches
  no leftover setup) gives the endpoints of its living subscriptions and its declared writers.
  - The base kept no declared writer before: `declare` only told the hooks. `declare` keeps its channels in a map of its own, apart from the bounded cache of writer
    markers, so writing to more than `maxChannels` other channels never drops a declared one (until
    2026-12-24 it was marked in that cache and lost with it). The map keeps at most 10,000, as
    the endpoint memory of core. (pubsub-t276)
  - Tested on the real servers too (2026-12-24, common-2069): the case is part of `pubsubSuite`
    (pubsub-t275), so every driver runs it where its server suite runs.
    `ChannelCache` got `entries()` for it.
  - A closed connection gives nothing (`_pubsubIsClosed`, set by `close`, cleared by the next
    open); opened again it gives its declared writers again, as a broker does (pubsub-t273). The
    cache is not cleared at a close.
  - A connection never attached to the pool is not read, nor a relayed one of an isolated worker.

## 8. Testing

- Every driver runs `pubsubSuite` against a real server when its own keys are set (`dsr.7.1`); the
  channels of a run start with a prefix of its own, so a shared server is fine.
- The contract of every data-source area runs from `dataSourceContractSuite` of `@leyyo/test/vitest`
  through the memory connection.

## 9. Drivers

- **Redis**: on `@leyyo/cache-redis`, sharing an attached `CacheRedis` with the same `url` and
  `prefix`. Two connections, one publishes, one listens, since a connection in subscriber mode
  takes no other commands. One server only, without Redis Sentinel, which node-redis's plain client
  does not follow (2026-11-12, corrected by proposal 2026-12-24, cache-224): pub/sub does not span the
  shards of a Redis Cluster and a proxy does not pass it, so a cluster or proxy connection is a
  developer error when it opens; with the cluster mode gone, patterns work everywhere.
- **NATS**: core NATS, without JetStream (JetStream and queue groups keep or share out messages,
  which is broker work). The client reconnects without end; a connection closed for good is
  reported down and opened again with a growing wait, and every running subscriber listens on it
  again.
- **PostgreSQL**: LISTEN / NOTIFY on `@leyyo/sql-postgres`, for services that have PostgreSQL and no
  Redis. It publishes with `pg_notify` through the pool and listens on one client taken from it;
  only that client delivers, so a message never comes twice. No patterns (PostgreSQL has none), a
  channel of at most 63 bytes and a message under 8000 bytes. A notification sent in a transaction
  is delivered when the transaction commits.

## 10. Decisions

1. **Pub/sub is a data-source area** (`dsr`, `prv.6.1`): named connections, several side by side.
2. **At most once, nothing kept**: pub/sub is for signals that may be lost; anything else is a
   broker's or a queue's work.
3. **The clouds, JetStream and NATS queue groups are brokers** (handed to leyyo/broker-mono on
   2026-11-07): they keep or share out messages and acknowledge them.
4. **Build on the cache and the SQL drivers** (`dsr.5`): a signal needs no new server and no second
   connection; the config falls back to `CACHE_REDIS_*` and `SQL_POSTGRES_*`.
5. **Redis on one server only** (2026-11-12): Redis Cluster pub/sub does not span the shards and a
   proxy does not pass it.
6. **Bounded memory**: `maxPending`, `maxHeld` and `maxChannels` drop the newest and count it, so a
   slow consumer never fills the memory. An iterator drops the newest too (the user, 2026-11-22:
   the same rule everywhere, not "drop the oldest").
7. **A hung handler is left behind after its grace**: one handler never blocks its subscriber.
8. **Baggage only from a trusted connection**: whoever can publish to a channel could set the
   context fields otherwise.
9. **Metrics labelled by the subscription, not the matched channel**: the label values stay
   bounded.
10. **Lazy open** (2026-11-27, broker-308, `dsr.3.8`): a connection without pull subscribers opens
    on its first use, and NATS loads its library then; its config is still checked at start.
    `eager` and `PUBSUB_EAGER` bring the start-time open back.
11. **The memory connection is eager by default** (2026-11-27, `defaultEager`): it loads nothing, so
    a test finds it open right after the start.
12. **Subscribers can be held back** (2026-11-27): one image runs web pods without subscribers and
    worker pods with them.
13. **Connection fields are sealed** (2026-11-14, `dsr.9.1`): a value pushed while running cannot
    swap the connection under the running subscribers.
14. **The grace is 5 % of the timeout, at least 1 s** (2026-11-16, every messaging area): 10 % would
    push the broker's defaults past Kafka's poll interval of 300 s, and the areas share one rule.
15. **Push delivery has one attempt** (2026-11-27): the broker's `single-try` retry mode has no
    pub/sub side, since a message always has one attempt.
16. **A lazy subscriber subscribes at start** (2026-11-27, broker-309): `subscribers.lazy` defers
    only the class, through `lazyHost` of `@leyyo/core` as `listeners.lazy` of leyyo/broker-mono,
    not its subscriptions, so no message published after the start is missed while the class is
    not loaded; the channels and options are therefore declared in `subscribers.lazy`, read
    without importing the class. A load that fails is a failed message like any other: logged and
    dropped (at most once, no retries, no dead letters), and the next message loads again; it
    never stops the subscription.
17. **A `@Lazy()` subscriber keeps its declaration on its class** (2026-11-27, common-1475): its
    record, written by `leyyo extract` from the class, is read at start instead of the class, so the
    subscriber is declared once, where an eager one is, and subscribed like a `subscribers.lazy`
    one. A record that no longer fits its class is a warning, not a failure; a message of a
    channel the class dropped fails (logged, counted `failed`, dropped) instead of passing
    unhandled, and a class with both a record and `subscribers.lazy` stops the start, since it
    subscribes once to each channel.
18. **An isolated worker publishes through the main thread** (2026-11-28, common-1463): in an
    isolated worker of `@leyyo/core` a publish (`@Emit`, `publish`) goes to the main thread's
    connection of the same name through `isolated.relay` (`leyyo.pubsub.publish`), and `PubsubHost`
    opens nothing there, so the worker publishes as it would on the main thread. A connection of its
    own in the worker would cost its start on every run, add a client to the server per worker
    alive, and make a second copy of the headers, metrics and policies; the relay costs about 27 to 30 µs (`bench/relay.bench.ts` of the base, 2026-12-16)
    a publish against the tens of milliseconds a worker costs anyway. The data crosses as the JSON
    the connection would send, not as a structured clone, which would drop the methods of a class (a
    `toJSON`). The calls are made on the main thread in the order of the worker, in the context of
    its call. A publish the main thread began is not stopped by an abort of the worker's call, since
    it may already be on the wire. The producers were relayed first; `ping`, connections taken by
    hand and isolated subscribers followed (decision 19).
19. **Relayed connections and isolated subscribers** (2026-12-02, common-1682, common-1683): in an
    isolated worker `pubsubs.get(name)` and `pubsubs.find(name)` answer a relaying connection for a
    name the worker did not attach, since the worker cannot know which connections the main thread
    has. Its `publish` goes through `leyyo.pubsub.publish` and its `ping` through
    `leyyo.pubsub.ping` (registered and removed with the other by `PubsubHost`) to the main
    thread's connection of the name; a name the main thread lacks comes back as
    `leyyo.pubsub.not-found`. `connect` and `close` do nothing, `isConnected` is `false`, and
    `native` is `leyyo.pubsub.worker-connection`. A connection the worker attached itself relays
    the same way. `subscribe` and `iterate` stay refused in a worker
    (`leyyo.pubsub.subscribe-in-worker`): a worker answers one call and ends, so a subscription
    would end with it. A heavy handler runs in a worker the other way round: a subscriber marked
    `@Lazy()` and `@Isolated()` is never loaded on the main thread, which subscribes from its record
    and hands each message to a worker of its own through the invoker `leyyo.pubsub.message`, in
    the event context of the message; its `signal` aborts the worker, and an error of the handler
    is revived as its class and fails the message as on the main thread. A message then costs a
    worker start (about 80-170 ms), so it is opt-in per class, for a rare heavy message.
20. **A message past its deadline is dropped** (2026-12-19, server-441): pub/sub has one end for a
    message it gives up on, the drop (at most once, nothing kept: no failed list as in
    leyyo/queue-mono, no dead letters as in leyyo/broker-mono), so an expired message takes it,
    with a warning and a count of its own (`pubsub_messages_expired_total`) beside `dropped`, since
    "the handler was too slow" and "the message was worth nothing anymore" call for different
    fixes. The deadline is a time, not a time left, and is given per publish only (`deadline` of
    `PublishInput` and `EmitOptions`): taking over the publishing call's deadline would end every
    signal with the request that sent it. It is read in the base, where the message's turn comes
    (`_handle`), not where the driver receives it: the wait behind a slow handler is the wait
    pub/sub has, and every driver, `deliver`, `iterate` and the memory connection get it without
    code of their own; the drivers only carry the header (NATS in its headers, in lower case when
    received; Redis and NOTIFY in the envelope). An iterator checks when it takes the message in,
    not when the loop reads it. The header is read inside the message's `event` context, so the
    context that delivers (a request that pushes, the publisher of a memory connection) gets no
    deadline from it; an isolated subscriber's worker reads it again, since the deadline of a call
    does not cross with its context. The message's `signal` is not aborted at the deadline:
    `handlerTimeoutMs` ends a handler, and one that wants to stop at the deadline passes
    `callDeadline.signal` on. The clocks of both sides are compared, so a deadline under their
    drift is not reliable. To confirm by the user: the drop as the end of an expired message, and
    counting it both as `dropped` and in its own counter.
21. **A connection attached after the host's bootstrap hook joins as it is attached** (2026-12-23,
    record-39; the agent's own decision, the messaging sibling of decision 28 of
    leyyo/broker-mono's `docs/design.md`, after the same fix in the record, SQL, cache, document
    and search hosts). Before, such a connection was never known to `connections`, had no health
    check, never opened when eager, and a `@Subscriber` or `@Publisher` class that named it stopped
    the start with `leyyo.pubsub.not-found` at the host's bootstrap hook, so attaching in an
    application's own hook needed `before: [PubsubHost]`.
    - **The watch.** The pool tells the host of every attach through its own watch
      (`pubsubs.$leyyo.watch`, the `createAttachWatch` of `@leyyo/core`; watched from the moment
      the host took its list until its shutdown hook, and put back by `pubsubs.$testReset()`).
      Since 2026-12-23 the host uses the core's watch (`@leyyo/core` 2.0.269) instead of a copy of
      its own: the listeners, the late starts collected during the start and the loop that waits
      for them are the core's (`begin`, `late`, `settle`); what the host does with a late
      connection stayed here. In the same change the check of the named connections at `verify`
      is followed by a second wait: a setup left without `.attach()` that this check attaches
      was started and never waited for, so its failure was silent; it stops the start now
      (pubsub-t268), and a start that fails at `verify` waits for the late starts still running
      before it throws its first error. In the attach
      itself the host registers the connection with `connections` (not eager yet, since its config
      is not read) and its health check, so its first publish opens it (`ensureOpen`, one shared
      open) whichever hook uses it first.
    - **The rest in the background**, one microtask later (`_joinLate`), after the code that
      attached it: the config read, `subscribers.prepareLate(name)`, `connections.start` (a
      subscriber in `pull` mode or `eager` opens it), `publishers.declare(container, name)`. The
      order is the one of bootstrap: the subscribers first, since they decide the open.
    - **`connectLate`**, a hook of `ready` and of `verify` (after every ready hook), waits for
      them and throws the first failure: a `ConfigLoadError`, the connection's own error of a
      failed open or a refused declaration (`leyyo.core.messaging.not-allowed`,
      `inbound-on-outbound`, `request-inbound`). `PubsubHost.connect()` (the start outside a
      lifecycle) runs it between bootstrap and serve. After `verify` nothing waits: a failure is
      logged as an error (`A pub/sub connection attached after the start failed`).
    - **Subscribers are prepared once, globally; only their assignment to a connection is per
      connection.** `subscribers.prepare` still compiles every subscriber class of the container
      at bootstrap (channels, duplicate checks, lazy records). What moved is the last step: a
      compiled subscriber whose connection is not attached is kept (`subscribers.unattached()`)
      instead of refused, and `prepareLate(pubsub)` runs that step (the user of the connection,
      inbound or held back, the request-scope check) when the connection comes; the serve hook's
      `mount` subscribes it with the others. `publishers.declare` takes a connection name the same
      way, and the host declares connection by connection.
    - **A connection that never comes still stops the start**, with the same
      `leyyo.pubsub.not-found`: `connectLate` at `verify` asks the pool for every name in
      `subscribers.unattached()` and `publishers.pubsubs(container)`, and `subscribers.mount`
      refuses to subscribe anything while one is left (for a caller without the host). What
      changed is the stage: `verify` instead of `bootstrap`, so a ready hook runs before the
      refusal. Keeping the refusal at bootstrap would have made a late connection with decorated
      subscribers impossible, which is the case this item is about.
    - **The limit.** After `verify` no prepared subscriber is left, so a connection attached while
      the application runs joins without `@Subscriber` or `@Publisher` classes (it is opened,
      checked and closed; `subscribe` and `publish` work on it). Starting decorated subscribers
      for it would need the start to pass with subscribers that may never get a connection, which
      hides a typo in a connection name; not done. A lazy subscriber declared after the start
      stays refused (`leyyo.pubsub.lazy-after-start`).
    - **Shutdown.** The watch ends, `subscribers.stop()` stops every subscription (late ones are
      in the same list) and every attached connection closes, late ones included; one attached
      after it is not opened.
    - **Unlike the broker:** pub/sub has no payload check, so nothing is told of the events of a
      late connection.
    - **Not done here:** the shared helper in `@leyyo/core` that record-39 names.
22. **A publisher's payload asks for the ids of the project, not for the brands of formats**
    (decided by the user, 2026-12-23, todo cli-884 of leyyo/common-mono): the rule of a remote's
    input holds for a message too.
    - **Nothing here takes a brand off.** `publish<D>` reads `D` from the value it is given, and
      an `@Emit` method has the parameter type its author writes, so no type of this package
      stripped a brand before, and none strips a project's brand now.
    - **How it is written.** The method names `Unbranded<Dto>` of `@leyyo/rule-types` where its
      callers hold plain values: `Email` and `Uuid` are then plain, `UserId` and `OrderId` are
      still asked for. `@Input` checks the data before it is sent, so the brand of a format
      proves nothing on the way in.
    - **No dependency for it.** The type is imported by the publisher's own package, which has
      `@leyyo/rule-types` already when its DTO names a format; `@leyyo/pubsub` does not re-export
      it (the agent's choice: one definition, one place to import it from) and has no test of
      it, the type's tests being in leyyo/http-mono (http-t353, http-t354).
