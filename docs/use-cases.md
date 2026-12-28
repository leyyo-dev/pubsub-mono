# Use cases

The reasons behind features, written down when they were decided, so the examples, the tutorials
and the getting-started guide (Phase 6 of leyyo/common-mono's `todo.md`) can tell the story behind
each API. One section per feature: the situation, what NestJS does, what Leyyo offers, what it
brings and why it is shaped this way.

## Signals every pod must see, on Redis, NATS or PostgreSQL

**Situation.** A service runs on several pods, each with a local cache. When an entry changes, every
pod has to drop its copy. Losing one such signal is fine (the cache expires anyway), but every pod
listening at that moment must get it, and the team does not want a broker with consumer groups,
acknowledgements and retention for it.

**In NestJS.** The Redis and NATS transports of `@nestjs/microservices` publish and receive events
(`@EventPattern`, `ClientProxy.emit`), so the basics are there. But a transport is a microservice
of its own (`connectMicroservice`), the API differs per transport, and the team has to make sure
not to use the request/reply side for signals. Whether a message is lost or kept is left to the
transport.

**What Leyyo offers.** One base, `@leyyo/pubsub`, with named connections and the same API on every
driver (`PubsubRedis`, `PubsubNats`, `PubsubPostgres`): at-most-once delivery to every subscriber
listening at that moment, nothing kept.

```ts
PubsubRedis.configure(PUBSUB_REDIS_CONFIG); // PUBSUB_REDIS_*, checked at bootstrap

@Subscriber()
export class LocalCacheSubscriber {
  @OnChannel('caches.entry-changed')
  @Input(EntryChangedDto)
  async changed(data: EntryChangedDto): Promise<void> {
    localCache.delete(data.key);
  }
}

@Publisher()
export class LocalCachePublisher {
  @Emit('caches.entry-changed')
  @Input(EntryChangedDto)
  changed(data: EntryChangedDto, options?: EmitOptions): Promise<void> {
    return emitted(data, options);
  }
}
```

**What it brings.**

- A team picks the server it already runs and changes it later without touching its handlers.
- The semantics are written into the area: pub/sub never retries or keeps, so nobody mistakes it
  for a work queue; work that must not be lost goes to leyyo/broker-mono.
- Patterns mean the same on every driver: `*` is one dot-separated segment. Redis matches wider,
  so the base drops the channels a pattern matches only by Redis's rule.
- Messages of one subscription are handled one after the other, in the order they came.
- A failing handler is logged in the message's `event` context, with the publisher's correlation
  id, and its error as one of the org (`BaseError.from`), so the line is found with the rest of
  the message's lines, as a dead letter's is in leyyo/broker-mono.

**Why it is shaped this way.** The cloud systems, JetStream and NATS queue groups keep or share
out messages; that is broker work and lives in broker-mono (`workspaces.md`). Pub/sub keeps only
what fits "every listener, at most once".

**pubsub-u4** pubsub-t53, pubsub-t54, pubsub-t59, pubsub-t92, pubsub-t126, pubsub-t102, pubsub-t103, pubsub-t115

**pubsub-e138** pubsub-t34, pubsub-t35, pubsub-t36, pubsub-t158, pubsub-t37, pubsub-t64, pubsub-t33

**pubsub-d139** pubsub-t57, pubsub-t58, pubsub-t60, pubsub-t62, pubsub-t100

## Pub/sub on PostgreSQL, for services without Redis

**Situation.** A small service has PostgreSQL and nothing else. It needs the same "tell every pod"
signal, and adding Redis only for that is a new server to run, secure and monitor.

**In NestJS.** There is no PostgreSQL transport in `@nestjs/microservices`. Community packages such
as `nestjs-pg-notify` add one as a custom transport; otherwise a team writes LISTEN / NOTIFY code
by hand, including the reconnect and the re-LISTEN after a server restart.

**What Leyyo offers.** `@leyyo/pubsub-postgres`: LISTEN / NOTIFY behind the same pub/sub API, on a
database of `@leyyo/sql-postgres`.

```ts
PubsubPostgres.configure(PUBSUB_POSTGRES_CONFIG); // PUBSUB_POSTGRES_*, or SQL_POSTGRES_*
await pubsubs.get().publish('caches.entry-changed', { data: { key: 'order:42' } });
```

**What it brings.**

- No new server; the same handlers move to Redis later when the load asks for it.
- One listening client, taken from the pool; when it breaks, another one is taken with a growing
  wait (0.5 s up to 30 s, spread by ±20 %) and listens on the same channels again. Only one client
  ever delivers, so a message never comes twice.
- NOTIFY has no headers, so the message travels in a JSON envelope (`pubsubEnvelope`); the
  correlation id and the data version still arrive. A notification sent inside a transaction is
  delivered when the transaction commits.
- The limits are explicit: no patterns (refused at subscribe), channels of at most 63 bytes, a
  message under 8000 bytes (`PubsubMessageTooLargeError` otherwise).

**pubsub-u5** pubsub-t116, pubsub-t110

**pubsub-e140** pubsub-t111, pubsub-t122, pubsub-t45

## Sharing the connection of the cache or the database

**Situation.** A service already connects to Redis for its cache or to PostgreSQL for its data.
Pub/sub on the same server should not need a second set of host, user and password variables, and
should not open a second pool when the parameters are the same.

**In NestJS.** The Redis transport and the cache module are configured separately, each with its
own options and its own clients; the team repeats the connection settings in both.

**What Leyyo offers.** `PubsubRedis` builds on `@leyyo/cache-redis` and `PubsubPostgres` on
`@leyyo/sql-postgres`. Their configs (`PUBSUB_REDIS_*`, `PUBSUB_POSTGRES_*`) fall back to
`CACHE_REDIS_*` and `SQL_POSTGRES_*` for every key that is not set (secrets excepted), and an
attached root connection with the same parameters is shared instead of opening another. When a
connection opens is no parameter: an eager cache or SQL connection (`CACHE_REDIS_EAGER`,
`SQL_POSTGRES_EAGER`) is shared all the same, and so is one that names the default
`connectionScope: 'process'`.

**What it brings.**

- One place for where the server is; pub/sub inherits it.
- Fewer connections: Redis publishes on the cache's client and listens on a copy of it (a
  subscriber-mode connection takes no other commands); PostgreSQL publishes through the pool and
  listens on one client of it.
- The secrets never fall back, so a pub/sub that should use other credentials does not silently
  take the cache's.
- A shared Redis set up as a cluster or behind Twemproxy is refused when the connection opens
  (`leyyo.cache.redis.not-single-server`): pub/sub does not span the shards of a cluster, and a
  proxy does not pass it.

**pubsub-u6** pubsub-t127, pubsub-t117, pubsub-t74, pubsub-t177

**pubsub-d141** pubsub-t128, pubsub-t129, pubsub-t130, pubsub-t118

## A rarely used subscriber loaded on its first message

**Situation.** A service subscribes to a dozen channels. One of them, a request to rebuild a large
report cache, is handled by a heavy class that pulls in a report engine and its templates. Every
pod imports that class at start and keeps it in memory, although the signal comes a few times a
month, and a cold start pays its import every time.

**In NestJS.** A handler of the Redis or NATS transport is a method of a controller found by the
module graph at start (`@EventPattern`), so its class and its imports load with the module.
`LazyModuleLoader` loads a module on demand, but only from code that calls it; the team either
keeps the class eager or writes a thin handler that loads the heavy module by hand.

**What Leyyo offers.** `subscribers.lazy('velo.reports.ReportSubscriber', { channels:
['reports.report-asked'] })` declares the subscriber by the FQN of its class, an entry of a unit.
Each declared channel is subscribed at bootstrap, so nothing published after the start is missed;
the class is imported only when the first message comes, once, shared by the messages that arrive
together. An FQN that no unit lists stops the start. A load that fails fails that message like a
failing handler: it is logged and dropped, and the next message loads again. The class declares
nothing but `@Subscriber()` and its `@OnChannel` methods, and a class whose channels differ from
the declared ones fails its messages with the channels named.

```ts
export const reportsUnit = defineUnit('velo.reports.ReportsUnit', {
  entries: { 'velo.reports.ReportSubscriber': () => import('./report.subscriber.ts') },
});

subscribers.lazy('velo.reports.ReportSubscriber', { channels: ['reports.report-asked'] });
```

**What it brings.**

- A pod that never gets the signal never loads the class; the cold start skips its import.
- A typo in the FQN fails the start, not the first message weeks later.

**Why it is shaped this way.** Pub/sub delivers at most once and keeps nothing, so a message whose
load failed is lost, where a lazy listener of leyyo/broker-mono tries it again and dead-letters
it. Lazy suits a subscriber whose messages are rare or heavy and may be lost while a deploy is
broken.

**pubsub-u178** pubsub-t175, pubsub-t176

## Correlation id, data version and baggage in headers

**Situation.** A signal published by one service triggers work in another. When something goes
wrong, the logs of both must share the correlation id. When the payload changes shape, old and new
pods run side by side for a while and must tell the versions apart. Context fields such as the
tenant should travel too, but a channel anyone can publish to must not set them.

**In NestJS.** Nothing carries a correlation id or a payload version over a transport; teams add
fields to the payload or write interceptors on both sides. OpenTelemetry instrumentation can carry
`traceparent` and baggage, but trusting the received baggage is not a decision the framework makes.

**What Leyyo offers.** Every publish writes `correlation-id`, `data-version` and the W3C `baggage`
header; every received message runs in an `event` context of its own with the publisher's
correlation id.

```ts
await pubsub.publish('caches.entry-changed', { data, dataVersion: 2 });
```

**What it brings.**

- Logs of the publisher and the subscriber join on the correlation id without any code.
- The version is in a header, never in the channel name, so channels stay stable
  (`caches.entry-changed`, not `...-v2`). A missing version is 1; a bad one is dropped and counted
  as `invalid`, never handed to the handler.
- Received baggage enters the context only with `isBaggageTrusted: true`
  (`PUBSUB_{DRIVER}_IS_BAGGAGE_TRUSTED`); the connection's own setting wins; without one `PROPAGATION_TRUSTED_KINDS` of `@leyyo/core` decides (none by default), subscribers running in the `event` kind: whoever can publish could set a tenant
  otherwise. A server inside the platform turns it on.
- Redis and NOTIFY carry no headers; the envelope carries them there, so the behaviour is the same
  on every driver.

**pubsub-u7** pubsub-t53, pubsub-t38

**pubsub-e142** pubsub-t39, pubsub-t40, pubsub-t41, pubsub-t50

**pubsub-d143** pubsub-t49

## A signal that is worth nothing after a time

**Situation.** A service publishes a price that holds for five seconds, or a "typing" signal of a
chat. A subscriber is busy with a slow handler; when it comes to the message at last, the price is
stale, and handling it would overwrite a newer one or do work nobody waits for.

**In NestJS.** A message of a transport has no deadline: the handler compares a time it put into
the payload itself, in every handler. A request's timeout does not reach the message either.

**What Leyyo offers.** `deadline` of `publish` (a `Date` or epoch milliseconds), given per message;
the caller of an `@Emit` method gives it in its options. The base writes it into the message's
`Deadline` header (`callDeadline.toMessage` of `@leyyo/core`) and reads it when the message's turn
comes, on every driver, for a pushed message and an iterator too: a message past it is not
handled; it is dropped with a warning and counted in `pubsub_messages_expired_total`. A message
in time runs with the time left as the deadline of its call, so its outgoing calls send it on
(`Request-Timeout`).

```ts
await pubsub.publish('prices.price-changed', { data: price, deadline: Date.now() + 5000 });
```

**What it brings.**

- No handler compares times by hand, and a subscriber that fell behind catches up faster: it
  skips what is stale instead of working through it.
- The deadline is the message's own: a signal published by a request with a timeout of two
  seconds is still handled a minute later, unless the message itself was given a deadline.
- The count tells a late subscriber (`pubsub_messages_expired_total`) from a full one (`dropped`
  alone).

**pubsub-u255** pubsub-t243, pubsub-t244, pubsub-t245, pubsub-t250, pubsub-t253

**pubsub-d256** pubsub-t245, pubsub-t249 — an expired message is dropped, the one end pub/sub has
for a message it gives up on (at most once, nothing kept), with a count of its own beside
`dropped`

**pubsub-e257** pubsub-t246, pubsub-t247, pubsub-t248, pubsub-t251, pubsub-t252 — the deadline is a
time, never the time left of the call that publishes (which would grow by the wait, and end the
signal with its request); the context that delivers a message gets no deadline from it; a
platform's delivery hands the header over in lower case; a header that is no time is no deadline;
a worker's `Date` crosses to the main thread as epoch milliseconds, and the worker of an isolated
subscriber reads the header again

## A time limit for every handler, with an abort signal

**Situation.** A handler calls a slow downstream service and hangs. Its subscription handles
messages one after the other, so every later message waits behind it, and memory grows.

**In NestJS.** An event handler has no time limit and no signal; a team adds a timeout operator in
an interceptor, but the work under way is not told to stop, and the next message still waits.

**What Leyyo offers.** `handlerTimeoutMs` (60000 by default) per connection. When it passes, the
message's `signal` aborts with `HandlerTimeoutError`, the subscriber waits `handlerGraceMs` (5 % of
the timeout, at least 1 s) and then goes on, logging the handler it left behind.

```ts
await pubsub.subscribe({
  channels: 'caches.entry-changed',
  handler: async (message) => {
    await cache.reload(message.data, { signal: message.signal });
  },
});
```

**What it brings.**

- One hung handler never blocks its subscriber.
- Handlers that pass the signal on (`fetch`, the Leyyo drivers) really stop their work.
- The same grace rule holds in broker, queue, pub/sub and MQTT (decided 2026-11-16), so a team
  learns it once.

**Why it is shaped this way.** A promise cannot be cancelled; the signal is the only honest way to
ask the work to stop, and the grace gives it a moment to clean up.

**pubsub-u8** pubsub-t46, pubsub-t47

**pubsub-d144** pubsub-t48

## Bounded memory: pending messages and channel markers

**Situation.** A burst of signals arrives faster than a handler can take them. Without a limit, the
process holds them all and runs out of memory.

**In NestJS.** The transports hand messages to handlers as they come; there is no per-subscriber
bound, so the backlog lives in the event loop and in memory.

**What Leyyo offers.** Each subscriber holds at most `maxPending` messages (1000 by default,
`PUBSUB_{DRIVER}_MAX_PENDING`); one more is dropped, counted as `dropped` and warned about once per
overflow. A stop aborts the signals of the running handler and of the held messages
(`PubsubUnavailableError`, `op: 'stop'`) and waits for them at most `stopTimeoutMs` (10 s by
default); a handler that fails once aborted is counted as `dropped`. The
markers of the channels a connection published to are kept for at most `maxChannels` (1000).

**What it brings.**

- A flood degrades into dropped signals, which pub/sub allows, instead of a crashed pod.
- The drops are visible in `pubsub_messages_received_total{result="dropped"}`.
- A shutdown never hangs on a long backlog.

**pubsub-u9** pubsub-t42, pubsub-t51, pubsub-t154

**pubsub-e145** pubsub-t43, pubsub-t155, pubsub-t156

**pubsub-d146** pubsub-t44, pubsub-t52

## Every call has a ceiling

**Situation.** A half-open socket makes a publish or a connect wait forever, and the shutdown with
it.

**In NestJS.** The client libraries have their own timeouts, each configured differently; the
framework adds none around them.

**What Leyyo offers.** `callTimeoutMs` (120000 by default, `0` turns it off,
`PUBSUB_{DRIVER}_CALL_TIMEOUT_MS`) bounds every call of a connection: connecting, a publish,
starting or resuming a subscriber, a ping, and the close. Past it the call fails with
`PubsubTimeoutError` (504), which does not mark the connection down.

**What it brings.**

- No call waits forever; the close is given up with one warning, so a pod always stops.
- A listener that starts after its call timed out is stopped, so nothing runs that the caller
  believes failed.
- Library errors arrive as the same classes on every driver: `PubsubUnavailableError` (503),
  `PubsubQuotaError` (429), `PubsubTimeoutError` (504), `PubsubMessageTooLargeError` (413),
  `PubsubAuthenticationError` (500).

**pubsub-u10** pubsub-t66, pubsub-t69, pubsub-t72

**pubsub-e147** pubsub-t67, pubsub-t68, pubsub-t70, pubsub-t71, pubsub-t136, pubsub-t108, pubsub-t121

## Optional connections

**Situation.** Pub/sub is a convenience for a service (it clears caches faster), not a must. When
Redis is down at start, the service should still start and serve requests.

**In NestJS.** A microservice that cannot connect fails `app.listen()` or
`startAllMicroservices()`, so the whole start fails; making it optional means catching and
retrying by hand.

**What Leyyo offers.** A connection marked `.optional()` where it is defined.

```ts
PubsubNats.create('events').configure(PUBSUB_NATS_CONFIG).optional();
```

When it cannot open, it is logged once as down and tried again in the background; its publishes
fail at once with `PubsubUnavailableError`; its subscribers subscribe once it is back.

**What it brings.**

- A missing optional server never stops the start.
- Fast failures instead of hanging publishes while it is down.
- The ready report shows it with `required: false` and lists its `@Subscriber` and `@Publisher`
  classes in `usedBy`, so an operator sees what is degraded.
- Only an unavailable server marks it down; a quota, a timeout or refused credentials fail that
  call only.

**pubsub-u11** pubsub-t63

**pubsub-e148** pubsub-t65, pubsub-t107, pubsub-t135, pubsub-t120

## Pausing subscribers from the hub, on every pod

**Situation.** A downstream system is in maintenance, or a bad message pattern floods a service.
The operator wants to stop one subscriber on every pod for a while, without a deploy.

**In NestJS.** There is no runtime control of event handlers; a team adds a feature flag checked in
every handler, or redeploys.

**What Leyyo offers.** With `HUB_MESSAGING_COMMANDS=pubsub` (`@leyyo/app-hub`), the subscribers take
the hub's `pubsub.pause-reader` and `pubsub.resume-reader` commands. A command names subscribers by
`service`, `pod`, `source` (the connection) and `target` (a channel or a pattern).

**What it brings.**

- One command pauses a subscriber on every pod; a pod that starts later takes the pauses that
  hold, and a subscriber subscribed later starts paused.
- The new state goes up as `pubsub.endpoint-paused` / `pubsub.endpoint-resumed`, with the reason
  and who did it.
- A resume that fails is logged and leaves the subscriber paused for the next resume; the others
  still resume.

**Why it is shaped this way.** Pub/sub keeps nothing, so a pause unsubscribes: what is published
while paused is lost for that subscriber, even after the resume. When a pause must not lose
messages, the work belongs on a broker.

**pubsub-u12** pubsub-t77

**pubsub-e149** pubsub-t78, pubsub-t79, pubsub-t80

**pubsub-e237** pubsub-t234, pubsub-t235, pubsub-t236 — the check also tells whether the subscribers of the pod still take messages; one whose subscriptions were lost and not restored, or whose resume failed, turns the service DEGRADED, a paused one does not

## Channel policies and endpoint reports

**Situation.** Over time nobody knows which services publish to `caches.entry-changed` and which
listen. A new service starts listening to a channel it should not see, and nobody notices.

**In NestJS.** Patterns are strings in decorators; there is no inventory of who reads or writes
what, and no check of who may.

**What Leyyo offers.** A channel may be given by its `MessagingPolicy` (from `@leyyo/core`) wherever
it is given by name, kept by its owner in its types package. Every connection reports its
endpoints through hooks: declared at subscribe or at bootstrap for every `@Emit`, observed at the
first message.

```ts
export const EntryChanged = {
  target: 'caches.entry-changed',
  owner: 'cache-service',
  access: { readers: ['order-service', 'billing-service'] },
  category: 'cache',
} as const satisfies MessagingPolicy;

@OnChannel(EntryChanged)
```

**What it brings.**

- A subscriber, or a declared publisher, outside the policy fails at start
  (`leyyo.core.messaging.not-allowed`); a publish outside it still goes, with one warning.
- A registry learns the real map of readers and writers from `pubsub.endpoint-declared` and
  `pubsub.endpoint-observed`, each sent once per process and endpoint and again every 7 days.
- Endpoint records carry `isOutsidePolicy`, so drift shows up without breaking production.

**pubsub-u13** pubsub-t75

**pubsub-d150** pubsub-t76

## Connection hooks

**Situation.** A platform team wants to know which pub/sub connections each service opens, with
which settings, without reading every repository, and without seeing any secret.

**In NestJS.** Nothing reports transports; a team would have to log the options itself and take
care not to log the password.

**What Leyyo offers.** `pubsubs.hook(...)` attaches a hook or a transport that is told when a
connection opens (`pubsub.opened`) and closes (`pubsub.closed`), at the level of every data source,
the pub/sub area or one connection.

```ts
pubsubs.hook({ opened: (e) => registry.add(e), closed: (e) => registry.remove(e) });
pubsubs.hook(httpHookTransport(client), { digestKey: { id: 'k1', secret } });
```

**What it brings.**

- The resolved options and where each key came from, with every `@Secret()` field as an
  HMAC-SHA256 digest (left out without a key): a registry can tell two services use the same
  password without seeing it.
- `sharedWith` says when the connection shares a cache or SQL connection.
- Hooks run after the work and never fail it; nothing is built while none is attached.

**pubsub-u14** pubsub-t73, pubsub-t74, pubsub-t104

**pubsub-e151** pubsub-t105

## A memory pub/sub and the shared suite for tests

**Situation.** Unit tests of code that publishes or subscribes should not need a Redis. A new
driver should behave exactly like the others.

**In NestJS.** Tests mock `ClientProxy`; there is no in-memory transport with the same semantics,
and no shared test suite for transports.

**What Leyyo offers.** `@leyyo/pubsub/testing` has `PubsubMemory`
(`PubsubMemory.create().configure({}).attach()`), whose `native` keeps every published message, and
`pubsubSuite` (of `@leyyo/pubsub-testing`), which every driver runs against a real server when its keys are set.

**What it brings.**

- Tests run the real subscribe, envelope and context code, only without a server.
- Redis, NATS and PostgreSQL pass the same suite, so switching drivers keeps the behaviour.

**pubsub-u15** pubsub-t93, pubsub-t94

## Connection fields a change while running cannot touch

**Situation.** The config of a running service changes. A new handler timeout should apply to the
next message; a new server list must not swap the connection under the running subscribers.

**In NestJS.** The transport options are read once at bootstrap; any change needs a restart.

**What Leyyo offers.** Each driver marks its connection fields `@Sealed` (the servers, the URL,
the channel prefix, the credentials); a change while running never touches them. The tuning
fields (timeouts, bounds) stay open.

**What it brings.**

- Timeouts and bounds are tuned without a deploy.
- A wrong value pushed while running cannot cut every pod off its server.
- A NATS connection that closed is opened again and its subscribers listen on it, without a
  restart of the pod.

**pubsub-u16** pubsub-t134, pubsub-t106, pubsub-t119

**pubsub-e152** pubsub-t96, pubsub-t101

## A lazy subscriber declared on its class

**Situation.** A rarely used subscriber with a heavy class should load on its first message, but
its team keeps the channels where they read them every day: on `@OnChannel` of the class.
Declaring them a second time with `subscribers.lazy` in a unit file means two places to keep in
step.

**In NestJS.** A Redis or NATS event handler (`@EventPattern` of a controller) cannot be
declared without its class; `LazyModuleLoader` loads a module only from code that calls it.

**What Leyyo offers.** `@Lazy()` on a `@Subscriber` class. `leyyo extract` reads the class and writes
its record (the options of `@Subscriber`, and each `@OnChannel` method with its channels) into
`src/leyyo/gen/lazy.ts`, which `main.ts` imports first. At start the subscriber subscribes from the
record without importing its file; the class loads on its first message and is compared with its
record. A stale record (the class changed after `leyyo extract`) is the developer warning
`leyyo.core.lazy.stale.record`, and a message of a recorded channel the class no longer handles
fails with the channel named, logged and counted, instead of passing unhandled. With
`LEYYO_LAZY=off`, or a class imported early, the subscriber is mounted eagerly from its class. A
class declared by both a record and `subscribers.lazy`, or a record without a channel, stops the
start.

```ts
@Fqn('velo.caches.CacheSubscriber')
@Lazy()
@Subscriber()
export class CacheSubscriber {
  @OnChannel('caches.entry-changed', 'caches.entry-removed')
  async changed(data: EntryChangedDto): Promise<void> { ... }
}
```

**What it brings.**

- One declaration, on the class, for an eager and a lazy subscriber alike.
- The start still imports nothing of the class; it is subscribed from the start.
- A forgotten `leyyo extract` shows as a warning and a failed message with the channel named, never as
  a message passed silently.
- Tests load every lazy class at start with one variable.

**pubsub-u183** pubsub-t180, pubsub-t181

## A signal's span continues the publisher's trace

**Situation.** A price change in one service publishes `stocks.level-changed`, and every pod of
another service clears a local cache on it. When one pod fails to, the tracing backend should show
that pod's work in the trace of the change, and its failure line should carry the trace id.

**In NestJS.** Nest has no tracing of its own. The OpenTelemetry instrumentations patch a client
library (one package per library: ioredis, pg), and a pub/sub message carries the trace only when
the team writes the trace context into the payload and reads it back in every handler.

**What Leyyo offers.** With `@leyyo/app-otel` imported, `publish` writes `traceparent` from the
active span, and every message a subscriber handles runs in a span `process <channel>` that
continues that trace. The subscriber method's span is its child, and the lines written after the
handler (its failure, `complete()` of its call-scoped instances, the connection's failure line)
carry the trace ids. The span ends with the attributes of the message's context:
`messaging.system`, `messaging.destination.name` (the channel) and `messaging.message.id` where the
driver has one. It sits in the base, so Redis, NATS and PostgreSQL have it alike.

**What it brings.**

- The pods that took a signal show in the trace that sent it, with no code in subscribers.
- The failure line of a subscriber leads to its trace.
- Without a tracer nothing is started.

**pubsub-u182** pubsub-t179

## A job in an isolated worker publishes on the main thread's connection

**Situation.** A nightly job runs in an isolated worker of `@leyyo/core` so that its heavy imports
are freed after each run. At its end it must tell every instance that a cached report changed. A
connection of its own in the worker would start on every run and add one more client to the server
per worker alive.

**In NestJS.** A `worker_threads` worker has none of the application's providers: the team creates a
client in the worker, or posts its own messages to the main thread and carries the correlation id
and the trace by hand.

**What Leyyo offers.** In an isolated worker the `@Emit` methods and `publish` go to the main thread
through `isolated.relay` of `@leyyo/core`, which publishes on its open connection of the same name,
in the context of the worker's call: the message carries the worker's correlation id and propagated
fields, and the headers, metrics and policies are the main thread's. An error of the main thread (a
reserved header) fails the worker's call as its own class. Nothing opens or subscribes in the
worker.

**What it brings.**

- A class moves into a worker without changing how it publishes.
- One connection per pod, whatever runs in its workers.
- About 27 to 30 µs a call (`bench/relay.bench.ts` of the base), against the tens of milliseconds a worker costs anyway.

**pubsub-u185** pubsub-t184

## At parity with NestJS

Publishing and receiving events on Redis and NATS (`@nestjs/microservices`), Redis patterns,
named connections and the open and close with the application lifecycle are available in both.
Health checks exist in both (`@nestjs/terminus` needs a check written per transport; Leyyo
registers `pubsub-<name>` for every connection), and metrics need `@willsoto/nestjs-prometheus`
and hand-written counters in Nest where Leyyo has `pubsub_messages_published_total`,
`pubsub_messages_received_total` and `pubsub_message_duration_seconds` built in.

**pubsub-u17** pubsub-t88, pubsub-t89

## Reading a channel in a loop, for GraphQL subscriptions

**Situation.** A GraphQL subscription sends a client every event of a channel while the client is
connected. The resolver is an async generator: it pulls events in a loop instead of taking them in
a handler, and must stop listening when the client goes.

**In NestJS.** `graphql-subscriptions` gives `pubSub.asyncIterableIterator(trigger)`; its
in-memory `PubSub` is for one process only, and `graphql-redis-subscriptions` adds Redis. The
iterator has no bound: a slow client lets its queue grow.

**What Leyyo offers.** `pubsub.iterate(channels, { signal })` on every driver.

```ts
async *commentAdded(@Ctx() ctx: GraphqlContext) {
  for await (const message of await pubsubs.get().iterate<Comment>('comments.comment-added', {
    signal: ctx.get(GRAPHQL_SIGNAL),
  })) {
    yield message.data;
  }
}
```

**What it brings.**

- The same channels, policies, metrics and pauses as a subscriber, on Redis, NATS or PostgreSQL.
- The subscription stops when the client goes (the signal), the loop leaves or the connection
  closes; nothing keeps listening behind it.
- A bound: a client that reads slower than events come loses the newest ones (`maxHeld`, counted
  as `dropped`), never the pod's memory.
- `leyyo convert nest` turns `pubSub.asyncIterableIterator(...)` into this loop, with no helper
  file in the converted project.

**pubsub-u18** pubsub-t81, pubsub-t82, pubsub-t87

**pubsub-e153** pubsub-t83, pubsub-t84, pubsub-t85, pubsub-t86

## Messages a platform pushes, for edge runtimes

**Situation.** On an edge runtime (Cloudflare Workers, Deno Deploy, Vercel Edge) nothing keeps a
connection open between requests: no subscriber can listen on Redis or NATS. The platform
receives the messages itself (a push subscription, the runtime's own queue, a webhook) and calls
the service with a batch of them; the service answers how each ended.

**In NestJS.** A transport of `@nestjs/microservices` always listens on its server; a pushed
message is an HTTP request like any other, handled by a controller that has to rebuild the
correlation id, the context and the metrics of a received message by hand.

**What Leyyo offers.** A subscriber in `push` mode (`subscribe({ ..., mode: 'push' })`, or
`subscribers.mount({ mode: 'push' })` for the `@OnChannel` methods) never listens; the platform's
entry point hands the messages in.

```ts
const results = await pubsubs.get().deliver(channel, messages); // WireMessage[] → DeliverResult[]
```

**What it brings.**

- The same handlers, channels, patterns, policies, metrics and limits (`maxPending`,
  `handlerTimeoutMs`) as a pulling subscriber; each message runs in its own `event` context with
  the correlation id of its headers.
- One answer per message, in order: `ok`, `failed`, `invalid`, `dropped`, or `unmatched` when no
  push subscriber listens on its channel; the platform decides what to do with a failed one.
- `WireMessage` is the stable contract between a platform adapter and the base, as for a driver.

**Why it is shaped this way.** It follows the push delivery of leyyo/broker-mono and
leyyo/queue-mono (`docs/edge.md` E10 of leyyo/common-mono), so the API stays the same when edge
runtimes come after 1.0. Pub/sub keeps its rule: one attempt, nothing tried again in the process;
the channel is taken as it travelled, with the connection's `channelPrefix`, so messages of
another environment on a shared server are `unmatched`.

**pubsub-u162** pubsub-t159, pubsub-t161

**pubsub-e163** pubsub-t160

## A publish-only service opens its pub/sub connection on its first publish

**Situation.** A service only publishes signals: an API that sends `caches.entry-changed` and
subscribes to nothing. Its pods start often (autoscaling, deploys), and every start connects to
Redis or NATS though many pods never publish before they are replaced. A CLI task of the same
image pays the same to send one message.

**In NestJS.** A `ClientRedis` or `ClientNats` (`ClientProxy`) connects in
`onApplicationBootstrap` when the code calls `connect()`, else on its first `emit`; the transport
package is loaded with the client either way. Whether it connects early or late is decided per
client in code.

**What Leyyo offers.** A connection with a subscriber (a `@Subscriber` or a lazy one) opens at
bootstrap; any other opens on its first publish (or `subscribe`, `iterate`). Its config is still
checked by the start, so a missing or wrong value stops it. NATS loads its client library only when the connection opens.
`.configure({ eager: true })`, `PUBSUB_NATS_EAGER` or `PUBSUB_EAGER` opens it at bootstrap again
where that matters more.

```ts
PubsubNats.configure(PUBSUB_NATS_CONFIG); // checked at start, opened by the first publish

await pubsubs.get().publish('caches.entry-changed', { data: { key: 'order:42' } });
```

**What it brings.**

- A pod that never publishes never connects (and, on NATS, never loads the client); the start is
  shorter.
- Readiness is `UP` (`connection: 'idle'`) until the first publish, so a connection nobody used yet
  never takes a pod out of traffic.
- Concurrent first publishes share one connect.
- A task of `leyyo run` mounts no subscriber, so its connection opens only if it publishes.
- The cost moves to the first publish: it pays the connect, and a wrong secret or an unreachable
  server shows there, not at start. `PUBSUB_EAGER=true` brings the start-time check back without a
  code change.
- A subscriber on a driver that only publishes is a developer error at start
  (`leyyo.core.connections.inbound-on-outbound`), not a silent subscriber that never runs.
- The memory connection of the tests (`PubsubMemory`) opens at bootstrap, as it loads nothing: a
  test finds it open right after the start. `eager: false` or `PUBSUB_EAGER=false` leaves it for
  its first use, to test the lazy path.
- `connectionScope` (`process`, `request`) is in the options already, so a driver that opens a
  client per request on an edge runtime comes later without changing the API; the open on the first
  publish stays as it is. A connection of the `request` scope never opens at start (also the memory
  connection, which opens at start by default), a subscriber in `pull` mode on one stops the start,
  and a direct `subscribe` in `pull` mode or `iterate` on one throws; one in `push` mode is allowed.
- A connection attached inside a bootstrap hook (2026-12-23, record-39): a service that reads the
  address of a tenant's server from its own store attaches it in a bootstrap hook, after
  `PubsubHost` ran. In NestJS a client registered after the module's `onApplicationBootstrap` is
  connected by hand. Here the host takes it in as it is attached: it is known to `connections`
  and has its health check at once, its config is read, the `@Subscriber` and `@Publisher` classes
  that name it are prepared and declared as for a connection attached in time (its subscribers
  open it at start and subscribe at serve), and an eager one opens once. A wrong config, a failing
  open or a refused declaration stops the start with its own error (`PubsubHost.connectLate`, at
  `ready` and `verify`); the shutdown stops its subscribers and closes it.
  `@OnBootstrap({ before: [PubsubHost] })` is not needed (it works too). A connection attached
  while the application runs joins the same way, with a failure logged as an error
  (`A pub/sub connection attached after the start failed`); it has no `@Subscriber` class, since a
  subscriber or a publisher whose connection is still not attached at `verify` stops the start
  (`leyyo.pubsub.not-found`), as before.

**pubsub-u169** test-t150, test-t158, test-t151, pubsub-t165, pubsub-t166, pubsub-t168, pubsub-t64, pubsub-t171, pubsub-t172, pubsub-t173, pubsub-t174, pubsub-t258, pubsub-t259, pubsub-t260, pubsub-t261, pubsub-t262, pubsub-t263, pubsub-t264, pubsub-t265, pubsub-t266, pubsub-t267

**pubsub-d189** pubsub-t187 — `connectionScope: 'request'` on a driver that runs `process` only:
refused at attach, or at start when the options come from a config, never ignored.

**pubsub-e190** pubsub-t188 — A driver that lists `request` in its `connectionScopes` runs per
request, and a connection of that scope still opens on its first publish.

**pubsub-d191** pubsub-t188 — `eager` with `connectionScope: 'request'`: refused
(`leyyo.pubsub.eager-request`), the option at attach, its driver's key at start, or
`PUBSUB_EAGER=true` at start; never ignored.

**pubsub-d192** pubsub-t188 — A subscriber in `pull` mode on a connection of the request scope: the
start fails (`leyyo.pubsub.request-inbound`), also for a subscriber that is held back or lazy.

**pubsub-d193** pubsub-t188 — A direct `subscribe` in `pull` mode or `iterate` on a connection of
the request scope: refused (`leyyo.pubsub.request-inbound`); a subscription in `push` mode is
allowed.

**pubsub-e194** pubsub-t188 — A driver that opens at start by default (the memory driver) never
opens at start under the request scope.

## Web pods and worker pods from one image

**Situation.** One service image holds the HTTP API and the subscribers. The team wants web pods
that only serve requests (and publish) and worker pods that take the signals, scaled apart,
without building two images or two entry points.

**In NestJS.** The microservice transports are started by `connectMicroservice` and
`startAllMicroservices` in `main.ts`; a second role means a second bootstrap file, or an
environment check around those calls written by hand.

**What Leyyo offers.** `PUBSUB_LISTENERS=off` on the web pods (or `PUBSUB_REDIS_LISTENERS=off`,
`.configure({ listeners: false })` for one connection). The subscribers are compiled and checked
at bootstrap but not subscribed, logged once at `info`, and listed as `held` in the connection's
health check. The connection then opens only for a publish. `subscribers.start(connection?)`
subscribes them later, from a command or a hub message, when a pod should take messages after
all.

```bash
# web pods
PUBSUB_LISTENERS=off
# worker pods: nothing to set, the subscribers subscribe at bootstrap
```

**What it brings.**

- One image, one `main.ts`; the role of a pod is one environment variable of its deployment.
- Web pods never listen, so they spend no handler work on signals meant for the workers.
- An operator sees on `/infra/ready` which subscribers a pod holds back.
- A wrong subscriber is still caught at start on every pod, held back or not.
- Pub/sub keeps nothing: a held subscriber gets only what is published after
  `subscribers.start(...)`.

**pubsub-u170** test-t163, test-t164
