# Changelog

## 2.0.86 (2026-12-30)

test: the hub tests run against MemoryHub of @leyyo/common-testing

## 2.0.85 (2026-12-28)

a server that is away fails connect with the error of the area, not of the cache; a failed open of every driver is mapped (pubsub-t300)

## 2.0.84 (2026-12-28)

leyyo build and leyyo extract in place of the build chain and leyyo gen (cli-1087)

## 2.0.83 (2026-12-28)

the leyyo files stand in src/leyyo/ and names are FQN.of (fil.2); the system files are the ones every repository shares (tol.3.1); every lint rule of leyyo is on

## 2.0.82 (2026-12-26)

docs: the calls of an isolated handler are cut by its timeout, never by a stop

## 2.0.81 (2026-12-25)

an isolated handler is told of a stop and may end its work; only its timeout ends it (core ^2.0.299)

## 2.0.80 (2026-12-25)

pubsub: replies, reconnects and time limits; outgoing calls end with the message's time

## 2.0.78 (2026-12-24)

a declared writer is kept apart from the bounded writer cache, so a hook attached later always learns it; the late hook runs in the driver suite

## 2.0.77 (2026-12-24)

READMEs: the lists of environment keys, errors, codes and literals written by leyyo-build lists and checked with the others (broker-11)

## 2.0.76 (2026-12-23)

a hook attached late reads the endpoints again from the pool; a reopened connection gives its declared writers again (prd.11)

## 2.0.75 (2026-12-23)

Unbranded strips only the Format brands; a project's own brands stay (cli-884)

## 2.0.74 (2026-12-23)

the host uses the core's attach watch; a leftover source attached at the end of the start is awaited and fails the start (record-39)

## 2.0.73 (2026-12-23)

a connection attached after the host's bootstrap is opened, checked and closed by the host, with its decorated classes (record-39)

## 2.0.72 (2026-12-19)

pubsub: a deadline per message, a late message is dropped (server-441)

## 2.0.71 (2026-12-18)

Move the pool onto core's dataSourcePools (common-1980)

## 2.0.70 (2026-12-17)

Push delivery through subscribers.useMode and deliver (pubsub-186)

## 2.0.69 (2026-12-17)

Listen part of the contract suite (test-153)

## 2.0.68 (2026-12-17)

Lazy part of the data-source contract suite (test-153)

## 2.0.67 (2026-12-16)

Report subscribers at the health check and add the relay bench

## 2.0.66 (2026-12-16)

Errors about a connection carry connection, driver and op (dsr.10.4)

## 2.0.65 (2026-12-16)

Name the at-most-once gap of the start in the pubsub README (pubsub-220)

## 2.0.64 (2026-12-16)

Host starts its connections with connections.startAll (llm-12)

## 2.0.63 (2026-12-16)

Test the relay's order and trace in a worker (broker-356)

## 2.0.62 (2026-12-11)

pubsub: unique suite prefixes, bounded fields

## 2.0.61 (2026-12-10)

pubsub: no 120 s disconnect fallback, leyyo errors as abort reasons, redis destroys its own root client

## 2.0.60 (2026-12-10)

Pub/Sub: cancel subscriber sockets and late opens on shutdown

## 2.0.59 (2026-12-07)

Say that subscribers subscribe in the serve stage

## 2.0.58 (2026-12-07)

Bound pub/sub disconnect and drop messages that arrive before the start succeeded

- the host closes within its budget; a hung subscription stop no longer holds the shutdown
- subscribers deliver only after activation (at most once: earlier messages are dropped and counted)
- the NATS ping fails while a restore runs; core floor ^2.0.168
