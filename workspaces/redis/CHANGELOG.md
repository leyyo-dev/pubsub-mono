# Changelog

## 2.0.44 (2026-12-28)

a server that is away fails connect with the error of the area, not of the cache; a failed open of every driver is mapped (pubsub-t300)

## 2.0.43 (2026-12-28)

leyyo build and leyyo extract in place of the build chain and leyyo gen (cli-1087)

## 2.0.42 (2026-12-28)

the leyyo files stand in src/leyyo/ and names are FQN.of (fil.2); the system files are the ones every repository shares (tol.3.1); every lint rule of leyyo is on

## 2.0.41 (2026-12-25)

pubsub: replies, reconnects and time limits; outgoing calls end with the message's time

## 2.0.40 (2026-12-24)

READMEs: the lists of environment keys, errors, codes and literals written by leyyo-build lists and checked with the others (broker-11)

## 2.0.39 (2026-12-24)

redis: a connection of its own takes insecure.reason; the URL of a sentinel is refused with the way out (cache-224)

## 2.0.38 (2026-12-23)

tests: suites against real servers record their run with vitestKit.useRealRun (site-33)

## 2.0.37 (2026-12-16)

Report subscribers at the health check and add the relay bench

## 2.0.36 (2026-12-16)

Errors about a connection carry connection, driver and op (dsr.10.4)

## 2.0.35 (2026-12-14)

Mark the Node.js-only packages: the node-only keyword and the runtime line of the README (key.1.8)

## 2.0.34 (2026-12-10)

pubsub: no 120 s disconnect fallback, leyyo errors as abort reasons, redis destroys its own root client

## 2.0.33 (2026-12-10)

Pub/Sub: cancel subscriber sockets and late opens on shutdown

## 2.0.32 (2026-12-07)

Raise the base floors of the drivers to the names they import

## 2.0.31 (2026-12-07)

Bound pub/sub disconnect and drop messages that arrive before the start succeeded

- the host closes within its budget; a hung subscription stop no longer holds the shutdown
- subscribers deliver only after activation (at most once: earlier messages are dropped and counted)
- the NATS ping fails while a restore runs; core floor ^2.0.168
