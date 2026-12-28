# Changelog

## 2.0.14 (2026-12-28)

a server that is away fails connect with the error of the area, not of the cache; a failed open of every driver is mapped (pubsub-t300)

## 2.0.13 (2026-12-28)

leyyo build and leyyo extract in place of the build chain and leyyo gen (cli-1087)

## 2.0.12 (2026-12-28)

the leyyo files stand in src/leyyo/ and names are FQN.of (fil.2); the system files are the ones every repository shares (tol.3.1); every lint rule of leyyo is on

## 2.0.11 (2026-12-24)

a declared writer is kept apart from the bounded writer cache, so a hook attached later always learns it; the late hook runs in the driver suite

## 2.0.10 (2026-12-19)

pubsub: a deadline per message, a late message is dropped (server-441)

## 2.0.9 (2026-12-16)

Report subscribers at the health check and add the relay bench

## 2.0.8 (2026-12-14)

Mark the Node.js-only packages: the node-only keyword and the runtime line of the README (key.1.8)

## 2.0.7 (2026-12-11)

pubsub: unique suite prefixes, bounded fields

## 2.0.6 (2026-12-07)

Bound pub/sub disconnect and drop messages that arrive before the start succeeded

- the host closes within its budget; a hung subscription stop no longer holds the shutdown
- subscribers deliver only after activation (at most once: earlier messages are dropped and counted)
- the NATS ping fails while a restore runs; core floor ^2.0.168
