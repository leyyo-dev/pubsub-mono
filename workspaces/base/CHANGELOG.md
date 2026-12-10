# Changelog

## 2.0.60 (2026-12-10)

Pub/Sub: cancel subscriber sockets and late opens on shutdown

## 2.0.59 (2026-12-07)

Say that subscribers subscribe in the serve stage

## 2.0.58 (2026-12-07)

Bound pub/sub disconnect and drop messages that arrive before the start succeeded

- the host closes within its budget; a hung subscription stop no longer holds the shutdown
- subscribers deliver only after activation (at most once: earlier messages are dropped and counted)
- the NATS ping fails while a restore runs; core floor ^2.0.168
