<!-- prettier-ignore-start -->
<!-- banner:start -->
```text
                    ░██                           ░██
                    ░██                           ░██
░████████ ░██    ░██░████████  ░███████ ░██    ░██░████████
░██    ░██░██    ░██░██    ░██░██       ░██    ░██░██    ░██
░██    ░██░██    ░██░██    ░██ ░███████ ░██    ░██░██    ░██
░███   ░██░██   ░███░███   ░██       ░██░██   ░███░███   ░██
░██░█████  ░█████░██░██░█████  ░███████  ░█████░██░██░█████
░██
░██

   ░██                        ░██   ░██
   ░██                        ░██
░████████░███████  ░███████░████████░██░████████  ░████████
   ░██  ░██    ░██░██         ░██   ░██░██    ░██░██    ░██
   ░██  ░█████████ ░███████   ░██   ░██░██    ░██░██    ░██
   ░██  ░██              ░██  ░██   ░██░██    ░██░██   ░███
    ░████░███████  ░███████    ░████░██░██    ░██ ░█████░██
                                                        ░██
                                                  ░███████
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

🟩 leyyo
🟩 pubsub
🟩 testing
🟩 stable
🟩 node-only

🟦 typescript

🟥 x-be-component
🟥 x-mr-child

Stability: stable — follows semantic versioning from 1.0.

Runtime: Node.js only (test tooling).

# @leyyo/pubsub-testing

The shared tests of the pubsub packages, on Vitest: every package built on `@leyyo/pubsub` runs
them from its own test file against its own connection, so all of them keep the same behaviour.

```bash
npm install --save-dev vitest @leyyo/pubsub-testing
```

```ts
import { pubsubSuite } from '@leyyo/pubsub-testing';

pubsubSuite(2, async (prefix) => ({ pubsub, dispose }), 10_000);
```

It is a test package: a dev dependency of tests only, never a dependency of production code, so
an application installed with `npm ci --omit=dev` carries neither it nor Vitest. The fakes that
need no Vitest (memory drivers and helpers) stay in `@leyyo/pubsub/testing`.

## Exports

- `pubsubSuite`: the behaviour every pub/sub driver must have; it closes the connection at the end, before `dispose`. It checks that a driver carries the `Deadline` header of a message to its subscribers: one with a deadline ahead is handled with the time left, one past it is not (pubsub-t243, pubsub-t244; `@leyyo/core` 2.0.266 or later). A hook attached after the subscribers started learns their channels and the declared ones once, and what is subscribed, read and published from then on (pubsub-t275); the suite attaches it with `sourceHooks.hook` and resets the hooks of every data source (`sourceHooks.$testReset`) after that test, so a file that needs hooks of its own attaches them in its own tests.

Types:

- `PubsubSuiteFactory`: opens a connection; `prefix` is made of the process id, the time the suite is defined and the count of suites defined in this process (`t{pid}x{ms}n{count}`), so the suites of separate test files and runs, and two defined in the same millisecond, keep to their own channels.
- `PubsubSuiteTarget`: a connected pub/sub, with how to clean up afterwards.
