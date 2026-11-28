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

🟦 typescript

🟥 x-be-component
🟥 x-mr-child

Stability: stable — follows semantic versioning from 1.0.

# @leyyo/pubsub-testing

The shared tests of the pubsub packages, on Vitest: every package built on `@leyyo/pubsub` runs
them from its own test file against its own connection, so all of them keep the same behaviour.

```bash
npm install --save-dev vitest @leyyo/pubsub-testing
```

```ts
import { pubsubSuite } from '@leyyo/pubsub-testing';
```

It is a test package: a dev dependency of tests only, never a dependency of production code, so
an application installed with `npm ci --omit=dev` carries neither it nor Vitest. The fakes that
need no Vitest (memory drivers and helpers) stay in `@leyyo/pubsub/testing`.

## Exports

- `pubsubSuite`
