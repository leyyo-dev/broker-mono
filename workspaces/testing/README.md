<!-- prettier-ignore-start -->
<!-- banner:start -->
```text
░██                        ░██
░██                        ░██
░████████ ░██░████░███████ ░██    ░██░███████ ░██░████
░██    ░██░███   ░██    ░██░██   ░██░██    ░██░███
░██    ░██░██    ░██    ░██░███████ ░█████████░██
░███   ░██░██    ░██    ░██░██   ░██░██       ░██
░██░█████ ░██     ░███████ ░██    ░██░███████ ░██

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
🟩 broker
🟩 testing
🟩 stable
🟩 node-only

🟦 typescript

🟥 x-be-component
🟥 x-mr-child

Stability: stable — follows semantic versioning from 1.0.

Runtime: Node.js only (test tooling).

# @leyyo/broker-testing

The shared tests of the broker packages, on Vitest: every package built on `@leyyo/broker` runs
them from its own test file against its own connection, so all of them keep the same behaviour.

```bash
npm install --save-dev vitest @leyyo/broker-testing
```

```ts
import { brokerSuite } from '@leyyo/broker-testing';

brokerSuite(2, async (prefix) => ({ broker, dispose }), 30_000);
```

It is a test package: a dev dependency of tests only, never a dependency of production code, so
an application installed with `npm ci --omit=dev` carries neither it nor Vitest. The fakes that
need no Vitest (memory drivers and helpers) stay in `@leyyo/broker/testing`.

## Exports

- `brokerSuite`: the behaviour every broker driver must have; it closes the broker at the end, after `dispose`. A target with `readsLag: true` must report the lag of its consumers (broker-t300). It also proves that a driver carries the `Deadline` header both ways: a message within its deadline runs with the time left, one past it is acknowledged unrun, without a dead letter (broker-t474, broker-t475).

Types:

- `BrokerSuiteFactory`: opens a broker; `prefix` is made of the process id, the time the suite was declared and the count of suites declared in this process (`t<pid>x<ms>n<count>`), so suites of other processes, of other test runs or declared in the same millisecond get topics of their own.
- `BrokerSuiteTarget`: a connected broker for the suite, with how to remove its topics afterwards.
