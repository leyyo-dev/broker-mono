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

- `brokerSuite`: the behaviour every broker driver must have; it closes the broker at the end, after `dispose`. A target with `readsLag: true` must report the lag of its consumers (broker-t300). It also proves that a driver carries the `Deadline` header both ways: a message within its deadline runs with the time left, one past it is acknowledged unrun, without a dead letter (broker-t474, broker-t475). A hook attached after the consumers started learns their topics and the declared ones once, and what is subscribed, read and published from then on (broker-t569); the suite attaches it with `sourceHooks.hook` and resets the hooks of every data source (`sourceHooks.$testReset`) after that test, so a file that needs hooks of its own attaches them in its own tests.
- `ledgerSuite`: the behaviour every event ledger (the inbox of a consumer, `BrokerEventLedger` of `@leyyo/broker`) must have, whatever keeps its events (broker-t504 to broker-t510, broker-t597): `ledgerSuite('memory', async () => ({ ledger }))`. Of many claims of one event at once only one gets the token, also when a hold ran out; a claim holds until `holdMs` passed; `isFinished` says so of a finished event only, never of a held one; a release frees its own claim only; a finished event answers no claim until `windowMs` passed and is never freed by the claim that ran it (broker-t509); an event is kept per topic and group. Every test asks the factory for its ledger and takes event ids of its own, so a ledger on a shared store needs no emptying. A target with `advance` moves the ledger's clock; without it the suite waits `passMs` (300) plus `marginMs` (150); a ledger that rounds its times takes a multiple of its unit (`{ passMs: 1000 }` for the cache ledger).

Types:

- `BrokerSuiteFactory`: opens a broker; `prefix` is made of the process id, the time the suite was declared and the count of suites declared in this process (`t<pid>x<ms>n<count>`), so suites of other processes, of other test runs or declared in the same millisecond get topics of their own.
- `BrokerSuiteTarget`: a connected broker for the suite, with how to remove its topics afterwards.
- `LedgerSuiteFactory`: makes the ledger of one test.
- `LedgerSuiteTarget`: an event ledger for the suite, with how to move its clock (`advance`) and how to remove what it made (`dispose`, after every test).
- `LedgerSuiteOptions`: `passMs` and `marginMs`.
