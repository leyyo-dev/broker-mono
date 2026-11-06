# Contributing

Leyyo monorepo of message brokers (the leyyo `mon` rules). The base package `@leyyo/broker` lives in
`workspaces/base`; every driver is `@leyyo/broker-{role}` in `workspaces/{role}`. The root
`workspaces` field lists them in build order. The developer tools (version, commit, publish,
banner) come from the global leyyo CLI (`npm i -g @leyyo/cli-runner`); nothing a CI runs needs it.
`workspaces.md` lists the drivers planned.

## Dependencies

- `@leyyo/core` comes from the registry (leyyo/common-mono publishes it). It is a peer dependency
  of every package, and a dev dependency for its own tests.
- `@leyyo/broker` is a peer dependency of every driver, linked with `"*"` as a dev dependency.
- The library of a driver is installed by that driver only and re-exported from it.
- There is no `broker-contracts` and no `broker-types`.
- Inside this repository packages resolve to their source through the `@leyyo/broker-mono`
  condition (tsconfig `customConditions`, Vitest `resolve.conditions`), in builds to `dist/`.

## Code

The code rules of leyyo/common-mono's `CONTRIBUTING.md` apply here as they are: English, JSDoc on
every export, `.ts` extensions in relative imports, `import type`, full strictness, no `any`,
standard TC39 decorators, `@leyyo/core` imported first.

- Brokers are not providers (`prv.6.1`): a driver extends `Broker` and its setup `BrokerSetup`;
  `.attach()` adds the broker to the pool (`brokers.get(name)`), and `BrokerHost` opens and closes
  them with the lifecycle.
- The correlation id travels in `correlation-id` (`correlation.toEvent` / `fromEvent` of
  `@leyyo/core`), the context fields marked `propagate` in the W3C `baggage` header
  (`propagation`); the broker writes both and sets them again in the listener's context.
- Topics and groups follow `nam.9`: `<domain>.<event-name>`, no version in the name (`dataVersion`
  travels in a header), groups `<service>.<purpose>`, one group per instance for a broadcast, and
  `<topic>.dlq` created and written only by the broker.
- Every package registers itself with `packageGuard` in `src/guard.ts`, the first import of its
  `index.ts`.

## Tests

- Vitest; tests live in each package's `test/` folder as `*.test.ts`, with hierarchical ids.
- Every driver runs the shared suite of `@leyyo/broker/testing` (`brokerSuite`) against a real
  cluster when `KAFKA_BROKERS` is set; it uses topics and groups of its own and deletes them, and is skipped otherwise.

## Before committing

`npm run check` must pass. Every commit raises the version, the same in every workspace:
`leyyo commit "<message>"` raises the build number when needed. The pre-commit hook
(`leyyo guard`) refuses a commit whose version is not greater than the one in `HEAD`.

The local Kafka is shared with other projects: tests create only topics and groups of their own
run, and delete them at the end.
