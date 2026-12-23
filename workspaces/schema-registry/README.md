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

                    ░██
                    ░██
 ░███████  ░███████ ░████████  ░███████ ░█████████████  ░██████
░██       ░██    ░██░██    ░██░██    ░██░██   ░██   ░██      ░██
 ░███████ ░██       ░██    ░██░█████████░██   ░██   ░██ ░███████
       ░██░██    ░██░██    ░██░██       ░██   ░██   ░██░██   ░██
 ░███████  ░███████ ░██    ░██ ░███████ ░██   ░██   ░██ ░█████░██

                           ░██            ░██
                                          ░██
░██░████░███████  ░████████░██ ░███████░████████░██░████░██    ░██
░███   ░██    ░██░██    ░██░██░██         ░██   ░███    ░██    ░██
░██    ░█████████░██    ░██░██ ░███████   ░██   ░██     ░██    ░██
░██    ░██       ░██   ░███░██       ░██  ░██   ░██     ░██   ░███
░██     ░███████  ░█████░██░██ ░███████    ░████░██      ░█████░██
                        ░██                                    ░██
                  ░███████                               ░███████
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

🟩 leyyo
🟩 broker
🟩 schema-registry
🟩 json-schema
🟩 experimental

🟦 typescript

🟥 x-be-component
🟥 x-mr-child

Stability: experimental — 0.x, no stability promise yet.

# @leyyo/broker-schema-registry

A schema registry for the events of `@leyyo/broker`: the JSON Schema of the DTO of every event is
registered through the **Confluent Schema Registry REST API**, every message carries the id of its
schema in the `Schema-Id` header, a consumer may check each payload against the schema its id
names, and a pipeline asks the registry before a deploy whether a changed DTO breaks its consumers.

| Registry                                    | Address                                        |
| ------------------------------------------- | ---------------------------------------------- |
| Confluent Schema Registry, Confluent Cloud  | `https://registry.example.com`                 |
| Apicurio Registry 2 / 3 (its `ccompat` API) | `https://registry.example.com/apis/ccompat/v7` |
| Redpanda, Karapace (the same API)           | their schema registry address                  |
| AWS Glue Schema Registry                    | not supported: it has an API of its own        |

JSON Schema only. Avro and Protobuf are not written or read (see "What it does not do").

```bash
npm install @leyyo/broker @leyyo/broker-schema-registry @leyyo/doc @leyyo/http @leyyo/rule-zod
npm install @leyyo/http-fetch   # or another provider of @leyyo/http
```

## Setup

```ts
import { BROKER_SCHEMA_REGISTRY_CONFIG, BrokerSchemaRegistry } from '@leyyo/broker-schema-registry';
import { FetchProvider } from '@leyyo/http-fetch';

FetchProvider.create().client({ timeoutMs: 10_000 }).attach(); // the calls go through @leyyo/http
BrokerKafka.create().configure(BROKER_KAFKA_CONFIG).attach(); // the broker `main`
BrokerSchemaRegistry.create().configure(BROKER_SCHEMA_REGISTRY_CONFIG).attach();
```

```dotenv
BROKER_SCHEMA_REGISTRY_URL=https://registry.example.com
BROKER_SCHEMA_REGISTRY_USER=<api key>
BROKER_SCHEMA_REGISTRY_PASSWORD=<api secret>
```

The name is the broker's (`BrokerSchemaRegistry.create('events')` for the broker `events`); a
broker has one payload check (`brokerPayloadChecks` of `@leyyo/broker`), a second one is
`leyyo.broker.payload-check-taken` (broker-t529). Attach at start, before the first message.
`.configure(...)` takes the token of the config section, or the options in code
(`.configure({ url, shouldValidate: true })`).

Nothing else changes in the service: its producers and listeners stay as they are.

```ts
@Producer()
export class OrderProducer {
  @Publish('orders.order-created')
  @Input(OrderCreatedDto)
  created(data: OrderCreatedDto, options?: ProduceOptions): Promise<void> {
    return published(data, options);
  }
}
```

## What happens

**At start.** `BrokerHost` tells the check the events of the `@Publish` methods of its broker
(`producers.events()`): the topic, the data version and the DTO of `@Input` (else the method's
recorded input). For each, the JSON Schema of the DTO is registered under its subject, and the id
the registry answers is kept (broker-t523). The same schema again has the same id, so every pod
and every restart registers without adding a version (broker-t530).

- The schema is the one `@leyyo/doc` writes for the DTO (`SchemaBuilder`, JSON Schema 2020-12),
  the same the AsyncAPI document shows for the message, with the class of the payload at the root
  instead of referred to. So there is one source of truth, the DTO, and renaming the DTO class
  changes nothing in the schema.
- An event published with `broker.publish(...)` has no `@Publish` method; declare it on the setup:
  `.event('orders.order-shipped', OrderShippedDto, { dataVersion: 2 })`.
- A `@Publish` method without a type of its payload is warned about once and left out: its
  messages carry no id (broker-t523). With `isRequired` it is the developer error
  `leyyo.broker.schema.no-type` (broker-t524).
- Two different DTOs for one topic and data version are `leyyo.broker.schema.two-types`
  (broker-t524).
- A task (`leyyo run ...`) and a process without `BrokerHost` register nothing at their start: the
  first publish of an event asks the producers of the process and registers that event
  (broker-t529).

**A schema the registry refuses** (its 409, the subject's compatibility) ends the start with
`BrokerSchemaIncompatibleError`: the subject, the topic and what the registry said are in its
params. The service does not start, so it never publishes a payload its consumers cannot read; a
publish of that event would fail the same way (broker-t524, broker-t531).

**A registry that cannot be reached at start** does not end the start, like a broker that is down
(the README of `@leyyo/broker`): each event is warned about once
(`the schema registry is unavailable at start; the schema is left for its first publish`) and its
first publish registers it. Until then a publish of that event fails with
`BrokerSchemaRegistryUnavailableError` (503) and **nothing is sent**: a message of a declared
event never goes without its id. Publishes that wait for the same schema share one registration.
An id that is kept needs no registry: such an event is published while the registry is down
(broker-t525).

**On publish.** The id goes in the `schema-id` header (`SCHEMA_ID_HEADER`; `Schema-Id` in the
header naming of HTTP, lowercase on the wire like `data-version`). The payload stays plain JSON
(broker-t523). A topic without a declared event is published without the header; with
`isRequired` it is the developer error `leyyo.broker.schema.undeclared-event` and nothing is sent
(broker-t524). The header of the check wins over a `schema-id` the caller wrote itself
(broker-t520).

**On consume**, with `shouldValidate`: before each try of a message, its payload is checked
against the schema its `schema-id` names. The schema is read from the registry once per id and
kept (at most `maxSchemas`, the oldest forgotten first) (broker-t526).

| The message                                   | What happens                                                                                                          |
| --------------------------------------------- | --------------------------------------------------------------------------------------------------------------------- |
| fits its schema                               | the handler runs                                                                                                      |
| does not fit                                  | `ValidationError` of `@leyyo/core` (422, one item per broken rule with its path); to `<topic>.dlq`, no further try    |
| names an id the registry does not know        | `BrokerSchemaUnknownError` (422); to the dead letters, no further try; the id is not asked again for 5 minutes        |
| names a schema that is Avro or Protobuf       | `BrokerSchemaTypeUnsupportedError` (422); to the dead letters, no further try                                         |
| has a `schema-id` that is no positive integer | `BrokerSchemaIdInvalidError` (422); to the dead letters, no further try                                               |
| has no `schema-id`                            | the handler runs (a publisher outside the registry); with `isRequired`, `BrokerSchemaIdInvalidError`                  |
| its schema cannot be read, the registry down  | `BrokerSchemaRegistryUnavailableError` (503): a failed try, tried again like a failing handler, then the dead letters |

A refused message goes the broker's normal way to the dead letters, with the name of its error in
`dlq-error`; the consumer keeps running. Dead letters themselves are not checked, so they can be
read and replayed (broker-t521).

Without `shouldValidate` (the default) a consumer asks the registry nothing. The handler's own
`@Input` checks the payload against the consumer's DTO either way; the check against the writer's
schema adds the question "is this what the producer said it sends".

## Subjects and data versions

| Data version | Subject              |
| ------------ | -------------------- |
| 1            | `<topic>-value`      |
| `n` > 1      | `<topic>.v<n>-value` |

`<topic>-value` is the `TopicNameStrategy` of Confluent's serializers, so a subject is found where
other tools expect it. A new `dataVersion` of `@leyyo/broker` is a breaking change on the same
topic by definition; under the subject of the first version the registry would refuse it, so each
data version has a subject of its own, and compatibility is checked among the schemas of one data
version. `subjectOf: (topic, dataVersion) => string` of the options (in code) names them another
way (broker-t529).

`compatibility` sets the mode of every subject at start, before its schema is registered
(`PUT /config/{subject}`): `backward`, `backward-transitive`, `forward`, `forward-transitive`,
`full`, `full-transitive` or `none`. Without it the registry's own setting stays: Confluent's
registry starts with `BACKWARD`, Apicurio's with none (broker-t524, broker-t530).

## Before a deploy

```bash
leyyo run broker.schema-check                    # the broker main
leyyo run broker.schema-check --broker events
leyyo run broker.schema-check --register         # and registers the compatible schemas
```

The task asks the registry whether the schema of every event of the build keeps the compatibility
of its subject, against its latest schema; it prints one line per event and fails with
`BrokerSchemaIncompatibleError` when one does not. It registers and changes nothing without
`--register` (broker-t528, broker-t531). The same from code:

```ts
const results = await schemaRegistryChecks.find('main')?.compatibility(producers.events());
// [{ topic, dataVersion, subject, isCompatible, isNew, messages }]
```

**Services without a write grant.** With `shouldRegister: false` a service only looks the id of
its schema up (`POST /subjects/{subject}`), so its credentials need no write grant; the pipeline
registers with `--register`. A schema the registry lacks then ends the start with
`BrokerSchemaUnknownError` (broker-t528, broker-t531).

## Options and environment

| Option            | Environment                              | Default  | What                                                                                  |
| ----------------- | ---------------------------------------- | -------- | ------------------------------------------------------------------------------------- |
| `url`             | `BROKER_SCHEMA_REGISTRY_URL`             | required | the address of the API, without a query and without credentials                       |
| `client`          | `BROKER_SCHEMA_REGISTRY_CLIENT`          |          | the name of an attached HTTP client, instead of `url` and the credentials             |
| `user`            | `BROKER_SCHEMA_REGISTRY_USER`            |          | HTTP Basic user (a Confluent Cloud API key)                                           |
| `password`        | `BROKER_SCHEMA_REGISTRY_PASSWORD`        |          | HTTP Basic password (the API secret); a secret                                        |
| `token`           | `BROKER_SCHEMA_REGISTRY_TOKEN`           |          | a bearer token; a secret; not together with `user`                                    |
| `timeoutMs`       | `BROKER_SCHEMA_REGISTRY_TIMEOUT_MS`      | `10000`  | how long one call may take                                                            |
| `shouldRegister`  | `BROKER_SCHEMA_REGISTRY_SHOULD_REGISTER` | `true`   | registers at start; `false` only looks ids up                                         |
| `shouldValidate`  | `BROKER_SCHEMA_REGISTRY_SHOULD_VALIDATE` | `false`  | checks received messages against the schema of their id                               |
| `isRequired`      | `BROKER_SCHEMA_REGISTRY_IS_REQUIRED`     | `false`  | refuses a publish without a declared event and a received message without `schema-id` |
| `compatibility`   | `BROKER_SCHEMA_REGISTRY_COMPATIBILITY`   |          | the mode set on every subject at start                                                |
| `maxSchemas`      | `BROKER_SCHEMA_REGISTRY_MAX_SCHEMAS`     | `1000`   | the most schemas a consumer keeps by id                                               |
| `insecure.reason` | `BROKER_SCHEMA_REGISTRY_INSECURE_REASON` |          | why a plain `http://` address off loopback is fine (the transport policy of the core) |
| `subjectOf`       | code only                                |          | the subject of a topic and data version                                               |

The section is read only when a setup uses its token (`onDemand`); the address and the
credentials are sealed, the password and the token are secrets of the config engine (masked in
its report, removed from the environment after the load) (broker-t529).

**Authorization.** The user and the password go as `Authorization: Basic`, the token as
`Authorization: Bearer`; a token together with a user is `leyyo.broker.schema.two-credentials`, a
user without a password `leyyo.broker.schema.no-password`, no address
`leyyo.broker.schema.no-address`. A 401 or 403 of the registry is
`BrokerSchemaRegistryAuthenticationError` (500): a problem of the setup, so it ends the start and
is never tried again by a publish. No credential, no `Authorization` value and no body of an
answer is in the params of an error or in a log line (broker-t527).

**Another authorization** (mTLS, OAuth with a renewed token, a signer): attach an HTTP client of
`@leyyo/http` for the registry and name it; the address, the timeout and the authorization are
then the client's (broker-t527).

```ts
new HttpClient({
  name: 'registry',
  baseUrl: registryUrl,
  signer: (request) => sign(request),
}).attach();
BrokerSchemaRegistry.create().configure({ client: 'registry' }).attach();
```

## Errors

| Error                                     | Status | When                                                                      |
| ----------------------------------------- | ------ | ------------------------------------------------------------------------- |
| `BrokerSchemaRegistryUnavailableError`    | 503    | the registry cannot be reached, timed out or answered an error status     |
| `BrokerSchemaRegistryAuthenticationError` | 500    | the registry refused the credentials or a grant (401, 403)                |
| `BrokerSchemaIncompatibleError`           | 409    | a schema breaks the compatibility of its subject                          |
| `BrokerSchemaUnknownError`                | 422    | an id, or with `shouldRegister: false` a schema, the registry lacks       |
| `BrokerSchemaIdInvalidError`              | 422    | a message without a valid `schema-id`                                     |
| `BrokerSchemaTypeUnsupportedError`        | 422    | the schema of an id is Avro or Protobuf, or a JSON Schema zod cannot read |
| `ValidationError` of `@leyyo/core`        | 422    | a payload does not fit the schema of its id                               |

Params: `connection` (the broker), `topic`, `subject` or `schemaId`, `op` (`register`, `lookup`,
`read`, `compatibility`, `config`), and for the unavailable error `reason` (`error-status`,
`unexpected-answer`) with `status`. Developer errors: `leyyo.broker.schema.configured`,
`.not-configured`, `.attached`, `.no-address`, `.two-credentials`,
`.no-password`, `.no-type`, `.two-types`, `.undeclared-event`, `.refused-schema` (the registry's
422: it cannot read the schema or does not know the type `JSON`),
`leyyo.broker.schema.check.invalid-argument`, `leyyo.broker.schema.check.no-registry`.

## Edge cases

- **Messages of other producers.** A consumer with `shouldValidate` reads the id only from the
  `schema-id` header. A message of a Confluent serializer carries its id in the first five bytes of
  the value (the magic byte and the id), not in a header: the broker cannot read such a value as
  JSON, and it goes to the dead letters as any value that is no JSON.
- **Other consumers.** A consumer that is not Leyyo reads plain JSON and may ignore the header, or
  read the schema of its id from the registry itself. A Confluent deserializer does not read these
  messages: it expects the five bytes.
- **CloudEvents.** In binary mode the header goes next to the `ce_` headers; in structured mode
  the schema describes `data`, not the envelope.
- **Renamed DTOs.** The class of the payload is written at the root of the schema, so its name is
  not part of it. A nested DTO stays a named definition (`$defs`): renaming one changes the schema
  text, and a registry that compares definition by definition (Apicurio Registry 3.4) then misses
  what changed inside it. Keep the names of nested DTOs, or check a rename by hand.
- **`x-leyyo`.** The schemas carry the `x-leyyo` keyword of `@leyyo/doc` where a field has rules
  JSON Schema cannot say; registries ignore unknown keywords.
- **A registry that lost its schemas** (an in-memory one restarted) gives ids again from 1: a
  message published before names another schema or none. With `shouldValidate` it then fails its
  check and goes to the dead letters; replay them once the cause is fixed.
- **Isolated workers** publish through the main thread (`@leyyo/broker`), so the check and its kept
  ids live there once.
- **The hook transport** (`leyyo.*` topics) is outside the check.

## Production notes

- Give the registry a compatibility mode (`compatibility`, or in the registry itself): without
  one, Apicurio registers any change.
- Run `leyyo run broker.schema-check` in the pipeline before the deploy; the start of the service
  is the second gate, not the first.
- Prefer `shouldRegister: false` in production with `--register` in the pipeline: the pods then
  need only a read grant, and a schema reaches the registry once, reviewed.
- A publish-only service needs the registry at its start or at the first publish of each event
  only; a consumer needs it at the first message of each id. A registry outage after that stops
  nothing that is running.
- The calls go through `@leyyo/http`: its retries, circuit, metrics (`http_client_requests_total`,
  `remote` is `schema-registry-<broker>`) and transport policy apply. A plain `http://` address
  off loopback needs `BROKER_SCHEMA_REGISTRY_INSECURE_REASON`.
- The package registers no health check of its own: the registry is not needed to keep serving.

## What it does not do

- **Avro and Protobuf** (2026-12-23): the DTOs are classes of `@leyyo/core`, and their JSON
  Schema comes from `@leyyo/doc` without a second source of truth. Avro and Protobuf need a
  mapping from the DTO that loses what they cannot say (validators such as lengths, patterns and
  formats, unions told apart by a field), and a binary payload that no driver carries today
  (`WireMessage.value` is a text).
- **The Confluent wire format** (the magic byte and the id in front of the payload): it would
  change the bytes of the payload for every transport and every consumer that reads plain JSON
  today, and needs the same binary payload. The header keeps the payload as it is.
- **AWS Glue Schema Registry**: another API.
- **Schema references** between subjects, schema evolution rules of the registry beyond the
  compatibility mode, and deleting subjects.

## Exports

- `BrokerSchemaRegistry`: the setup, `create(broker = 'main').configure(options | token)
.event(topic, type, { dataVersion })... .attach()`; `attach()` answers the check.
- `schemaRegistryChecks`: `find(broker = 'main')`, the check of a broker.
- `brokerSchemaCheckTask`: the task `broker.schema-check`.
- `BROKER_SCHEMA_REGISTRY_CONFIG`, `BrokerSchemaRegistryConfig`, `SCHEMA_ID_HEADER`,
  `SchemaCompatibilityItems`, and the six error classes.

Types: `BrokerSchemaRegistryOptions`, `SchemaRegistryCheck` (`name`, `prepare(events)`,
`register(events)`, `compatibility(events)`, `idOf(topic, dataVersion)`,
`subjectOf(topic, dataVersion)`, and `outgoing` / `incoming` of `BrokerPayloadCheck`),
`SchemaRegistryChecks`, `SchemaRegistryEvent`, `SchemaCompatibilityResult`, `SchemaCompatibility`,
`BrokerSchemaCheckTask`.

Without `BrokerHost` (no lifecycle), call `await check.prepare(producers.events())` yourself to
register at start; otherwise each event is registered by its first publish.

## Testing

The unit tests run on a fake of the REST API behind `MemoryHttpClientProvider` of `@leyyo/http`
(broker-t523 to broker-t529). The tests of a real registry (broker-t530, broker-t531) run when
`BROKER_SCHEMA_REGISTRY_URL` is set: the container `ly-schema-registry` of leyyo/docker-compose
(Apicurio Registry 3.4.1, `http://127.0.0.1:38089/apis/ccompat/v7`; `test-containers/README.md`
gives its values), last run on 2026-12-23. Each run uses subjects of its own and deletes them.
Confluent's own registry was not run: the fake follows its documented answers (404 for the
comparison with an unknown subject, where Apicurio answers `is_compatible: true`).
