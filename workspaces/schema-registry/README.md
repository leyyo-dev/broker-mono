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
🟩 avro
🟩 protobuf
🟩 aws-glue
🟩 experimental

🟦 typescript

🟥 x-be-component
🟥 x-mr-child

Stability: experimental — 0.x, no stability promise yet.

# @leyyo/broker-schema-registry

A schema registry for the events of `@leyyo/broker`: the JSON Schema of the DTO of every event is
registered through the **Confluent Schema Registry REST API** or in **AWS Glue**, every message
carries the id of its schema in the `Schema-Id` header, a payload that does not fit its DTO is
refused before it is sent, a consumer may check each payload against the schema its id names (and
refuses an id of another event), and a pipeline asks the registry before a deploy whether a
changed DTO breaks its consumers. The same DTOs may be written as **Avro** or **Protobuf**
instead of JSON (`format`), in the wire format of the registry, so the serializers and
deserializers of other languages read and write the same messages.

| Registry                                    | Address                                        |
| ------------------------------------------- | ---------------------------------------------- |
| Confluent Schema Registry, Confluent Cloud  | `https://registry.example.com`                 |
| Apicurio Registry 2 / 3 (its `ccompat` API) | `https://registry.example.com/apis/ccompat/v7` |
| Redpanda, Karapace (the same API)           | their schema registry address                  |
| AWS Glue Schema Registry                    | `GlueSchemaRegistry`, see "AWS Glue"           |

```bash
npm install @leyyo/broker @leyyo/broker-schema-registry @leyyo/doc @leyyo/http @leyyo/rule-zod
npm install @leyyo/http-fetch   # or another provider of @leyyo/http
npm install avsc          # only with format avro
npm install protobufjs    # only with format protobuf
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
  the same the AsyncAPI document shows for the message, with every class written where it is
  used instead of referred to by its name (broker-t553). So there is one source of truth, the
  DTO, and renaming a DTO class, the payload's or a nested one's, changes nothing in the schema:
  the same id, no new version (broker-t555). A class that holds itself cannot be written out; it
  stays a definition named `def1`, `def2`, ... by the order it is met, never by its class.
- Register and lookup ask with `normalize=true`, so a registry that normalizes (Confluent's)
  compares the canonical form of the schema, whatever the order of its keys.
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

**On publish.** The payload of a declared event is first checked against the schema of that
event, in the form it is sent (JSON): one that does not fit fails the publish with the
`ValidationError` of `@leyyo/core` (422, one item per broken rule with its path) and nothing is
sent (broker-t550). It is what checks `broker.publish(...)` of an event declared with
`.event(...)`, which no `@Input` checks. It calls no
registry: the validator is made from the service's own schema at the first publish of the event
(about 2 ms) and kept; a check then costs one `JSON.stringify`, one `JSON.parse` and one zod
parse.
`shouldValidateOutgoing: false` turns it off. A schema zod cannot read is warned about once and
its payloads go unchecked.

A `@Publish` method is checked once, by its `@Input`: the broker tells the check the type the
method checked its data against (`checkedType` of `BrokerCheckedPayload`), and when that type is
one the schema of the event was made from, the check is not run a second time (broker-t566). The
method checks and the broker writes the message in one turn, so what is sent is what was checked
(broker-t565), in the form `@Input` cast it to (broker-t567). Nothing a caller passes to
`publish` or `publishMany` can claim it (broker-t564), and a method without a type, or with a
type of another schema, is checked by the registry as before. Measured with
`bench/outgoing.bench.ts` (`npm run bench`; memory broker, a 222-byte payload, 5000 publishes a
round; Apple M3 Max, Node.js 26.12.1, 2026-12-23): a `@Publish` call took about 9.9 µs with both
checks and takes about 6.1 µs now, the same as with `shouldValidateOutgoing: false`; a plain
`broker.publish` with the check takes about 5.0 µs.

The id goes in the `schema-id` header (`SCHEMA_ID_HEADER`; `Schema-Id` in the
header naming of HTTP, lowercase on the wire like `data-version`). The payload stays plain JSON
(broker-t523). A topic without a declared event is published without the header; with
`isRequired` it is the developer error `leyyo.broker.schema.undeclared-event` and nothing is sent
(broker-t524). The header of the check wins over a `schema-id` the caller wrote itself
(broker-t520).

**On consume**, with `shouldValidate`: before each try of a message, its payload is checked
against the schema its `schema-id` names. The schema is read from the registry once per id and
kept (at most `maxSchemas`, the oldest forgotten first) (broker-t526).

The id must belong to the event: its schema has to be one of the subject of the message's topic
and data version (`GET /schemas/ids/{id}/subjects`), else any schema of the registry would do,
`{}` of another team included. The subjects of an id are asked once per id and kept; an id found
outside the subject is asked about again after 5 minutes (the same schema may be registered under
it later); the id the service itself registered for the event is not asked about
(broker-t549, broker-t555). A consumer with its own `subjectOf` must name the subjects as the
producers do.

| The message                                                                       | What happens                                                                                                          |
| --------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------- |
| fits its schema                                                                   | the handler runs                                                                                                      |
| does not fit                                                                      | `ValidationError` of `@leyyo/core` (422, one item per broken rule with its path); to `<topic>.dlq`, no further try    |
| names an id the registry does not know                                            | `BrokerSchemaUnknownError` (422); to the dead letters, no further try; the id is not asked again for 5 minutes        |
| names a schema of another subject                                                 | `BrokerSchemaForeignError` (422); to the dead letters, no further try                                                 |
| is JSON and names an Avro or Protobuf schema                                      | `BrokerSchemaTypeUnsupportedError` (422); to the dead letters, no further try                                         |
| has a `schema-id` that is no id of the registry                                   | `BrokerSchemaIdInvalidError` (422); to the dead letters, no further try                                               |
| has no `schema-id`                                                                | the handler runs (a publisher outside the registry); with `isRequired`, `BrokerSchemaIdInvalidError`                  |
| its schema cannot be read, the registry down                                      | the message waits and comes again, never a dead letter for it (below)                                                 |
| its schema cannot be read, the registry up                                        | `BrokerSchemaRegistryUnavailableError` (503): a failed try, tried again like a failing handler, then the dead letters |
| cannot be asked about: the registry refuses the credentials, a library is missing | the message waits and comes again, never a dead letter for it (below)                                                 |

**A refusal holds the message unless it is surely only of its schema id** (broker-t608, broker-t614,
broker-t615). A 401 always holds. After a 403 (AWS Glue: `AccessDeniedException`) the id is read once
more. When it is refused again, the message goes to the dead letters (`BrokerSchemaForeignError`, not
asked again for 5 minutes) only in two cases: the id is known to belong to another subject, or the
registry at that moment still gives another schema this process has read and answers about the subject
of the topic. A process that has read no schema yet asks for one of the topic itself by its id: the
one this service registered for the event, else the latest version of the subject; when the registry
answers that the subject has no schema, the id is not one of it either (broker-t616, broker-t617).
Otherwise the message waits, so a missing grant never empties a topic. Consequences:

- Until the process has read a first schema, a refused id that is the latest version of the subject
  of the topic holds its partition.
- To tell a single refused id, the credentials need to read the subjects of the topics (AWS Glue:
  `glue:GetSchemaByDefinition` besides `glue:GetSchemaVersion`); without that grant every refusal
  holds its message.

**Behaviour change (2026-12-25):** refused credentials (401, 403, the ones of Glue) and a developer
error of the check say nothing about the message, so it is held back: it is tried again with the
waits of the consumer, spends none of its tries, is given back to the broker before its lock ends
and runs once the credentials are right (broker-t604). Before, every message went to the dead
letters at once, so a wrong token emptied the topic. Each held message writes one error line, and
`health` says `refused`. Two limits stay. The server counts each give-back as a delivery (one about
every 4 minutes with the default tries) and only the running process knows why: a message given back
`retries + 1` times or more that reaches a pod started since goes to the dead letters as
`BrokerDeliveryLimitError`, e.g. when the right credentials come with a deploy; `replay` brings it
back. RabbitMQ gives a message up on its `deliveryLimit`-th delivery (20).

**Behaviour change (2026-12-26):** a registry that is down holds the message in the same way, with the
same two limits, and it runs once the registry is back (broker-t638). Before, each try failed and the
message went to the dead letters, so a short outage emptied the topic of every event whose schema was
not read yet. The registry counts as down when it does not answer or answers 429, 502, 503 or 504.
After any other failure (500, an unexpected answer, every failure of AWS Glue) it is asked for
something else: another schema this process has read, else the latest version of the subject. When
that works, only this schema id fails, and the message spends its tries like one whose handler
fails, so it never holds its partition for good (broker-t639). Messages whose schemas are kept need
no registry, but on an ordered topic they wait behind the held one.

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

## Avro and Protobuf

```ts
BrokerSchemaRegistry.create().configure({ url, format: 'avro' }).attach(); // every event
// or BROKER_SCHEMA_REGISTRY_FORMAT=avro
BrokerSchemaRegistry.create()
  .configure({ url, formatOf: (topic) => (topic.startsWith('billing.') ? 'protobuf' : undefined) })
  .attach(); // some of them, the others as `format` says
```

The Avro or the Protobuf schema is made from the same JSON Schema of the DTO, registered with its
type, and the payload is written in its bytes. Producers and listeners stay as they are: a handler
gets the data in the form a JSON message would have given it (broker-t573, broker-t574). JSON
stays the default, and nothing about it changes.

**On the wire** the value is the wire format of Confluent: the magic byte `0`, the id as four
big-endian bytes, for Protobuf the index of the message (always the first of its schema, the
byte `0`), the payload. The id is there only; no `Schema-Id` header is written. `content-type` is
`application/avro` or `application/protobuf`.

| In the DTO                   | Avro                              | Protobuf (proto3)                           |
| ---------------------------- | --------------------------------- | ------------------------------------------- |
| a text, an enum, a literal   | `string`                          | `string`                                    |
| an integer                   | `long`                            | `int64`                                     |
| any other number             | `double`                          | `double`                                    |
| a boolean                    | `boolean`                         | `bool`                                      |
| a DTO class                  | `record`                          | `message`                                   |
| a list, a record of values   | `array`, `map`                    | `repeated`, `map<string, …>`                |
| `T \| undefined`             | `["null", T]` with default `null` | `optional T`; a list or a record is refused |
| `T \| null`                  | `["null", T]`                     | refused: Protobuf has no `null`             |
| a list of lists              | an `array` of `array`             | refused                                     |
| `unknown`, `object`, a tuple | refused                           | refused                                     |
| a union of several types     | refused                           | refused                                     |
| `T \| null \| undefined`     | refused: both would be `null`     | refused                                     |

- **A field without a faithful form ends the start** with the developer error
  `leyyo.broker.schema.unmapped-field`, which names the field (`lines[].extra`), before the
  registry is asked for anything (broker-t575). Without `BrokerHost` the first publish says it.
- **What the schema does not say**: lengths, patterns, formats and the values of an enum. They
  are still checked: a payload is checked against the JSON Schema of the DTO before it is
  written, and a handler's `@Input` checks what it gets. A date is a text (ISO 8601).
- **A payload the schema has no place for** is `BrokerSchemaPayloadUnfitError` (422) with the path
  of the value and nothing is sent: a field the DTO does not declare, a number that is no exact
  integer, half a surrogate pair. An encoder alone would drop the first and change the others
  (broker-t576). The largest integer is 2^53 - 2 in Avro (`avsc`) and 2^53 - 1 in Protobuf.
- **Protobuf fields that are required** come back with the empty value of their type when a
  producer left them out, as proto3 says.
- **Names.** The record is named after the topic (`orders.order-created` -> `OrderCreated` in
  `orders`), a nested one after its place (`OrderCreated_lines`), never after a class.
- **Protobuf field numbers** are made from the name of the field, so adding, removing or moving a
  field of the DTO never moves the number of another one. A renamed field is another field.
  `fieldNumberOf: (topic, path) => number | undefined` gives numbers of your own, for a schema that
  exists already or a renamed field that keeps its number; two fields with one number are
  `leyyo.broker.schema.field-number` at start.
- **Reading** takes the schema the id names from the registry, whoever wrote the message: Avro,
  Protobuf (a nested message, enums by name, the types of Google's `google/protobuf/*`), and JSON a
  serializer framed. `bytes` come as base64, a logical type of Avro as the value under it, a
  64-bit integer past 2^53 - 1 is refused. What cannot be read is
  `BrokerSchemaPayloadUnreadableError` (422), to the dead letters untried (broker-t577). The schema
  is the writer's; there is no projection onto the reader's schema, the handler's `@Input` decides.
  With `shouldValidate` the id must be one of the subject. A schema that refers to others
  (references) is `BrokerSchemaTypeUnsupportedError`.
- **Dead letters** keep their bytes, and a replay sends them as they came (broker-t572).

| Broker                                           | Carries bytes                                                                           |
| ------------------------------------------------ | --------------------------------------------------------------------------------------- |
| Kafka, RabbitMQ, NATS JetStream, Pub/Sub, memory | yes                                                                                     |
| Service Bus                                      | yes; the trigger of Azure Functions needs `dataType: 'binary'`                          |
| SNS and SQS                                      | no: their messages are text. `leyyo.broker.unsupported-bytes` at start and at a publish |

CloudEvents in structured mode hold JSON data only: `leyyo.broker.structured-bytes`. The binary
mode works.

`avsc` and `protobufjs` are optional peers, loaded by the first event that needs one
(`leyyo.broker.schema.no-library` when it is missing). Both make functions from text (`new
Function`), so a process started with `--disallow-code-generation-from-strings` cannot use them.

## AWS Glue

```bash
npm install @aws-sdk/client-glue @leyyo/cloud-aws
```

```ts
import {
  GLUE_SCHEMA_REGISTRY_CONFIG,
  GlueSchemaRegistry,
} from '@leyyo/broker-schema-registry/glue';

GlueSchemaRegistry.create().configure(GLUE_SCHEMA_REGISTRY_CONFIG).attach();
```

It does what `BrokerSchemaRegistry` does, with the schemas, the ids and the wire format of Glue
(broker-t581, broker-t582, broker-t583):

- A subject is a schema of Glue named after the topic, as the serializers of AWS name it, and
  `<topic>.v<n>` for a later data version. A schema that does not exist is created with
  `compatibility`, else `BACKWARD`; the registry itself must exist.
- The id is the UUID of the schema version. JSON messages carry it in the `Schema-Id` header and stay
  plain JSON; Avro and Protobuf values begin with the header of Glue: the byte `3`, the compression
  byte, the UUID, for Protobuf the place of the message by name. Values are written uncompressed
  and read with or without zlib. A JSON message the serializers of AWS framed is read; ours are
  not framed, so a deserializer of AWS does not read them.
- Glue reads JSON Schema up to draft-07, so a JSON Schema is registered in that dialect.
- **Glue cannot compare a schema without registering it.** `compatibility()` and the task without
  `--register` are `leyyo.broker.schema.no-comparison`; with `--register` an incompatible schema
  fails the task, and Glue keeps the failed version.

| Option                                     | Environment                                                    | Default              |
| ------------------------------------------ | -------------------------------------------------------------- | -------------------- |
| `registry`                                 | `BROKER_GLUE_SCHEMA_REGISTRY_REGISTRY`                         | `default-registry`   |
| `endpoint`                                 | `BROKER_GLUE_SCHEMA_REGISTRY_ENDPOINT`, `AWS_ENDPOINT_URL`     | the region's         |
| `timeoutMs`                                | `BROKER_GLUE_SCHEMA_REGISTRY_TIMEOUT_MS`                       | `10000`              |
| `insecure.reason`                          | `BROKER_GLUE_SCHEMA_REGISTRY_INSECURE_REASON`                  |                      |
| `region` and the credentials               | `BROKER_GLUE_SCHEMA_REGISTRY_REGION`, ... (`@leyyo/cloud-aws`) | the chain of the SDK |
| `shouldRegister` to `maxSchemas`, `format` | `BROKER_GLUE_SCHEMA_REGISTRY_SHOULD_REGISTER`, ...             | as below             |

A service that registers needs `glue:RegisterSchemaVersion`, `glue:CreateSchema`,
`glue:GetSchemaVersion` and `glue:GetRegistry`, with `compatibility` also `glue:GetSchema` and
`glue:UpdateSchema`; with `shouldRegister: false` `glue:GetSchemaByDefinition`,
`glue:GetSchemaVersion` and `glue:GetRegistry`.

Not run against AWS: the tests use the real SDK against a fake of the service, and the wire format
follows the source of the serializers of AWS.

## Before a deploy

```bash
leyyo run broker.schema-check                    # the broker main
leyyo run broker.schema-check --broker events
leyyo run broker.schema-check --register         # and registers the compatible schemas
```

The task asks the registry whether the schema of every event of the build keeps the compatibility
of its subject, against its latest schema; it prints one line per event and fails with
`BrokerSchemaIncompatibleError` when one does not. It registers and changes nothing without
`--register` (broker-t528, broker-t531).

`leyyo run broker.schema-files [--broker <name>] [--out <dir>]` writes the schemas to files,
`dist/broker-schemas/{topic}.v{dataVersion}.json` (`.avsc`, `.proto`), without asking the registry:
to keep them in a review, or to generate consumers in another language (broker-t587). Files of
events that are gone stay; empty the folder first.

From a script, once the modules of the application are loaded (broker-t579):

```ts
const result = await schemaRegistryBuild.run({ broker: 'main', mode: 'check' });
// { broker, mode, isCompatible, events: [{ topic, dataVersion, subject, format, schema, compatibility }] }
```

`mode` is `schemas` (the default: the schemas as text, no call of the registry), `check`, or
`register` (which registers nothing when one is incompatible, and adds the `id` of each event). It
prints nothing, and an incompatible schema is an answer, not an error.

**Services without a write grant.** With `shouldRegister: false` a service only looks the id of
its schema up (`POST /subjects/{subject}`), so its credentials need no write grant; the pipeline
registers with `--register`. A schema the registry lacks then ends the start with
`BrokerSchemaUnknownError` (broker-t528, broker-t531).

## Options and environment

| Option                   | Environment                                       | Default  | What                                                                                    |
| ------------------------ | ------------------------------------------------- | -------- | --------------------------------------------------------------------------------------- |
| `url`                    | `BROKER_SCHEMA_REGISTRY_URL`                      | required | the address of the API, without a query and without credentials                         |
| `client`                 | `BROKER_SCHEMA_REGISTRY_CLIENT`                   |          | the name of an attached HTTP client, instead of `url` and the credentials               |
| `user`                   | `BROKER_SCHEMA_REGISTRY_USER`                     |          | HTTP Basic user (a Confluent Cloud API key)                                             |
| `password`               | `BROKER_SCHEMA_REGISTRY_PASSWORD`                 |          | HTTP Basic password (the API secret); a secret                                          |
| `token`                  | `BROKER_SCHEMA_REGISTRY_TOKEN`                    |          | a bearer token; a secret; not together with `user`                                      |
| `timeoutMs`              | `BROKER_SCHEMA_REGISTRY_TIMEOUT_MS`               | `10000`  | how long one call may take                                                              |
| `shouldRegister`         | `BROKER_SCHEMA_REGISTRY_SHOULD_REGISTER`          | `true`   | registers at start; `false` only looks ids up                                           |
| `shouldValidate`         | `BROKER_SCHEMA_REGISTRY_SHOULD_VALIDATE`          | `false`  | checks received messages against the schema of their id, which must be of their subject |
| `shouldValidateOutgoing` | `BROKER_SCHEMA_REGISTRY_SHOULD_VALIDATE_OUTGOING` | `true`   | checks the payload of a declared event against its schema before it is sent             |
| `isRequired`             | `BROKER_SCHEMA_REGISTRY_IS_REQUIRED`              | `false`  | refuses a publish without a declared event and a received message without `schema-id`   |
| `format`                 | `BROKER_SCHEMA_REGISTRY_FORMAT`                   | `json`   | how payloads are written: `json`, `avro` or `protobuf`                                  |
| `compatibility`          | `BROKER_SCHEMA_REGISTRY_COMPATIBILITY`            |          | the mode set on every subject at start                                                  |
| `maxSchemas`             | `BROKER_SCHEMA_REGISTRY_MAX_SCHEMAS`              | `1000`   | the most schemas a consumer keeps by id                                                 |
| `insecure.reason`        | `BROKER_SCHEMA_REGISTRY_INSECURE_REASON`          |          | why a plain `http://` address off loopback is fine (the transport policy of the core)   |
| `subjectOf`              | code only                                         |          | the subject of a topic and data version                                                 |
| `formatOf`               | code only                                         |          | the format of one topic and data version; `undefined` leaves it to `format`             |
| `fieldNumberOf`          | code only                                         |          | the Protobuf number of a field by its path; `undefined` leaves it to its name           |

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

| Error                                     | Status | When                                                                                         |
| ----------------------------------------- | ------ | -------------------------------------------------------------------------------------------- |
| `BrokerSchemaRegistryUnavailableError`    | 503    | the registry cannot be reached, timed out or answered an error status                        |
| `BrokerSchemaRegistryAuthenticationError` | 500    | the registry refused the credentials or a grant (401, 403)                                   |
| `BrokerSchemaIncompatibleError`           | 409    | a schema breaks the compatibility of its subject                                             |
| `BrokerSchemaUnknownError`                | 422    | an id, or with `shouldRegister: false` a schema, the registry lacks                          |
| `BrokerSchemaForeignError`                | 422    | the id of a message names a schema of another subject                                        |
| `BrokerSchemaIdInvalidError`              | 422    | a message without a valid `schema-id`                                                        |
| `BrokerSchemaTypeUnsupportedError`        | 422    | the schema of an id cannot be used for the payload: another type, or one that cannot be read |
| `BrokerSchemaPayloadUnfitError`           | 422    | a payload has something its Avro or Protobuf schema has no place for (publish)               |
| `BrokerSchemaPayloadUnreadableError`      | 422    | bytes that cannot be read with the schema of their id (consume); `reason` says why           |
| `ValidationError` of `@leyyo/core`        | 422    | a payload does not fit the schema of its id, or of its event on publish                      |

Params: `connection` (the broker), `topic`, `subject` or `schemaId`, `op` (`register`, `lookup`,
`read`, `subjects`, `compatibility`, `config`, `ping`), and for the unavailable error `reason` (`error-status`,
`unexpected-answer`) with `status`. Developer errors: `leyyo.broker.schema.configured`,
`.not-configured`, `.attached`, `.no-address`, `.two-credentials`,
`.no-password`, `.no-type`, `.two-types`, `.undeclared-event`, `.refused-schema` (the registry's
422: it cannot read the schema or does not know its type), `.unmapped-field`, `.field-number`,
`.no-library`, `.id-unframed`, `.no-comparison`, `leyyo.broker.schema.build.no-registry`,
`leyyo.broker.schema.check.invalid-argument`, `leyyo.broker.schema.check.no-registry`.

## Edge cases

- **Messages of other producers.** A consumer reads the id of a JSON message from the `schema-id`
  header. A value in the wire format of the registry (the magic byte and the id) is read by its
  schema, on every driver that carries bytes, also without `shouldValidate`; without a schema
  registry attached such a value is `BrokerValueBinaryError`, to the dead letters.
- **Other consumers.** A consumer that is not Leyyo reads plain JSON and may ignore the header, or
  read the schema of its id from the registry itself. A Confluent deserializer expects the five
  bytes: see the wire format option below.
- **CloudEvents.** In binary mode the header goes next to the `ce_` headers; in structured mode
  the schema describes `data`, not the envelope.
- **Renamed DTOs.** Every class is written where it is used, so no name of a class is in the
  schema: a renamed DTO, nested or not, is the same schema, and a change inside a nested DTO is
  seen by a registry that compares definition by definition (Apicurio Registry 3.4.1 said
  `is_compatible: false` and refused it, broker-t555). The cost is a longer schema when a nested
  class is used in several places. The registry's own means do not do this: `normalize=true`
  leaves the names of definitions as they are (run on Apicurio 3.4.1: a renamed `$defs` entry got
  a new id), and a schema reference names its target by subject, which a rename changes too.
- **Schemas registered before 2026-12-23** had their nested classes as named definitions: the
  first start after the upgrade registers the written-out form as a new version of the subject
  (compatible, the same shape).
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
- A publish costs no call of the registry once the id of its event is kept, a received message
  none once its id was seen; `broker_schema_registry_cache_hits_total` counts both.

## The Confluent wire format on Kafka

By default the id is a header and the value plain JSON, on every driver. Confluent's serializers
and deserializers expect the id in front of the value instead: the magic byte `0`, the id as four
bytes (big-endian), then the payload. The Kafka driver writes and reads that form with one
option of its own:

```ts
BrokerKafka.create().configure({ brokers, shouldFrameSchemaId: true }).attach();
// or BROKER_KAFKA_SHOULD_FRAME_SCHEMA_ID=true
BrokerSchemaRegistry.create().configure(BROKER_SCHEMA_REGISTRY_CONFIG).attach();
```

- **Written:** a message with a `schema-id` header goes with the five bytes in front of its JSON
  text and without the header; a message without one (a topic with no declared event) goes as
  plain JSON (broker-t554, broker-t556).
- **Read:** a value that begins with the byte 0 gives its id back as the `schema-id` header and
  the rest as the JSON text, so `shouldValidate`, the handler and the dead letters work as with
  the header; a JSON text never begins with that byte, so plain messages are read as before. A
  message a Confluent serializer wrote has none of Leyyo's headers: its data version is 1.
- **Dead letters** keep the format: the id is put in front again when the message is written to
  `<topic>.dlq`.
- Every producer and consumer of the topic must read the format: a consumer without the option
  (or on another reader of plain JSON) sends such a value to the dead letters as no JSON.
- A CloudEvent in structured mode is refused (`leyyo.broker.kafka.framed-cloud-event`): its value
  is the envelope, which a Confluent deserializer would check against the schema of the payload.
  An id that is no integer of 1 to 2147483647 is `leyyo.broker.kafka.schema-id-unframed`.
- The subject of data version 1 is `<topic>-value`, the `TopicNameStrategy` of Confluent's
  serializers, so both sides find the same schema.
- It is for JSON and the Kafka driver only: the other drivers have no such convention, and their
  JSON values stay plain. Avro and Protobuf values always have the wire format, on every driver,
  whatever this option says (broker-t584, broker-t585).

A short Avro or Protobuf payload can look like JSON after its id (an Avro record of one integer 25 is
the byte of the text `2`). With this package attached only an object or a list is taken as JSON
there; anything else is read by the schema of its id (broker-t589).

Verified on Apache Kafka 4.1 with Confluent Schema Registry 8.4.1 and its own Java serializers and
deserializers, in both directions and for JSON Schema, Avro and Protobuf (broker-t588), and on
Apicurio Registry 3.4.1 with the documented bytes (broker-t556).

## Health and metrics

**Health.** `attach()` registers the check `broker-schema-registry-<broker>` (`healthChecks` of
`@leyyo/core`, shown on `/infra/ready` by `@leyyo/app-infra`). It asks the registry one cheap
question (`GET /schemas/types`) and is **not critical**: while the registry does not answer, the
check is `DOWN` and the service `DEGRADED`, which is still ready, so no pod leaves the traffic
for it (broker-t551, broker-t555).

| Detail       | Meaning                                                                         |
| ------------ | ------------------------------------------------------------------------------- |
| `registry`   | `up`, `unreachable`, or `refused` (it does not take the credentials)            |
| `declared`   | the declared events of the service                                              |
| `cached`     | those whose id is kept: published without a call of the registry                |
| `schemas`    | the schemas kept by id for received messages                                    |
| `canPublish` | `cached` is `declared`: every event of the service goes on without the registry |

With `canPublish: false` and the registry down, the events without an id fail their publish
until it is back, each with `BrokerSchemaRegistryUnavailableError` (503): "The schema registry of
broker main is unavailable (register)", with the topic and the subject in its params, so the
failing call itself says what is down (broker-t563). The check stays not critical then too: the
events with a kept id still go, and a pod taken out of the traffic would stop those as well.

**Metrics** (`metricFactory` of `@leyyo/core`; measured once a metrics package is plugged in).
The labels are the broker (`connection`), the call (`op`) and a kind; never a topic, a subject or
an id (broker-t552).

| Metric                                            | Labels                | Counts                                                                                                                     |
| ------------------------------------------------- | --------------------- | -------------------------------------------------------------------------------------------------------------------------- |
| `broker_schema_registry_registrations_total`      | `connection`          | schemas the registry took and answered the id of                                                                           |
| `broker_schema_registry_lookups_total`            | `connection`, `op`    | answered questions: `lookup` (the id of a schema), `read` (the schema of an id), `subjects` (the subjects of an id)        |
| `broker_schema_registry_cache_hits_total`         | `connection`, `cache` | messages served without a call: `id` (a publish), `schema` (a received message)                                            |
| `broker_schema_registry_failures_total`           | `connection`, `kind`  | `unavailable`, `authentication`, `incompatible`, `unknown`, `foreign`, `invalid-id`, `unsupported-type`, `invalid-payload` |
| `broker_schema_registry_request_duration_seconds` | `connection`, `op`    | a histogram of every call of the registry: `register`, `lookup`, `read`, `subjects`, `compatibility`, `config`, `ping`     |

The calls also show in the metrics of `@leyyo/http` (`http_client_requests_total`).

## What it does not do

- **The Confluent wire format for JSON on other drivers** than Kafka.
- **The reader's schema**: a payload is read with the schema it was written with, never resolved
  onto the consumer's (Avro's schema resolution); a missing field is up to the handler's `@Input`.
- **Avro logical types and enums, Protobuf enums and timestamps in the schemas it makes**: such
  fields are texts there.
- **Schema references** between subjects: a nested DTO is written into the schema of its event,
  not registered under a subject of its own (a reference is a name too, and a rename would change
  it). Apicurio Registry 3.4.1 takes references through its `ccompat` API (run by hand,
  2026-12-23: registered, read back with `references`, listed by `referencedby`, an unresolved
  one refused with 422).
- Schema evolution rules of the registry beyond the compatibility mode, and deleting subjects.

## Exports

- `BrokerSchemaRegistry`: the setup, `create(broker = 'main').configure(options | token)
.event(topic, type, { dataVersion })... .attach()`; `attach()` answers the check.
- `schemaRegistryChecks`: `find(broker = 'main')`, the check of a broker.
- `brokerSchemaCheckTask`: the task `broker.schema-check`; `brokerSchemaFilesTask`: the task
  `broker.schema-files`.
- `BROKER_SCHEMA_REGISTRY_CONFIG`, `BrokerSchemaRegistryConfig`, `SCHEMA_ID_HEADER`,
  `SchemaCompatibilityItems`, `SchemaFormatItems`, `SchemaBuildModeItems`, and the nine error
  classes.
- `schemaRegistryBuild`: the schemas for a build, see "Before a deploy".
- `@leyyo/broker-schema-registry/glue`: `GlueSchemaRegistry`, `GLUE_SCHEMA_REGISTRY_CONFIG`,
  `GlueSchemaRegistryConfig`, `GlueSchemaRegistryOptions`.
- `schemaRegistryMetrics`: the metrics above.

Types: `BrokerSchemaRegistryOptions`, `SchemaRegistryCheck` (`name`, `prepare(events)`,
`register(events)`, `compatibility(events)`, `schemas(events)`, `canCompare`, `health()`, `idOf(topic, dataVersion)`,
`subjectOf(topic, dataVersion)`, and `outgoing` / `incoming` of `BrokerPayloadCheck`),
`SchemaRegistryChecks`, `SchemaRegistryEvent`, `SchemaRegistryHealth`, `SchemaRegistryMetrics`,
`SchemaRegistryFailure`, `SchemaCompatibilityResult`, `SchemaCompatibility`,
`BrokerSchemaCheckTask`, `BrokerSchemaFilesTask`, `SchemaRegistryCheckOptions`, `SchemaRegistryCheckConfig`, `SchemaFormat`,
`SchemaId`, `EventSchema`, `SchemaRegistryBuild`, `SchemaBuildOptions`, `SchemaBuildResult`,
`SchemaBuildEvent`, `SchemaBuildMode`.

Without `BrokerHost` (no lifecycle), call `await check.prepare(producers.events())` yourself to
register at start; otherwise each event is registered by its first publish.

## Testing

The unit tests run on a fake of the REST API behind `MemoryHttpClientProvider` of `@leyyo/http`
(broker-t523 to broker-t529, broker-t549 to broker-t553). The tests of a real registry
(broker-t530, broker-t531, broker-t555, broker-t580 for Avro and Protobuf) run when `BROKER_SCHEMA_REGISTRY_URL` is set: the
containers `ly-schema-registry` (Apicurio Registry 3.4.1, `http://127.0.0.1:38089/apis/ccompat/v7`)
and `ly-confluent-registry` (Confluent Schema Registry 8.4.1 with HTTP Basic,
`http://127.0.0.1:38098`, `BROKER_SCHEMA_REGISTRY_USER` and `_PASSWORD`) of leyyo/docker-compose
(`test-containers/README.md` gives their values), both last run on 2026-12-24. The wire format tests (broker-t556, broker-t585) need `BROKER_KAFKA_BROKERS` too (`ly-kafka-test`,
Apache Kafka 4.1), and use the Kafka driver of this repository. Each run uses subjects, topics
and groups of its own and deletes them.
The test with Confluent's own serializers (broker-t588) runs the command line tools of the registry's
image, so it also needs `BROKER_SCHEMA_REGISTRY_CONTAINER=ly-confluent-registry` and Docker. Both
registries call a schema of an unknown subject compatible; the fake answers 404 there, as an older
description of the API says, and the package trusts neither: it asks for the versions. Confluent's
gives a stored schema back in its normalized order of keys, Apicurio as it was sent.
