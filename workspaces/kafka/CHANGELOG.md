# Changelog

## 2.0.57 (2026-12-28)

raise the floors of the leyyo ranges to the versions the code needs

## 2.0.56 (2026-12-28)

Kafka lists its dead letters with a reader of its own that commits nothing (broker-655)

## 2.0.55 (2026-12-28)

one dead letter is listed, replayed or discarded by its id, on a driver whose broker shows a message without taking it (broker-642, broker-643)

## 2.0.54 (2026-12-28)

a failed open is an error of the broker with every driver, the library's error its cause (broker-644)

## 2.0.53 (2026-12-28)

leyyo build and leyyo extract in place of the build chain and leyyo gen (cli-1087); names of the core (common-2286)

## 2.0.52 (2026-12-28)

the leyyo files stand in src/leyyo/ and names are FQN.of (fil.2); the system files are the ones every repository shares (tol.3.1); every lint rule of leyyo is on

## 2.0.51 (2026-12-25)

broker: a lost or late message is never acknowledged, retries and schema lookups keep their order; outgoing calls end with the message's time

## 2.0.50 (2026-12-24)

kafka: a framed Avro or Protobuf payload that looks like JSON is read by the schema of its id; run against Confluent's own registry and serializers (broker-11)

## 2.0.49 (2026-12-24)

floors raised

## 2.0.48 (2026-12-24)

schema registry: Avro and Protobuf payloads, AWS Glue, schemaRegistryBuild; brokers carry bytes (broker-t572 to broker-t585)

## 2.0.47 (2026-12-24)

READMEs: the lists of environment keys, errors, codes and literals written by leyyo-build lists (broker-11)

## 2.0.46 (2026-12-23)

tests: the suite passes against the built packages (test:dist); internals read from the source only

## 2.0.45 (2026-12-23)

decided items: a clustered broker without Redis is not ready, Sentinel refused; number fields of a secret as text, read limits of the cloud stores; schema registry second round (mqtt-324, app-275, broker-11)

## 2.0.44 (2026-12-23)

broker: the host uses the core's attach watch and awaits a leftover source; tests take RabbitMQ's management address from a key and guard a group delete (record-39, broker-543)

## 2.0.43 (2026-12-23)

tests: real-run records in the remaining suites, a describe per server, targets that name the sandbox (site-33)

## 2.0.42 (2026-12-16)

Errors about a connection carry connection, driver and op (dsr.10.4)

## 2.0.41 (2026-12-16)

CloudEvents 1.0: binary and structured mode, read in both (broker-10)

## 2.0.40 (2026-12-16)

kafka: the poll-interval limit speaks of the revoke that waits, not of polling (broker-352)

## 2.0.39 (2026-12-14)

Mark the Node.js-only packages: the node-only keyword and the runtime line of the README (key.1.8)

## 2.0.38 (2026-12-11)

broker: unique suite prefixes, abort of a shared first open

## 2.0.37 (2026-12-07)

Kafka: a reader gated on the start begins a new group at the ends taken when it subscribed

## 2.0.36 (2026-12-07)

Bound messaging disconnect, gate readers on a successful start, recover a failed Kafka poller

- the host closes in phases within its budget; a subscription stop that hangs no longer holds the shutdown
- listeners take messages only after the whole start succeeded (activationOutcome); a failed start never handled one
- a Kafka consumer whose poller fails after activation is replaced
- core floor ^2.0.168

## 2.0.35 (2026-12-03)

kafka, aws: raise the broker floor to 2.0.65
