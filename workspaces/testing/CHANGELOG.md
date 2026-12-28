# Changelog

## 2.0.23 (2026-12-28)

Kafka lists its dead letters with a reader of its own that commits nothing (broker-655)

## 2.0.22 (2026-12-28)

one dead letter is listed, replayed or discarded by its id, on a driver whose broker shows a message without taking it (broker-642, broker-643)

## 2.0.21 (2026-12-28)

a failed open is an error of the broker with every driver, the library's error its cause (broker-644)

## 2.0.20 (2026-12-28)

leyyo build and leyyo extract in place of the build chain and leyyo gen (cli-1087); names of the core (common-2286)

## 2.0.19 (2026-12-28)

the leyyo files stand in src/leyyo/ and names are FQN.of (fil.2); the system files are the ones every repository shares (tol.3.1); every lint rule of leyyo is on

## 2.0.18 (2026-12-24)

broker: a copy of a finished event is acknowledged, one still being handled waits or is given back (broker-t594..t596)

## 2.0.17 (2026-12-24)

floors raised

## 2.0.16 (2026-12-24)

schema registry: Avro and Protobuf payloads, AWS Glue, schemaRegistryBuild; brokers carry bytes (broker-t572 to broker-t585)

## 2.0.15 (2026-12-24)

a declared writer is kept apart from the bounded writer cache, so a hook attached later always learns it; the late hook runs in the driver suite

## 2.0.14 (2026-12-23)

broker: broker-records keeps the inbox of a consumer in a record store; ledgerSuite pins the ledger contract (broker-503)

## 2.0.13 (2026-12-23)

broker: a message past its deadline is acknowledged and counted as expired, never dead-lettered; a late dead letter is dropped at replay (server-441)

## 2.0.12 (2026-12-19)

broker: a deadline per message, a late message goes to the dead letters untried; replay leaves late letters (server-441)

## 2.0.11 (2026-12-16)

Consumer lag on RabbitMQ, NATS, SQS and Service Bus (broker-298)

## 2.0.10 (2026-12-14)

Mark the Node.js-only packages: the node-only keyword and the runtime line of the README (key.1.8)

## 2.0.9 (2026-12-11)

broker: unique suite prefixes, abort of a shared first open

## 2.0.8 (2026-12-07)

Bound messaging disconnect, gate readers on a successful start, recover a failed Kafka poller

- the host closes in phases within its budget; a subscription stop that hangs no longer holds the shutdown
- listeners take messages only after the whole start succeeded (activationOutcome); a failed start never handled one
- a Kafka consumer whose poller fails after activation is replaced
- core floor ^2.0.168
