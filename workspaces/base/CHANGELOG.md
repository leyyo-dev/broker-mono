# Changelog

## 2.0.118 (2026-12-30)

test: the hub tests run against MemoryHub of @leyyo/common-testing

## 2.0.117 (2026-12-28)

Kafka lists its dead letters with a reader of its own that commits nothing (broker-655)

## 2.0.116 (2026-12-28)

one dead letter is listed, replayed or discarded by its id, on a driver whose broker shows a message without taking it (broker-642, broker-643)

## 2.0.115 (2026-12-28)

a failed open is an error of the broker with every driver, the library's error its cause (broker-644)

## 2.0.114 (2026-12-28)

texts of CloudEventsMode

## 2.0.113 (2026-12-28)

leyyo build and leyyo extract in place of the build chain and leyyo gen (cli-1087); names of the core (common-2286)

## 2.0.112 (2026-12-28)

the leyyo files stand in src/leyyo/ and names are FQN.of (fil.2); the system files are the ones every repository shares (tol.3.1); every lint rule of leyyo is on

## 2.0.111 (2026-12-26)

schema-registry: messages wait while the registry is down (broker-t638, broker-t639)

## 2.0.110 (2026-12-26)

NATS keeps a put command of Leyyo as long as the application's topics (broker-t223)

## 2.0.109 (2026-12-26)

BrokerMemory outside development and test needs a stated reason: BROKER_MEMORY_REASON (broker-637); the lock file takes third-party packages from npmjs.org

## 2.0.108 (2026-12-26)

docs: the calls of an isolated handler are cut by its timeout, never by a stop

## 2.0.107 (2026-12-25)

an isolated handler is told of a stop and may end its work; only its timeout ends it (core ^2.0.299)

## 2.0.106 (2026-12-25)

brokerEvent.finishInTransaction: the event of a message is finished in the transaction of its handler

## 2.0.105 (2026-12-25)

docs: the variable is HUB_MESSAGING_COMMANDS

## 2.0.104 (2026-12-25)

broker: a connection another area builds for itself is not built again by the pool when that build failed

## 2.0.103 (2026-12-25)

broker: a lost or late message is never acknowledged, retries and schema lookups keep their order; outgoing calls end with the message's time

## 2.0.102 (2026-12-24)

broker: a copy of a finished event is acknowledged, one still being handled waits or is given back (broker-t594..t596)

## 2.0.101 (2026-12-24)

broker: the error texts read well once the hidden topic, broker, channel, group and subject are dropped (broker-t591)

## 2.0.99 (2026-12-24)

schema registry: Avro and Protobuf payloads, AWS Glue, schemaRegistryBuild; brokers carry bytes (broker-t572 to broker-t585)

## 2.0.98 (2026-12-24)

a declared writer is kept apart from the bounded writer cache, so a hook attached later always learns it; the late hook runs in the driver suite

## 2.0.97 (2026-12-24)

READMEs: the lists of environment keys, errors, codes and literals written by leyyo-build lists (broker-11)

## 2.0.96 (2026-12-23)

the schema registry checks a @Publish payload once; a publish with the registry down names it (broker-11)

## 2.0.95 (2026-12-23)

tests: the suite passes against the built packages (test:dist); internals read from the source only

## 2.0.94 (2026-12-23)

a hook attached late reads the endpoints again from the pool; a reopened connection gives its declared writers again (prd.11)

## 2.0.93 (2026-12-23)

broker: the host uses the core's attach watch and awaits a leftover source; tests take RabbitMQ's management address from a key and guard a group delete (record-39, broker-543)

## 2.0.92 (2026-12-23)

broker: a broker attached after the host's bootstrap is opened, checked and closed by the host, with its listeners and producers (record-39)

## 2.0.91 (2026-12-23)

broker: payload checks; new @leyyo/broker-schema-registry checks payloads against a Confluent-compatible schema registry (broker-11)

## 2.0.90 (2026-12-23)

broker: broker-records keeps the inbox of a consumer in a record store; ledgerSuite pins the ledger contract (broker-503)

## 2.0.89 (2026-12-23)

broker: a service attaches its own event ledger as the inbox of a consumer (brokerEventLedgers); the inbox is tested and documented (broker-433)

## 2.0.88 (2026-12-23)

broker: a message past its deadline is acknowledged and counted as expired, never dead-lettered; a late dead letter is dropped at replay (server-441)

## 2.0.87 (2026-12-19)

broker: a deadline per message, a late message goes to the dead letters untried; replay leaves late letters (server-441)

## 2.0.86 (2026-12-18)

Move the pool onto core's dataSourcePools (common-1980)

## 2.0.85 (2026-12-17)

Listen part of the contract suite (test-153)

## 2.0.84 (2026-12-17)

Lazy part of the data-source contract suite (test-153)

## 2.0.83 (2026-12-16)

Allow trailing topic versions and add the relay bench

## 2.0.82 (2026-12-16)

Errors about a connection carry connection, driver and op (dsr.10.4)

## 2.0.81 (2026-12-16)

CloudEvents HTTP binding for event triggers: cloudEventsHttp.deliver to the pushed listeners (server-36)

## 2.0.80 (2026-12-16)

CloudEvents 1.0: binary and structured mode, read in both (broker-10)

## 2.0.79 (2026-12-16)

Host starts its connections with connections.startAll (llm-12)

## 2.0.78 (2026-12-16)

Consumer lag on RabbitMQ, NATS, SQS and Service Bus (broker-298)

## 2.0.77 (2026-12-16)

Test the relay's order, trace and refused calls in a worker (broker-356)

## 2.0.76 (2026-12-16)

README: what happens before the start (broker-431)

## 2.0.75 (2026-12-15)

The lines written after a handler carry the trace of the message (broker-347)

## 2.0.74 (2026-12-14)

Release an event claim only while it is still ours: claim tokens and deleteIfEqual (cache-195)

## 2.0.73 (2026-12-14)

Prove end to end what only unit tests covered (common-1392)

## 2.0.72 (2026-12-14)

Keep the replay wait started by onAssigned (broker-6); correct the invalid data-version hint and README (broker-305)

## 2.0.71 (2026-12-11)

broker: unique suite prefixes, abort of a shared first open

## 2.0.70 (2026-12-10)

broker: close aborts with BrokerUnavailableError, nats too

## 2.0.69 (2026-12-10)

Broker: release sockets of stalled drivers; a plain close waits for consumers, a budget bounds it

## 2.0.68 (2026-12-07)

Point the broker README to the outbox for a publish that follows a database write

## 2.0.67 (2026-12-07)

Bound messaging disconnect, gate readers on a successful start, recover a failed Kafka poller

- the host closes in phases within its budget; a subscription stop that hangs no longer holds the shutdown
- listeners take messages only after the whole start succeeded (activationOutcome); a failed start never handled one
- a Kafka consumer whose poller fails after activation is replaced
- core floor ^2.0.168

## 2.0.66 (2026-12-04)

A first read of 0 writes the broker_consumer_lag_messages sample
