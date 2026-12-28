# Changelog

## 0.1.17 (2026-12-28)

one dead letter is listed, replayed or discarded by its id, on a driver whose broker shows a message without taking it (broker-642, broker-643)

## 0.1.16 (2026-12-28)

a failed open is an error of the broker with every driver, the library's error its cause (broker-644)

## 0.1.15 (2026-12-28)

leyyo build and leyyo extract in place of the build chain and leyyo gen (cli-1087); names of the core (common-2286)

## 0.1.14 (2026-12-28)

the leyyo files stand in src/leyyo/ and names are FQN.of (fil.2); the system files are the ones every repository shares (tol.3.1); every lint rule of leyyo is on

## 0.1.13 (2026-12-26)

schema-registry: messages wait while the registry is down (broker-t638, broker-t639)

## 0.1.12 (2026-12-25)

broker: a connection another area builds for itself is not built again by the pool when that build failed

## 0.1.11 (2026-12-25)

broker: a lost or late message is never acknowledged, retries and schema lookups keep their order; outgoing calls end with the message's time

## 0.1.10 (2026-12-24)

broker: the error texts read well once the hidden topic, broker, channel, group and subject are dropped (broker-t591)

## 0.1.8 (2026-12-24)

kafka: a framed Avro or Protobuf payload that looks like JSON is read by the schema of its id; run against Confluent's own registry and serializers (broker-11)

## 0.1.7 (2026-12-24)

schema registry: the task broker.schema-files writes the event schemas to files (broker-11)

## 0.1.6 (2026-12-24)

floors raised

## 0.1.5 (2026-12-24)

schema registry: Avro and Protobuf payloads, AWS Glue, schemaRegistryBuild; brokers carry bytes (broker-t572 to broker-t585)

## 0.1.4 (2026-12-23)

the schema registry checks a @Publish payload once; a publish with the registry down names it (broker-11)

## 0.1.3 (2026-12-23)

decided items: a clustered broker without Redis is not ready, Sentinel refused; number fields of a secret as text, read limits of the cloud stores; schema registry second round (mqtt-324, app-275, broker-11)

## 0.1.2 (2026-12-23)

tests: real-run records in the remaining suites, a describe per server, targets that name the sandbox (site-33)

## 0.1.1 (2026-12-23)

broker: ranges raised

## 0.1.0 (2026-12-23)

broker: payload checks; new @leyyo/broker-schema-registry checks payloads against a Confluent-compatible schema registry (broker-11)
