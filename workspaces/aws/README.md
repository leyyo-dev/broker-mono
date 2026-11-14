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

 ░██████ ░██    ░██    ░██ ░███████
      ░██░██    ░██    ░██░██
 ░███████ ░██  ░████  ░██  ░███████
░██   ░██  ░██░██ ░██░██         ░██
 ░█████░██  ░███   ░███    ░███████
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

🟩 leyyo
🟩 broker
🟩 aws
🟩 sns
🟩 sqs

🟦 typescript

🟥 x-be-component
🟥 x-mr-child

# @leyyo/broker-aws

The AWS driver of the Leyyo broker: SNS topics and SQS queues, through the AWS SDK v3. It is the
package that installs `@aws-sdk/client-sns` and `@aws-sdk/client-sqs` for the broker and re-exports
them as `sns` and `sqs`. Job queues on SQS alone live in leyyo/queue-mono (`@leyyo/queue-aws`).

```bash
npm install @leyyo/core @leyyo/broker @leyyo/broker-aws
```

```ts
BrokerAws.configure(BROKER_AWS_CONFIG); // BROKER_AWS_*, or AWS_REGION
BrokerAws.named('events').configure({ region: 'eu-central-1', concurrency: 10 });
BrokerAws.create('local')
  .configure({ endpoint: 'http://localhost:4566' }) // LocalStack
  .native({ sns: { credentials }, sqs: { credentials } })
  .attach();
```

- `BROKER_AWS_*` (`BrokerAwsConfig`) is read at bootstrap when the broker is configured with it;
  `AWS_REGION` and `AWS_ENDPOINT_URL` are its aliases. Credentials come from the SDK's own chain
  or from `.native(...)`.

- A topic is an SNS topic; a consumer group is an SQS queue subscribed to the topics of the
  group. Every group gets every message; the instances of a group share them.
- Topics and queues are FIFO by default: a message's key is its message group (the topic without
  a key), so messages of one key keep their order, as with Kafka. `fifo: false` gives standard
  topics and queues: more throughput, no order.
- SNS names cannot have dots: the names use `_` for them and FIFO ones end with `.fifo`
  (`orders.order-created` → `orders_order-created.fifo`, `BrokerAws.topicNameOf`,
  `BrokerAws.queueNameOf`). A queue name longer than 80 characters ends with a hash.
- A broadcast group (`isBroadcast`) gets a queue that is removed when it stops. A queue of an
  instance that died stays; remove it by hand or with a lifecycle rule.
- `<topic>.dlq` has a queue of its own, so dead letters are kept (14 days, the most SQS allows).
- A queue gets the messages published after it subscribed: `fromBeginning` has nothing to replay.
- `concurrency` (1 to 10, 1 by default) is how many messages a consumer receives at once; they are
  handled in order. `visibilitySeconds` (60 by default) is how long a received message is hidden
  from the other instances; a longer handler keeps it hidden.
- SNS has no message key and takes at most ten attributes: the headers, with the key as
  `message-key`, travel as one attribute in JSON. The SNS message id is `messaging.messageId`.
- The policy of a queue lets only the SNS topics of its group write to it (`ArnEquals` on
  `aws:SourceArn`). A group that adds topics adds them to the policy when it subscribes; the topics
  it named before stay, since another instance of the group may still read them.

<!-- lists:start -->

## Environment variables

| Key                             | Type                 | Default    | Secret | Aliases            |
| ------------------------------- | -------------------- | ---------- | ------ | ------------------ |
| `BROKER_AWS_REGION`             | text \| undefined    | (optional) |        | `AWS_REGION`       |
| `BROKER_AWS_ENDPOINT`           | text \| undefined    | (optional) |        | `AWS_ENDPOINT_URL` |
| `BROKER_AWS_CONCURRENCY`        | integer \| undefined | (optional) |        |                    |
| `BROKER_AWS_VISIBILITY_SECONDS` | integer \| undefined | (optional) |        |                    |
| `BROKER_AWS_FIFO`               | boolean \| undefined | (optional) |        |                    |
| `BROKER_AWS_RETRIES`            | integer \| undefined | (optional) |        |                    |
| `BROKER_AWS_RETRY_DELAY_MS`     | integer \| undefined | (optional) |        |                    |
| `BROKER_AWS_RETRY_MAX_DELAY_MS` | integer \| undefined | (optional) |        |                    |

Read only when an instance is configured with the config of the driver (on demand); an instance named other than `main` reads the same keys with its name after the prefix.

## Errors

The package defines no error classes.

## Developer error codes

The codes of the `DeveloperError`s the package throws: a mistake in the code or its setup, never a runtime failure.

| Code                    | Message                                            |
| ----------------------- | -------------------------------------------------- |
| `leyyo.broker.not-open` | The AWS clients exist once the broker is connected |

## Literals

The package defines no literals.

<!-- lists:end -->
