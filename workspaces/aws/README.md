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
AwsSnsBroker.create('main').attach(); // region and credentials from the SDK's own chain
AwsSnsBroker.create('events').aws({ region: 'eu-central-1', concurrency: 10 }).attach();
AwsSnsBroker.create('local').aws({ endpoint: 'http://localhost:4566' }).attach(); // LocalStack
```

- A topic is an SNS topic; a consumer group is an SQS queue subscribed to the topics of the
  group. Every group gets every message; the instances of a group share them.
- Topics and queues are FIFO by default: a message's key is its message group (the topic without
  a key), so messages of one key keep their order, as with Kafka. `fifo: false` gives standard
  topics and queues: more throughput, no order.
- SNS names cannot have dots: the names use `_` for them and FIFO ones end with `.fifo`
  (`orders.order-created` → `orders_order-created.fifo`, `AwsSnsBroker.topicNameOf`,
  `AwsSnsBroker.queueNameOf`). A queue name longer than 80 characters ends with a hash.
- A broadcast group (`isBroadcast`) gets a queue that is removed when it stops. A queue of an
  instance that died stays; remove it by hand or with a lifecycle rule.
- `<topic>.dlq` has a queue of its own, so dead letters are kept (14 days, the most SQS allows).
- A queue gets the messages published after it subscribed: `fromBeginning` has nothing to replay.
- `concurrency` (1 to 10, 1 by default) is how many messages a consumer receives at once; they are
  handled in order. `visibilitySeconds` (60 by default) is how long a received message is hidden
  from the other instances; a longer handler keeps it hidden.
- SNS has no message key and takes at most ten attributes: the headers, with the key as
  `message-key`, travel as one attribute in JSON. The SNS message id is `messaging.messageId`.
- The policy of a queue lets every SNS topic of the account write to it, so a group may add topics.
