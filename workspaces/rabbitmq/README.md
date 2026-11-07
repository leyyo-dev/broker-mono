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

                 ░██       ░██       ░██   ░██
                 ░██       ░██             ░██
░██░████░██████  ░████████ ░████████ ░██░████████░█████████████  ░████████
░███         ░██ ░██    ░██░██    ░██░██   ░██   ░██   ░██   ░██░██    ░██
░██     ░███████ ░██    ░██░██    ░██░██   ░██   ░██   ░██   ░██░██    ░██
░██    ░██   ░██ ░███   ░██░███   ░██░██   ░██   ░██   ░██   ░██░██   ░███
░██     ░█████░██░██░█████ ░██░█████ ░██    ░████░██   ░██   ░██ ░█████░██
                                                                       ░██
                                                                       ░██
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

🟩 leyyo
🟩 broker
🟩 rabbitmq
🟩 amqp

🟦 typescript

🟥 x-be-component
🟥 x-mr-child

# @leyyo/broker-rabbitmq

The RabbitMQ driver of the Leyyo broker, through `rabbitmq-client`, which reconnects on its own and
declares its queues again after a reconnect. It is the only package that installs the client.

```bash
npm install @leyyo/core @leyyo/broker @leyyo/broker-rabbitmq
```

```ts
RabbitMqBroker.create('main').attach(); // RABBITMQ_URL=amqp://user:password@host:5672
RabbitMqBroker.create('jobs').rabbitmq({ url, concurrency: 10 }).attach();
```

- `RABBITMQ_URL` (`RabbitMqConfig`) is read when the broker connects, unless `.rabbitmq({ url })`
  gives it.
- A topic is a durable fanout exchange; a consumer group is a quorum queue bound to the exchanges
  of its topics. Every group gets every message; the instances of a group share them.
- A broadcast group (`isBroadcast`) gets an exclusive queue that goes with its connection.
- `<topic>.dlq` has a queue of its own, so dead letters stay until they are read.
- A queue gets the messages published after it was bound: a message sent before any group
  subscribed is dropped, and `fromBeginning` has nothing to replay.
- `concurrency` (1 by default) is how many messages a consumer handles at once; 1 keeps the order
  of a queue, more may handle messages of one key out of order.
- Messages are sent with publisher confirms and kept on disk. RabbitMQ has no message key; the key
  travels in the `message-key` header. Every message gets a `messageId` (`messaging.messageId`).
