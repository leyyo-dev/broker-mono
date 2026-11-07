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

 ░██████  ░█████████░██    ░██░██░████░███████
      ░██      ░███ ░██    ░██░███   ░██    ░██
 ░███████    ░███   ░██    ░██░██    ░█████████
░██   ░██  ░███     ░██   ░███░██    ░██
 ░█████░██░█████████ ░█████░██░██     ░███████
```
<!-- banner:end -->
<!-- prettier-ignore-end -->

🟩 leyyo
🟩 broker
🟩 azure
🟩 service-bus

🟦 typescript

🟥 x-be-component
🟥 x-mr-child

# @leyyo/broker-azure

The Azure driver of the Leyyo broker: Service Bus topics and subscriptions, through
`@azure/service-bus`. It is the only package that installs the library and re-exports it as
`serviceBus`.

```bash
npm install @leyyo/core @leyyo/broker @leyyo/broker-azure
```

```ts
AzureServiceBusBroker.create('main').attach(); // AZURE_SERVICEBUS_CONNECTION_STRING=Endpoint=sb://...
AzureServiceBusBroker.create('events')
  .azure({ namespace: 'acme.servicebus.windows.net', credential, concurrency: 4 })
  .attach();
```

- `AZURE_SERVICEBUS_CONNECTION_STRING` (`AzureServiceBusConfig`) is read when the broker connects,
  unless `.azure(...)` gives a connection string or a namespace with a credential (e.g. a
  `DefaultAzureCredential` of `@azure/identity`, which the application installs).
- A topic is a Service Bus topic of the same name; a consumer group is a subscription of each of its
  topics, named after the group (`AzureServiceBusBroker.subscriptionOf`; within 50 characters, a
  longer one ends with a hash). Every group gets every message; the instances of a group share them.
- Subscriptions use sessions by default: a message's key is its session (the topic without a key),
  so messages of one key keep their order, as with Kafka. `sessions: false` gives more throughput,
  no order. A failed message is given back, and the messages after it come again after it.
- A broadcast group (`isBroadcast`) gets subscriptions that are removed when it stops, or five
  minutes after its instance is gone.
- `<topic>.dlq` has a `dead-letters` subscription, so dead letters are kept until they are read
  (the namespace's own message lifetime).
- A subscription gets the messages published after it was created: `fromBeginning` has nothing to
  replay.
- `concurrency` (1 by default) is how many sessions a consumer works on at once. Message locks are
  renewed while a handler runs.
- The headers travel as application properties, the key as `message-key`; every message gets a
  `messageId`, which is `messaging.messageId`.
- The emulator answers management calls on another port: give it as `adminConnectionString`.
