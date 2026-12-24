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
🟩 experimental

🟦 typescript

🟥 x-be-component
🟥 x-mr-child

Stability: experimental, no stability promise yet.

# @leyyo/broker-aws

The AWS driver of the Leyyo broker: SNS topics and SQS queues, through the AWS SDK v3. It is the
package that installs `@aws-sdk/client-sns` and `@aws-sdk/client-sqs` for the broker and re-exports
them as `sns` and `sqs` from its `/sdk` entry. Job queues on SQS alone live in leyyo/queue-mono (`@leyyo/queue-aws`).

```bash
npm install @leyyo/core @leyyo/broker @leyyo/broker-aws
```

The SDK comes from the `/sdk` entry, never from the main entry: importing the driver loads no
SDK, and the driver loads it when the broker opens (broker-t325).

```ts
import { sns, sqs } from '@leyyo/broker-aws/sdk';
```

A project that imported `sns` and `sqs` from `@leyyo/broker-aws` imports them from
`@leyyo/broker-aws/sdk` instead; the main entry no longer exports them.

```ts
BrokerAws.configure(BROKER_AWS_CONFIG); // BROKER_AWS_*, or AWS_REGION
BrokerAws.named('events').configure({ region: 'eu-central-1', concurrency: 10 });
BrokerAws.create('local')
  .configure({ endpoint: 'http://localhost:4566', accessKeyId: 'test', secretAccessKey: 'test' }) // LocalStack
  .attach();
```

- `BROKER_AWS_*` (`BrokerAwsConfig`) is read at bootstrap when the broker is configured with it;
  `AWS_REGION` and `AWS_ENDPOINT_URL` are its aliases. The credentials are those of
  `@leyyo/cloud-aws`: `_ACCESS_KEY_ID`, `_SECRET_ACCESS_KEY` and `_SESSION_TOKEN`, a `_PROFILE`, a
  `_ROLE_ARN` (with `_ROLE_SESSION_NAME`, `_EXTERNAL_ID`) or a `_WEB_IDENTITY_TOKEN_FILE`, one
  provider for both clients; without them the SDK's own chain, or a provider of
  `.native({ sns: { credentials }, sqs: { credentials } })`.
- The broker opens at bootstrap when a listener uses it or it is eager (`eager: true`,
  `BROKER_AWS_EAGER`, or `BROKER_EAGER` for every broker), else on its first publish; the SDK is
  loaded and the connection made then. `listeners: false` (`BROKER_AWS_LISTENERS=off`, or
  `BROKER_LISTENERS=off`) holds its listeners back until `listeners.start(...)` of `@leyyo/broker`.

- A topic is an SNS topic; a consumer group is an SQS queue subscribed to the topics of the
  group. Every group gets every message; the instances of a group share them.
- Topics and queues are FIFO by default: a message's key is its message group (the topic without
  a key), so messages of one key keep their order, as with Kafka. `fifo: false` gives standard
  topics and queues: more throughput, no order. A message that fails back holds back the later
  messages of its group in the same batch: they are shown again unhandled and come after it.
- SNS names cannot have dots: the names use `_` for them and FIFO ones end with `.fifo`
  (`orders.order-created` → `orders_order-created.fifo`, `BrokerAws.topicNameOf`,
  `BrokerAws.queueNameOf`). A queue name longer than 80 characters ends with a hash.
- A broadcast group (`isBroadcast`, also the answers of the hook transport) gets a queue of its
  own, `<service>_<purpose>_<instance>` with the pod's `HOSTNAME`, removed with its subscriptions
  when it stops. See "Broadcast queues of gone instances" for the pods that die without stopping.
- `<topic>.dlq` has a queue of its own, so dead letters are kept (14 days, the most SQS allows).
- A failed receive is logged and reported to the connection, like the other drivers: a
  `BrokerUnavailableError` marks the broker down until a probe opens it again, a throttled or
  timed-out receive does not. The loop tries again after a growing wait (1 s doubled up to 30 s);
  the first receive that works reports the broker up again.
- A queue gets the messages published after it subscribed: `fromBeginning` has nothing to replay.
- `concurrency` (1 to 10, 1 by default) is how many messages a consumer receives at once; they are
  handled in order. `visibilitySeconds` (60 by default) is how long a received message is hidden
  from the other instances; every message of a batch is kept hidden from its receipt until it is
  settled, so a longer handler, or a long wait for its turn, keeps it hidden. It is extended every
  third of `visibilitySeconds`; when no extension worked for two thirds of it, the message would
  show up for another instance before the next one, so the handler's signal is aborted and the
  message is not tried again here (it is handled once, by the other instance; broker-t61, broker-t108).
- A consumer that stops ends its batch at the next message: the messages not begun yet are given
  back at once (shown again), so the stop never waits for them and another instance takes them (broker-t286).
- A message that is not the SNS envelope the broker publishes (not JSON, no `TopicArn` or
  `Message`, a broken `headers` attribute: a raw delivery or a body someone else wrote) goes to
  `<topic>.dlq` at once, with its body as it came and `dlq-error` set to the FQN of
  `BrokerEnvelopeInvalidError` (`leyyo.broker.aws.BrokerEnvelopeInvalidError`), and
  is deleted; trying it again would never help (broker-t41, broker-t42). Its topic is the one of its `TopicArn`, else the
  group's first. On a `.dlq` topic it is dropped, like a dead letter the base cannot handle. The
  queues have no `RedrivePolicy`: the retries run in the process, and the dead letters go to the
  `.dlq` topic, not to an SQS queue of the group.
- SNS has no message key and takes at most ten attributes: the headers, with the key as
  `message-key`, travel as one attribute in JSON. The SNS message id is `messaging.messageId`.
- The policy of a queue lets only the SNS topics of its group write to it (`ArnEquals` on
  `aws:SourceArn`). A group that adds topics adds them to the policy when it subscribes; the topics
  it named before stay, since another instance of the group may still read them.

## Broadcast queues of gone instances

SQS has no idle deletion (Azure has `autoDeleteOnIdle`, GCP `expirationPolicy`, NATS
`inactive_threshold`, RabbitMQ exclusive queues), and every pod has a new `HOSTNAME`: the queue
of a pod killed without a graceful stop (OOM, `SIGKILL`, a lost node) would get every broadcast
message for ever, and its subscription would hold one of the 100 a FIFO topic takes. So:

- Every broadcast queue is tagged `leyyo:broadcast=true`, `leyyo:group=<service>.<purpose>`,
  `leyyo:instance=<instance>` and `leyyo:seen=<epoch ms>`. The running pod renews `leyyo:seen`
  every `broadcastHeartbeatMs` (5 minutes).
- Every pod runs a reaper within a minute of its first broadcast queue, then every
  `broadcastReapIntervalMs` (30 minutes, give or take a quarter, so the pods spread out). It lists
  the queues of its services (`<service>_` prefixes), reads their tags, and removes those tagged as
  broadcast queues of another instance and not seen for `broadcastStaleMs` (1 hour): the queue,
  then its subscriptions (the topics named in its policy). It reads the tags again right before the
  deletion, in case the pod came back. Each removal is logged at `info` with the queue name.
- One run looks at `broadcastReapMax` (100) queues at most; the next run goes on from there.
- The heartbeat and the reaper run on `backgroundWork` of `@leyyo/core`: they never keep the
  process alive, and on an edge isolate they run only when its due work runs
  (`backgroundWork.runDue`, at a call or a tick of `scheduledRounds`; broker-t401, broker-t369). They stop with the broker
  and are not deferred work: the stop of the application does not wait for them (`close` aborts a
  reaper run on its way, and a liveness mark left unfinished matters to nobody).
- Queues without the tags are never touched: shared groups, dead letter queues, and broadcast
  queues of versions before the tags (remove those by hand once; broker-t47).
- A broadcast queue keeps a message `broadcastRetentionSeconds` (1 hour) instead of 14 days: a
  broadcast message is worth nothing to a pod that is gone, and a running pod reads it at once.
- A queue that exists with other attributes (a pod that comes back under the same name after an
  upgrade, another `visibilitySeconds`) is taken over and set to the new ones.
- `broadcastStaleMs` is at least twice `broadcastHeartbeatMs`, or the connect fails with
  `leyyo.broker.aws.broadcast-stale-too-short`; a value out of its range fails with
  `leyyo.broker.aws.invalid-broadcast-limits`. `broadcastReapIntervalMs: 0` turns the reaper off
  (another tool cleans up).
- A missing permission is logged at `warn` and never stops a consumer; the queues of dead pods
  stay until the role has it (broker-t48). Beside what the broker needs anyway (`sqs:CreateQueue`,
  `sqs:GetQueueAttributes`, `sqs:SetQueueAttributes`, `sqs:DeleteQueue`, `sns:Subscribe`,
  `sns:Unsubscribe`, ...), the role needs:

  | Permission                     | For                                                   |
  | ------------------------------ | ----------------------------------------------------- |
  | `sqs:TagQueue`                 | the tags and the heartbeat                            |
  | `sqs:ListQueues`               | finding the queues of the services                    |
  | `sqs:ListQueueTags`            | telling broadcast queues and their last heartbeat     |
  | `sqs:GetQueueUrl`              | taking over a queue that exists with other attributes |
  | `sns:ListSubscriptionsByTopic` | finding the subscriptions of a removed queue          |

| Option                      | Environment variable                     | Default                 |
| --------------------------- | ---------------------------------------- | ----------------------- |
| `broadcastHeartbeatMs`      | `BROKER_AWS_BROADCAST_HEARTBEAT_MS`      | 300000 (5 minutes)      |
| `broadcastStaleMs`          | `BROKER_AWS_BROADCAST_STALE_MS`          | 3600000 (1 hour)        |
| `broadcastReapIntervalMs`   | `BROKER_AWS_BROADCAST_REAP_INTERVAL_MS`  | 1800000 (30 min), 0 off |
| `broadcastReapMax`          | `BROKER_AWS_BROADCAST_REAP_MAX`          | 100                     |
| `broadcastRetentionSeconds` | `BROKER_AWS_BROADCAST_RETENTION_SECONDS` | 3600 (60 at least)      |

- Throttling and limits of SNS and SQS (`ThrottledException`, `KMSThrottlingException`,
  `RequestThrottled`, `OverLimit`, an HTTP 429) are `BrokerQuotaError` (429), request timeouts
  `BrokerTimeoutError` (504), a message over 256 KiB `BrokerMessageTooLargeError` (413); none of
  them marks the broker down. A consumer loop that ends with an error is logged.

**Behaviour change (2026-12-03, common-1660):** an `endpoint` off loopback must be `https://`, in
every environment, through the transport policy of `@leyyo/core` (`transportPolicy`). Before, any
`endpoint` went as it was. Without an `endpoint` the SDK goes to AWS over https, as before.

- Off loopback, an `http://` endpoint (`BROKER_AWS_ENDPOINT`, `AWS_ENDPOINT_URL`, or a string
  `endpoint` of `.native({ sns, sqs })`) is refused at attach (or when the config is read, at
  start) with `leyyo.core.transport.refused`; SNS and SQS are each checked (kinds `sns`, `sqs`).
  LocalStack on loopback (`http://localhost:4566`) goes as before. Requests are signed (SigV4), so
  the secret key never travels; the messages would.
- Not read: an endpoint given as a provider or an object, and a request handler of `.native(...)`
  that skips the certificate check.
- Fix: use `https://`. Only when something else protects the path (LocalStack on a closed network,
  a service mesh doing mTLS), give the broker an exception with its reason,
  `.configure({ ..., insecure: { reason: 'LocalStack on the CI network' } })` or
  `BROKER_AWS_INSECURE_REASON`, or trust the network of the deployment
  (`TRANSPORT_TRUSTED_HOSTS`). The reason is required in
  `staging` and `production`; every exception is warned about once and listed in the health output
  (`transport-exceptions`).

<!-- lists:start -->

## On AWS Lambda: the SQS trigger

A Lambda function triggered by the SQS queue of a group takes its messages through the pushed
listeners of `@leyyo/broker` (`listeners.useMode('push')`): no consumer of the driver starts, and
`lambdaSqs` reads the SNS envelope of each record and hands it to `listeners.deliver`.

```ts
import { listeners } from '@leyyo/broker';
import { lambdaSqs } from '@leyyo/broker-aws';

listeners.useMode('push'); // before the start
export const handler = lambdaSqs.handler(); // starts the application on the first call
```

A function that serves HTTP too gives the trigger to the handler of `@leyyo/server-aws`:
`AwsLambdaProvider.handler({ triggers: [lambdaSqs.trigger()] })`.

- **The answer** is `{ batchItemFailures }`: turn on `ReportBatchItemFailures` on the event source
  mapping, so SQS deletes the messages handled (or moved to `<topic>.dlq`) and delivers the others
  again (broker-t413).
- **The order**: on a standard queue a run of records of one topic goes in one `deliver`; on a
  FIFO queue the records go one by one, and every record after one given back is given back
  untried, so a message group keeps its order (broker-t414).
- **Tries**: `single-try` by default: SQS's `ApproximateReceiveCount` counts the tries, and once
  `retries + 1` are spent the message goes to `<topic>.dlq`. The wait before the next try is the
  queue's visibility timeout; `retryDelayMs` of the outcome is not passed on, as a Lambda answer
  cannot set it per message. `retryMode: 'in-process'` tries in the invocation instead.
- **A body that is no SNS envelope** (raw message delivery, a message sent to the queue by hand)
  cannot name its topic: it is logged as a warning and given back, so the queue's redrive policy
  ends it; give the queue one.
- **Options** (`SqsTriggerOptions`): `broker` (`main` when left out), `group` (when several pushed
  listeners read a topic), `retryMode`, and `settleMs`, how long the call waits for the work the
  listeners deferred before Lambda freezes the environment (2 seconds; `0` waits for nothing).

## Environment variables

| Key                                      | Type                 | Default    | Secret | Aliases            |
| ---------------------------------------- | -------------------- | ---------- | ------ | ------------------ |
| `BROKER_AWS_REGION`                      | text \| undefined    | (optional) |        | `AWS_REGION`       |
| `BROKER_AWS_ACCESS_KEY_ID`               | text \| undefined    | (optional) | secret |                    |
| `BROKER_AWS_SECRET_ACCESS_KEY`           | text \| undefined    | (optional) | secret |                    |
| `BROKER_AWS_SESSION_TOKEN`               | text \| undefined    | (optional) | secret |                    |
| `BROKER_AWS_PROFILE`                     | text \| undefined    | (optional) |        |                    |
| `BROKER_AWS_ROLE_ARN`                    | text \| undefined    | (optional) |        |                    |
| `BROKER_AWS_ROLE_SESSION_NAME`           | text \| undefined    | (optional) |        |                    |
| `BROKER_AWS_EXTERNAL_ID`                 | text \| undefined    | (optional) |        |                    |
| `BROKER_AWS_WEB_IDENTITY_TOKEN_FILE`     | text \| undefined    | (optional) |        |                    |
| `BROKER_AWS_ENDPOINT`                    | text \| undefined    | (optional) |        | `AWS_ENDPOINT_URL` |
| `BROKER_AWS_CONCURRENCY`                 | integer \| undefined | (optional) |        |                    |
| `BROKER_AWS_VISIBILITY_SECONDS`          | integer \| undefined | (optional) |        |                    |
| `BROKER_AWS_FIFO`                        | boolean \| undefined | (optional) |        |                    |
| `BROKER_AWS_BROADCAST_HEARTBEAT_MS`      | integer \| undefined | (optional) |        |                    |
| `BROKER_AWS_BROADCAST_STALE_MS`          | integer \| undefined | (optional) |        |                    |
| `BROKER_AWS_BROADCAST_REAP_INTERVAL_MS`  | integer \| undefined | (optional) |        |                    |
| `BROKER_AWS_BROADCAST_REAP_MAX`          | integer \| undefined | (optional) |        |                    |
| `BROKER_AWS_BROADCAST_RETENTION_SECONDS` | integer \| undefined | (optional) |        |                    |
| `BROKER_AWS_RETRIES`                     | integer \| undefined | (optional) |        |                    |
| `BROKER_AWS_RETRY_DELAY_MS`              | integer \| undefined | (optional) |        |                    |
| `BROKER_AWS_RETRY_MAX_DELAY_MS`          | integer \| undefined | (optional) |        |                    |
| `BROKER_AWS_HANDLER_TIMEOUT_MS`          | integer \| undefined | (optional) |        |                    |
| `BROKER_AWS_HANDLER_GRACE_MS`            | integer \| undefined | (optional) |        |                    |
| `BROKER_AWS_EVENT_LEDGER`                | text \| undefined    | (optional) |        |                    |
| `BROKER_AWS_EVENT_WINDOW_MS`             | integer \| undefined | (optional) |        |                    |
| `BROKER_AWS_CALL_TIMEOUT_MS`             | integer \| undefined | (optional) |        |                    |
| `BROKER_AWS_MAX_TOPICS`                  | integer \| undefined | (optional) |        |                    |
| `BROKER_AWS_IS_BAGGAGE_TRUSTED`          | boolean \| undefined | (optional) |        |                    |
| `BROKER_AWS_EAGER`                       | boolean \| undefined | (optional) |        |                    |
| `BROKER_AWS_LISTENERS`                   | boolean \| undefined | (optional) |        |                    |
| `BROKER_AWS_INSECURE_REASON`             | text \| undefined    | (optional) |        |                    |

Read only when an instance is configured with the config of the driver (on demand); an instance named other than `main` reads the same keys with its name after the prefix.

## Errors

The error classes the package defines.

| Error                        | Status | Extends                     | Message                                                              |
| ---------------------------- | ------ | --------------------------- | -------------------------------------------------------------------- |
| `BrokerEnvelopeInvalidError` | 422    | `UnprocessableContentError` | A message of the {{group}} group is not an SNS envelope ({{reason}}) |

## Developer error codes

The codes of the `DeveloperError`s the package throws: a mistake in the code or its setup, never a runtime failure.

| Code                                         | Message                                                 |
| -------------------------------------------- | ------------------------------------------------------- |
| `leyyo.broker.aws.broadcast-stale-too-short` | broadcastStaleMs is at least twice broadcastHeartbeatMs |
| `leyyo.broker.aws.invalid-broadcast-limits`  | \<option> is an integer from \<least> to \<most>        |
| `leyyo.broker.aws.not-sqs-event`             | The event is not of SQS                                 |

## Literals

The package defines no literals.

<!-- lists:end -->
