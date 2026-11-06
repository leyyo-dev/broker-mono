# Later phases

- **Decorated consumers**: `@Subscribe` on injectable methods instead of `subscribe(...)` calls.
- **Back-off**: growing waits between tries; today the wait is fixed.
- **Replaying dead letters**: a command that moves messages of `<topic>.dlq` back to `<topic>`.
- **More drivers**: the rest of `workspaces.md` (Redpanda through the Kafka driver, RabbitMQ). Job queues (BullMQ, Bee-Queue, Agenda, pg-boss) live in leyyo/queue-mono.
