import { Config, Field } from '@leyyo/core';

/**
 * Settings of the RabbitMQ connection (`RABBITMQ_*`). The address may also be given in code through
 * `.rabbitmq({ url })`; a second connection reads its own section (`forkConfig`).
 */
@Config('leyyo.broker.rabbitmq.RabbitMqConfig', { prefix: 'RABBITMQ' })
export class RabbitMqConfig {
  /** The AMQP address, e.g. `amqp://user:password@localhost:5672` (`RABBITMQ_URL`). */
  @Field('text | undefined') url: string | undefined;
}
