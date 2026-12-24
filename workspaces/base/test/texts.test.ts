import { describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { errorTexts } from '@leyyo/core';
import {
  BrokerAuthenticationError,
  BrokerDataVersionInvalidError,
  BrokerDeliveryLimitError,
  BrokerEventHeldError,
  BrokerMessageTooLargeError,
  BrokerQuotaError,
  BrokerReplayEndedError,
  BrokerTimeoutError,
  BrokerUnavailableError,
  BrokerValueBinaryError,
  ConsumeResultItems,
  HookReplyInvalidError,
  HookRequestTimeoutError,
} from '@leyyo/broker';
import en from '../src/assets/i18n/en.json' with { type: 'json' };

// Every exported literal value and error class has an en text (the leyyo `txt` rule).
const texts = en as Record<string, Record<string, string> | undefined>;

describe('en texts', () => {
  test('[broker-t183] every error class has a text', () => {
    const errors = texts['leyyo.broker.error'] ?? {};
    for (const cls of [
      BrokerUnavailableError,
      HookRequestTimeoutError,
      HookReplyInvalidError,
      BrokerReplayEndedError,
      BrokerEventHeldError,
      BrokerQuotaError,
      BrokerTimeoutError,
      BrokerMessageTooLargeError,
      BrokerDeliveryLimitError,
    ]) {
      assert.equal(typeof errors[cls.name], 'string', cls.name);
    }
  });

  test('[broker-t184] every value of ConsumeResult has a text', () => {
    const values = texts['leyyo.broker.ConsumeResult'] ?? {};
    for (const value of ConsumeResultItems) {
      assert.equal(typeof values[value], 'string', value);
    }
  });

  test('[broker-t590] a message too large answers a caller with no connection or driver, while the service reads them', () => {
    const error = new BrokerMessageTooLargeError({
      connection: 'main',
      driver: 'kafka',
      op: 'publish',
    });
    assert.equal(error.params['connection'], 'main');
    assert.equal(error.params['driver'], 'kafka');
    assert.ok(error.message.includes('main'));
    const json = error.toPublicJSON();
    assert.deepEqual(json.params, { op: 'publish' });
    assert.equal(json.message, 'Broker refused a message as too large (publish)');
    assert.equal(errorTexts.localize(error), json.message);
  });

  test('[broker-t591] every error class of the package keeps the connection, driver, topic, group and channel out of an answer', () => {
    const params = {
      connection: 'main',
      driver: 'kafka',
      topic: 'orders.order-created',
      group: 'billing-service.invoices',
      channel: 'hooks.reply',
      op: 'publish',
    };
    for (const cls of [
      BrokerAuthenticationError,
      BrokerDataVersionInvalidError,
      BrokerDeliveryLimitError,
      BrokerEventHeldError,
      BrokerMessageTooLargeError,
      BrokerQuotaError,
      BrokerReplayEndedError,
      BrokerTimeoutError,
      BrokerUnavailableError,
      BrokerValueBinaryError,
      HookReplyInvalidError,
      HookRequestTimeoutError,
    ]) {
      const error = new cls(params);
      assert.deepEqual(error.toPublicJSON().params, { op: 'publish' }, cls.name);
      assert.equal(error.params['topic'], 'orders.order-created', cls.name);
      const message = errorTexts.localize(error);
      for (const value of [
        'main',
        'kafka',
        'orders.order-created',
        'billing-service',
        'hooks.reply',
      ]) {
        assert.ok(!message.includes(value), `${cls.name}: ${message}`);
      }
      // A dropped name leaves a sentence that still reads: no double space, no "of on".
      assert.doesNotMatch(message, / {2}|\b(of|on|the) (of|on|is|has|within)\b/, cls.name);
    }
  });
});
