import { describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  BrokerDeadlinePassedError,
  BrokerDeliveryLimitError,
  BrokerMessageTooLargeError,
  BrokerQuotaError,
  BrokerReplayEndedError,
  BrokerTimeoutError,
  BrokerUnavailableError,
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
      BrokerQuotaError,
      BrokerTimeoutError,
      BrokerMessageTooLargeError,
      BrokerDeliveryLimitError,
      BrokerDeadlinePassedError,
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
});
