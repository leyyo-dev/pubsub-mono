import { describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import { errorTexts } from '@leyyo/core';
import {
  PubsubAuthenticationError,
  PubsubMessageTooLargeError,
  PubsubQuotaError,
  PubsubTimeoutError,
  PubsubUnavailableError,
} from '@leyyo/pubsub';
import en from '../src/assets/i18n/en.json' with { type: 'json' };

// Every exported literal value and error class has an en text (the leyyo `txt` rule).
const texts = en as Record<string, Record<string, string> | undefined>;

describe('en texts', () => {
  test('[pubsub-t95] every error class has a text', () => {
    const errors = texts['leyyo.pubsub.error'] ?? {};
    for (const cls of [
      PubsubUnavailableError,
      PubsubQuotaError,
      PubsubTimeoutError,
      PubsubAuthenticationError,
    ]) {
      assert.equal(typeof errors[cls.name], 'string', cls.name);
    }
  });

  test('[pubsub-t278] a message too large answers a caller with no connection or driver, while the service reads them', () => {
    const error = new PubsubMessageTooLargeError({
      connection: 'main',
      driver: 'postgres',
      bytes: 9000,
      limitBytes: 8000,
    });
    assert.equal(error.params['connection'], 'main');
    assert.equal(error.params['driver'], 'postgres');
    assert.ok(error.message.includes('main'));
    const json = error.toPublicJSON();
    assert.deepEqual(json.params, { bytes: 9000, limitBytes: 8000 });
    assert.equal(json.message, 'Pub/sub refused a message of 9000 bytes: the limit is 8000 bytes');
    assert.equal(errorTexts.localize(error), json.message);
  });

  test('[pubsub-t279] every error class of the package keeps the connection, driver and channel out of an answer', () => {
    const params = { connection: 'main', driver: 'postgres', channel: 'orders', op: 'publish' };
    for (const cls of [
      PubsubAuthenticationError,
      PubsubMessageTooLargeError,
      PubsubQuotaError,
      PubsubTimeoutError,
      PubsubUnavailableError,
    ]) {
      const error = new cls(params);
      assert.deepEqual(error.toPublicJSON().params, { op: 'publish' }, cls.name);
      assert.equal(error.params['channel'], 'orders', cls.name);
      const message = errorTexts.localize(error);
      for (const value of ['main', 'postgres', 'orders']) {
        assert.ok(!message.includes(value), `${cls.name}: ${message}`);
      }
    }
  });
});
