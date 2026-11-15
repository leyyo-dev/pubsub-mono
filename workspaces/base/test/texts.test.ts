import { describe, test } from 'vitest';
import { strict as assert } from 'node:assert';
import {
  PubsubAuthenticationError,
  PubsubQuotaError,
  PubsubTimeoutError,
  PubsubUnavailableError,
} from '@leyyo/pubsub';
import en from '../src/assets/i18n/en.json' with { type: 'json' };

// Every exported literal value and error class has an en text (the leyyo `txt` rule).
const texts = en as Record<string, Record<string, string> | undefined>;

describe('[4.1] en texts', () => {
  test('[4.1.1] every error class has a text', () => {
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
});
