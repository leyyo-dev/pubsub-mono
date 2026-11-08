import { describe, expect, it } from 'vitest';
import { PubsubUnavailableError } from '@leyyo/pubsub';
import en from '../src/assets/i18n/en.json' with { type: 'json' };

// Every exported literal value and error class has an en text (the leyyo `txt` rule).
const texts = en as Record<string, Record<string, string> | undefined>;

describe('[4.1] en texts', () => {
  it('[4.1.1] every error class has a text', () => {
    const errors = texts['leyyo.pubsub.error'] ?? {};
    for (const cls of [PubsubUnavailableError]) {
      expect(errors[cls.name], cls.name).toBeTypeOf('string');
    }
  });
});
