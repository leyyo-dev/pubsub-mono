import type { WireMessage } from '@leyyo/pubsub';

/**
 * A message on the wire of Redis, whose pub/sub has no headers: a JSON envelope `{ h, v }` with the
 * headers and the value.
 */
interface RedisEnvelope {
  /** The text sent for a message. */
  pack(message: WireMessage): string;
  /** The message of a received text, or `undefined` when it is not an envelope. */
  unpack(text: string): WireMessage | undefined;
}

class RedisEnvelopeImpl implements RedisEnvelope {
  pack(message: WireMessage): string {
    return JSON.stringify({ h: { ...message.headers }, v: message.value });
  }

  unpack(text: string): WireMessage | undefined {
    try {
      const parsed = JSON.parse(text) as { h?: unknown; v?: unknown } | null;
      return typeof parsed?.v === 'string' && typeof parsed.h === 'object' && parsed.h !== null
        ? { value: parsed.v, headers: parsed.h as Record<string, string> }
        : undefined;
    } catch {
      return undefined;
    }
  }
}

/** The envelope of both Redis connections; not exported from the package. */
export const redisEnvelope: RedisEnvelope = new RedisEnvelopeImpl();
