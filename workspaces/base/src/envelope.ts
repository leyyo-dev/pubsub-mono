import type { WireMessage } from './base.ts';

/**
 * A message on the wire of a server whose pub/sub has no headers (Redis, PostgreSQL's NOTIFY): a
 * JSON envelope `{ h, v }` with the headers and the value.
 */
export interface PubsubEnvelope {
  /** The text sent for a message. */
  pack(message: WireMessage): string;
  /**
   * The message of a received text, or `undefined` when it is not an envelope; a header whose
   * value is not a text is left out.
   */
  unpack(text: string): WireMessage | undefined;
}

class PubsubEnvelopeImpl implements PubsubEnvelope {
  pack(message: WireMessage): string {
    return JSON.stringify({ h: { ...message.headers }, v: message.value });
  }

  unpack(text: string): WireMessage | undefined {
    let parsed: { h?: unknown; v?: unknown } | null;
    try {
      parsed = JSON.parse(text) as { h?: unknown; v?: unknown } | null;
    } catch {
      return undefined;
    }
    if (typeof parsed?.v !== 'string' || typeof parsed.h !== 'object' || parsed.h === null) {
      return undefined;
    }
    const headers: Record<string, string> = {};
    for (const [name, value] of Object.entries(parsed.h)) {
      if (typeof value === 'string') {
        headers[name] = value;
      }
    }
    return { value: parsed.v, headers };
  }
}

/** The envelope of the drivers whose servers carry no headers. */
export const pubsubEnvelope: PubsubEnvelope = new PubsubEnvelopeImpl();
