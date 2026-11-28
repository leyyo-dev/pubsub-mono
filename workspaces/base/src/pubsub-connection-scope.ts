// leyyo-define:literal
const ITEMS = ['process', 'request'] as const;
/**
 * How long the client of a pub/sub connection lives (`connectionScope` of the options): `process`,
 * opened once (at bootstrap when eager, else on the first publish) and shared by every publish until
 * shutdown (Node.js); `request`, one per request, for a runtime that forbids reusing a socket across
 * requests (Cloudflare Workers).
 */
export type PubsubConnectionScope = (typeof ITEMS)[number];
/** Every `PubsubConnectionScope`. */
export const PubsubConnectionScopeItems: readonly [
  PubsubConnectionScope,
  ...PubsubConnectionScope[],
] = ITEMS;
