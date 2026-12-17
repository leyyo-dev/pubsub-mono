// leyyo-define:literal
const ITEMS = ['pull', 'push'] as const;
/**
 * How a subscriber takes its messages: `pull` listens on the server through the driver (the
 * default); `push` never listens: a platform that receives them (a push subscription, the queue
 * of an edge runtime, a webhook) hands them in with `subscribers.deliver(...)` or
 * `PubsubBase.deliver`.
 */
export type DeliveryMode = (typeof ITEMS)[number];
/** Every value of `DeliveryMode`. */
export const DeliveryModeItems: readonly [DeliveryMode, ...DeliveryMode[]] = ITEMS;
