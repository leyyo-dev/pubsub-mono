import { HookSet, type SourceHook } from '@leyyo/core';

/**
 * The hook of the pub/sub connections (`docs/hooks.md` of leyyo/common-mono): `opened` when a
 * connection opened, `closed` when it closed. Attached with the pool's `hook(...)`.
 */
export type PubsubHook = SourceHook;

/** The hooks attached to the pool; the base calls them, the pool attaches them. */
export const pubsubHooks: HookSet<PubsubHook> = new HookSet<PubsubHook>('pubsub', '@leyyo/pubsub');
