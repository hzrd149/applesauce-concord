/**
 * Envelope partition names. They are persisted by every database and documented for `ConcordEnvelopeDatabaseFactory`
 * implementations, so their spelling must never change.
 */

/** The shared partition holding public channel envelopes. */
export const CHANNELS_PARTITION = "channels";

/** The prefix of a private channel's own partition. */
const CHANNEL_PREFIX = "channel:";

/** The prefix of an epoch's Guestbook partition. */
const GUESTBOOK_PREFIX = "guestbook@";

/**
 * Name a private channel's own partition.
 *
 * @param channelId The channel id.
 * @returns `channel:<id>`.
 */
export function channelPartition(channelId: string): string {
  return `${CHANNEL_PREFIX}${channelId}`;
}

/**
 * Name one root epoch's Guestbook partition.
 *
 * @param epoch The root epoch.
 * @returns `guestbook@<epoch>`.
 */
export function guestbookPartition(epoch: number): string {
  return `${GUESTBOOK_PREFIX}${epoch}`;
}

/** A recognized channel or Guestbook partition. */
export type ParsedPartition =
  | { readonly type: "channels" }
  | { readonly type: "channel"; readonly channelId: string }
  | { readonly type: "guestbook"; readonly epoch: number };

/**
 * Recognize a channel or Guestbook partition name; other partitions (such as `control`) return `undefined`.
 *
 * @param name A partition name.
 * @returns What the name addresses, or `undefined`.
 */
export function parsePartition(name: string): ParsedPartition | undefined {
  if (name === CHANNELS_PARTITION) return { type: "channels" };
  if (name.startsWith(CHANNEL_PREFIX)) return { type: "channel", channelId: name.slice(CHANNEL_PREFIX.length) };
  const match = /^guestbook@(0|[1-9]\d*)$/.exec(name);
  if (!match) return undefined;
  const epoch = Number(match[1]);
  return Number.isSafeInteger(epoch) ? { type: "guestbook", epoch } : undefined;
}
