// CORD-05 §6 Direct Invite inbox plumbing for ConcordClient: the gift wrap receiver Concord creates when the app does
// not share one, and the local dismissal record. Loading, relay selection, reactive user authentication and
// decryption belong to the receiver; ConcordDirectInvitesModel folds what it decrypts into invites.

import type { NostrEvent } from "applesauce-core/helpers/event";
import type { EventStore } from "applesauce-core";
import { castUser } from "applesauce-common/casts";
import type { RelayPool } from "applesauce-relay";
import type { ISigner } from "applesauce-signers";
import { GiftWrapReceiver, type GiftWrapReceiverOptions } from "applesauce-extra/gift-wrap";
import { combineLatest, map, type Observable, startWith } from "rxjs";

import type { ConcordDirectInvite } from "../../casts/direct-invite.ts";
import { DIRECT_INVITE_INDEX } from "../../helpers/direct-invite.ts";
import type { ConcordStorage } from "../runtime/storage.ts";

/** The user's Direct Invites as {@link ConcordClient.directInvites$} exposes them. */
export interface ConcordDirectInvites {
  /** Locked wraps indexed as Direct Invites that are not dismissed, newest first: invites waiting to be unlocked
   *  with {@link ConcordClient.readPendingDirectInvites}. */
  pending: NostrEvent[];
  /** Decrypted valid invites that are neither dismissed nor expired, newest first. */
  invites: ConcordDirectInvite[];
  /** Every decrypted valid invite, including dismissed and expired ones, newest first. */
  all: ConcordDirectInvite[];
  /** The dismissed wrap and invite ids. */
  dismissed: ReadonlySet<string>;
}

/** No Direct Invites, before {@link ConcordClient.start} and after {@link ConcordClient.stop}. */
export const EMPTY_DIRECT_INVITES: ConcordDirectInvites = Object.freeze({
  pending: [],
  invites: [],
  all: [],
  dismissed: new Set<string>(),
});

/** Settings for the gift wrap receiver a {@link ConcordClient} creates when no `giftWrapReceiver` is given. */
export type ConcordGiftWrapReceiverOptions = Pick<
  GiftWrapReceiverOptions,
  | "cacheRequest"
  | "decryptionCache"
  | "processingStore"
  | "decryptionConcurrency"
  | "processingConcurrency"
  | "timeout"
  | "decryptionTimeout"
  | "retryPolicy"
>;

/** The client resources a Concord-owned Direct Invite receiver reads with. */
export interface DirectInviteReceiverContext {
  pubkey: string;
  signer: ISigner;
  pool: RelayPool;
  eventStore: EventStore;
  /** The client's relays, always read because co-members deliver channel grants there. */
  relays: string[];
  /** The client's transport-only extra relays. */
  extraRelays: Observable<string[]>;
  autoUnlock: boolean;
  options?: ConcordGiftWrapReceiverOptions;
}

/** Deduplicates a relay list and drops empty entries. */
function uniqueRelays(relays: readonly (string | undefined)[]): string[] {
  return [...new Set(relays.filter((relay): relay is string => !!relay))];
}

/**
 * Creates a receiver for the user's indexed Direct Invites (`k:3313`) that reads their NIP-17 and NIP-65 inbox relays
 * and the client's relays, plus the client's extras. It answers a relay's auth challenge with the user's key only when
 * that relay refuses a read, and reads the whole inbox history because an invite stays useful until it expires.
 */
export function createDirectInviteReceiver(context: DirectInviteReceiverContext): GiftWrapReceiver {
  const user = castUser(context.pubkey, context.eventStore);
  const inboxRelays$ = combineLatest([
    user.directMessageRelays$.pipe(startWith(undefined)),
    user.inboxes$.pipe(startWith(undefined)),
  ]).pipe(map(([dmRelays, inboxes]) => uniqueRelays([...(dmRelays ?? []), ...(inboxes ?? []), ...context.relays])));

  return new GiftWrapReceiver({
    timeout: 10_000,
    ...context.options,
    pubkey: context.pubkey,
    signer: context.signer,
    pool: context.pool,
    eventStore: context.eventStore,
    relays: inboxRelays$,
    extraRelays: context.extraRelays,
    filter: { "#k": [DIRECT_INVITE_INDEX] },
    autoUnlock: context.autoUnlock,
    autoAuth: true,
    historySpan: Number.MAX_SAFE_INTEGER,
  });
}

/** The storage key for a user's dismissed Direct Invite ids. */
function dismissedKey(pubkey: string): string {
  return `concord:direct-invites:${pubkey}:dismissed`;
}

/** Restores dismissed ids, treating unreadable or corrupt state as none: losing local hides is recoverable. */
export async function loadDismissedInvites(storage: ConcordStorage, pubkey: string): Promise<Set<string>> {
  try {
    const raw = await storage.getItem(dismissedKey(pubkey));
    if (!raw) return new Set();
    const parsed = JSON.parse(raw) as { ids?: unknown[] };
    return new Set((parsed.ids ?? []).filter((id): id is string => typeof id === "string"));
  } catch {
    return new Set();
  }
}

/**
 * Persists dismissed ids
 * @throws if the storage write fails
 */
export async function saveDismissedInvites(
  storage: ConcordStorage,
  pubkey: string,
  dismissed: ReadonlySet<string>,
): Promise<void> {
  await storage.setItem(dismissedKey(pubkey), JSON.stringify({ version: 1, ids: [...dismissed] }));
}
