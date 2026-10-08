# Casts

`@applesauce/concord/casts` provides applesauce `EventCast` classes for the Concord documents that live outside the
gift-wrap envelope. Each cast offers the decrypted content as a plain getter (`undefined` while locked) and as an
observable that emits again once the event is unlocked.

Importing this barrel has side effects: it registers NIP-44 hidden-content encryption for kinds 13302 and 13303, and it
adds the `concordCommunityList$` and `concordInviteList$` getters to `User`. See
[entrypoints](./entrypoints#import-side-effects).

## Overview

| Cast                   | Wraps                                  | Unlock with                                            | Reached from                                   |
| ---------------------- | -------------------------------------- | ------------------------------------------------------ | ---------------------------------------------- |
| `ConcordCommunityList` | Kind 13302 replaceable, self-encrypted | `unlock(signer)`: user's NIP-44 signer                 | `user.concordCommunityList$`                   |
| `ConcordInviteList`    | Kind 13303 replaceable, self-encrypted | `unlock(signer)`: user's NIP-44 signer                 | `user.concordInviteList$`                      |
| `ConcordInviteBundle`  | Kind 33301 addressable bundle          | `unlock(token)`: the link's 16-byte token, synchronous | its naddr, or `ConcordInviteList.bundles$`     |
| `ConcordDirectInvite`  | An already-unwrapped kind 3313 rumor   | Unwrap the 1059 first (`unlockDirectInvite`)           | `castEvent(rumor, ConcordDirectInvite, store)` |

The constructors throw when given the wrong kind. Build casts with applesauce's `castEvent` / `castEventStream` rather
than `new`.

## `ConcordCommunityList`

| Member                                            | Type                                    | Notes                                                  |
| ------------------------------------------------- | --------------------------------------- | ------------------------------------------------------ |
| `unlocked`                                        | `boolean`                               | Plaintext cached on the event.                         |
| `communities`                                     | `CommunityListCommunity[] \| undefined` | Every entry (the wire key is `entries`).               |
| `tombstones`                                      | `CommunityTombstone[] \| undefined`     | Leaves. Not terminal: a later join resurrects.         |
| `liveCommunities`                                 | `CommunityListCommunity[] \| undefined` | Deduplicated live memberships.                         |
| `communities$`, `liveCommunities$`, `tombstones$` | `ChainableObservable<... \| undefined>` | Emit `undefined` until unlocked, then again on unlock. |
| `unlock(signer)`                                  | `Promise<ParsedCommunityList>`          | `signer: HiddenContentSigner` (NIP-44 to self).        |

## `ConcordInviteList`

| Member                                    | Type                                                   | Notes                                                                                                                                        |
| ----------------------------------------- | ------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------- |
| `unlocked`                                | `boolean`                                              |                                                                                                                                              |
| `invites`                                 | `InviteListInvite[] \| undefined`                      | Every minted link (wire key `entries`).                                                                                                      |
| `tombstones`                              | `InviteListTombstone[] \| undefined`                   | Revocations. Terminal.                                                                                                                       |
| `liveInvites`                             | `InviteListInvite[] \| undefined`                      | Minted and not revoked.                                                                                                                      |
| `invites$`, `liveInvites$`, `tombstones$` | `ChainableObservable<... \| undefined>`                |                                                                                                                                              |
| `bundles$`                                | `ChainableObservable<InviteWithBundle[] \| undefined>` | Each invite with its `ConcordInviteBundle` from the store (or loaded through the store's loader). `bundle` stays `undefined` until it loads. |
| `unlock(signer)`                          | `Promise<ParsedInviteList>`                            |                                                                                                                                              |

`InviteWithBundle` is `{ invite: InviteListInvite; bundle: ConcordInviteBundle | undefined }`.

## `ConcordInviteBundle`

Authored by a throwaway `link_signer` and decrypted with the token from the link fragment, never with a user signer.

| Member                      | Type                        | Notes                                                                                 |
| --------------------------- | --------------------------- | ------------------------------------------------------------------------------------- |
| `vsk`                       | `number`                    | 6 live, 9 revoked. Absent reads as 6, unparseable as 9.                               |
| `revoked` / `live`          | `boolean`                   | `live` is `!revoked`.                                                                 |
| `pointer`                   | `AddressPointer`            | Kind 33301, `link_signer`, `d` = `""`.                                                |
| `address`                   | `string`                    | naddr of the pointer.                                                                 |
| `link(base, token, relays)` | `string`                    | Rebuild the shareable link.                                                           |
| `unlocked`                  | `boolean`                   |                                                                                       |
| `bundle` / `bundle$`        | `InviteBundle \| undefined` | Decrypted contents. **Not validated**: run `validateInviteBundle` before trusting it. |
| `unlock(token)`             | `InviteBundle`              | Synchronous. Throws on a wrong token. Returns the cached value when already unlocked. |

## `ConcordDirectInvite`

A cast over the inner kind 3313 rumor of a Direct Invite. Unwrap the NIP-59 envelope first, then cast the rumor.

| Member          | Type                        | Notes                                                                                    |
| --------------- | --------------------------- | ---------------------------------------------------------------------------------------- |
| `rumor`         | `DirectInviteRumor`         | Alias of `event`.                                                                        |
| `inviter`       | `string`                    | Seal author's pubkey (author binding enforced by the unwrap). Use `author` for a `User`. |
| `bundle`        | `InviteBundle \| undefined` | Validated, self-certified bundle (memoized).                                             |
| `valid`         | `boolean`                   | Bundle passed validation.                                                                |
| `communityId`   | `string \| undefined`       |                                                                                          |
| `expiresAt`     | `number \| undefined`       | Unix seconds.                                                                            |
| `expired(now?)` | `boolean`                   | `now` in Unix seconds. `false` when no expiry is set.                                    |

```ts
import { castEvent } from "applesauce-core/casts";
import type { EventStore } from "applesauce-core";
import { getGiftWrapRumor } from "applesauce-common/helpers/gift-wrap";
import { ConcordDirectInvite } from "@applesauce/concord/casts";
import { unlockDirectInvite } from "@applesauce/concord/helpers";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { ISigner } from "applesauce-signers";

declare const wrap: NostrEvent; // kind 1059 matching directInviteFilter(myPubkey)
declare const signer: ISigner;
declare const eventStore: EventStore;

const bundle = await unlockDirectInvite(wrap, signer);
const rumor = bundle ? getGiftWrapRumor(wrap) : undefined;
if (rumor) {
  const invite = castEvent(rumor, ConcordDirectInvite, eventStore);
  if (invite.valid && !invite.expired()) console.log("invited to", invite.communityId, "by", invite.inviter);
}
```

The client's `InviteWatcher` does this for you ([invites guide](../guide/invites)).

## `User` getters

```ts
import { castUser } from "applesauce-core/casts";
import type { EventStore } from "applesauce-core";
import type { ConcordCommunityListUser } from "@applesauce/concord/casts";
import type { ISigner } from "applesauce-signers";

declare const eventStore: EventStore;
declare const signer: ISigner;
declare const pubkey: string;

const user = castUser(pubkey, eventStore) as ConcordCommunityListUser;
user.concordCommunityList$.subscribe(async (list) => {
  if (!list) return; // no kind 13302 in the store yet
  if (!list.unlocked) await list.unlock(signer); // the observables below emit again
});
user.concordCommunityList$.subscribe((list) => console.log(list?.liveCommunities));
```

Both getters request the replaceable event from the user's outbox relays (`outboxes$`), which needs a loader attached to
the event store to actually fetch anything. `ConcordInviteListUser.concordInviteList$` works the same way.
