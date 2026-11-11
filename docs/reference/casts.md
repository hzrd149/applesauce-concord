# Casts

`@applesauce/concord/casts` provides applesauce `EventCast` classes for the Concord documents that live outside the
gift-wrap envelope. Each cast offers the decrypted content as a plain getter (`undefined` while locked) and as an
observable that emits again once the event is unlocked.

Importing this barrel has side effects: it registers NIP-44 hidden-content encryption for kinds 13302 and 13303, loads
`applesauce-common/casts` (which provides the `User.outboxes$` getter used below), and adds the `concordCommunityList$`
and `concordInviteList$` getters to `User`. See [entrypoints](./entrypoints#import-side-effects).

Casts are applesauce v7 `EventCast`s: they wrap an event that lives in an applesauce `EventStore` and use that store for
their reactive getters. They are not models, and they do not touch the per-plane rumor stores described in
[Models](./models). With `ConcordClient`, you normally get the Invite List ready-made from `client.inviteList$`; read
the user's current Community List from `client.memberships$` instead of the legacy `client.communityList$` cast (see
[the client guide](../guide/client)).

Use the explicit `ConcordCommunityListUser` and `ConcordInviteListUser` interfaces for these getters; importing the
barrel does not augment the published `User` type. Community List material may retain `control_pk` for reading while
omitting `control_root`: the cast reveals what the owner stored, and possession or list membership is not staff
authority. Keep holder-only control secrets in the owning user's encrypted storage. `ConcordCommunityList` wraps the
legacy kind-13302 list, which the client only reads to import an old list; it publishes the newer kind-33302 fragments
and never a 13302 list, so use `client.memberships$` to read current memberships.

## Overview

- `ConcordCommunityList`
  - Wraps: legacy kind 13302 replaceable, self-encrypted. Deprecated read/import-only surface.
  - Unlock with: `unlock(signer)`, the user's NIP-44 signer.
  - Reached from: `client.communityList$` (deprecated) or `user.concordCommunityList$`.
- `ConcordInviteList`
  - Wraps: kind 13303 replaceable, self-encrypted.
  - Unlock with: `unlock(signer)`, the user's NIP-44 signer.
  - Reached from: `client.inviteList$` or `user.concordInviteList$`.
- `ConcordInviteBundle`
  - Wraps: kind 33301 addressable bundle.
  - Unlock with: `unlock(token)`, the link's 16-byte token (synchronous).
  - Reached from: its naddr, or `ConcordInviteList.bundles$`.
- `ConcordDirectInvite`
  - Wraps: an already-unwrapped kind 3313 rumor.
  - Unlock with: unwrap the 1059 first (`unlockDirectInvite`).
  - Reached from: `castEvent(rumor, ConcordDirectInvite, store)`.

The constructors throw when given the wrong kind. Build casts with applesauce's `castEvent` (from
`applesauce-core/casts`) or the `castEventStream` operator (from `applesauce-core/observable/cast-stream`) rather than
`new`, so each event gets one cached cast:

```ts
import { castEventStream } from "applesauce-core/observable/cast-stream";
import type { EventStore } from "applesauce-core";
import { ConcordCommunityList } from "@applesauce/concord/casts";
import { COMMUNITY_LIST_KIND } from "@applesauce/concord/helpers";

declare const eventStore: EventStore;
declare const pubkey: string;

const list$ = eventStore
  .replaceable({ kind: COMMUNITY_LIST_KIND, pubkey })
  .pipe(castEventStream(ConcordCommunityList, eventStore));
```

## `ConcordCommunityList`

- `unlocked` (`boolean`): plaintext cached on the event.
- `communities` (`CommunityListCommunity[] | undefined`): every entry (the wire key is `entries`).
- `tombstones` (`CommunityTombstone[] | undefined`): leaves. Not terminal: a later join resurrects.
- `liveCommunities` (`CommunityListCommunity[] | undefined`): deduplicated live memberships.
- `communities$`, `liveCommunities$`, `tombstones$` (`ChainableObservable<... | undefined>`): emit `undefined` until
  unlocked, then again on unlock.
- `unlock(signer)` (`Promise<ParsedCommunityList>`): `signer: HiddenContentSigner` (NIP-44 to self).

## `ConcordInviteList`

- `unlocked` (`boolean`)
- `invites` (`InviteListInvite[] | undefined`): every minted link (wire key `entries`).
- `tombstones` (`InviteListTombstone[] | undefined`): revocations. Terminal.
- `liveInvites` (`InviteListInvite[] | undefined`): minted and not revoked.
- `invites$`, `liveInvites$`, `tombstones$` (`ChainableObservable<... | undefined>`)
- `bundles$` (`ChainableObservable<InviteWithBundle[] | undefined>`): each invite with its `ConcordInviteBundle` from
  the store (or loaded through the store's loader). `bundle` stays `undefined` until it loads.
- `unlock(signer)` (`Promise<ParsedInviteList>`)

`InviteWithBundle` is `{ invite: InviteListInvite; bundle: ConcordInviteBundle | undefined }`.

## `ConcordInviteBundle`

Authored by a throwaway `link_signer` and decrypted with the token from the link fragment, never with a user signer.

- `vsk` (`number`): 6 live, 9 revoked. Absent reads as 6, unparseable as 9. Any value other than 9 counts as live.
- `revoked` / `live` (`boolean`): `live` is `!revoked`.
- `pointer` (`AddressPointer`): kind 33301, `link_signer`, `d` = `""`.
- `address` (`string`): naddr of the pointer.
- `link(base, token, relays)` (`string`): rebuild the shareable link.
- `unlocked` (`boolean`)
- `bundle` / `bundle$` (`InviteBundle | undefined`): decrypted contents. **Not validated**: run `validateInviteBundle`
  before trusting it.
- `unlock(token)` (`InviteBundle`): synchronous. Throws on a wrong token. Returns the cached value when already
  unlocked.

## `ConcordDirectInvite`

A cast over the inner kind 3313 rumor of a Direct Invite. Unwrap the NIP-59 envelope first, then cast the rumor.

- `rumor` (`DirectInviteRumor`): alias of `event`.
- `inviter` (`string`): seal author's pubkey (author binding enforced by the unwrap). Use `author` for a `User`.
- `bundle` (`InviteBundle | undefined`): validated, self-certified bundle (memoized).
- `valid` (`boolean`): bundle passed validation.
- `communityId` (`string | undefined`)
- `expiresAt` (`number | undefined`): Unix seconds.
- `expired(now?)` (`boolean`): `now` in Unix seconds. `false` when no expiry is set.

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

`ConcordDirectInvitesModel` and the client's `directInvites$` do this for you ([invites guide](../guide/invites)).

## `User` getters

```ts
import "@applesauce/concord/casts";
import { castUser } from "applesauce-core/casts";
import type { EventStore } from "applesauce-core";
import type { ConcordCommunityListUser } from "@applesauce/concord/casts";
import type { ISigner } from "applesauce-signers";

declare const eventStore: EventStore;
declare const signer: ISigner;
declare const pubkey: string;

const user = castUser(pubkey, eventStore) as ConcordCommunityListUser;
user.concordCommunityList$.subscribe(async (list) => {
  if (!list) return; // no legacy kind 13302 in the store yet
  if (!list.unlocked) await list.unlock(signer); // the observables below emit again
});
user.concordCommunityList$.subscribe((list) => console.log(list?.liveCommunities));
```

Both getters request the replaceable event from the user's outbox relays (`outboxes$`), which needs a loader attached to
the event store to actually fetch anything. `ConcordInviteListUser.concordInviteList$` works the same way.
