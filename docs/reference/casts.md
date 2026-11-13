# Casts

`@applesauce/concord/casts` gives you applesauce `EventCast` classes for the Concord documents that live outside the
encrypted envelope. Each cast exposes its decrypted content as a getter (`undefined` while locked) and as an observable
that emits again once the event is unlocked. Full member lists are in the
[JSR API docs](https://jsr.io/@applesauce/concord/doc).

Community and channel state do not use casts; read them from [the client](../guide/client).

## The casts

- `ConcordInviteList`: the user's self-encrypted Invite List. Unlock with `unlock(signer)` (a NIP-44 signer). Read
  `liveInvites$`, or `bundles$` for each invite paired with its bundle. With a client, use `client.inviteList$`.
- `ConcordInviteBundle`: an invite link's bundle. Unlock with `unlock(token)`, the token from the link. `bundle` is not
  validated: run `validateInviteBundle` before trusting it.
- `ConcordDirectInvite`: a Direct Invite, cast over the rumor after you unwrap the gift wrap with `unlockDirectInvite`.
  Read `valid`, `inviter`, `communityId` and `expired()`. With a client, use `client.directInvites$` instead.
- `ConcordCommunityList`: the legacy single-event Community List, kept only to import old lists. Read current
  memberships from `client.memberships$`.

Build casts with applesauce's `castEvent` or the `castEventStream` operator rather than `new`, so each event gets one
cached cast.

## Example

```ts
import { castEvent } from "applesauce-core/casts";
import { ConcordDirectInvite } from "@applesauce/concord/casts";
import { unlockDirectInvite } from "@applesauce/concord/helpers";

bundle = await unlockDirectInvite(wrap, signer); // wrap matched directInviteFilter(myPubkey)
if (bundle) {
  invite = castEvent(getGiftWrapRumor(wrap), ConcordDirectInvite, eventStore);
  if (invite.valid && !invite.expired()) showInvite(invite.communityId, invite.inviter);
}
```

## `User` getters

Importing `/casts` (or the root or `/client`) adds `concordInviteList$` and `concordCommunityList$` to applesauce's
`User`. They load the list from the user's outbox relays, which needs a loader attached to the event store.

The published `User` type does not include them, so cast to `ConcordInviteListUser` or `ConcordCommunityListUser`:

```ts
user = castUser(pubkey, eventStore) as ConcordInviteListUser;
user.concordInviteList$.subscribe((list) => list && !list.unlocked && list.unlock(signer));
```
