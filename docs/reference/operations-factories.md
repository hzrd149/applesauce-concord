# Operations and factories

`@applesauce/concord/operations` holds composable `EventOperation`s. `@applesauce/concord/factories` holds the
`EventFactory` subclasses that chain those operations onto blank templates. Both follow the applesauce factory pattern:
a factory is a `Promise` of a template, operations are `(draft) => draft` steps, and `.sign(signer)` produces a signed
event.

## Two kinds of output

| Output                         | Built by                                                                                                                                                      | Signed by                                                                                                               |
| ------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------- |
| Plane rumors (inside the wrap) | `EditionFactory`, `DissolutionFactory`, `JoinLeaveFactory`, `KickFactory`, `SnapshotFactory`, `EditFactory`, applesauce-common factories plus `bindToChannel` | Never signed directly. Seal with the author's key and wrap with the plane's stream key (`giftWrap` or `wrapForTarget`). |
| Documents outside the wrap     | `CommunityListFactory` (13302), `InviteListFactory` (13303), `InviteBundleFactory` (33301), `DirectInviteFactory` (1059)                                      | Ordinary signed events: the user's signer, or the throwaway `link_signer` key for bundles.                              |

## The envelope

A durable plane event is: kind 1059 wrap (signed by the plane's derived stream key, NIP-44 under `convKey`, decoy `p`
tag) around a seal (signed by the author's real key) around an unsigned rumor.

| Operation                                                      | Step                                                                                                                                                 |
| -------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| `toRumor(signer?)`                                             | Template to unsigned rumor (pubkey + id). Re-exported from applesauce-common's `GiftWrap.toRumor`.                                                   |
| `sealRumor(convKey, signer?, opts?: SealOptions)`              | Rumor to seal. Default encrypted (kind 20013). `{ plaintext: true }` gives kind 20014, which survives a re-wrap. Throws without a signer.            |
| `wrapSeal(streamSk, convKey, opts?: WrapOptions)`              | Seal to wrap. `ephemeral` gives kind 21059. `created_at` overrides the time. `ephemeralSk` fixes the decoy `p` key so you can delete the wrap later. |
| `giftWrap(streamSk, convKey, signer?, opts?: GiftWrapOptions)` | `toRumor`, then `sealRumor`, then `wrapSeal` in one operation. `GiftWrapOptions` = `plaintext` + `ephemeral`.                                        |
| `rewrapSeal(seal, targetStreamSk, targetConvKey): NostrEvent`  | Re-wrap an existing plaintext seal into another plane without re-signing (Refounding compaction). Throws for an encrypted seal.                      |

Seal choice per plane: Control and Dissolved use plaintext seals. Guestbook, channels and rekey addresses use encrypted
seals. The `wrapForTarget` helper ([helpers](./helpers#keys-and-derivation)) resolves the plane key and runs the same
three steps. It drops any build-time `created_at` and stamps the rumor at wrap time.

## Example: build and wrap a chat message by hand

```ts
import { ChatMessageFactory } from "applesauce-common/factories";
import { bindToChannel, giftWrap } from "@applesauce/concord/operations";
import { channelEpochOf, deriveConcordKeys, planeKeyFor, wrapForTarget } from "@applesauce/concord/helpers";
import type { CommunityState, JoinMaterial } from "@applesauce/concord";
import type { ISigner } from "applesauce-signers";

declare const material: JoinMaterial;
declare const state: CommunityState; // folded control state (for the channel list)
declare const signer: ISigner;
declare const channelId: string;

const keys = deriveConcordKeys(material, state.channels);

// Any Nostr kind can ride a channel: add the channel/epoch binding and the ms remainder
const epoch = channelEpochOf(keys, channelId);
const rumor = await bindToChannel(channelId, epoch)(await ChatMessageFactory.create("hello"));

// Option A: the raw operation
const key = planeKeyFor(keys, { plane: "channel", channelId });
const wrap = await giftWrap(key.sk, key.convKey, signer)(rumor);

// Option B: the helper, which also returns the rumor id and the key used
const { wrap: wrap2, rumorId } = await wrapForTarget(keys, { plane: "channel", channelId }, signer, rumor);
// Publish `wrap` to material.relays
```

A control edition is wrapped the same way, with a plaintext seal:

```ts
import { EditionFactory } from "@applesauce/concord/factories";
import { computeEditionHash, wrapForTarget } from "@applesauce/concord/helpers";
import { VSK } from "@applesauce/concord";

const content = JSON.stringify({ name: "announcements", private: false });
const eid = "ab".repeat(32); // a new random 32-byte channel id, hex
const edition = await EditionFactory.create({ vsk: VSK.CHANNEL, eid, version: 1, content });
const { wrap: controlWrap } = await wrapForTarget(keys, { plane: "control" }, signer, edition, { plaintext: true });

// Version 2 must cite version 1's hash as prevHash. A non-owner must also pass `vac` (their Grant citation).
const prevHash = computeEditionHash({ vsk: VSK.CHANNEL, eid, version: 1, content });
```

The client's admin API handles versions, `prevHash` and `vac` for you. See [the admin guide](../guide/admin) and
[the messaging guide](../guide/messaging).

## Operations

### Chat Plane

| Operation                                            | Effect                                                                                                           |
| ---------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------- |
| `bindToChannel(channelId, epoch, ms?)`               | `includeChannelBinding` plus `includeMs`. Keeps the draft's kind, so any factory's output can be bound.          |
| `includeChannelBinding(channelId, epoch)`            | Sets the `["channel", id]` and `["epoch", n]` tags.                                                              |
| `includeMs(ms?)`                                     | Sets the `["ms", 0..999]` tag and `created_at` from a single clock read (defaults to `Date.now()`).              |
| `includeMediaEncryption(entries: MediaEncryption[])` | Adds `encryption-algorithm`, `decryption-key` and `decryption-nonce` to existing `imeta` tags, matched by `url`. |
| `includeEditTarget(id)`                              | Adds the `e` tag for an edit.                                                                                    |

### Guestbook Plane

| Operation                                                          | Effect                                                                           |
| ------------------------------------------------------------------ | -------------------------------------------------------------------------------- |
| `setJoinLeave(verb: JoinLeaveVerb)`                                | Sets `content` to `"join"` or `"leave"`.                                         |
| `includeInviteAttribution(creator, label)`                         | Adds the `["invite", creator, label]` tag to a join.                             |
| `includeKickTarget(member, vac?)`                                  | Adds the `p` target and, for non-owners, the `vac` Grant citation.               |
| `includeSnapshotChunk(members, snapshotIdHex, index, count, time)` | Fills one snapshot chunk (`snap` tag, member JSON, shared `{ created_at, ms }`). |

### Control Plane

| Operation               | Effect                                                                       |
| ----------------------- | ---------------------------------------------------------------------------- |
| `includeEdition(input)` | Sets `content` and the `vsk`, `eid`, `ev`, `ep` (if `prevHash`), `vac` tags. |
| `setDissolution()`      | Dissolution tombstone: `vsk` 10, zero `eid`, empty content.                  |

### Rekey

| Operation                                              | Effect                                                 |
| ------------------------------------------------------ | ------------------------------------------------------ |
| `includeRekeyChunk(rotation, blobs, index, count, ms)` | Fills one kind 3303 chunk. Used by `buildRekeyRumors`. |

### Invites and lists

| Operation                                                                                  | Effect                                                                                         |
| ------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------- |
| `setInviteBundle(bundle, token)`                                                           | Encrypts the bundle under the token; sets `d` = `""` and `vsk` 6.                              |
| `setRevocation()`                                                                          | Empty content, `d` = `""`, `vsk` 9.                                                            |
| `setDirectInviteBundle(bundle)`                                                            | Stamps a kind 3313 rumor with the bundle JSON.                                                 |
| `wrapDirectInvite(recipient, opts?: DirectInviteWrapOptions)`                              | NIP-59 seal to a 1059 wrap with `p` and `["k", "3313"]` tags, optional NIP-40 `expiration`.    |
| `directInvite(bundle, recipient, signer?, opts?)`                                          | Full pipeline: rumor 3313, NIP-59 seal (kind 13), Direct Invite wrap.                          |
| `modifyCommunityList(apply: CommunityListOperation, signer?)`                              | Decrypt the list, apply, re-encrypt to self.                                                   |
| `joinCommunity(community)` / `leaveCommunity(id, removedAt)` / `refreshCommunity(current)` | `CommunityListOperation`s: merge in a membership, add a tombstone, replace `current` in place. |
| `modifyInviteList(apply: InviteListOperation, signer?)`                                    | Decrypt the list, apply, re-encrypt to self.                                                   |
| `mintInvite(invite)` / `revokeInvite(token, communityId)`                                  | `InviteListOperation`s: add an entry (first seen wins), add a terminal tombstone.              |

Types: `SealOptions`, `WrapOptions`, `GiftWrapOptions`, `DirectInviteWrapOptions` (`created_at?`, `expiration?`),
`MediaEncryption`, `CommunityListOperation`, `InviteListOperation`.

## Factories

| Factory                | Kind  | Statics                                                                             | Instance helpers                                                         |
| ---------------------- | ----- | ----------------------------------------------------------------------------------- | ------------------------------------------------------------------------ |
| `EditionFactory`       | 3308  | `create(input: EditionInput)`                                                       | `edition(input)`                                                         |
| `DissolutionFactory`   | 3308  | `create()`                                                                          | `dissolution()`                                                          |
| `JoinLeaveFactory`     | 3306  | `create(verb, opts?: JoinLeaveOptions)` (`ms?`, `invite?: { creator, label? }`)     | `verb(v)`, `ms(ms?)`, `invite(creator, label?)`                          |
| `KickFactory`          | 3309  | `create(member, vac?, ms?)`                                                         | `ms(ms?)`, `target(member, vac?)`                                        |
| `SnapshotFactory`      | 3312  | `create(members, snapshotIdHex, index, count, time)`                                | `chunk(...)`                                                             |
| `EditFactory`          | 3302  | `create(targetId, newText)`                                                         | `target(id)`                                                             |
| `InviteBundleFactory`  | 33301 | `create(bundle, token)`, `revoke()`, `modify(event)`                                | `bundle(bundle, token)`, `revoke()`                                      |
| `CommunityListFactory` | 13302 | `create()`, `modify(event)`                                                         | `join(c)`, `leave(id, removedAt?)`, `refresh(current)`, `pipe(...ops)`   |
| `InviteListFactory`    | 13303 | `create()`, `modify(event)`                                                         | `mintInvite(invite)`, `revokeInvite(token, communityId)`, `pipe(...ops)` |
| `DirectInviteFactory`  | 1059  | `create(bundle, recipient, signer, opts?)`: returns `Promise<signed wrap>` directly | none                                                                     |

`buildSnapshotFactories(members, snapshotIdHex, nowMs)` chunks a memberlist into `SnapshotFactory`s (400 per chunk) that
share one timestamp.

Notes:

- Rumor factories resolve to unsigned `RumorTemplate`-compatible templates. Do not call `.sign()` on them; pass them to
  `wrapForTarget` or chain `giftWrap`. `EditFactory` produces only the edit itself, so add `bindToChannel` before
  wrapping.
- `InviteBundleFactory` output is signed with the `link_signer` secret key (`finalizeEvent(template, linkSk)`), never
  the member's signer.
- `CommunityListFactory` and `InviteListFactory` decrypt and re-encrypt with the signer passed to `.sign(signer)`. The
  signer needs NIP-44. Importing `/factories` registers the hidden-content encryption these need
  ([entrypoints](./entrypoints#import-side-effects)).

```ts
import { CommunityListFactory } from "@applesauce/concord/factories";
import type { CommunityListCommunity } from "@applesauce/concord";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { ISigner } from "applesauce-signers";

declare const signer: ISigner; // needs nip44
declare const existing: NostrEvent | undefined; // the user's current kind 13302, if any
declare const entry: CommunityListCommunity;

const signed = await (existing ? CommunityListFactory.modify(existing) : CommunityListFactory.create())
  .join(entry)
  .sign(signer);
```
