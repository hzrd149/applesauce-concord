# Operations and factories

`@applesauce/concord/operations` holds composable `EventOperation`s. `@applesauce/concord/factories` holds the
`EventFactory` subclasses that chain those operations onto blank templates. Both follow the applesauce factory pattern:
a factory is a `Promise` of a template (applesauce-core v7 `EventFactory`), operations are `(draft) => draft` steps, and
`.sign(signer)` produces a signed event.

Operations sit on top of [helpers](./helpers) (codecs, key math) and factories sit on top of operations. Nothing here
talks to relays, verifies authority or persists keys. Use these layers when you need to build or inspect a single rumor
or document yourself: custom publish pipelines, tests, bots, or protocol tooling. For normal app work,
`ConcordCommunity` and its admin, invite and private-channel engines in `/client` call these for you and add version
tracking, `vac` citations, rank checks and durable key commits ([the client guide](../guide/client)). See
[entrypoints](./entrypoints#how-the-layers-fit-together) for the full layering.

## Two kinds of output

### Plane rumors (inside the wrap)

- Built by: `EditionFactory`, `DissolutionFactory`, `JoinLeaveFactory`, `KickFactory`, `SnapshotFactory`, `EditFactory`,
  applesauce-common factories plus `bindToChannel`.
- Signed by: never signed directly. Seal with the author's key and wrap with the plane's stream key (`giftWrap` or
  `wrapForTarget`).

### Documents outside the wrap

- Built by: `CommunityListFactory` (legacy 13302, deprecated and read/import-only), `InviteListFactory` (13303),
  `InviteBundleFactory` (33301), `DirectInviteFactory` (1059).
- Signed by: ordinary signed events, using the user's signer, or the throwaway `link_signer` key for bundles.

## The envelope

A durable plane event is: kind 1059 wrap (signed by the plane's derived stream key, NIP-44 under `convKey`, decoy `p`
tag) around a seal (signed by the author's real key) around an unsigned rumor.

- `toRumor(signer?)`: template to unsigned rumor (pubkey + id). Re-exported from applesauce-common's `GiftWrap.toRumor`.
- `sealRumor(convKey, signer?, opts?: SealOptions)`: rumor to seal. Default encrypted (kind 20013).
  `{ plaintext: true }` gives kind 20014, which survives a re-wrap. Throws without a signer.
- `wrapSeal(streamSk, convKey, opts?: WrapOptions)`: seal to wrap. `ephemeral` gives kind 21059. `created_at` overrides
  the time. `ephemeralSk` fixes the decoy `p` key so you can delete the wrap later.
- `giftWrap(streamSk, convKey, signer?, opts?: GiftWrapOptions)`: `toRumor`, then `sealRumor`, then `wrapSeal` in one
  operation. `GiftWrapOptions` = `plaintext` + `ephemeral`.
- `rewrapSeal(seal, targetStreamSk, targetConvKey): NostrEvent`: re-wrap an existing plaintext seal into another plane
  without re-signing (Refounding compaction). Throws for an encrypted seal.

Seal choice per plane: Control and Dissolved use plaintext seals. Guestbook, channels and rekey addresses use encrypted
seals. `wrapForTarget` chooses the required type automatically and rejects a conflicting explicit `plaintext` option.
The `wrapForTarget` helper ([helpers](./helpers#keys-and-derivation)) resolves the plane key and runs the same three
steps. A rumor with a valid `ms` tag keeps the `created_at` stamped together with it, so `created_at * 1000 + ms` stays
the true send time; any other rumor is stamped at wrap time. A durable Chat message whose timer has already run out by
then is refused with `MessageAlreadyExpiredError` before anything is signed, and one whose timer runs out while the
signer works is refused after signing, so no expired wrap is returned.

`ConcordKeys.control` is a `ControlKey` read descriptor: `pk` and `convKey` are always available; `signing` is present
only when the control signing secret is held. Raw control wrapping uses `control.signing.sk` with `control.convKey`.
Prefer `wrapForTarget`, which refuses with `control signing capability unavailable` before author signer I/O when
signing is absent. Other planes still expose complete `GroupKey` values. Legacy material with neither split field
retains its historical control signing derivation; explicit split read material never falls back to it.

Every nested rumor and serialized seal is limited to 65,535 UTF-8 bytes (CORD-02 Appendix B), including plaintext
Control seals and rewraps. Builders throw before encrypting an oversized layer; readers refuse it. The full envelope can
hit an outer layer's limit before its rumor reaches that size. Generic `giftWrap` and `sealRumor` still support both
seal types; plane-aware publishing enforces the Concord policy. Self-encrypted list operations and invite bundle
builders enforce the same plaintext ceiling without truncation. This limit differs from the new Community List format's
65,536-byte final-event ceiling; the fragmented Community List is written by `client.communityListSync`, the single-list
`CommunityListFactory` is deprecated, and a failed client list save stays dirty for recovery.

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

- `bindToChannel(channelId, epoch, ms?)`: `includeChannelBinding` plus `includeMs`. Keeps the draft's kind, so any
  factory's output can be bound.
- `includeChannelBinding(channelId, epoch)`: sets the `["channel", id]` and `["epoch", n]` tags.
- `includeMs(ms?)`: sets the `["ms", 0..999]` tag and `created_at` from a single clock read (defaults to `Date.now()`).
- `includeMediaEncryption(entries: MediaEncryption[])`: adds `encryption-algorithm`, `decryption-key` and
  `decryption-nonce` to existing `imeta` tags, matched by `url`.
- `includeEditTarget(id, kind?)`: adds the `e` tag for an edit, plus a `["k", kind]` tag when a kind is given (9, 1111,
  or 11 for an old thread root). Readers never require `k`.
- `includeSubject(title)`: sets the one `["subject", title]` tag of a forum post (CORD-03 §3), replacing any earlier
  one. The title is written verbatim; omit the operation for a blank title and check the 256-byte cap with
  `assertSubject`.

### Guestbook Plane

- `setJoinLeave(verb: JoinLeaveVerb)`: sets `content` to `"join"` or `"leave"`.
- `includeInviteAttribution(creator, label?)`: adds the `["invite", creator, label]` tag to a join (`label` defaults to
  `""`).
- `includeKickTarget(member, vac?)`: adds the `p` target and, for non-owners, the `vac` Grant citation.
- `includeSnapshotChunk(members, snapshotIdHex, index, count, time)`: fills one snapshot chunk (`snap` tag, member JSON,
  shared `{ created_at, ms }`).

### Control Plane

Factories compose unsigned Grant JSON, including optional recipient-only `control_wrap`; they perform no pairwise
encryption or authority checks. Use the client `grantRoles` API for staff delivery: it encrypts the fixed epoch/root
payload with the authenticated author's NIP-44 signer and checks current supported Roles, authority and strict rank.
Manual consumers must preserve those checks and validate delivery before adopting keys; see
[Staff signing capability](../guide/admin#staff-signing-capability).

- `includeEdition(input)`: sets `content` and the `vsk`, `eid`, `ev`, `ep` (if `prevHash`), `vac` tags.
- `setDissolution(communityId)`: chainless dissolution tombstone with `vsk` 10, community-bound `eid` and empty content.

### Rekey

`buildRefounding` requires current verified state and held control signing capability. Fresh base rotations mint an
independent read root and control root: ordinary recipients receive 104-byte records with `control_pk`; current staff
receive 136-byte records including `control_root`. A caller's keep list selects recipients but does not classify staff.
The historical 72-byte base form remains readable and authentic saved legacy operations retry their original signed
bytes; new base writes use split forms. Channel rekeys retain their independently scoped 72-byte format.

The client awaits common relay majority and a successful root-confirmed save before compaction, then saves the complete
material before exposing keys and state. Custom storage must fulfill its own durability contract; an in-memory adapter
only demonstrates ordering. See [Refounding](../guide/admin#refounding) and
[material commits](../guide/storage#material-commit-contract).

- `includeRekeyChunk(rotation, blobs, index, count, ms?)`: fills one kind 3303 chunk. Used by `buildRekeyRumors`.

### Invites and lists

- `setInviteBundle(bundle, token)`: encrypts the bundle under the token; sets `d` = `""` and `vsk` 6.
- `setRevocation()`: empty content, `d` = `""`, `vsk` 9.
- `setDirectInviteBundle(bundle)`: stamps a kind 3313 rumor with the bundle JSON.
- `wrapDirectInvite(recipient, opts?: DirectInviteWrapOptions)`: NIP-59 seal to a 1059 wrap with `p` and `["k", "3313"]`
  tags, optional NIP-40 `expiration`.
- `directInvite(bundle, recipient, signer?, opts?)`: full pipeline: rumor 3313, NIP-59 seal (kind 13), Direct Invite
  wrap.
- `modifyCommunityList(apply: CommunityListOperation, signer?)`: decrypt the list, apply, re-encrypt to self.
- `joinCommunity(community)` / `leaveCommunity(id, removedAt)` / `refreshCommunity(current)`: `CommunityListOperation`s
  that merge in a membership, add a tombstone, and replace `current` in place, respectively.
- `modifyInviteList(apply: InviteListOperation, signer?)`: decrypt the list, apply, re-encrypt to self.
- `mintInvite(invite)` / `revokeInvite(token, communityId)`: `InviteListOperation`s that add an entry (first seen wins)
  and add a terminal tombstone, respectively.

`modifyCommunityList` and `modifyInviteList` rely on the hidden-content encryption registration for kinds 13302 and
13303; importing `/operations` performs it ([import side effects](./entrypoints#import-side-effects)).

Types: `SealOptions`, `WrapOptions`, `GiftWrapOptions`, `DirectInviteWrapOptions` (`created_at?`, `expiration?`),
`MediaEncryption`, `CommunityListOperation`, `InviteListOperation`.

## Factories

- `EditionFactory` (kind 3308)
  - Statics: `create(input: EditionInput)`
  - Instance helpers: `edition(input)`
- `DissolutionFactory` (kind 3308)
  - Statics: `create()`
  - Build with `DissolutionFactory.create(communityId)`; instance helper: `dissolution(communityId)`
- `JoinLeaveFactory` (kind 3306)
  - Statics: `create(verb, opts?: JoinLeaveOptions)` (`ms?`, `invite?: { creator, label? }`)
  - Instance helpers: `verb(v)`, `ms(ms?)`, `invite(creator, label?)`
- `KickFactory` (kind 3309)
  - Statics: `create(member, vac?, ms?)`
  - Instance helpers: `ms(ms?)`, `target(member, vac?)`
- `SnapshotFactory` (kind 3312)
  - Statics: `create(members, snapshotIdHex, index, count, time)`
  - Instance helpers: `chunk(...)`
- `EditFactory` (kind 3302)
  - Statics: `create(targetId, newText, targetKind?)`
  - Instance helpers: `target(id, kind?)`
- `InviteBundleFactory` (kind 33301)
  - Statics: `create(bundle, token)`, `revoke()`, `modify(event)`
  - Instance helpers: `bundle(bundle, token)`, `revoke()`
- `CommunityListFactory` (legacy kind 13302, deprecated: read/import-only)
  - Statics: `create()`, `modify(event)`
  - Instance helpers: `join(c)`, `leave(id, removedAt?)`, `refresh(current)`, `pipe(...ops)`
- `InviteListFactory` (kind 13303)
  - Statics: `create()`, `modify(event)`
  - Instance helpers: `mintInvite(invite)`, `revokeInvite(token, communityId)`, `pipe(...ops)`
- `DirectInviteFactory` (kind 1059)
  - Statics: `create(bundle, recipient, signer, opts?)`, which returns `Promise<signed wrap>` directly
  - Instance helpers: none

`buildSnapshotFactories(members, snapshotIdHex, nowMs)` chunks a memberlist into `SnapshotFactory`s (400 per chunk) that
share one timestamp, and every chunk `includeRekeyChunk` fills stamps `created_at` and its `ms` tag from one clock read
too.

Notes:

- Rumor factories resolve to unsigned `RumorTemplate`-compatible templates. Do not call `.sign()` on them; pass them to
  `wrapForTarget` or chain `giftWrap`. `EditFactory` produces only the edit itself, so add `bindToChannel` before
  wrapping.
- `InviteBundleFactory` output is signed with the `link_signer` secret key (`finalizeEvent(template, linkSk)`), never
  the member's signer.
- `CommunityListFactory` is deprecated and builds only the legacy kind 13302 list. Do not publish its output alongside
  the kind 33302 fragments the client writes: the client never dual-writes a 13302 list, and a second writer can
  resurrect memberships another device left. Read memberships with `client.memberships$`.
- `CommunityListFactory` and `InviteListFactory` decrypt and re-encrypt with the signer passed to `.sign(signer)`. The
  signer needs NIP-44. Importing `/factories` registers the hidden-content encryption these need
  ([entrypoints](./entrypoints#import-side-effects)).

```ts
import { CommunityListFactory } from "@applesauce/concord/factories";
import type { CommunityListCommunity } from "@applesauce/concord";
import type { NostrEvent } from "applesauce-core/helpers/event";
import type { ISigner } from "applesauce-signers";

declare const signer: ISigner; // needs nip44
declare const existing: NostrEvent | undefined; // the user's legacy kind 13302 list, if any (import only)
declare const entry: CommunityListCommunity;

const signed = await (existing ? CommunityListFactory.modify(existing) : CommunityListFactory.create())
  .join(entry)
  .sign(signer);
```
