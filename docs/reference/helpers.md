# Helpers

`@applesauce/concord/helpers` is the pure protocol core: key derivation, the envelope codec, permission math, the
control and guestbook folds, the list CRDTs, invite codecs and the rekey codec. It does no network I/O and holds no
client state. Envelope decoders return `null` on rejected input; low-level key and binary codecs can throw on invalid
arguments. The folds are total, so one malformed event cannot abort a fold.

Protocol behavior is pinned to CORD revision `f84d55523593688c70c1b1a1b765992103157f1b` (CORD-01 to CORD-08). CORD-07
covers key derivation and ephemeral transport only; see the [Audio and video guide](../guide/audio-video).

Most apps never call these directly: the client in `/client` runs every flow below. Reach for this barrel when you build
your own sync or storage, render protocol data without the client, or test against the wire format. See
[entrypoints](./entrypoints#how-the-layers-fit-together) for how the layers relate.

Protocol types (`JoinMaterial`, `CommunityState`, `DecodedEvent`, `Role`, ...) and the `PERM`/`VSK` constants are
exported from the root `@applesauce/concord`, not from this barrel. See [entrypoints](./entrypoints). Kind constants are
listed in [kinds](./kinds).

## Examples

### Derive keys and fold the Control Plane

```ts
import { deriveConcordKeys, foldControl } from "@applesauce/concord/helpers";
import { decodeReceivedWrap } from "@applesauce/concord/client";
import type { DecodedEvent, JoinMaterial } from "@applesauce/concord";
import type { NostrEvent } from "applesauce-core/helpers/event";

declare const material: JoinMaterial; // from an invite bundle or the Community List
declare const wraps: NostrEvent[]; // kind 1059 events fetched from material.relays

// 1. Key state for the current epoch. Channels come from the control fold, so start with [].
const keys = deriveConcordKeys(material, []);
const filter = { kinds: [1059], authors: [keys.control.pk] };

// 2. Decode the wraps addressed to the control plane
const control: DecodedEvent[] = [];
for (const wrap of wraps) {
  const plane = keys.planes.get(wrap.pubkey);
  if (plane?.type !== "control") continue;
  const decoded = decodeReceivedWrap(wrap, plane); // verifies current wire bytes and control seal/kind bindings
  if (decoded) control.push(decoded);
}

// 3. Fold, then re-derive with the folded channels (pass `keys` as `prior` to keep old addresses)
const state = foldControl(control, material);
const withChannels = deriveConcordKeys(material, state.channels, keys);
```

`foldControl` leaves `members` empty and `dissolved` false. Members come from `foldMembers` over the Guestbook. The
dissolved flag comes from the dissolved plane. `isDissolution(rumor, material)` checks the exact chainless binding of an
already authenticated owner-signed tombstone; use `decodeReceivedWrap` to authenticate the envelope first.
`hasGenesisAnchor(material, events)` reports whether authenticated Control Plane events prove the delivered root
(CORD-05 §1): the owner's metadata edition bound to the community at epoch 0, or a bound metadata edition plus an
owner-signed edition on a rotated plane. Trust a `false` only after a complete read. `ConcordCommunityStateModel`
combines the control and guestbook folds ([models](./models)).

For a custom relay loader, verification must guard the loader's store insertion before emission. The public
`syncAuthors(ctx, authors, planes)` does this for NIP-77 and paged REQ. For a manual request without canonical wire
storage, decode and verify before appending either diagnostic records or rumors. Complete every plane before advancing
an epoch. See [manual receive and authentication](../guide/client#relay-authentication).

### Permission checks

```ts
import { canActOn, hasPerm, permNames, resolveStanding } from "@applesauce/concord/helpers";
import { PERM } from "@applesauce/concord";
import type { CommunityState, Role } from "@applesauce/concord";

declare const state: CommunityState;
declare const me: string;
declare const target: string;

const roles = new Map<string, Role>(state.roles.map((r) => [r.role_id, r]));
const actor = resolveStanding(me, state.material.owner, roles, state.grants);
const victim = resolveStanding(target, state.material.owner, roles, state.grants);

canActOn(actor, victim, PERM.KICK); // holds the bit AND strictly outranks (lower position); owner always true
hasPerm(actor.permissions, PERM.MANAGE_CHANNELS | PERM.MANAGE_ROLES); // all-of, never any-of
permNames(actor.permissions); // ["MANAGE_CHANNELS", ...] for display
```

Lower `position` means more authority. The owner is position 0 and holds every bit. A member with no roles sits at
`0xffffffff`. Equal ranks cannot act on each other.

`resolveStanding` and `canActOn` perform roster math. Enforcement also needs verified current support and an exact
historical Grant citation: use `vacVerifier` below, or the community's `standingOf`/`canDo` methods. A historical Grant
that once supplied a permission cannot authorize an actor who has since lost it.

### Build and open an invite bundle

```ts
import {
  buildInviteBundle,
  buildInviteLink,
  inviteBundleExpiryFromSeconds,
  isInviteBundleExpired,
  newInviteToken,
  parseInviteLink,
  STOCK_RELAYS,
  unlockInviteBundle,
  validateInviteBundle,
} from "@applesauce/concord/helpers";
import { InviteBundleFactory } from "@applesauce/concord/factories";
import type { JoinMaterial } from "@applesauce/concord";
import { finalizeEvent, type NostrEvent } from "applesauce-core/helpers/event";
import { generateSecretKey, getPublicKey } from "applesauce-core/helpers/keys";
import { unixNow } from "applesauce-core/helpers/time";

declare const material: JoinMaterial;
declare const bundleEvent: NostrEvent; // kind 33301 by parsed.linkSigner, d = ""

// Mint: the bundle is signed by a throwaway link_signer key, not the member
const token = newInviteToken();
const linkSk = generateSecretKey();
const bundle = buildInviteBundle(material, {
  label: "friends",
  expires_at: inviteBundleExpiryFromSeconds(unixNow() + 7 * 86400), // the wire field is Unix ms
});
const signed = finalizeEvent(await InviteBundleFactory.create(bundle, token), linkSk);
const url = buildInviteLink("https://app.example.com", getPublicKey(linkSk), token, STOCK_RELAYS);

// Open: decrypt, then ALWAYS validate (decrypted JSON is attacker-controlled)
const parsed = parseInviteLink(url);
const valid = validateInviteBundle(unlockInviteBundle(bundleEvent, parsed.token));
if (!valid) throw new Error("invalid invite");
if (isInviteBundleExpired(valid, unixNow())) throw new Error("invite expired");
```

A link only makes the community Public once the creator also registers the `link_signer` pubkey in their invite registry
edition (`VSK.INVITE_REGISTRY`). The client does this for you; see [the invites guide](../guide/invites).

`buildInviteBundle` retains a supplied split `control_pk` and grants member read material to both public and direct
invites. It excludes current and historical control roots and derived signing capabilities; selected channel history is
copied through explicit member fields. `InviteBundle` excludes private `control_root` fields from its type. Validation
rejects malformed split addresses and rebuilds nested legacy history through the existing allowlist.

## Keys and derivation

Stream keys derive from `JoinMaterial` (CORD-02 Appendix A). A `GroupKey` is `{ sk, pk, convKey }`: `pk` is the on-wire
wrap author (the stream address), `sk` signs wraps, and `convKey` is the NIP-44 self-ECDH conversation key.

- `controlKeyFor(material): ControlKey`: Resolves `{ pk, convKey, signing? }` from canonical community identity, read
  root and epoch. Split material supplies `control_pk`; members omit `control_root` and receive no `signing` field.
  Staff supply a matching independent `control_root`. Encrypt with the descriptor's `convKey` and sign wraps with
  `signing.sk`; the signer's own conversation key is distinct. Invalid coordinates, roots and epochs throw. Material
  with neither split field retains its historical address and signing capability.
- `controlSignerGroupKey(controlRoot, communityId, epoch): GroupKey`: Derives the independent staff wrap signer using
  `concord/control-signer` (CORD-02 §5 / Appendix A). New helper and client communities mint independent read and staff
  signing roots. Ordinary client joins retain the control read address and receive no staff root.

- `deriveConcordKeys(material, channels, prior?): ConcordKeys`: Full key state at the current epoch: `material`,
  `control`, `guestbook`, `dissolved`, `nextBaseRekey`, `channels`, `channelEpochs`, and `planes` (stream pubkey to
  `PlaneInfo`). `prior` keeps older plane addresses so history decodes.
- Both primary derivation APIs expose `control: ControlKey` with optional `signing`; all other planes remain `GroupKey`.
  Control reads and relay subscriptions require no control signer. Relay authentication requests only signing keys
  actually held by that community instance, including retained historical signers.
- `deriveKeys(material, channels): CommunityKeys`: Lighter variant: `{ control, guestbook, channels }`.
- `channelKeyFor(material, channel): GroupKey | null`: Chat Plane key for one channel; `null` for a private channel you
  hold no key for.
- `hasChannelKey(material, channelId): boolean`: Whether `material.channels` holds a key for the id.
- `channelEpochOf(keys, channelId): number`: Epoch a channel's key derives at (its own for private, `root_epoch` for
  public). Needed for the channel binding tag.
- `planeKeyFor(keys, target: WrapTarget): GroupKey`: Resolve `{ plane: "control" | "guestbook" | "dissolved" }` or
  `{ plane: "channel", channelId }` to its key. Throws `unknown channel`, or `control signing capability unavailable`
  when control has no signer. The returned control key combines the held signer with the descriptor's read `convKey`.
- `wrapForTarget(keys, target, author: ISigner, rumor, opts?)`: Seal and wrap a `RumorTemplate` for a plane. Returns
  `{ wrap, rumorId, key }`. `opts`: `plaintext`, `ephemeral`, `ephemeralSk`, `assertCurrent` (called between signer
  awaits; throw to abort), `messageExpiration` (the community timer in seconds). A rumor carrying a valid `ms` tag keeps
  the `created_at` stamped together with it (by `includeMs`, `bindToChannel`, the guestbook factories and the snapshot
  chunk operation), so `created_at * 1000 + ms` stays the true send time; any other rumor is stamped at wrap time. A
  durable Chat message's `expiration` is recomputed from the kept `created_at` plus the timer, and the call throws
  `MessageAlreadyExpiredError` (with the `expiration` it would have carried) when that moment has already passed: before
  signing anything, and again after the last signer call, so a slow signer never yields an expired wrap to publish.
  Missing control signing capability rejects before author signing, local echo, authentication or publication.
- `addChannelKey(keys, channelId, name): ConcordKeys`: Mint a fresh private-channel key into `material.channels`
  (immutable update).
- `deriveChannelKeys(material, channel: ChannelKey): ChannelKeys`: Every address a private-channel holder listens on:
  `current`, `held` epochs, `nextRekey`, `planes`.
- `verifyOwner(material): boolean`: Owner proof (CORD-02 Appendix A.4):
  `community_id == sha256(utf8("concord/community") || owner_xonly_bytes[32] || owner_salt_bytes[32])`. Decode the
  hexadecimal owner and salt to bytes before hashing; `communityId(owner, saltBytes)` computes this commitment.
- `createCommunity({ ownerPubkey, name, description?, relays }): Promise<Genesis>`: Found a community: returns
  `{ material, generalChannelId, controlRumors, guestbookRumors }` to wrap and publish. Enforces the name/description
  byte caps.
- `voiceKeysFor(material, channel): VoiceKeys | null`: Voice room keypair and media root for a channel (CORD-07).
- **Types**: `ConcordKeys`, `CommunityKeys`, `ChannelKeys`, `PlaneInfo` (`type`: `control`, `guestbook`, `channel`,
  `dissolved` or `rekey`; `convKey`, `channelId?`, `epoch?`, `communityId?`, `owner?`; dissolution decoding requires
  both identity fields), `ControlKey`, `ControlKeyMaterial`, `GroupKey`, `WrapTarget`, `Genesis`, `VoiceKeys`.

`ControlKey.signing` is optional and must be narrowed before registration with `StreamSigners`. The descriptor's `pk` is
the read filter coordinate; its `convKey` decrypts traffic independently of the held signer. An explicit split
coordinate with no root never falls back to legacy signing. Only absence of both split fields selects legacy mode;
public `buildChain` from `/client` preserves that distinction for every historical root.

```ts
import { type ControlKey, deriveConcordKeys } from "@applesauce/concord/helpers";
import { buildChain, StreamSigners } from "@applesauce/concord/client";
import type { JoinMaterial } from "@applesauce/concord";

declare const material: JoinMaterial;
const signers = new StreamSigners();
for (const epochMaterial of buildChain(material)) {
  const keys = deriveConcordKeys(epochMaterial, []);
  const control: ControlKey = keys.control;
  signers.register(control.signing ? [control.signing] : []);
  const readFilter = { kinds: [1059], authors: [control.pk] };
  const waitForAuth = readFilter.authors.filter((pk) => signers.get(pk) !== undefined);
  // Use these with a completing fetch; finish all planes before the next epoch.
}
```

Current verified staff authority alone cannot supply a missing signing root. `planeKeyFor` and `wrapForTarget` refuse
before author signer I/O until valid own-Grant delivery enables the held signer. The client checks authenticated author,
selected current staff Grant, payload length/epoch and derived public key, and persists before exposure. Invalid
delivery leaves reads and held keys unchanged. See [promotion](../guide/admin#grants) and
[private device persistence](../guide/storage).

## Crypto primitives

Low-level CORD-02 Appendix A derivations. Most apps only need `deriveConcordKeys`.

- `concordHkdf(secret, label, id?, epoch?, extraInfo?): Uint8Array`: A.1 HKDF-SHA256 with the Concord info layout.
- `groupKey(label, secret, id, epoch?): GroupKey`: A.2 label output normalized into a secp256k1 keypair plus `convKey`.
- `communityId(ownerXonlyHex, ownerSalt): Uint8Array`: A.4 `community_id` commitment.
- `epochKeyCommitment(prevEpoch, prevKey): Uint8Array`: A.5 commitment used by rekey continuity.
- `controlGroupKey(root, communityId, epoch)` / `guestbookGroupKey(...)`: Community-derived read key and Guestbook key.
  The first supplies the legacy control signer/address only for legacy material. Use `controlKeyFor` for a split
  descriptor and held address; its read derivation's public key is not the split subscription coordinate.
- `channelGroupKey(secret, channelId, epoch)`: Channel key (`secret` = channel key or `community_root`).
- `dissolvedGroupKey(communityId)`: Dissolution tombstone address (no epoch; stable across Refoundings).
- `baseRekeyGroupKey(priorRoot, communityId, newEpoch)` / `channelRekeyGroupKey(priorRoot, channelId, newEpoch)`: Rekey
  listen addresses (CORD-06).
- `grantLocator(communityId, member)` / `banlistLocator(communityId)` / `inviteLinksLocator(communityId, creator)`:
  Derived `eid` coordinates for Grant, Banlist and invite Registry editions.
- `recipientLocator(rotator, recipient, scopeId, epoch): string`: Rekey blob locator.
- `inviteBundleKey(token): Uint8Array`: Bundle decrypt key from the link token.
- `editionHash(entityId, version, prev, contentBytes): string`: Raw edition hash; prefer `computeEditionHash`.
- `voiceGroupKey`, `voiceMediaKey`, `voiceSenderKey(mediaKey, identity)`: CORD-07 voice derivations.
- `sha256Hex(bytes): string`: Convenience SHA-256 hex.
- `GroupKey` (type): `{ sk: Uint8Array; pk: string; convKey: Uint8Array }`.

## Envelope (gift wrap) decoding

Building wraps lives in [operations](./operations-factories) (`giftWrap`, `sealRumor`, `wrapSeal`). These helpers read
them back.

- `decodeWrap(wrap, convKey): DecodedEvent | null`: Wrap to `{ rumor, author, wrapId, sealKind, ms, seal }`. Verifies
  the seal signature and the author binding.
- `decodeWrapCached(wrap, convKey)`: Same, memoized on the wrap instance (pass the instance returned by
  `eventStore.add`).
- `getDecodedWrap(wrap): DecodedEvent | null | undefined`: The memoized result, if a decode was attempted.
- `getWrapSeal(wrap, convKey)` / `getSealRumor(seal, convKey)` / `getWrapRumor(wrap, convKey)`: Step-by-step decode, no
  memoization.
- `splitTime(nowMs?): { created_at, ms }`: Split a JS ms timestamp into seconds and the `ms` remainder.
- `rumorMs(rumor): number`: Full ms ordering time (`created_at * 1000 + ms`).
- `parseMs(tag): number | null`: Strict `ms` tag parser (canonical integer 0..999).
- `hasMalformedMs(rumor): boolean`: `ms` tag present but invalid. Membership folds drop these.
- `checkChatBinding(tags, channelId, epoch): boolean`: Chat rumor's `channel`/`epoch` tags match the key that opened it.
  Drop rumors that fail.
- `BACKFILL_KINDS`: `[1059]`: kinds a history backfill should request.

## Permissions

`PERM` bits (from the root): `MANAGE_ROLES` 1, `MANAGE_CHANNELS` 2, `MANAGE_METADATA` 4, `KICK` 8, `BAN` 16,
`MANAGE_MESSAGES` 32, `CREATE_INVITE` 64, `VIEW_AUDIT_LOG` 256, `MENTION_EVERYONE` 512, `PIN_MESSAGES` 2048 (all
`bigint`; bits 7 and 10 unused). `ADMIN_PERMS` is the union of every bit except `PIN_MESSAGES`, which it omits
deliberately: a Role granted everything today does not inherit a later permission (CORD-04 §3), so adding the bit would
silently give editorial power to every role built from the constant. Grant it explicitly with
`ADMIN_PERMS | PERM.PIN_MESSAGES` or a curator role; see
[Granting `PIN_MESSAGES`](../guide/admin#granting-pin-messages).

- `resolveStanding(member, owner, roles, grants): Standing`: `{ permissions, position, isOwner, roleIds }`. Deleted
  roles confer nothing.
- `canActOn(actor, target, required): boolean`: Owner, or holds `required` and strictly outranks.
- `hasPerm(perms, perm): boolean`: All bits in `perm` are set.
- `isCurrentStaff(state, member): boolean`: Intrinsic owner or any staff bit through current verified, unbanned,
  unsuspended owner-rooted support. Missing or mismatched verification fails closed for non-owners.
- `isStaffPermissionMask(permissions): boolean`: Any of `MANAGE_ROLES`, `MANAGE_CHANNELS`, `MANAGE_METADATA`, `BAN`,
  `CREATE_INVITE` or `PIN_MESSAGES` is set (CORD-04 §3). `PIN_MESSAGES` is bit 11 and is the permission to edit a
  channel's Pin List.
- `encodeControlRootDelivery(root, epoch): string`: Standard base64 of exactly eight big-endian epoch bytes followed by
  the 32-byte control root. Requires a nonnegative safe-integer epoch.
- `decodeControlRootDelivery(plaintext): { epoch, controlRoot } | null`: Rejects malformed/noncanonical base64,
  incorrect byte lengths and unsafe epochs. Decoding alone does not authorize adoption.
- `permNames(perms): PermName[]`: Names of the set bits.
- `parsePermissions(value): bigint`: Role's decimal `permissions` string to bits; `0n` when unparseable.
- `refoundAuthority(state, requiredPerm = PERM.BAN, target?): (rotator) => boolean`: Owner or a currently unbanned
  holder of every required bit through verified, unsuspended Grant/Role support. `target` additionally requires strict
  rank; channel rotation passes `PERM.MANAGE_CHANNELS`.
- `vacVerifier(state, requiredPerm, target?): (rotator, vac, actionTarget?) => boolean`: Checks a non-owner's Grant
  citation (`vac`) and current permission. The citation must name the actor's exact historically authorized Grant
  coordinate, version and edition hash. Matching bytes from an unauthorized rumor are insufficient. Missing
  verification, bans, revoked permissions or suspended support deny non-owners; the owner is intrinsically exempt.
  Supply `target` (or the returned predicate's per-action `actionTarget`) to require strict current target rank and
  reject suspended target support. Omitting a target checks permission only; callers must still enforce any
  action-specific target rank.
- `Standing` (type): Resolved roster standing.

## Control Plane fold and editions

`foldControl` skips malformed candidates individually, preserving valid surrounding state and retaining no head or
authority from rejected documents. Permission masks accept canonical unsigned decimal strings through the u64 maximum
and legacy nonnegative safe-integer numbers. An omitted `ev` defaults to version 1; supplied `ev` and `vsk` tags must
use canonical unsigned decimal strings without leading zeros. Versions must be positive safe integers: the current
number-based reader rejects values above `Number.MAX_SAFE_INTEGER` before hashing.

- `foldControl(events: DecodedEvent[], material: JoinMaterial, previous?: ControlVerification): CommunityState`:
  Authority and document eligibility are checked before the lowest rumor ID breaks a same-version tie. Resolves finite
  owner-rooted delegation without a depth cap, retracts unsupported descendants after revocation, and denies unresolved
  support cycles. Fills `metadata`, `channels` (including deleted), `roles`, `grants`, `banlist`, `inviteLinks`, `heads`
  and `controlVerification`. Banned authors are excluded before selecting editions; surviving authorized alternatives
  remain eligible when retained history is refolded.
- `computeEditionHash(input: Omit<EditionInput, "vac">): string`: The hash the next edition's `ep` (`prevHash`) must
  cite.
- `resolveEditionPin(editions, pin: EditionPin): EditionPinResult`: Resolve a `[eid, version, hash]` citation:
  `matched`, `missing`, `mismatch` or `malformed`.
- `MAX_ROLES`: 100: only the 100 lowest `role_id`s among the authorized Roles fold.
- `PAUSE_SIGNAL_ID`, `MAX_PAUSE_SECONDS`, `activePause(state, nowSeconds)`, `signalLocator(communityId, signalId)`:
  Armada's community pause (vsk 12, `VSK.SIGNALS`), folded into `CommunityState.pause` when signed by a
  `MANAGE_CHANNELS` holder; `activePause` returns it while `paused` and before `until`.
- `CHANNEL_METADATA_FOLD_RULES`, `CHANNEL_KEY_FOLD_DISPOSITION`, `CHANNEL_KEY_STRIPPED_FIELDS`: Per-field channel
  validation tables. Unknown channel fields are preserved; key-material fields (`id`, `key`, `epoch`, `held`) are
  stripped.
- **Types**: `EditionInput` (`vsk`, `eid`, `version`, `prevHash?`, `content`, `vac?`), `EditionPin`, `EditionPinResult`,
  `ChannelFieldGuard`, `ChannelFieldRule`, `ChannelMetadataDeclared`, `ChannelMetadataFoldRules`,
  `ChannelKeyFoldDisposition`, `DeclaredKeysOf`.

### Edition lineage

`classifyEditionLineage` and `editionAdditions` answer "did a concurrent sibling displace my edition?" before a duty
re-applies or refreshes anything
([CORD-04 §1](https://github.com/concord-protocol/concord/blob/f84d55523593688c70c1b1a1b765992103157f1b/04.md) edition
chains, §4 concurrent Banlist edits). Both are pure and total. Every retained edition is re-hashed with
`computeEditionHash` rather than trusted, so a forged `ep` link is ignored.

- `classifyEditionLineage(own: EditionRef, head: EditionRef, retained: Iterable<EditionRecord>, options?: EditionLineageOptions): EditionLineage`:
  Walks from the head down through `prevHash` links. `head` can be a `VerifiedControlHead`. The own edition itself need
  not be retained. The outcomes are:
  - `{ kind: "ancestor", depth }`: the head's chain passes through `own`; nothing was displaced.
  - `{ kind: "lost-sibling", depth }`: the head's chain provably excludes `own` (same version with a different hash, or
    a divergence below the head).
  - `{ kind: "unknown", reason, depth }`: undecidable, so do nothing. Reasons are `malformed`, `entity-mismatch`,
    `head-behind` (own is newer than the head), `depth-cap` and `predecessor-missing` (a compacted or unretained link).
- `editionAdditions<T>(own: EditionRecord, retained: Iterable<EditionRecord>, parse, key?): EditionAdditions<T>`: The
  items `own` added over its predecessor. `predecessor` is `found` (items are the delta), `first` (every item),
  `missing` (predecessor not retained, no items) or `malformed`. `key` defaults to the string itself, or canonical JSON
  for other values.
- `walkEditionChain(head: EditionRef, retained: Iterable<EditionRecord>, options?: EditionChainOptions): EditionChain`:
  Returns the head's chain from `options.minVersion` (default 1, clamped to the head) up to the head, in ascending
  version order, as `links` of `{ version, hash, prevHash?, content }`. Every link is re-hashed with
  `computeEditionHash` and followed only when its hash matches the `ep` its child cited. A missing or mismatched link, a
  walk deeper than `options.maxDepth`, or malformed input gives `{ links: [], complete: false }`; an incomplete chain
  must not be trusted, so do nothing rather than guess.
- `DEFAULT_EDITION_LINEAGE_DEPTH`: 256, the most versions walked below the head; override with `options.maxDepth`.
- **Types**: `EditionRef` (`eid`, `version`, `hash`, `prevHash?`), `EditionRecord`, `EditionLineage`,
  `EditionLineageUnknownReason`, `EditionLineageOptions`, `EditionAdditions`, `EditionChain`, `EditionChainLink`,
  `EditionChainOptions`.

An `unknown` result means "do nothing": never re-apply an addition on a guess, because the edition may have been
deliberately removed.

### Exact evidence and continuity

The protocol contract is pinned to CORD revision `f84d55523593688c70c1b1a1b765992103157f1b`:
[CORD-04 §§1–5](https://github.com/concord-protocol/concord/blob/f84d55523593688c70c1b1a1b765992103157f1b/04.md)
supplies edition chains, Grants and current permission/rank checks;
[CORD-02 §5](https://github.com/concord-protocol/concord/blob/f84d55523593688c70c1b1a1b765992103157f1b/02.md) defines
Control Plane plaintext seals;
[CORD-06 §3](https://github.com/concord-protocol/concord/blob/f84d55523593688c70c1b1a1b765992103157f1b/06.md) covers
compaction. Grant revokes and demotions follow the strict target-rank reading, including the self-target exception
described in [Admin](../guide/admin#grants).

`resolveEditionPin` matches all three wire fields: Grant coordinate, version and edition hash. `vacVerifier` requires
the match to come from `controlVerification.grantHistory`, where the fold has already established historical
authorization, then rechecks current support. Missing evidence parks an action. Later evidence releases it only if the
actor still holds the required permission and outranks the target; old pins never grandfather removed authority.

The root exports these documented evidence types:

- `VerifiedControlHead`: Original decoded edition plus schema kind, coordinate, version, hash and optional predecessor
  hash.
- `VerifiedGrantEdition`: Verified head bound to a member and the exact historical Role identities.
- `ControlPendingEvidence`: Candidate-local missing-pin, pin-mismatch, chain-gap or support-cycle evidence for a client
  to synchronize.
- `ControlVerification`: Same-community verified heads, Grant history, per-entity suspension, pending evidence and
  accepted removal floors.

With `previous`, a tracking fold preserves the last verified display head during a chain gap and suspends enforcement
for that entity. Independent entities continue normally. Completing the exact chain can clear suspension; a replayed
lower version cannot roll the floor backward. Accepted removal floors prevent revoked authority from returning merely
because its author lost the permission used for the removal.

A fresh fold may bootstrap an authorized compacted head without its pruned predecessors. A staff head still requires its
exact historically authorized Grant pin and current support; a missing compacted pin remains parked. A staff Role edit
also requires its independently verified predecessor as the existing target-rank witness; the proposed rank cannot
authorize its own demotion. This prerequisite can park compacted staff Role heads even with a valid Grant pin. Complete
retained control histories reconstruct floors. After truncation, restore the optional same-community `previous`
verification input; reconstructing a plain snapshot of current Roles/Grants is insufficient. See
[Storage](../guide/storage#control-history-and-verification).

Restoring an exact previously verified staff Role floor preserves its transition proof even when the raw predecessor has
been truncated; current actor authority is still rechecked. Newly received staff Role edits require the target
predecessor witness.

Target rank is checked only when its Grant and all granted Roles have verified unsuspended support. Missing target
history does not become roleless standing. `vacVerifier`'s returned predicate accepts a third optional target argument;
`foldMembers` supplies it for each Kick so Guestbook removals use the same readiness and strict rank rule.

Folds do no I/O. Models carry verification between emissions, while the client performs bounded, deduplicated evidence
refetches across held epochs. A refetch cannot invent evidence that every relay has pruned. Original authenticated
plaintext seals remain necessary for verbatim compaction; an unavailable selected seal aborts Refounding preparation
before publication.

## Guestbook fold

- `foldMembers(guestbook, observed, banlist, resolveStanding, nowMs?, refounder?, verifyVac?, bannedAt?): Set<string>`:
  Joins, leaves and authorized kicks, latest by ms. Snapshots (hex members only) are honored only from `refounder`, a
  pubkey or the set `snapshotAuthorities(material)` returns (every held epoch's refounder). With `bannedAt`
  (`CommunityState.bannedAt`), a Join or activity at or before a member's latest ban is stale. Entries more than one
  hour ahead of `nowMs` are ignored. Banned authors cannot contribute joins, leaves, kicks or snapshots. Observed
  activity re-admits; banned members are removed (never the owner). Non-owner kicks require `verifyVac` to accept the
  exact historical Grant citation plus current permission and strict rank; omitting that optional verifier denies staff
  kicks.
- `JOIN_VERB` / `LEAVE_VERB`: `"join"` / `"leave"`: the kind 3306 content.
- `SNAPSHOT_CHUNK`: 400 members per snapshot event.
- `JoinLeaveVerb` (type): `"join" | "leave"`.

## Community List fragment codecs (kind 33302)

`encodeCommunityListFragment(fragment)` converts runtime hex keys to unpadded base64url and returns key-sorted JSON;
`decodeCommunityListFragment(json)` restores hex keys, inherited snapshot identity and an omitted seed. The decoder also
accepts 64 lowercase hex keys written by earlier clients, and moves `channels` entries without a `key` (Private Channels
known but not held) into the runtime `unheld_channels` field, which the encoder writes back. Both throw on malformed key
encodings. The encoder writes `channels` in raw id order, omits a zero `rev`, rewrites seed cosmetics from current,
omits equal seeds (a same-epoch seed with a lower `rev` converges onto current) and tombstone-covered entries, and
excludes `prev_root`, provisional rotation evidence and invite-only fields. Settled `held_roots`, `refounder` and
channel history (runtime `held`, written as Armada's `priors`) travel as hex extensions so Armada devices keep
pre-Refounding history; the decoder reads them back and treats missing `relays`, `channels`, `entries` or `tombstones`
as empty. Unknown fields at every level remain opaque. `encodeCommunityListSnapshot(material)` encodes a standalone
snapshot with its own community identity.

`COMMUNITY_LIST_FRAGMENT_KIND` is `33302`; `LEGACY_COMMUNITY_LIST_KIND` is `13302`. `decodeLegacyCommunityList(json)`
reads retired plaintext separately, preserving its existing hex representation. These pure codecs do not publish or
persist anything: retain recovery material locally before retiring entries. The client now reads legacy documents and
synchronizes fragment writes; its legacy cast and factory remain available for migration reads and older integrations.
See [fragment synchronization](../guide/client#fragmented-membership-synchronization).

## Legacy Community List (kind 13302)

A per-user CRDT document: `entries` (memberships with `seed`/`current` `JoinMaterial` and `added_at`) and non-terminal
`tombstones`. A later join resurrects a leave.

- `unlockCommunityList(event, signer): Promise<ParsedCommunityList>`: Decrypt (NIP-44 to self) and cache; notifies
  reactive readers.
- `isCommunityListUnlocked(event)` / `getCommunityList(event)` / `getLiveCommunities(event)`: Read the cached plaintext;
  `undefined` while locked.
- `isValidCommunityList(event)`: Kind check, narrowing to `CommunityListEvent`.
- `parseCommunityList(json): ParsedCommunityList`: Parse, defaulting `entries`/`tombstones` to `[]`; unknown keys
  preserved. Equal-epoch snapshots are ordered by revision (`rev`, higher wins), then by the lowest canonical bytes of
  the decoded snapshot (CORD-02 §8); local recovery history does not influence this selection, and valid held staff
  roots survive merges at the same control coordinate.
- `canonicalSnapshotBytes(material): string`: The snapshot's canonical bytes for that tie-break: sorted-key JSON with
  `community_id` present, named 32-byte values as lowercase hex, channels in raw id order and a zero `rev` omitted.
- `snapshotRevision(material): number`: The snapshot's `rev`, or 0 when absent, malformed or past 2^53 − 1.
- `reviseSnapshot(read, next): JoinMaterial`: Stamp the revision a writer owes when `next` replaces `read`: one past
  `read`'s when the content changed at the same epoch (or the epoch advanced), `read`'s own when nothing changed. At the
  same epoch it first carries forward `read`'s unknown fields, unheld channels and its `control_root` for the same
  `control_pk`. The client applies it to every material refresh and re-join.

- `mergeCommunities(a, b, preserveCurrent?)` / `mergeCommunityTombstones(a, b)`: Default document merges are commutative
  and idempotent, keyed by `community_id`. The optional `preserveCurrent` mode retains the first array's established
  same-epoch current coordinate at matching read roots or known predecessor continuity. It supports owning-device
  persistence and does not select protocol candidates.

Private Community Lists retain current and historical split fields exactly as held: staff keep `control_root` and
`control_pk`, while members keep only `control_pk`. Equal-epoch snapshots retain a validated staff root when identity,
owner proof, read root and control address all match, even if the canonical snapshot is read-only. Other epoch and
canonical tie rules remain unchanged; malformed or mismatched roots cannot enrich another snapshot. Ordinary invites use
their separate member-safe projection. Archived whole pairs are unioned with predecessor and candidate provenance;
candidate evidence remains distinct from established history. Owning-device mode retains held pairs during same-root
control conflicts and refuses conflicting secret enrichment while preserving readable evidence.

- `liveCommunities(communities, tombstones)` / `isCommunityLive(communities, tombstones, id)`: Derive liveness (newest
  add vs newest removal).
- `canonicalJson(value): string`: Key-sorted JSON used for tiebreaks.
- `communityListByteSize(...)` / `communityListEntryByteSize(entry)`: Serialized size, for diagnostics.
- `COMMUNITY_LIST_MAX_MEMBERSHIPS`: 50, the CORD-02 §8 live-membership bound of the legacy single-event list, kept for
  reference. No write path enforces it: the client has no membership cap and splits a Community List that outgrows one
  kind 33302 fragment across several.
- `LIST_MAX_BYTES`: 65535, the legacy list plaintext ceiling enforced on writes; oversized client saves remain dirty.
- `CommunityListSymbol`: Cache symbol.
- **Types**: `ParsedCommunityList`, `CommunityListEvent`.

## Invite List (kind 13303)

The creator's minted links. Entries are immutable once minted (first seen wins). Tombstones are terminal: a revoked link
never comes back.

- `unlockInviteList(event, signer): Promise<ParsedInviteList>`: Decrypt and cache; notifies reactive readers.
- `isInviteListUnlocked(event)` / `getInviteList(event)` / `getLiveInvites(event)`: Read the cached plaintext.
- `isValidInviteList(event)`: Kind check.
- `parseInviteList(json)`: Parse with defaults; unknown keys preserved.
- `mergeInvites(a, b)` / `mergeTombstones(a, b)`: Token-keyed merges.
- `liveInviteEntries(invites, tombstones)` / `isInviteLive(invites, tombstones, token)`: Derive live links.
- `getInviteBundleLocator(invite): AddressPointer`: Pointer to the entry's kind 33301 bundle (author derived from
  `signer_sk`).
- `validateInviteListInvite(raw): InviteListInviteValidation`: `{ ok: true, value }` or `{ ok: false, field, reason }`.
- `INVITE_LIST_INVITE_FIELDS`, `InviteListSymbol`: Validated field list; cache symbol.
- **Types**: `ParsedInviteList`, `InviteListEvent`, `InviteListInviteField`, `InviteListInviteValidation`.

## Invite bundles and links (kind 33301)

- `buildInviteBundle(material, opts?: BuildInviteBundleOptions): InviteBundle`: Bundle from your material. `opts`:
  `name`, `icon`, `creator_npub`, `label`, `expires_at` (Unix milliseconds, CORD-05 §1), `channels` (private channel
  ids). Throws for a channel you hold no key for. Never carries `held_roots`.
- `getInviteBundleExpiry(bundle): number | undefined`: The bundle's expiry in Unix seconds. A value below 1e11 is read
  as a legacy Unix-seconds expiry.
- `isInviteBundleExpired(bundle, now): boolean`: Whether that expiry has passed at `now` (Unix seconds).
- `inviteBundleExpiryFromSeconds(seconds): number | undefined`: Convert a Unix-seconds expiry to the wire value.
- `validateInviteBundle(bundle): InviteBundle | undefined`: Bound every field and verify the owner proof. Use on every
  decrypted bundle.
- `newInviteToken(): Uint8Array`: Fresh 16-byte unlock token.
- `buildInviteLink(base, linkSignerPubkey, token, relays): string`: `$BASE/invite/<naddr>#<fragment>`; relays ride the
  fragment.
- `parseInviteLink(url): ParsedInvite`: `{ linkSigner, token, bootstrapRelays }`. Throws on a malformed link.
- `encodeFragment(token, relays)` / `decodeFragment(fragment)`: Fragment codec. Decoded relays are filtered to safe
  `wss://` URLs.
- `encryptBundle(bundle, token)` / `decryptBundle(content, token)`: NIP-44 under `inviteBundleKey(token)`.
  `decryptBundle` output is unvalidated.
- `getInviteBundle(event, token)` / `unlockInviteBundle(event, token)`: Decrypt and cache (unlock also notifies). Throw
  on a wrong token. Output is unvalidated.
- `isInviteBundleUnlocked(event)` / `getInviteBundleContent(event)`: Read the cache.
- `isValidInviteBundle(event)` / `getInviteBundleVsk(event)` / `isInviteBundleRevoked(event)` /
  `getInviteBundlePointer(event)`: Kind check, `vsk` read (absent means 6, unparseable means 9), revocation check,
  address pointer.
- `isSafeInviteRelayURL(entry)`: Accepts only well-formed `wss://` URLs.
- `RELAY_DICTIONARY` / `STOCK_RELAYS`: One-byte relay ids for fragments; the full stock set.
- `INVITE_BUNDLE_VSK_LIVE` 6, `INVITE_BUNDLE_VSK_REVOKED` 9: Bundle states.
- `INVITE_BUNDLE_RELAY_CAP` 5, `INVITE_BUNDLE_MAX_CHANNELS` 256, `INVITE_BUNDLE_MAX_HELD_ROOTS` 64,
  `INVITE_BUNDLE_MAX_HELD_CHANNEL_KEYS` 64, `INVITE_BUNDLE_MAX_TEXT_LENGTH` 256, `INVITE_BUNDLE_MAX_RELAY_URL_LENGTH`
  512: Bounds applied by `validateInviteBundle`.
- `INVITE_BUNDLE_FIELD_RULES`, `CHANNEL_KEY_FIELD_RULES`, `HELD_KEY_FIELD_RULES`, `BLOB_POINTER_FIELD_RULES`,
  `RULE_TABLE_SUBJECT_PROOF`, `rebuildByRules(rules, value)`: The exhaustive validation tables behind
  `validateInviteBundle`.
- `InviteBundleSymbol`: Cache symbol.
- **Types**: `BuildInviteBundleOptions`, `ParsedInvite`, `InviteBundleEvent`, plus the rule-table types
  `BundleFieldRule`, `RuleKind`, `RuleFor`, `RuleForPresent`, `ExhaustiveBundleRules`, `RuleTableKeysExactly`,
  `AssertNever`, `BundleRuleMismatchAssertions`.

## Direct invites (kind 3313 in NIP-59)

- `directInviteFilter(recipient)`: `{ kinds: [1059], "#p": [recipient], "#k": ["3313"] }`.
- `isValidDirectInvite(event)`: Kind 1059 with the `k:3313` index tag and a hex `p` tag.
- `unlockDirectInvite(event, signer): Promise<InviteBundle | undefined>`: Unwrap (standard NIP-59) and return the
  validated bundle. Accepts Armada's rumors without an `id`; a present but wrong `id` is still refused.
- `readDirectInviteRumor(wrap)`: The kind 3313 rumor of an unlocked wrap, including id-less Armada rumors.
- `inboxRelaysFrom(events)` / `inviteDeliveryRelays(inbox)`: A recipient's inbox from their kind 10050
  (`DM_RELAYS_KIND`) or NIP-65 (`RELAY_LIST_KIND`) lists, and where a Direct Invite goes (that inbox, else the stock
  relays).
- `isDirectInviteUnlocked(event)` / `lockDirectInvite(event)`: Gift-wrap unlock state.
- `isValidDirectInviteRumor(rumor)` / `getDirectInviteBundle(rumor)`: Rumor kind check; parsed and validated bundle
  (memoized). Returns `undefined` on an invalid bundle.
- `getDirectInviteRecipient(event)` / `getDirectInviteExpiration(event)`: `p` tag; NIP-40 expiration in Unix seconds.
- `DIRECT_INVITE_INDEX`, `DirectInviteBundleSymbol`: `"3313"`; cache symbol.
- **Types**: `DirectInviteEvent`, `DirectInviteRumor`.

## Rekey and Refounding (CORD-06)

These APIs implement the base-transition boundary in pinned CORD-06 §§1–3. For media, see the
[Audio and video guide](../guide/audio-video).

Recipient plaintext is framed literally as follows; NIP-44 ciphertext length is a separate concern:

- **Historical base, 72 bytes**: zero scope (32), big-endian epoch (8), read root (32).
- **New member base, 104 bytes**: historical base fields, control public key (32).
- **New staff base, 136 bytes**: member base fields, matching control root (32).
- **Channel, 72 bytes**: channel scope (32), independent big-endian channel epoch (8), channel key (32).
- **Staff promotion, 40 bytes**: big-endian base epoch (8), control root (32).

Base decoding validates the complete pair before selection. Historical base reads retain legacy capabilities at that
epoch; channel epochs remain independent. Promotion additionally needs the selected authenticated own Grant, current
staff authority and a root matching the held `control_pk` before awaited persistence. Complete-pair conflict parking
below is the accepted defensive D-13 policy, not a normative control-key comparator.

- `buildRefounding(keys, signer, opts): Promise<RefoundingPlan>`: Mints independent fresh read and control roots,
  returning rekey wraps, optional channel rekeys, exact original-seal compaction, guestbook snapshot and complete `next`
  keys. `opts.state` is required: supply the verified current fold matching `keys.material`. Its shared authority
  predicates validate the actor/citation and classify each deduplicated recipient. Members receive 104 bytes; verified
  current staff receive 136 bytes including the matching signing root. `newRoot` and `newControlRoot` are test
  injections. `assertCurrent` may abort across every signer await, including bundled channel preparation. Needs NIP-44
  and held current control signing capability.
- `readRekey(keys, rekeyEvents, isAuthorized, self, signer, channels, canRemoveSelf?, verifyVac?, heldNext?): Promise<RekeyOutcome>`:
  Fold root rekeys: `adopt` (with `next`), `removed`, or `none`, plus `diagnostics`. A `none` result may carry
  `retainedMaterial`: preserve its validated candidate evidence for subsequent reads. A conflicting lowest read-root
  class parks with `paired-control-conflict` diagnostics, preserving prior capabilities; higher unambiguous candidates
  cannot bypass it. Supply the already-held next epoch as `heldNext` when rereading its predecessor: conflicting pairs
  cannot replace or enrich it, while matching validated signer enrichment remains supported. A strictly lower
  unambiguous root can still win. Diagnostics are deduplicated and capped at 128 per read. This defensive equality
  policy is accepted library behavior; CORD-06 defines read-root ordering, not a control-key comparator. The helper
  selects material without saving or exposing it; the client awaits durable persistence before installing it. See
  [the storage contract](../guide/storage#material-commit-contract).
- `rollForward(keys, newRoot, newEpoch, refounder, channels, control?): ConcordKeys`: Adopt a new root, keeping the
  predecessor's own control descriptor and attribution in `held_roots`. Supply `{ control_pk, control_root? }` for a
  split target; omission selects a historical legacy target. Predecessor split fields are never inherited. New
  transitions record `prev_root` on the current material and archived transitions; old saved records may omit it. Root
  reads retain complete losing descriptors in `held_roots`. Sync reconstructs the continuous canonical branch and
  retains displaced descendant keys for message reads without using losing control heads for authority.
- `buildChannelRekey(material, channel, signer, opts)`: Rotate one private channel's key. Returns
  `{ rekeyWraps, next, newEpoch, rekeyKey }`.
- `readChannelRekey(channel, rekeyEvents, isAuthorized, self, signer, canRemoveSelf?, verifyVac?): Promise<ChannelRekeyOutcome>`:
  Fold channel rekeys.
- `rollForwardChannel(channel, newKey, newEpoch): ChannelKey`: Adopt a new channel key, keeping the old one in `held`.

`assertBaseRotationSupported(material)` requires held current control signing capability before signer I/O or secret
generation. Split members receive `control signing capability unavailable`; reading still works. Legacy source epochs
derive their actual historical signer, and their next base rotation always upgrades to split forms. Historical 72-byte
base reads and independent scoped 72-byte channel rotations remain supported. Next-epoch derivation rejects increments
beyond safe integer representation. `buildChannelRekey` also accepts optional `assertCurrent` for guarded preparation.

`currentBaseRekeys(material, events): DecodedEvent[]` selects parsed root-scope events for the material's next epoch.
Manual consumers should treat an empty array as `none` and call `readRekey` only for candidates. Empty or archived
evidence does not dispatch a transition. Selection checks scope and epoch; it does not confer authority or validate
continuity.

- `classifyRotationAuthority(rotator, vac, owner, controlEditions, isCurrentlyAuthorized, opts)`: Rate a rotator's
  citation: `eligible`, `parked`, `unauthorized`, `rejected`, `malformed`.
- `buildRekeyRumors(rotation, blobs, ms?): Promise<EventTemplate>[]`: One pending kind 3303 rumor template per chunk (at
  most `REKEY_BLOBS_PER_EVENT` = 120 blobs and `REKEY_RUMOR_MAX_BYTES` = 40,960 serialized bytes each, matching Armada,
  so wide base-rekey blobs stay inside the NIP-44 limit). Every chunk stamps `created_at` and its `ms` tag from the one
  `ms` clock reading (default now); the outer wraps are stamped when wrapped. Rekey chunks are wrapped at the rekey
  address, not through `wrapForTarget`.
- `parseRekey(d)` / `parseRekeyResult(d)` / `groupRotations(parsed)` / `findBlob(set, locatorHex)`: Parse chunks, bucket
  them into rotations, find your blob. Chunk indexes/counts must be exact safe positive decimal integers; malformed
  numeric metadata is discarded. Grouping proves completeness from distinct observed indexes, and `missingIndexes`
  samples at most the first 128 absent indexes. This diagnostic bound does not limit complete rotation sizes or
  determine removal; a partial set always remains incomplete. Chunks of one rotation published at different `ms` (as
  Armada's retries do) are reported as a `generation` inconsistency but still complete, keeping the newest chunk per
  index.
- `checkContinuity(set, heldEpoch, heldKey)`: `{ ok: true }` or `{ ok: false, reason: "gap" | "fork" }`.
- `encodeBaseWrappedKey(newEpoch, newRoot, controlPk, controlRoot?): Uint8Array`: Emit the 104-byte member or 136-byte
  staff form. Roots and public keys are bytes; epochs are `bigint` safe nonnegative integers.
- `decodeBaseWrappedKey(plain, expectedEpoch, communityId): BaseRekeyMaterial`: Read exact 72-byte historical, 104-byte
  member or 136-byte staff forms. Validates zero scope, inner epoch, x-only public point and staff root/address
  agreement. `form` is `legacy`, `member` or `staff`; absent capabilities are absent properties.
- `readRekey` returns the complete delivered record for adoption: members gain read access without a signer; staff gain
  the matching signer. Historical 72-byte targets derive their legacy control plane locally to that epoch. Invalid
  decrypted plaintext yields value-free `rejected`/`malformed` diagnostics and cannot suppress a valid candidate. Signer
  rejection remains `parked`/`decrypt-failed`, deferring adoption or removal until retry.
- `encodeWrappedKey` / `decodeWrappedKey`: Independent scoped 72-byte channel/legacy primitives. `bytesToBase64` /
  `base64ToBytes` carry these bytes through string-based NIP-44 signers.
- `rekeyScopeId(scope)` / `rekeyLocator(...)` / `ROOT_SCOPE_HEX`: Scope ids and locators.
- `lowerKeyWins(a, b)` / `isStrictlyLowerKey(existing, candidate)`: Race convergence: the lowest new key wins.
- **Types**: `BaseRekeyMaterial`, `RefoundingPlan`, `RekeyOutcome`, `ChannelRekeyOutcome`, `RekeyCandidateDiagnostic`,
  `RekeyDiagnosticReason`, `RotationAuthorityOutcome`, `RekeyRotation`, `RekeyRotationSet`, `RekeyBlob`, `RekeyScope`,
  `ParsedRekey`, `ParsedRekeyResult`, `RekeyParseReason`, `RekeyInconsistencyReason`.

### Exact refounding options and caller responsibilities

`buildRefounding` takes the following options shape; there is no exported `BuildRefoundingOptions` alias:

```ts
type RefoundingOptions = {
  state: CommunityState;
  recipients: string[];
  self: string;
  heads: Iterable<DecodedEvent>;
  channels: ChannelMetadata[];
  channelRekeys?: Array<{ channel: ChannelKey; recipients: string[] }>;
  newRoot?: Uint8Array;
  newControlRoot?: Uint8Array;
  assertCurrent?: () => void;
  vac?: [string, string, string];
};
```

For an existing caller, add `state` from the matching verified fold to its existing options. The actor needs current
refounding authority (`BAN`, or intrinsic owner authority), exact Grant citation for a non-owner, and the held current
control signer. Bundled channel rotations additionally need `MANAGE_CHANNELS`; engine exclusions also enforce strict
target rank. `recipients` must include `self`; membership in that array never grants staff capability. Use
`assertCurrent` to reject changes to captured actor, authority, material, recipient support and original heads across
asynchronous preparation. The community engine supplies this guard automatically.

The builder returns signed artifacts, not a completed publication. `RefoundingPlan` contains `rekeyWraps`,
`channelRekeyWraps`, `compactionWraps`, `snapshotWraps`, complete `next: ConcordKeys`, `newEpoch`, `rekeyKey`, and
`channelRekeyKeys`. Root and bundled channel wraps use prior-root addresses; new base writes have no legacy-address
mirrors. Compaction preserves each selected authenticated plaintext seal and its rumor hash. Missing originals abort
preparation. Confirm and durably record root delivery before publishing compaction; require one captured protocol-relay
majority across all mandatory artifacts, then persist complete `next.material` before exposure. Guestbook snapshots are
best-effort after adoption. The client implements this ordered recovery; standalone helper consumers must provide it.

### Complete retained material

`BaseRekeyMaterial` carries byte fields together: legacy has `community_root`; member adds `control_pk`; staff adds the
matching `control_root`. `decodeBaseWrappedKey` throws on invalid input; `readRekey` catches deterministic invalid
plaintext per candidate and continues. Encoding validates sizes and the public point; decode validates
staff-root/address agreement for the supplied community and epoch. Do not treat successful encoding alone as that
agreement check.

Persist the entire selected `JoinMaterial`. Its optional `prev_root` records the predecessor. Each `held_roots` entry is
a `HeldRootEntry` with `epoch`, `key`, optional `refounder`, `control_pk`, `control_root`, `prev_root`, `candidate_id`
and exact `vac`. Roots and public coordinates in saved material are hex strings, whereas codec fields are bytes.
Candidate provenance supplies historical read capability until the predecessor reader selects it; it does not confer
current authority or canonical continuation. Keep each winning or losing pair intact at its own epoch and coordinate.

The client runs these flows for you. See [the admin guide](../guide/admin).

## Chat edits

- `isValidEdit(rumor): rumor is EditRumor`: Kind 3302 with an `e` tag.
- `getEditTarget(rumor): EventPointer | undefined`: Pointer to the edited message (memoized).
- `getEditText(rumor): string`: Replacement text (`content`).
- `newestValidEdit(original, candidates, { channelId, now?, isBanned?, deletions? }): Rumor | undefined`: The edit that
  currently supersedes `original`: the newest kind 3302 rumor by the original's author whose first `e` tag is the
  original's id and whose `channel` tag is `channelId` (CORD-04 §7). Order is the full millisecond time; equal times
  resolve to the lower recomputed rumor id. `now` (Unix seconds) skips expired edits and `isBanned` skips banned
  authors. `deletions` (channel rumors) skips an edit its own author deleted: only a kind 5 by the edit's author whose
  `e` tag names the edit's recomputed id counts, and the next undeleted edit wins. Ids are recomputed and the returned
  rumor carries the recomputed id. This one chooser drives chat rendering and pins.
- `EditTargetPointerSymbol`, `EditRumor` (type): Cache symbol; narrowed rumor type.

## Forum posts

A forum post is a kind 9 chat message with a `subject` tag (CORD-03 §3); the guide is
[Reactions, threads and replies](../guide/messaging#reactions-threads-and-replies).

- `getSubject(rumor): string | undefined`: The value of the first `subject` tag, verbatim. For a legacy kind 11 thread
  root without a `subject` it returns the first `title` tag, so older threads keep their titles. Malformed tags are
  skipped and it never throws.
- `displaySubject(subject, maxBytes = SUBJECT_MAX_BYTES): string`: The subject shortened for display: the longest prefix
  of at most `maxBytes` UTF-8 bytes that ends on a character boundary, with no ellipsis. A subject within the cap is
  returned unchanged. Receivers shorten an over-long title and never drop the message because of it.
- `channelViewMode(channel): ChannelViewMode`: How to present a channel (CORD-03 §2): `"forum"` only when its `view` is
  exactly `"forum"`, and `"chat"` for a missing, `"chat"` or unknown value. It never rewrites the channel.

## Proven pins

Pin List codecs and the pure projection behind `community.pins$` (CORD-04 §7). The reactive wrapper is
[`ConcordPinsModel`](./models#concordpinsmodel-channelid-list-options); the guide is
[Proven pins](../guide/messaging#proven-pins).

- `createPinProof(originalSeal, epochConversationKey): PinProof`: Discloses one message's NIP-44 key expansion with its
  encrypted seal. Throws when the seal or key is invalid.
- `verifyPinEntry(entry, channelId): VerifiedPin | undefined`: Authenticates the seal, MAC, author, kind and channel
  binding and recomputes the rumor id. `wrap` is an untrusted hint. Returns `undefined` for an invalid entry.
- `readPinList(content, keyForEpoch?): PinListRead`: Opens either Pin List form into `{ available: true, entries }`, or
  `{ available: false }` when the head is absent or the private epoch key is missing. Over-limit content reads as empty.
- `encodePinList(entries, privateKey?): string`: Serializes entries, sealed under the named channel epoch when
  `privateKey` is given. Throws over `PIN_LIST_MAX_ENTRIES` entries or `PIN_LIST_MAX_BYTES` content bytes.
- `describePinList(content): PinListForm`: Classifies stored content as `{ form: "public" }`,
  `{ form: "sealed", epoch }` or `{ form: "invalid" }`. Never throws.
- `projectPins(list, channelId, inputs?): VerifiedPin[]`: Total projection. Verifies entries one at a time, dedupes by
  recomputed rumor id, keeping the first position and the copy whose bundled edit is newest, drops pins the proven
  author deleted, shows the newest author-valid edit (bundled or local) that its author has not deleted as `text`
  (falling back to the next undeleted edit or the original), hides pins whose proven author `inputs.isBanned` reports
  unless `inputs.showBanned`, and hides expired pins unless `inputs.showExpired`. `PinProjectionInputs` carries `rumors`
  (kind 5 deletions of messages and of edits, and kind 3302), `now`, `showExpired`, `isBanned`, `showBanned` and
  `verify`. When the newest edit or the original is expired the whole pin is expired, so older text is never shown as
  current.
- `verifiedPins(list, channelId, deletions?)`: Compatibility form of `projectPins` without edits or expiry.
- `PIN_LIST_MAX_ENTRIES` (25), `PIN_LIST_MAX_BYTES` (32,768).
- **Types**: `PinProof`, `PinEntry`, `PinListRead`, `PinListForm`, `PinProjectionInputs`, and `VerifiedPin` with
  `rumor`, `edit` (display only, never proof bytes, never an edit its author deleted), `edited`, `behind` (the shown
  edit differs from the bundled one, including a bundled edit its author deleted), `text`, `expiresAt` and `entry` (the
  original proof bundle to republish).

## Media attachments (imeta)

- `parseImeta(tags): Map<string, MediaAttachment>`: Every `imeta` tag keyed by URL, with optional AES-GCM `encryption`
  or an `encryptionError`.
- `MediaAttachmentError`, `InvalidMediaAttachmentEncryptionError`, `UnsupportedMediaAttachmentAlgorithmError`:
  Value-free errors carrying `issues`.
- **Types**: `MediaAttachment`, `AttachmentEncryption` (`algorithm` `"aes-gcm"`, hex `key`, hex `nonce`),
  `MediaAttachmentFieldIssue`, `MediaAttachmentEncryptionField`.

## Relays

- `ExtraRelays`: Holder for the transport-only `extraRelays` option: `relays$`, `current`, `merge(base)`, `dispose()`.
- `toRelaysObservable(option?)`: Resolve an `ExtraRelaysOption` to a deduplicated stream that starts with `[]`.
- `sameRelaySet(a, b): boolean`: Order- and duplicate-insensitive equality.
- `ExtraRelaysOption` (type): `string[] | Observable<string[]>`. Never written into published content.

## Caps

- `ENVELOPE_MAX_BYTES`: 65535 UTF-8 bytes per nested plaintext layer (CORD-02 Appendix B).
- `assertEnvelopeCap(plaintext)`: throw when serialized plaintext exceeds that ceiling.
- `NAME_MAX_BYTES`: 64 UTF-8 bytes for community, channel and role names.
- `DESCRIPTION_MAX_BYTES`: 10000 UTF-8 bytes.
- `utf8ByteLength(value)`: Byte length (not `String.length`).
- `assertByteCap(value, maxBytes, field)`: Throws when over the cap (exactly `maxBytes` is allowed).
- `SUBJECT_MAX_BYTES`: 256 UTF-8 bytes for a forum post `subject` (CORD-03 §3).
- `assertSubject(subject)`: Throws a `RangeError` when the subject is over `SUBJECT_MAX_BYTES` (exactly 256 is allowed).
  The message reports byte counts and never the title.

Caps are enforced on writes only. Folds keep over-cap values so existing data stays readable.

## Kind constants

`GIFT_WRAP_KIND`, `EPHEMERAL_GIFT_WRAP_KIND`, `ENCRYPTED_SEAL_KIND`, `PLAINTEXT_SEAL_KIND`, `CONTROL_KIND`,
`JOIN_LEAVE_KIND`, `KICK_KIND`, `SNAPSHOT_KIND`, `EDIT_KIND`, `REKEY_KIND`, `WEBXDC_KIND`, `TYPING_KIND`,
`VOICE_PRESENCE_KIND`, `DIRECT_INVITE_KIND`, `COMMUNITY_LIST_KIND`, `INVITE_LIST_KIND`, `INVITE_BUNDLE_KIND`. See
[kinds](./kinds). Voice presence is read with `parseVoicePresence` and `activeVoiceParticipants` (see
[audio and video](../guide/audio-video)).
