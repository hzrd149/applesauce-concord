# Helpers

`@applesauce/concord/helpers` is the pure protocol core: key derivation, the envelope codec, permission math, the
control and guestbook folds, the list CRDTs, invite codecs and the rekey codec. It does no network I/O and holds no
client state. Decoders return `null` or a discriminated result instead of throwing, and the folds are total, so one
malformed event cannot abort a fold.

Protocol types (`JoinMaterial`, `CommunityState`, `DecodedEvent`, `Role`, ...) and the `PERM`/`VSK` constants are
exported from the root `@applesauce/concord`, not from this barrel. See [entrypoints](./entrypoints). Kind constants are
listed in [kinds](./kinds).

## Examples

### Derive keys and fold the Control Plane

```ts
import { decodeWrap, deriveConcordKeys, foldControl } from "@applesauce/concord/helpers";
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
  const decoded = decodeWrap(wrap, plane.convKey); // null if malformed or the author binding fails
  if (decoded) control.push(decoded);
}

// 3. Fold, then re-derive with the folded channels (pass `keys` as `prior` to keep old addresses)
const state = foldControl(control, material);
const withChannels = deriveConcordKeys(material, state.channels, keys);
```

`foldControl` leaves `members` empty and `dissolved` false. Members come from `foldMembers` over the Guestbook. The
dissolved flag comes from the dissolved plane. `ConcordCommunityStateModel` combines the control and guestbook folds
([models](./models)).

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

### Build and open an invite bundle

```ts
import {
  buildInviteBundle,
  buildInviteLink,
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
const bundle = buildInviteBundle(material, { label: "friends", expires_at: unixNow() + 7 * 86400 });
const signed = finalizeEvent(await InviteBundleFactory.create(bundle, token), linkSk);
const url = buildInviteLink("https://app.example.com", getPublicKey(linkSk), token, STOCK_RELAYS);

// Open: decrypt, then ALWAYS validate (decrypted JSON is attacker-controlled)
const parsed = parseInviteLink(url);
const valid = validateInviteBundle(unlockInviteBundle(bundleEvent, parsed.token));
if (!valid) throw new Error("invalid invite");
if (valid.expires_at !== undefined && valid.expires_at < unixNow()) throw new Error("invite expired");
```

A link only makes the community Public once the creator also registers the `link_signer` pubkey in their invite registry
edition (`VSK.INVITE_REGISTRY`). The client does this for you; see [the invites guide](../guide/invites).

## Keys and derivation

Stream keys derive from `JoinMaterial` (CORD-02 Appendix A). A `GroupKey` is `{ sk, pk, convKey }`: `pk` is the on-wire
wrap author (the stream address), `sk` signs wraps, and `convKey` is the NIP-44 self-ECDH conversation key.

| Export                                                                           | Description                                                                                                                                                                                                                  |
| -------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `deriveConcordKeys(material, channels, prior?): ConcordKeys`                     | Full key state at the current epoch: `control`, `guestbook`, `dissolved`, `nextBaseRekey`, `channels`, `channelEpochs`, and `planes` (stream pubkey to `PlaneInfo`). `prior` keeps older plane addresses so history decodes. |
| `deriveKeys(material, channels): CommunityKeys`                                  | Lighter variant: `{ control, guestbook, channels }`.                                                                                                                                                                         |
| `channelKeyFor(material, channel): GroupKey \| null`                             | Chat Plane key for one channel; `null` for a private channel you hold no key for.                                                                                                                                            |
| `hasChannelKey(material, channelId): boolean`                                    | Whether `material.channels` holds a key for the id.                                                                                                                                                                          |
| `channelEpochOf(keys, channelId): number`                                        | Epoch a channel's key derives at (its own for private, `root_epoch` for public). Needed for the channel binding tag.                                                                                                         |
| `planeKeyFor(keys, target: WrapTarget): GroupKey`                                | Resolve `{ plane: "control" \| "guestbook" \| "dissolved" }` or `{ plane: "channel", channelId }` to its key. Throws `unknown channel`.                                                                                      |
| `wrapForTarget(keys, target, author: ISigner, rumor, opts?)`                     | Seal and wrap a `RumorTemplate` for a plane. Returns `{ wrap, rumorId, key }`. `opts`: `plaintext`, `ephemeral`, `ephemeralSk`. Re-stamps `created_at` at wrap time.                                                         |
| `addChannelKey(keys, channelId, name): ConcordKeys`                              | Mint a fresh private-channel key into `material.channels` (immutable update).                                                                                                                                                |
| `deriveChannelKeys(material, channel: ChannelKey): ChannelKeys`                  | Every address a private-channel holder listens on: `current`, `held` epochs, `nextRekey`, `planes`.                                                                                                                          |
| `verifyOwner(material): boolean`                                                 | Owner proof: `community_id == sha256(owner \|\| owner_salt)`.                                                                                                                                                                |
| `createCommunity({ ownerPubkey, name, description?, relays }): Promise<Genesis>` | Found a community: returns `{ material, generalChannelId, controlRumors, guestbookRumors }` to wrap and publish. Enforces the name/description byte caps.                                                                    |
| `voiceKeysFor(material, channel): VoiceKeys \| null`                             | Voice room keypair and media root for a channel (CORD-07).                                                                                                                                                                   |
| Types                                                                            | `ConcordKeys`, `CommunityKeys`, `ChannelKeys`, `PlaneInfo` (`type`, `convKey`, `channelId?`, `epoch?`), `WrapTarget`, `Genesis`, `VoiceKeys`.                                                                                |

## Crypto primitives

Low-level CORD-02 Appendix A derivations. Most apps only need `deriveConcordKeys`.

| Export                                                                                                           | Description                                                                |
| ---------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------- |
| `concordHkdf(secret, label, id?, epoch?, extraInfo?): Uint8Array`                                                | A.1 HKDF-SHA256 with the Concord info layout.                              |
| `groupKey(label, secret, id, epoch?): GroupKey`                                                                  | A.2 label output normalized into a secp256k1 keypair plus `convKey`.       |
| `communityId(ownerXonlyHex, ownerSalt): Uint8Array`                                                              | A.4 `community_id` commitment.                                             |
| `epochKeyCommitment(prevEpoch, prevKey): Uint8Array`                                                             | A.5 commitment used by rekey continuity.                                   |
| `controlGroupKey(root, communityId, epoch)` / `guestbookGroupKey(...)`                                           | Control and Guestbook Plane keys.                                          |
| `channelGroupKey(secret, channelId, epoch)`                                                                      | Channel key (`secret` = channel key or `community_root`).                  |
| `dissolvedGroupKey(communityId)`                                                                                 | Dissolution tombstone address (no epoch; stable across Refoundings).       |
| `baseRekeyGroupKey(priorRoot, communityId, newEpoch)` / `channelRekeyGroupKey(priorRoot, channelId, newEpoch)`   | Rekey listen addresses (CORD-06).                                          |
| `grantLocator(communityId, member)` / `banlistLocator(communityId)` / `inviteLinksLocator(communityId, creator)` | Derived `eid` coordinates for Grant, Banlist and invite Registry editions. |
| `recipientLocator(rotator, recipient, scopeId, epoch): string`                                                   | Rekey blob locator.                                                        |
| `inviteBundleKey(token): Uint8Array`                                                                             | Bundle decrypt key from the link token.                                    |
| `editionHash(entityId, version, prev, contentBytes): string`                                                     | Raw edition hash; prefer `computeEditionHash`.                             |
| `voiceGroupKey`, `voiceMediaKey`, `voiceSenderKey(mediaKey, identity)`                                           | CORD-07 voice derivations.                                                 |
| `sha256Hex(bytes): string`                                                                                       | Convenience SHA-256 hex.                                                   |
| `GroupKey` (type)                                                                                                | `{ sk: Uint8Array; pk: string; convKey: Uint8Array }`.                     |

## Envelope (gift wrap) decoding

Building wraps lives in [operations](./operations-factories) (`giftWrap`, `sealRumor`, `wrapSeal`). These helpers read
them back.

| Export                                                                                       | Description                                                                                                  |
| -------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------ |
| `decodeWrap(wrap, convKey): DecodedEvent \| null`                                            | Wrap to `{ rumor, author, wrapId, sealKind, ms, seal }`. Verifies the seal signature and the author binding. |
| `decodeWrapCached(wrap, convKey)`                                                            | Same, memoized on the wrap instance (pass the instance returned by `eventStore.add`).                        |
| `getDecodedWrap(wrap): DecodedEvent \| null \| undefined`                                    | The memoized result, if a decode was attempted.                                                              |
| `getWrapSeal(wrap, convKey)` / `getSealRumor(seal, convKey)` / `getWrapRumor(wrap, convKey)` | Step-by-step decode, no memoization.                                                                         |
| `splitTime(nowMs?): { created_at, ms }`                                                      | Split a JS ms timestamp into seconds and the `ms` remainder.                                                 |
| `rumorMs(rumor): number`                                                                     | Full ms ordering time (`created_at * 1000 + ms`).                                                            |
| `parseMs(tag): number \| null`                                                               | Strict `ms` tag parser (canonical integer 0..999).                                                           |
| `hasMalformedMs(rumor): boolean`                                                             | `ms` tag present but invalid. Membership folds drop these.                                                   |
| `checkChatBinding(tags, channelId, epoch): boolean`                                          | Chat rumor's `channel`/`epoch` tags match the key that opened it. Drop rumors that fail.                     |
| `BACKFILL_KINDS`                                                                             | `[1059]`: kinds a history backfill should request.                                                           |

## Permissions

`PERM` bits (from the root): `MANAGE_ROLES` 1, `MANAGE_CHANNELS` 2, `MANAGE_METADATA` 4, `KICK` 8, `BAN` 16,
`MANAGE_MESSAGES` 32, `CREATE_INVITE` 64, `VIEW_AUDIT_LOG` 256, `MENTION_EVERYONE` 512 (all `bigint`; bit 7 reserved).
`ADMIN_PERMS` is their union.

| Export                                                        | Description                                                                  |
| ------------------------------------------------------------- | ---------------------------------------------------------------------------- |
| `resolveStanding(member, owner, roles, grants): Standing`     | `{ permissions, position, isOwner, roleIds }`. Deleted roles confer nothing. |
| `canActOn(actor, target, required): boolean`                  | Owner, or holds `required` and strictly outranks.                            |
| `hasPerm(perms, perm): boolean`                               | All bits in `perm` are set.                                                  |
| `permNames(perms): PermName[]`                                | Names of the set bits.                                                       |
| `parsePermissions(value): bigint`                             | Role's decimal `permissions` string to bits; `0n` when unparseable.          |
| `refoundAuthority(state): (rotator) => boolean`               | Who may rotate the community root: owner or `BAN` holder.                    |
| `vacVerifier(state, requiredPerm): (rotator, vac) => boolean` | Checks a non-owner's Grant citation (`vac`) and current permission.          |
| `Standing` (type)                                             | Resolved roster standing.                                                    |

## Control Plane fold and editions

| Export                                                                                       | Description                                                                                                                                                                                                                                                |
| -------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `foldControl(events: DecodedEvent[], material): CommunityState`                              | Highest valid edition per entity, roster resolved owner-first. Drops unauthorized, forged and malformed editions. Fills `metadata`, `channels` (including deleted), `roles`, `grants`, `banlist`, `inviteLinks`, `heads`.                                  |
| `computeEditionHash(input: Omit<EditionInput, "vac">): string`                               | The hash the next edition's `ep` (`prevHash`) must cite.                                                                                                                                                                                                   |
| `resolveEditionPin(editions, pin: EditionPin): EditionPinResult`                             | Resolve a `[eid, version, hash]` citation: `matched`, `missing`, `mismatch` or `malformed`.                                                                                                                                                                |
| `MAX_ROLES`                                                                                  | 100: only the 100 lowest `role_id`s fold.                                                                                                                                                                                                                  |
| `CHANNEL_METADATA_FOLD_RULES`, `CHANNEL_KEY_FOLD_DISPOSITION`, `CHANNEL_KEY_STRIPPED_FIELDS` | Per-field channel validation tables. Unknown channel fields are preserved; key-material fields (`id`, `key`, `epoch`, `held`) are stripped.                                                                                                                |
| Types                                                                                        | `EditionInput` (`vsk`, `eid`, `version`, `prevHash?`, `content`, `vac?`), `EditionPin`, `EditionPinResult`, `ChannelFieldGuard`, `ChannelFieldRule`, `ChannelMetadataDeclared`, `ChannelMetadataFoldRules`, `ChannelKeyFoldDisposition`, `DeclaredKeysOf`. |

## Guestbook fold

| Export                                                                                                    | Description                                                                                                                                                                                                                    |
| --------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `foldMembers(guestbook, observed, banlist, resolveStanding, nowMs?, refounder?, verifyVac?): Set<string>` | Joins, leaves and authorized kicks, latest by ms. Snapshots honored only from `refounder`. Entries more than one hour ahead of `nowMs` are ignored. Observed activity re-admits; banned members are removed (never the owner). |
| `JOIN_VERB` / `LEAVE_VERB`                                                                                | `"join"` / `"leave"`: the kind 3306 content.                                                                                                                                                                                   |
| `SNAPSHOT_CHUNK`                                                                                          | 400 members per snapshot event.                                                                                                                                                                                                |
| `JoinLeaveVerb` (type)                                                                                    | `"join" \| "leave"`.                                                                                                                                                                                                           |

## Community List (kind 13302)

A per-user CRDT document: `entries` (memberships with `seed`/`current` `JoinMaterial` and `added_at`) and non-terminal
`tombstones`. A later join resurrects a leave.

| Export                                                                                      | Description                                                               |
| ------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------- |
| `unlockCommunityList(event, signer): Promise<ParsedCommunityList>`                          | Decrypt (NIP-44 to self) and cache; notifies reactive readers.            |
| `isCommunityListUnlocked(event)` / `getCommunityList(event)` / `getLiveCommunities(event)`  | Read the cached plaintext; `undefined` while locked.                      |
| `isValidCommunityList(event)`                                                               | Kind check, narrowing to `CommunityListEvent`.                            |
| `parseCommunityList(json): ParsedCommunityList`                                             | Parse, defaulting `entries`/`tombstones` to `[]`; unknown keys preserved. |
| `mergeCommunities(a, b)` / `mergeCommunityTombstones(a, b)`                                 | Commutative, idempotent merges keyed by `community_id`.                   |
| `liveCommunities(communities, tombstones)` / `isCommunityLive(communities, tombstones, id)` | Derive liveness (newest add vs newest removal).                           |
| `canonicalJson(value): string`                                                              | Key-sorted JSON used for tiebreaks.                                       |
| `communityListByteSize(...)` / `communityListEntryByteSize(entry)`                          | Serialized size, for diagnostics.                                         |
| `COMMUNITY_LIST_MAX_MEMBERSHIPS`                                                            | 50 live memberships.                                                      |
| `LIST_MAX_BYTES`                                                                            | 65535, a historical reference figure only. Not enforced.                  |
| `CommunityListSymbol`                                                                       | Cache symbol.                                                             |
| Types                                                                                       | `ParsedCommunityList`, `CommunityListEvent`.                              |

## Invite List (kind 13303)

The creator's minted links. Entries are immutable once minted (first seen wins). Tombstones are terminal: a revoked link
never comes back.

| Export                                                                                | Description                                                                                   |
| ------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------- |
| `unlockInviteList(event, signer): Promise<ParsedInviteList>`                          | Decrypt and cache; notifies reactive readers.                                                 |
| `isInviteListUnlocked(event)` / `getInviteList(event)` / `getLiveInvites(event)`      | Read the cached plaintext.                                                                    |
| `isValidInviteList(event)`                                                            | Kind check.                                                                                   |
| `parseInviteList(json)`                                                               | Parse with defaults; unknown keys preserved.                                                  |
| `mergeInvites(a, b)` / `mergeTombstones(a, b)`                                        | Token-keyed merges.                                                                           |
| `liveInviteEntries(invites, tombstones)` / `isInviteLive(invites, tombstones, token)` | Derive live links.                                                                            |
| `getInviteBundleLocator(invite): AddressPointer`                                      | Pointer to the entry's kind 33301 bundle (author derived from `signer_sk`).                   |
| `validateInviteListInvite(raw): InviteListInviteValidation`                           | `{ ok: true, value }` or `{ ok: false, field, reason }`.                                      |
| `INVITE_LIST_INVITE_FIELDS`, `InviteListSymbol`                                       | Validated field list; cache symbol.                                                           |
| Types                                                                                 | `ParsedInviteList`, `InviteListEvent`, `InviteListInviteField`, `InviteListInviteValidation`. |

## Invite bundles and links (kind 33301)

| Export                                                                                                                                                                                                                    | Description                                                                                                                                                                                                                                            |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `buildInviteBundle(material, opts?: BuildInviteBundleOptions): InviteBundle`                                                                                                                                              | Bundle from your material. `opts`: `name`, `icon`, `creator_npub`, `label`, `expires_at` (Unix seconds), `channels` (private channel ids). Throws for a channel you hold no key for. Never carries `held_roots`.                                       |
| `validateInviteBundle(bundle): InviteBundle \| undefined`                                                                                                                                                                 | Bound every field and verify the owner proof. Use on every decrypted bundle.                                                                                                                                                                           |
| `newInviteToken(): Uint8Array`                                                                                                                                                                                            | Fresh 16-byte unlock token.                                                                                                                                                                                                                            |
| `buildInviteLink(base, linkSignerPubkey, token, relays): string`                                                                                                                                                          | `$BASE/invite/<naddr>#<fragment>`; relays ride the fragment.                                                                                                                                                                                           |
| `parseInviteLink(url): ParsedInvite`                                                                                                                                                                                      | `{ linkSigner, token, bootstrapRelays }`. Throws on a malformed link.                                                                                                                                                                                  |
| `encodeFragment(token, relays)` / `decodeFragment(fragment)`                                                                                                                                                              | Fragment codec. Decoded relays are filtered to safe `wss://` URLs.                                                                                                                                                                                     |
| `encryptBundle(bundle, token)` / `decryptBundle(content, token)`                                                                                                                                                          | NIP-44 under `inviteBundleKey(token)`. `decryptBundle` output is unvalidated.                                                                                                                                                                          |
| `getInviteBundle(event, token)` / `unlockInviteBundle(event, token)`                                                                                                                                                      | Decrypt and cache (unlock also notifies). Throw on a wrong token. Output is unvalidated.                                                                                                                                                               |
| `isInviteBundleUnlocked(event)` / `getInviteBundleContent(event)`                                                                                                                                                         | Read the cache.                                                                                                                                                                                                                                        |
| `isValidInviteBundle(event)` / `getInviteBundleVsk(event)` / `isInviteBundleRevoked(event)` / `getInviteBundlePointer(event)`                                                                                             | Kind check, `vsk` read (absent means 6, unparseable means 9), revocation check, address pointer.                                                                                                                                                       |
| `isSafeInviteRelayURL(entry)`                                                                                                                                                                                             | Accepts only well-formed `wss://` URLs.                                                                                                                                                                                                                |
| `RELAY_DICTIONARY` / `STOCK_RELAYS`                                                                                                                                                                                       | One-byte relay ids for fragments; the full stock set.                                                                                                                                                                                                  |
| `INVITE_BUNDLE_VSK_LIVE` 6, `INVITE_BUNDLE_VSK_REVOKED` 9                                                                                                                                                                 | Bundle states.                                                                                                                                                                                                                                         |
| `INVITE_BUNDLE_RELAY_CAP` 5, `INVITE_BUNDLE_MAX_CHANNELS` 256, `INVITE_BUNDLE_MAX_HELD_ROOTS` 64, `INVITE_BUNDLE_MAX_HELD_CHANNEL_KEYS` 64, `INVITE_BUNDLE_MAX_TEXT_LENGTH` 256, `INVITE_BUNDLE_MAX_RELAY_URL_LENGTH` 512 | Bounds applied by `validateInviteBundle`.                                                                                                                                                                                                              |
| `INVITE_BUNDLE_FIELD_RULES`, `CHANNEL_KEY_FIELD_RULES`, `HELD_KEY_FIELD_RULES`, `BLOB_POINTER_FIELD_RULES`, `RULE_TABLE_SUBJECT_PROOF`, `rebuildByRules(rules, value)`                                                    | The exhaustive validation tables behind `validateInviteBundle`.                                                                                                                                                                                        |
| `InviteBundleSymbol`                                                                                                                                                                                                      | Cache symbol.                                                                                                                                                                                                                                          |
| Types                                                                                                                                                                                                                     | `BuildInviteBundleOptions`, `ParsedInvite`, `InviteBundleEvent`, plus the rule-table types `BundleFieldRule`, `RuleKind`, `RuleFor`, `RuleForPresent`, `ExhaustiveBundleRules`, `RuleTableKeysExactly`, `AssertNever`, `BundleRuleMismatchAssertions`. |

## Direct invites (kind 3313 in NIP-59)

| Export                                                                  | Description                                                                                         |
| ----------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------- |
| `directInviteFilter(recipient)`                                         | `{ kinds: [1059], "#p": [recipient], "#k": ["3313"] }`.                                             |
| `isValidDirectInvite(event)`                                            | Kind 1059 with the `k:3313` index tag and a hex `p` tag.                                            |
| `unlockDirectInvite(event, signer): Promise<InviteBundle \| undefined>` | Unwrap (standard NIP-59) and return the validated bundle.                                           |
| `isDirectInviteUnlocked(event)` / `lockDirectInvite(event)`             | Gift-wrap unlock state.                                                                             |
| `isValidDirectInviteRumor(rumor)` / `getDirectInviteBundle(rumor)`      | Rumor kind check; parsed and validated bundle (memoized). Returns `undefined` on an invalid bundle. |
| `getDirectInviteRecipient(event)` / `getDirectInviteExpiration(event)`  | `p` tag; NIP-40 expiration in Unix seconds.                                                         |
| `DIRECT_INVITE_INDEX`, `DirectInviteBundleSymbol`                       | `"3313"`; cache symbol.                                                                             |
| Types                                                                   | `DirectInviteEvent`, `DirectInviteRumor`.                                                           |

## Rekey and Refounding (CORD-06)

| Export                                                                                                                         | Description                                                                                                                                                                                                                                                                                   |
| ------------------------------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `buildRefounding(keys, signer, opts): Promise<RefoundingPlan>`                                                                 | New `community_root`: rekey wraps, optional channel rekeys, control compaction wraps, guestbook snapshot wraps, and `next` keys. Needs a NIP-44 signer.                                                                                                                                       |
| `readRekey(keys, rekeyEvents, isAuthorized, self, signer, channels, canRemoveSelf?, verifyVac?): Promise<RekeyOutcome>`        | Fold root rekeys: `adopt` (with `next`), `removed`, or `none`, plus `diagnostics`.                                                                                                                                                                                                            |
| `rollForward(keys, newRoot, newEpoch, refounder, channels): ConcordKeys`                                                       | Adopt a new root, keeping prior roots in `held_roots`.                                                                                                                                                                                                                                        |
| `buildChannelRekey(material, channel, signer, opts)`                                                                           | Rotate one private channel's key. Returns `{ rekeyWraps, next, newEpoch, rekeyKey }`.                                                                                                                                                                                                         |
| `readChannelRekey(channel, rekeyEvents, isAuthorized, self, signer, canRemoveSelf?, verifyVac?): Promise<ChannelRekeyOutcome>` | Fold channel rekeys.                                                                                                                                                                                                                                                                          |
| `rollForwardChannel(channel, newKey, newEpoch): ChannelKey`                                                                    | Adopt a new channel key, keeping the old one in `held`.                                                                                                                                                                                                                                       |
| `classifyRotationAuthority(rotator, vac, owner, controlEditions, isCurrentlyAuthorized, opts)`                                 | Rate a rotator's citation: `eligible`, `parked`, `unauthorized`, `rejected`, `malformed`.                                                                                                                                                                                                     |
| `buildRekeyRumors(rotation, blobs, ms)`                                                                                        | Chunked kind 3303 rumor templates (at most `REKEY_BLOBS_PER_EVENT` = 120 blobs each).                                                                                                                                                                                                         |
| `parseRekey(d)` / `parseRekeyResult(d)` / `groupRotations(parsed)` / `findBlob(set, locatorHex)`                               | Parse chunks, bucket them into rotations, find your blob.                                                                                                                                                                                                                                     |
| `checkContinuity(set, heldEpoch, heldKey)`                                                                                     | `{ ok: true }` or `{ ok: false, reason: "gap" \| "fork" }`.                                                                                                                                                                                                                                   |
| `encodeWrappedKey` / `decodeWrappedKey` / `bytesToBase64` / `base64ToBytes`                                                    | 72-byte wrapped-key codec.                                                                                                                                                                                                                                                                    |
| `rekeyScopeId(scope)` / `rekeyLocator(...)` / `ROOT_SCOPE_HEX`                                                                 | Scope ids and locators.                                                                                                                                                                                                                                                                       |
| `lowerKeyWins(a, b)` / `isStrictlyLowerKey(existing, candidate)`                                                               | Race convergence: the lowest new key wins.                                                                                                                                                                                                                                                    |
| Types                                                                                                                          | `RefoundingPlan`, `RekeyOutcome`, `ChannelRekeyOutcome`, `RekeyCandidateDiagnostic`, `RekeyDiagnosticReason`, `RotationAuthorityOutcome`, `RekeyRotation`, `RekeyRotationSet`, `RekeyBlob`, `RekeyScope`, `ParsedRekey`, `ParsedRekeyResult`, `RekeyParseReason`, `RekeyInconsistencyReason`. |

The client runs these flows for you. See [the admin guide](../guide/admin).

## Chat edits

| Export                                            | Description                               |
| ------------------------------------------------- | ----------------------------------------- |
| `isValidEdit(rumor): rumor is EditRumor`          | Kind 3302 with an `e` tag.                |
| `getEditTarget(rumor): EventPointer \| undefined` | Pointer to the edited message (memoized). |
| `getEditText(rumor): string`                      | Replacement text (`content`).             |
| `EditTargetPointerSymbol`, `EditRumor` (type)     | Cache symbol; narrowed rumor type.        |

## Media attachments (imeta)

| Export                                                                                                      | Description                                                                                                                                                 |
| ----------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `parseImeta(tags): Map<string, MediaAttachment>`                                                            | Every `imeta` tag keyed by URL, with optional AES-GCM `encryption` or an `encryptionError`.                                                                 |
| `MediaAttachmentError`, `InvalidMediaAttachmentEncryptionError`, `UnsupportedMediaAttachmentAlgorithmError` | Value-free errors carrying `issues`.                                                                                                                        |
| Types                                                                                                       | `MediaAttachment`, `AttachmentEncryption` (`algorithm` `"aes-gcm"`, hex `key`, hex `nonce`), `MediaAttachmentFieldIssue`, `MediaAttachmentEncryptionField`. |

## Relays

| Export                        | Description                                                                                           |
| ----------------------------- | ----------------------------------------------------------------------------------------------------- |
| `ExtraRelays`                 | Holder for the transport-only `extraRelays` option: `relays$`, `current`, `merge(base)`, `dispose()`. |
| `toRelaysObservable(option?)` | Resolve an `ExtraRelaysOption` to a deduplicated stream that starts with `[]`.                        |
| `sameRelaySet(a, b): boolean` | Order- and duplicate-insensitive equality.                                                            |
| `ExtraRelaysOption` (type)    | `string[] \| Observable<string[]>`. Never written into published content.                             |

## Caps

| Export                                  | Description                                               |
| --------------------------------------- | --------------------------------------------------------- |
| `NAME_MAX_BYTES`                        | 64 UTF-8 bytes for community, channel and role names.     |
| `DESCRIPTION_MAX_BYTES`                 | 10000 UTF-8 bytes.                                        |
| `utf8ByteLength(value)`                 | Byte length (not `String.length`).                        |
| `assertByteCap(value, maxBytes, field)` | Throws when over the cap (exactly `maxBytes` is allowed). |

Caps are enforced on writes only. Folds keep over-cap values so existing data stays readable.

## Kind constants

`GIFT_WRAP_KIND`, `EPHEMERAL_GIFT_WRAP_KIND`, `ENCRYPTED_SEAL_KIND`, `PLAINTEXT_SEAL_KIND`, `CONTROL_KIND`,
`JOIN_LEAVE_KIND`, `KICK_KIND`, `SNAPSHOT_KIND`, `EDIT_KIND`, `REKEY_KIND`, `WEBXDC_KIND`, `TYPING_KIND`,
`VOICE_PRESENCE_KIND`, `DIRECT_INVITE_KIND`, `COMMUNITY_LIST_KIND`, `INVITE_LIST_KIND`, `INVITE_BUNDLE_KIND`. See
[kinds](./kinds).
