# Concepts

This page covers the mental model behind Concord: how a community is keyed, where its data lives on relays, and how
every client reaches the same state without a server. Section references point to the
[Concord specifications](https://github.com/concord-protocol/concord) (CORD-01 to CORD-08; CORD-07 key and transport
primitives only).

## Identity, read access and control signing

A community separates permanent identity from epoch capabilities (CORD-02 §§1–5):

- **`community_id`**: permanent identity: `sha256("concord/community" ‖ owner ‖ owner_salt)`, a self-certifying
  commitment to the owner (§1). Never changes.
- **`community_root`**: a random 32-byte private key. **Holding the current root is membership** (§2). Rolled by a
  Refounding (CORD-06 §3).
- **`control_root`**: an independent staff-only root for control wrap signing. Ordinary members receive its derived
  **`control_pk`** address, plus the read root, and can read control traffic without acquiring its signer (§5).

Since the `community_id` commits to the owner's pubkey, any member can recompute it from `owner` and `owner_salt` and
confirm who founded the community. Ownership can't be forged and can't be transferred.

In the library, everything a member needs to read a community is a `JoinMaterial`: `community_id`, `owner`,
`owner_salt`, `community_root`, `root_epoch`, private `channels` keys, `relays`, `name`, plus retained `held_roots` from
earlier epochs. Split material also carries `control_pk` and, only when held, `control_root`. Ordinary invites exclude
staff roots; the private Community List preserves the capabilities its holder possesses. See
[the device vault](./storage) and [promotion](./admin#grants).

## Private streams and the gift-wrap envelope

Every piece of community data travels as a **private stream** event (CORD-01). Holders of a stream's signing capability
publish NIP-59-style gift wraps; split control readers hold its conversation key and address without its signing secret:

```
kind 1059 wrap        author = stream pubkey, p = random ephemeral key, NIP-44 under the stream conversation key
└─ seal               kind 20013 (encrypted) or 20014 (plaintext), signed by the REAL author
   └─ rumor           the functional event (kind 9 message, 3308 edition, ...), unsigned
```

- **Relays see only opaque wraps.** A relay sees a kind 1059 event from a pubkey that looks random. Only members can
  derive that pubkey, so outsiders can't even tell which stream an event belongs to.
- **Authorship is proven inside.** The seal carries the author's real signature. Decoding yields a `DecodedEvent` whose
  `author` is the seal's signer, not the stream key.
- **Seal type is fixed per plane.** Control Plane seals are plaintext (kind 20014) so their signatures survive being
  re-wrapped into a new epoch. Dissolution also uses plaintext seals; Guestbook, Chat and rekey planes use encrypted
  seals (kind 20013) (CORD-02 §5/§9). The client rejects mismatched seal types before retaining incoming data.
- **Ephemeral actions** (typing indicators, voice presence) use the same shape inside a kind 21059 wrap, which relays
  must not store (CORD-02 Appendix B).

Signing happens only at the seal/wrap boundary. Factories and operations build unsigned rumors, and the client seals and
wraps them when it publishes.

## Addresses: keys become streams

Each plane's stream address is derived from a community secret (CORD-02 §4):

```
group_key(label, secret, id, epoch) -> { sk, pk, conv_key }
```

`pk` is the address (`{ kinds: [1059], authors: [pk] }`), `sk` signs the wraps, and `conv_key` encrypts them. Changing
the epoch changes the address, so traffic from one epoch can't be linked to the next. The `/helpers` entrypoint exposes
these derivations (`groupKey`, `controlGroupKey`, `channelGroupKey`, `deriveConcordKeys`, ...).

**Ordering.** Nostr `created_at` has one-second resolution, so every Concord rumor also carries an `["ms", "0..999"]`
tag. All protocol comparisons use `created_at * 1000 + ms`.

## Planes

A community's state is spread across several streams:

- **Control** (CORD-02 §5, CORD-04): keyed from `community_root`, per epoch. Carries authoritative state as editions
  (kind 3308): metadata, roles, channels, grants, banlist, invite registry. Read encryption uses `concord/control` with
  `community_root`; the wrap author uses `concord/control-signer` with `control_root`. `ControlKey` is
  `{ pk, convKey, signing? }`: members subscribe at held `control_pk` and use `convKey` to decrypt.
- **Guestbook** (CORD-02 §5): keyed from `community_root`, per epoch. Carries membership motion: Join/Leave (3306), Kick
  (3309), refounder snapshots (3312).
- **Channel (Chat)** (CORD-03): keyed from `community_root` if public, or its own key if private. Carries messages (9),
  threaded replies (1111), reactions (7), deletes (5), edits (3302), ...
- **Dissolved** (CORD-02 §9): keyed from `community_id` only (no key, no epoch). Carries the owner's terminal
  dissolution tombstone.
- **Rekey addresses** (CORD-06 §1–2): keyed from the _prior_ root or channel key. Carry kind 3303 rekey blobs with
  next-epoch keys.

In more detail:

- **Control** is small and every member syncs all of it. Each member folds it into the community's current state.
- **Guestbook** is off-consensus, so nothing else depends on it. The members list is the coalesced guestbook (each
  member's latest Join, Leave or Kick wins), plus authors observed publishing, minus the banlist (CORD-02 §5).
- **Channels** each have their own plane. A **public** channel's key derives from the root, so it rotates for free with
  every Refounding. A **private** channel has an independent random key and its own `channel_epoch`, and only members
  who were handed that key can read it (CORD-03 §1). Every chat rumor commits `["channel", id]` and `["epoch", n]`, and
  receivers drop any rumor whose binding doesn't match the key that opened it (CORD-03 §3).

`ConcordCommunity` gives you a rumor store per plane: `controlStore`, `guestbookStore` and `channelStore(channelId)`,
plus `channelTimeline(channelId, filters)`, the ban-filtered channel view to render from. See
[The client](./client#reading-community-state).

## Epochs, rekeys and Refoundings

An **epoch** is a counter attached to a key. It increases only on a Rekey, when somebody is removed (CORD-02 §3).

- A **channel Rekey** rotates one private channel's key to cut off removed members (CORD-06). It requires
  `MANAGE_CHANNELS`.
- A **Refounding** rolls the `community_root` itself, which moves the control, guestbook and every public channel to new
  addresses (CORD-06 §3). It requires `BAN`. The refounder **compacts** the control plane by re-wrapping each entity's
  current head edition into the new epoch. That's possible because control seals are plaintext, so the original
  signatures stay valid.

New keys are delivered as per-recipient blobs at a precomputed rekey address. A receiver searches for its own locator.
Only after it holds every chunk of a rotation and finds no blob for itself does it conclude it was removed. Continuity
(`prevcommit`) ties each rotation to the key the receiver already holds (CORD-06 §2).

Members keep earlier roots in `held_roots`, so history from every epoch they belonged to stays readable. Key derivations
for those archives are reused while the same material object is retained, so ordinary chat activity does not repeat
historical cryptographic derivation. The client syncs by **walking epochs in order**. Each epoch is fully synced
(control, guestbook, public channels, rekey) before the walk moves to the next, and the live subscription opens only at
the tip. See [How sync works](./client#how-sync-works).

Historical entries carry their own control coordinates and optional staff root. Only absence of both split fields
selects the legacy control derivation; an explicit `control_pk` without `control_root` remains read-only. Use public
`buildChain` to reconstruct epochs rather than copying the tip's coordinates onto old roots.

The next newly initiated base rotation upgrades a legacy community automatically: it creates independent read and staff
signing roots. Ordinary kept recipients get a 104-byte blob containing the read root and control public key; verified
current staff get 136 bytes, adding the matching signing root. A keep list grants no staff authority. A historical
72-byte base blob remains readable, while independent channel rotations keep their scoped 72-byte form and own epochs.
These forms follow
[pinned CORD-06 §1](https://github.com/concord-protocol/concord/blob/f84d55523593688c70c1b1a1b765992103157f1b/06.md#1-rekey-blobs---the-3303-event).

The initiator needs both current verified authority and held current signing capability. Preparation captures and
rechecks actor, authority, recipient classification and material across asynchronous signer/storage work. The client
persists the signed operation, confirms root publication before compaction, and requires one common strict majority of
captured normalized protocol relays across all mandatory artifacts. Transport extras do not count. Complete paired
material is saved before new keys, state, epoch or live subscriptions are exposed; the final guestbook snapshot is
best-effort. Retry resumes authenticated original signed bytes rather than generating a new operation. Authentic older
pending legacy operations resume their original form; subsequent fresh rotations always split. See
[Refounding](./admin#refounding) and [durable adoption](./client#durable-base-adoption).

Concurrent authorized rotations choose the lowest new read root as a whole capability pair. Retained `held_roots` keep
both forks' epoch-local control coordinates and any matching held secrets, so losing messages remain decryptable without
making losing control state authoritative. Late same-epoch correction moves only to a strictly lower sibling. A losing
refounder repairs original branch-only channel secrets on the winning chain using immutable signed successors and a
common repair-set majority before durable adoption. Original compaction seals and rumor bytes stay unchanged.

For equal lowest read roots with different valid control pairs, the library's accepted defensive D-13 policy parks the
class, preserves prior material/evidence/held reads, and refuses conflicting replacement or signer enrichment of an
already-held pair. A strictly lower unambiguous pair can still win. This is not a protocol-defined control comparator;
the
[pinned CORD-06 §3 winner rule](https://github.com/concord-protocol/concord/blob/f84d55523593688c70c1b1a1b765992103157f1b/06.md#3-refounding)
orders read roots only. Disappearing messages (CORD-08) are implemented, and CORD-07 audio and video is limited to key
and transport primitives (see [Audio and video](./audio-video)).

The library's tests run offline, so these live behaviors are residual risks they cannot cover:

- How relays break ties between Community List replacements (kind 33302) that carry the same timestamp.
- Behavior under slow signers or signers that prompt the user, such as remote signers and browser extensions.
- Epochs beyond JavaScript's safe integer range in the number-based API.

## Editions and folds

Every authoritative change is an **edition**: a kind 3308 rumor on the control plane (CORD-04 §1) with these tags:

- `vsk`: entity type: 0 metadata, 1 role, 2 channel, 3 grant, 4 banlist, 8 invite registry, 10 dissolved.
- `eid`: stable entity coordinate (e.g. the `role_id`, `channel_id`, a derived grant locator).
- `ev`: version, starting at 1 and only ever increasing.
- `ep`: hash of the edition it supersedes, which forms a chain.
- `vac`: the Grant edition the actor claims authority under (absent for the owner).

Clients **fold** editions into state per entity. They take the highest version with an intact chain and **refuse to
downgrade**, so a relay replaying a stale grant or a lifted ban is ignored. Two authorized editions at the same version
converge deterministically: authority first, then the lower rumor id. Every client walks the same chains and lands on
the same heads. When two admins edit the Banlist at the same version, one edition wins and this library re-applies its
own lost bans on top of the winner (CORD-04 §4); see [Ban re-heal](./admin#ban-re-heal).

Folds in this library are **total**: a malformed or unauthorized event is dropped and never aborts the fold. The pure
folds live in `/helpers` (`foldControl`, `foldMembers`). The `/models` entrypoint wraps them as reactive models over
rumor stores, and `ConcordCommunity.state$` is the output of `ConcordCommunityStateModel`. See
[Models](../reference/models).

Pins are the clearest example of an entity edition that carries proof. A channel's Pin List is an edition on the control
plane whose entries each bundle the pinned message's sealed bytes and a key expansion, so readers verify the text
without holding the Chat history. The library shows the newest author edit its author has not deleted, drops pins the
author deleted, hides expired ones, and keeps lists current in the background; see
[Proven pins](./messaging#proven-pins).

## Roles, permissions and rank

Concord separates two kinds of permission (CORD-04):

- **Read access** comes from key possession. You can read a channel only if you hold its key.
- **Write authority** comes from rank in an **owner-rooted roster**, which every member checks independently. Authority
  works by rejection: anyone can publish an action, and honest clients drop the ones that don't qualify.

Control publication additionally requires the held signing capability. Current staff authority alone does not create a
secret: a missing signer rejects with `control signing capability unavailable` before author signer I/O. Validated
pairwise own-Grant delivery installs the epoch-bound root after persistence; demotion or bans still remove authority
even when a device retains that secret. See [control capabilities](./client#control-capabilities).

The roster's rules:

- A **Role** (vsk 1) has a `position` and a `permissions` bitmask. A **Grant** (vsk 3) maps a member to role ids. A
  member's permissions are the union of their roles' bits, and their rank is the **lowest** position among those roles
  (§2–3).
- **Lower position = higher authority.** The owner is position 0, holds every bit, and can't be removed. A member with
  no roles ranks last.
- **The strict rank rule:** an actor must hold the required bit **and strictly outrank** the target. Peers can't act on
  each other, nobody can act on themselves, and no edition may claim a position at or above its own signer (§3). The
  owner passes every check as the root of the chain, and no role may claim position 0.
- Authority must trace back to the owner. A grant from someone who isn't ranked above it is not authority, however
  validly it is signed (§2).
- An action cites the exact Grant it acts under (`vac`). A verifier waits until it has synced that Grant, then checks
  the actor's **current** rank, so a demoted admin's old citation grants nothing (§5).

Permission bits are exported as `PERM` (a `bigint` mask: `MANAGE_ROLES`, `MANAGE_CHANNELS`, `MANAGE_METADATA`, `KICK`,
`BAN`, `MANAGE_MESSAGES`, `CREATE_INVITE`, `VIEW_AUDIT_LOG`, `MENTION_EVERYONE`, `PIN_MESSAGES`). `PIN_MESSAGES`
participates in staff classification, and `ADMIN_PERMS` deliberately omits it so that a role granted "everything" today
does not gain editorial power silently (see [Granting `PIN_MESSAGES`](./admin#granting-pin-messages)). Removing a member
happens in three layers with different guarantees: role removal, a cooperative Kick on the guestbook, and cryptographic
removal by Ban plus Refounding (CORD-04 §6). A Ban alone is cooperative: honest clients drop the member's events, but
the member keeps every key they hold, and only a Refounding removes read access. See
[Administration](./admin#kicking-banning-and-leaving).

## Outside the envelope: the user's lists

Three kinds of event are _not_ gift-wrapped stream traffic (CORD-02 Appendix B):

- **Community List** (kind 33302 fragments): the user's memberships: `entries` (`community_id`, `seed`, `current`,
  `added_at`) and `tombstones` for left communities (CORD-02 §8). A legacy kind 13302 list is only read, to import an
  old list.
- **Invite List** (kind 13303): the invite links the user created: per-link token, link-signer secret, URL, label,
  expiry, plus revocation tombstones (CORD-05 §4).
- Public invite bundle (kind 33301): join material encrypted under a key derived from the link's secret token, signed by
  a per-link key (CORD-05 §2).

Both lists are replaceable events, signed with the user's real key and NIP-44-encrypted to the user. They sync
memberships and invites across devices and across different Concord clients:

- **Merging is coordination-free.** In the Community List, `seed` keeps the earliest epoch (for backfilling history),
  `current` keeps the latest (for instant startup), and the newer of `added_at` and `removed_at` decides whether a
  membership is live. Tombstones are permanent, so a stale device can't bring back a community you left.
- **Unknown fields round-trip.** Two clients may share one document, so each must preserve fields it doesn't understand.
- **Hard limits.** The Community List holds at most 50 live memberships, because the whole document must fit inside one
  NIP-44 plaintext (65,535 bytes).

The `/casts` entrypoint exposes both lists as `ConcordCommunityList` and `ConcordInviteList`. Both stay locked until
decrypted with `.unlock(signer)`. `ConcordClient` manages both for you; see [The client](./client#the-community-list).

## Dissolution

The owner can end a community with a terminal tombstone published at an address derived from the `community_id` alone
(CORD-02 §9). Members can always find it, and a Refounding can't move past it. It can't be undone. Once a client sees
it, it permanently seals the community: subscriptions stop, writes and epoch adoption are refused, and held history
remains readable (`dissolved$` emits `true` and `status$.phase` becomes `"dissolved"`). Verified deletion of your own
retained messages remains available. The tombstone must bind `eid` to this community ID; old zero-ID markers are
rejected. Configured durable `storage` retains the signed proof for restart recovery.

## How the library is layered

- **Helpers** (`@applesauce/concord/helpers`): pure protocol code: key derivation, permission math, codecs, total folds.
- **Operations** (`@applesauce/concord/operations`): composable steps that fill a rumor draft, including the seal/wrap
  envelope.
- **Factories** (`@applesauce/concord/factories`): build unsigned rumors for each plane and document type.
- **Casts** (`@applesauce/concord/casts`): accessors for the Community List, Invite List, invite bundles, Direct
  Invites.
- **Models** (`@applesauce/concord/models`): reactive folds from plane rumor stores into community state.
- **Client** (`@applesauce/concord/client`): relay I/O, epoch-walking sync, publishing, multi-community management.

Most apps only need the client, and the layers fit together like this:

- `ConcordClient` owns the session: the user's Community List, one `ConcordCommunity` engine per membership, and the
  invite manager (`client.invites`) and Direct Invite watcher.
- `ConcordCommunity` syncs one community into per-plane rumor stores and runs the `/models` folds over them, exposing
  `state$`, `metadata$`, `channels$`, `roles$`, `members$` and `channelTimeline(...)`.
- Its write methods (`sendMessage`, `community.admin.*`, ...) build rumors with `/factories` and `/operations`, then
  seal, wrap and publish them.
- `/casts` wrap the documents outside the envelope; the client exposes the Invite List as `client.inviteList$`, the
  legacy Community List as the deprecated `client.communityList$`, and the current Community List through
  `client.memberships$`.

The lower layers are there for custom engines, servers, bots and tests. See [Entrypoints](../reference/entrypoints) and
[Event kinds](../reference/kinds).
