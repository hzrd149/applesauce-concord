# Concepts

This page covers the mental model behind Concord: how a community is keyed, where its data lives on relays, and how
every client reaches the same state without a server. Section references point to the
[Concord specifications](https://github.com/concord-protocol/concord) (CORD-01 to CORD-06).

## Two secrets: identity and access

A community runs on two values that are kept deliberately apart (CORD-02):

| Value            | What it is                                                                                                             | Changes?                            |
| ---------------- | ---------------------------------------------------------------------------------------------------------------------- | ----------------------------------- |
| `community_id`   | Permanent identity: `sha256("concord/community" ‖ owner ‖ owner_salt)`, a self-certifying commitment to the owner (§1) | Never                               |
| `community_root` | A random 32-byte private key. **Holding the current root is membership** (§2)                                          | Rolled by a Refounding (CORD-06 §3) |

Since the `community_id` commits to the owner's pubkey, any member can recompute it from `owner` and `owner_salt` and
confirm who founded the community. Ownership can't be forged and can't be transferred.

In the library, everything a member needs to read a community is a `JoinMaterial`: `community_id`, `owner`,
`owner_salt`, `community_root`, `root_epoch`, private `channels` keys, `relays`, `name`, plus retained `held_roots` from
earlier epochs. Invite bundles carry it, and the Community List stores it.

## Private streams and the gift-wrap envelope

Every piece of community data travels as a **private stream** event (CORD-01). Members share a stream secret key and
publish NIP-59-style gift wraps signed by that shared key:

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
  re-wrapped into a new epoch. Every other plane uses encrypted seals (kind 20013) (CORD-02 §5).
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

| Plane           | Keyed from                                 | Carries                                                                                                  | Spec                |
| --------------- | ------------------------------------------ | -------------------------------------------------------------------------------------------------------- | ------------------- |
| Control         | `community_root`, per epoch                | Authoritative state as editions (kind 3308): metadata, roles, channels, grants, banlist, invite registry | CORD-02 §5, CORD-04 |
| Guestbook       | `community_root`, per epoch                | Membership motion: Join/Leave (3306), Kick (3309), refounder snapshots (3312)                            | CORD-02 §5          |
| Channel (Chat)  | Public: `community_root`. Private: own key | Messages (9), threaded replies (1111), reactions (7), deletes (5), edits (3302), ...                     | CORD-03             |
| Dissolved       | `community_id` only (no key, no epoch)     | The owner's terminal dissolution tombstone                                                               | CORD-02 §9          |
| Rekey addresses | The _prior_ root or channel key            | Kind 3303 rekey blobs carrying next-epoch keys                                                           | CORD-06 §1–2        |

- **Control** is small and every member syncs all of it. Each member folds it into the community's current state.
- **Guestbook** is off-consensus, so nothing else depends on it. The members list is the coalesced guestbook (each
  member's latest Join, Leave or Kick wins), plus authors observed publishing, minus the banlist (CORD-02 §5).
- **Channels** each have their own plane. A **public** channel's key derives from the root, so it rotates for free with
  every Refounding. A **private** channel has an independent random key and its own `channel_epoch`, and only members
  who were handed that key can read it (CORD-03 §1). Every chat rumor commits `["channel", id]` and `["epoch", n]`, and
  receivers drop any rumor whose binding doesn't match the key that opened it (CORD-03 §3).

`ConcordCommunity` gives you a rumor store per plane: `controlStore`, `guestbookStore` and `channelStore(channelId)`.
See [The client](./client#reading-community-state).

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

Members keep earlier roots in `held_roots`, so history from every epoch they belonged to stays readable. The client
syncs by **walking epochs in order**. Each epoch is fully synced (control, guestbook, public channels, rekey) before the
walk moves to the next, and the live subscription opens only at the tip. See [How sync works](./client#how-sync-works).

## Editions and folds

Every authoritative change is an **edition**: a kind 3308 rumor on the control plane (CORD-04 §1) with these tags:

| Tag   | Meaning                                                                                         |
| ----- | ----------------------------------------------------------------------------------------------- |
| `vsk` | Entity type: 0 metadata, 1 role, 2 channel, 3 grant, 4 banlist, 8 invite registry, 10 dissolved |
| `eid` | Stable entity coordinate (e.g. the `role_id`, `channel_id`, a derived grant locator)            |
| `ev`  | Version, starting at 1 and only ever increasing                                                 |
| `ep`  | Hash of the edition it supersedes, which forms a chain                                          |
| `vac` | The Grant edition the actor claims authority under (absent for the owner)                       |

Clients **fold** editions into state per entity. They take the highest version with an intact chain and **refuse to
downgrade**, so a relay replaying a stale grant or a lifted ban is ignored. Two authorized editions at the same version
converge deterministically: authority first, then the lower rumor id. Every client walks the same chains and lands on
the same heads.

Folds in this library are **total**: a malformed or unauthorized event is dropped and never aborts the fold. The pure
folds live in `/helpers` (`foldControl`, `foldMembers`). The `/models` entrypoint wraps them as reactive models over
rumor stores, and `ConcordCommunity.state$` is the output of `ConcordCommunityStateModel`. See
[Models](../reference/models).

## Roles, permissions and rank

Concord separates two kinds of permission (CORD-04):

- **Read access** comes from key possession. You can read a channel only if you hold its key.
- **Write authority** comes from rank in an **owner-rooted roster**, which every member checks independently. Authority
  works by rejection: anyone can publish an action, and honest clients drop the ones that don't qualify.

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
`BAN`, `MANAGE_MESSAGES`, `CREATE_INVITE`, `VIEW_AUDIT_LOG`, `MENTION_EVERYONE`). `ADMIN_PERMS` is the union of all of
them. Removing a member happens in three layers with different guarantees: role removal, a cooperative Kick on the
guestbook, and cryptographic removal by Ban plus Refounding (CORD-04 §6). See [Administration](./admin).

## Outside the envelope: the user's lists

Three kinds of event are _not_ gift-wrapped stream traffic (CORD-02 Appendix B):

| Kind  | Event                | What it holds                                                                                                                        |
| ----- | -------------------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| 13302 | **Community List**   | The user's memberships: `entries` (`community_id`, `seed`, `current`, `added_at`) and `tombstones` for left communities (CORD-02 §8) |
| 13303 | **Invite List**      | The invite links the user created: per-link token, link-signer secret, URL, label, expiry, plus revocation tombstones (CORD-05 §4)   |
| 33301 | Public invite bundle | Join material encrypted under a key derived from the link's secret token, signed by a per-link key (CORD-05 §2)                      |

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
it, it treats the community as read-only (`dissolved$` emits `true` and `status$.phase` becomes `"dissolved"`).

## How the library is layered

| Layer      | Entrypoint                       | Role                                                                          |
| ---------- | -------------------------------- | ----------------------------------------------------------------------------- |
| Helpers    | `@applesauce/concord/helpers`    | Pure protocol code: key derivation, permission math, codecs, total folds      |
| Operations | `@applesauce/concord/operations` | Composable steps that fill a rumor draft, including the seal/wrap envelope    |
| Factories  | `@applesauce/concord/factories`  | Build unsigned rumors for each plane and document type                        |
| Casts      | `@applesauce/concord/casts`      | Accessors for the Community List, Invite List, invite bundles, Direct Invites |
| Models     | `@applesauce/concord/models`     | Reactive folds from plane rumor stores into community state                   |
| Client     | `@applesauce/concord/client`     | Relay I/O, epoch-walking sync, publishing, multi-community management         |

Most apps only need the client. The lower layers are there for custom engines, servers, bots and tests. See
[Entrypoints](../reference/entrypoints) and [Event kinds](../reference/kinds).
