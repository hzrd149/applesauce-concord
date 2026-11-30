# Concepts

This page explains the mental model behind Concord: how a community is keyed, where its data lives on relays, and how
every member reaches the same state without a server. Read it once; the other guides assume this vocabulary.

**Protocol version:** the [Concord specifications](https://github.com/concord-protocol/concord) CORD-01 to CORD-08 at
commit `7e4eb23`, with CORD-07 (audio and video) limited to key and transport primitives.

## Identity and membership

A community has a permanent identity and a set of keys that change over time:

- **Community ID**: a hash of the owner's pubkey and a salt. It never changes, and any member can recompute it to
  confirm who founded the community. Ownership cannot be forged or transferred.
- **Community root**: a random secret. Holding the current root is membership. It is replaced when someone is removed.
- **Control root**: a separate staff-only secret used to sign control traffic. Ordinary members can read the control
  plane but cannot write to it without this key.

Everything a member needs to read a community is bundled as its join material (`community.material`): the ID, owner,
roots, private channel keys, relays and the roots of earlier epochs. Invites deliver it, and the device vault stores it
(see [Storage](./storage)).

## The gift-wrap envelope

All community data travels as gift wraps. Each piece of data is an unsigned rumor, sealed and signed by its real author,
then wrapped and encrypted under a key derived from the community:

```
wrap (kind 1059)      signed by the stream key, encrypted to the stream
└─ seal               signed by the real author
   └─ rumor           the actual event: a message, an edition, a reaction...
```

- Relays only see wraps from pubkeys that look random. Outsiders cannot tell which community or channel a wrap belongs
  to, and relay filters on inner kinds match nothing.
- Authorship is proven by the seal, so a decoded event's author is the real member, not the stream key.
- Control seals are plaintext inside the wrap so their signatures survive being re-wrapped into a new epoch.
- Ephemeral actions such as typing and voice presence use a kind 21059 wrap that relays do not store.

Signing happens only when publishing. Factories and operations build unsigned rumors; the client seals, wraps and
publishes them.

## Planes

Each stream's address comes from a community secret, a label and an epoch:

```
address, signingKey, encryptionKey = derive(secret, label, communityId, epoch)
```

A community is split into several of these streams, called planes:

- **Control**: the authoritative state: metadata, roles, channels, grants, the banlist and the invite registry. Every
  member syncs all of it.
- **Guestbook**: joins, leaves and kicks. The member list is built from it, plus authors seen publishing, minus bans.
- **Channels**: one plane per channel. A public channel's key derives from the community root; a private channel has its
  own random key that only invited members hold.
- **Dissolved**: an address derived from the community ID alone, where the owner can publish a final tombstone.

`ConcordCommunity` stores authenticated envelopes in an account-scoped database, with separate partitions for public and
private chat. It exposes derived observables such as `metadata$`, `channels$`, `roles$` and `members$`, not writable
stores. See [The client](./client).

## Epochs, rekeys and Refoundings

An epoch is a counter on a key. It goes up only when someone is removed:

- A **channel rekey** gives a private channel a new key, leaving out removed members. It needs `MANAGE_CHANNELS`.
- A **Refounding** replaces the community root, which moves control, guestbook and every public channel to new
  addresses. It needs `BAN`. The current control state is copied into the new epoch.

New keys are delivered as encrypted per-member blobs. One verified owner delivery can unlock the new root without
waiting for other delivery chunks. A member is removed only when a complete, authorized rotation contains no blob for
them. The client starts from accepted current keys and can backfill history under earlier keys it still holds. When a
stream has a verified retirement time, messages dated at or before that second stay readable; later messages on the
retired stream are not accepted. See [Administration](./admin) for how to rotate keys.

The Community List keeps two anchors: `seed`, the earliest membership snapshot held, and `current`, the latest. Current
reads start immediately while optional recovery follows verified rotations from the seed and caches recovered keys
locally. History can contain disconnected readable segments: exclusion from one epoch does not prevent using a later
reinvitation, and that reinvitation does not grant the missing epoch's keys.

## Editions and folds

Every authoritative change is an edition: a kind 3308 rumor on the control plane that names an entity (metadata, a role,
a channel, a grant, the banlist...), a version number and the edition it replaces.

```
state = fold(editions)   // per entity: highest valid version wins, never downgrade
```

- Clients refuse to go back to an older version, so a relay replaying a stale grant or a lifted ban is ignored.
- Two valid editions at the same version resolve the same way on every client, so everyone lands on the same state.
- Folds are total: a malformed or unauthorized event is dropped and never breaks the fold.

The client exposes the folded result as `community.state$`. Pure folds such as `foldControl` and `foldMembers` are in
the `/helpers` entrypoint.

State updates as its supporting editions arrive: a staff edit can become applicable when its role and grant arrive
later. After Roles v2 activation, legacy role editions remain chain history; their migrated Roles v2 editions supply
current authority.

## Roles, permissions and rank

Concord separates reading from writing:

- **Read access** comes from holding a key. You can read a channel only if you hold its key.
- **Write authority** comes from rank, which every member checks for themselves. Anyone can publish; honest clients drop
  actions that do not qualify.

The rules:

- A role has a rank and a set of permission bits (`PERM`). A grant gives a member a set of roles.
- Roles v2 uses rank keys; legacy Roles use numeric positions. Lower means more authority. The owner holds every
  permission and cannot be removed.
- To act on someone you need the permission bit **and** a strictly better rank than them. Peers cannot act on each
  other, and nobody can act on themselves.
- Authority must trace back to the owner, and a demoted admin's old grants stop counting.
- Roles v2 can preserve specific past decisions when a member loses authority without letting that member sign new ones
  using their old standing.
- Edition APIs return safe counters as numbers and larger counters as decimal strings. Use `BigInt(version)` to do
  arithmetic without losing precision.

A ban is cooperative: honest clients ignore the banned member, but that member keeps their keys until a Refounding. See
[Administration](./admin).

## The user's lists

Two encrypted documents live outside the community envelope, signed with the user's own key and encrypted to them:

- **Community List**: the communities the user belongs to, synced across devices and Concord clients.
- **Invite List**: the invite links the user created, with their secrets and revocations.

Both merge without coordination: leaving a community leaves a permanent tombstone, so a stale device cannot bring it
back, and fields a client does not understand are preserved. `ConcordClient` manages both (`client.memberships$`,
`client.inviteList$`); see [The client](./client) and [Invites](./invites).

## Dissolution

The owner can end a community for good by publishing a tombstone at an address derived from the community ID. It cannot
be undone. Once a client sees it, sync stops, writes are refused, `dissolved$` emits `true` and `status$` reports the
`"dissolved"` phase. Held history stays readable.

## How the library is layered

- **Helpers** (`/helpers`): pure protocol code: key derivation, permission math, codecs and folds.
- **Operations** (`/operations`): steps that fill a rumor draft, including the seal and wrap.
- **Factories** (`/factories`): build unsigned rumors for each plane and document type.
- **Casts** (`/casts`): readers for the Community List, Invite List, invite bundles and Direct Invites.
- **Client** (`/client`): reactive state, relay I/O, sync, publishing and multi-community management.

Most apps only need the client:

- `ConcordClient` owns the session: the user's lists, one `ConcordCommunity` per membership and the invite manager.
- `ConcordCommunity` syncs one community and exposes its state and write methods (`sendMessage`, `community.admin`...).

The lower layers are for custom engines, bots and tests. See [Entrypoints](../reference/entrypoints) and
[Event kinds](../reference/kinds).
