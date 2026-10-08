# Administering a community

Every authority action in a Concord community (metadata, channels, roles, grants, bans, kicks, key rotation,
dissolution) goes through `community.admin`. This page covers the permission model those actions are checked against,
the full admin surface, and the key-rotation tools that actually enforce removals.

It assumes you already have a running `ConcordCommunity` (see [Client](./client)) and know the plane vocabulary from
[Concepts](./concepts).

## The permission model

Authority is defined by CORD-04 and is rooted at the community owner. Every authority action is a signed edition on the
Control Plane, and **every client re-checks authority when it folds those editions**. Nothing a relay returns is trusted
on its own.

### Permission bits

`PERM` (exported from `@applesauce/concord`) is a `bigint` bitmask. A role's `permissions` field is the decimal string
of an OR of these bits.

| Bit                | Value     | Allows                                                                                 |
| ------------------ | --------- | -------------------------------------------------------------------------------------- |
| `MANAGE_ROLES`     | `1n << 0` | Create, edit and delete roles, and grant them to members                               |
| `MANAGE_CHANNELS`  | `1n << 1` | Create and delete channels; rotate private-channel keys; hand out private-channel keys |
| `MANAGE_METADATA`  | `1n << 2` | Edit name, description, icon, banner and relay list                                    |
| `KICK`             | `1n << 3` | Remove a member (they can rejoin with a fresh invite)                                  |
| `BAN`              | `1n << 4` | Add/remove members on the banlist; run a Refounding                                    |
| `MANAGE_MESSAGES`  | `1n << 5` | Delete other members' messages                                                         |
| `CREATE_INVITE`    | `1n << 6` | Mint invite links (only registries from holders of this bit count toward "public")     |
| `VIEW_AUDIT_LOG`   | `1n << 8` | Read the audit log of authority actions                                                |
| `MENTION_EVERYONE` | `1n << 9` | Use `@everyone` / `@here`                                                              |

Bit 7 is reserved by the spec and intentionally skipped. `ADMIN_PERMS` is the OR of all nine bits, a convenient "admin"
role mask. Helpers in `@applesauce/concord/helpers`:

- `hasPerm(perms, perm)`: true only if `perms` holds **every** bit in `perm` (all-of, safe for multi-bit masks).
- `permNames(perms)`: the `PermName[]` set in a mask, for display.
- `parsePermissions(value)`: parse a role's decimal string; malformed input yields `0n`.

### Roles, positions and rank

A `Role` is `{ role_id, name, position, permissions, scope, color, deleted? }`.

- **Position is rank. Lower is more senior.** The owner is implicitly at position `0` and holds every bit; no role can
  ever occupy position 0.
- A member's **standing** is the union of the bits of all their (non-deleted) roles, and the lowest position among them.
  A member with no roles sits at the roleless position `0xffffffff` with no bits.
- A role must have an integer position in `1 .. 0xfffffffe`. A non-owner can only create or edit roles at a position
  **strictly below** (numerically greater than) their own.
- A deleted role stays in `roles$` with `deleted: true` but confers no bits and no rank.
- Only the 100 lowest `role_id`s are folded; extra roles are ignored so every client converges on the same set.
- `scope` is `{ kind: "server" }` (default) or `{ kind: "channel", channel_id }`. A channel-scoped role is a membership
  marker for a private channel's readership. It records entitlement only and mints no key: you still deliver keys with
  `grantChannelAccess` and remove access with `rotateChannel`.

`resolveStanding(member, owner, roles, grants)` in `/helpers` computes a `Standing`
(`{ permissions, position, isOwner, roleIds }`). On a community, use `community.standingOf(member)` instead.

### Grants

A Grant assigns a member their **complete** role set (`{ member, role_ids }`). There is one Grant per member, and each
new Grant replaces the previous one. An empty `role_ids` is a revoke. A non-owner Grant folds only if the signer:

1. holds `MANAGE_ROLES`,
2. strictly outranks **every** role it hands out (an unknown `role_id` makes the whole Grant invalid), and
3. strictly outranks the **target member's current standing**.

Rule 3 is the strict target-rank rule. It also applies to revokes and demotions: a junior `MANAGE_ROLES` holder cannot
strip a more senior member, even though an empty `role_ids` hands out nothing. Equal rank cannot act on equal rank. Two
cases skip rule 3 because there is no seniority to protect:

- **Self-targeting Grants**, for example dropping your own roles. Rules 1 and 2 still apply, so a member without
  `MANAGE_ROLES` cannot even revoke their own roles.
- **Grants to a member with no roles.** Their standing is the roleless position, which any role-holder outranks.

The owner bypasses all three rules.

The spec is ambiguous about whether rule 3 applies to revokes (CORD-04 §2 vs §3/§5). This library implements the strict
reading.

### The same rank rule everywhere

Every action that targets a member requires the bit **and** strict outranking:

- **Ban:** each banlist entry is honored only if its signer outranks that entry's target. The owner can never be banned.
- **Kick:** honored only if the signer holds `KICK` and outranks the target.
- **Exclusions** in `rotateChannel` and `refound`: checked locally before anything is published.

### Unauthorized editions are ignored, not errors

Relays can return anything, including editions signed by members who lack the bit, forged coordinates, and malformed
JSON. The fold is total: it drops anything unauthorized or malformed and keeps the last valid head. In practice:

- Most admin writes (`editMetadata`, `createChannel`, `deleteChannel`, `createRole`, `editRole`, `deleteRole`,
  `grantRoles`, `unban`) **do not check authority locally**. An unauthorized call publishes successfully, then is
  ignored by every client's fold (including yours, after the optimistic echo). Gate your UI with `can$` / `canDo` before
  calling them.
- `kick`, `ban`, `rotateChannel`, `grantChannelAccess`, `refound` and `dissolve` **throw** before publishing if you lack
  the authority.

## Checking what the local user can do

`ConcordCommunity` exposes snapshot and reactive forms of the same checks. Use the snapshot form in event handlers and
the `$` form in render paths, so a role change re-renders the gated control.

| Method                         | Returns                | Meaning                                                             |
| ------------------------------ | ---------------------- | ------------------------------------------------------------------- |
| `standingOf(member)`           | `Standing`             | A member's resolved bits, position, `isOwner`, `roleIds`            |
| `standing$(member)`            | `Observable<Standing>` | Same, re-emitted when roles or grants change                        |
| `canDo(perm, targetPosition?)` | `boolean`              | You hold `perm` and strictly outrank `targetPosition`               |
| `can$(perm, targetPosition?)`  | `Observable<boolean>`  | Reactive `canDo`                                                    |
| `canModerate$(member, perm)`   | `Observable<boolean>`  | You hold `perm`, strictly outrank `member`, and `member` is not you |

`targetPosition` defaults to the roleless position `0xffffffff`, so `canDo(perm)` means "I hold this bit". The owner
always passes. `community.admin.hasPerm(member, perm, targetPosition?)` runs the same check for any member.

```ts
import { PERM } from "@applesauce/concord";
import { permNames } from "@applesauce/concord/helpers";
import type { ConcordCommunity } from "@applesauce/concord/client";

declare const community: ConcordCommunity;
declare const memberPubkey: string;

// Show the "New channel" button only to channel managers
community.can$(PERM.MANAGE_CHANNELS).subscribe((allowed) => {
  console.log("can create channels:", allowed);
});

// Show "Kick" on a member row only if we hold KICK and outrank them
community.canModerate$(memberPubkey, PERM.KICK).subscribe((allowed) => {
  console.log("can kick:", allowed);
});

// Inspect a member's standing
const standing = community.standingOf(memberPubkey);
console.log(standing.isOwner, standing.position, permNames(standing.permissions));
```

## Reading roles, grants, bans and members

All of these are observables on `ConcordCommunity`, derived from the folded `state$`:

| Observable     | Type                                         | Notes                                                                                 |
| -------------- | -------------------------------------------- | ------------------------------------------------------------------------------------- |
| `roles$`       | `Observable<Role[]>`                         | Sorted by position (most senior first). Includes deleted roles                        |
| `grants$`      | `Observable<Map<string, string[]>>`          | member pubkey to role ids                                                             |
| `banlist$`     | `Observable<Set<string>>`                    | Banned pubkeys                                                                        |
| `members$`     | `Observable<Set<string>>`                    | Present members: guestbook joins/leaves/kicks, plus anyone seen posting, minus banned |
| `inviteLinks$` | `Observable<Set<string>>`                    | Live invite-link signer pubkeys; non-empty means the community is public              |
| `metadata$`    | `Observable<CommunityMetadata \| undefined>` | Name, description, relays, icon, banner                                               |
| `channels$`    | `Observable<ChannelView[]>`                  | Live channels plus a local `accessible` flag                                          |

```ts
import { combineLatest } from "rxjs";
import type { ConcordCommunity } from "@applesauce/concord/client";

declare const community: ConcordCommunity;

// A member list annotated with each member's highest role
combineLatest([community.members$, community.roles$, community.grants$]).subscribe(([members, roles, grants]) => {
  const rows = [...members].map((pubkey) => {
    const ids = grants.get(pubkey) ?? [];
    // roles$ is sorted most-senior first, so the first match is the highest role
    const top = roles.find((r) => !r.deleted && ids.includes(r.role_id));
    return { pubkey, topRole: top?.name ?? (pubkey === community.material.owner ? "Owner" : "Member") };
  });
  console.table(rows);
});
```

## The admin surface

`community.admin` is a `ConcordCommunityAdmin`. For convenience, `ConcordCommunity` also exposes most of these methods
as flat aliases (`community.createChannel`, `community.ban`, ...) that delegate to it.

### Metadata

| Method                                        | Required bit      | Notes                                                                                                                       |
| --------------------------------------------- | ----------------- | --------------------------------------------------------------------------------------------------------------------------- |
| `editMetadata(patch)`                         | `MANAGE_METADATA` | Merges `patch` over current metadata; unknown fields survive. Throws if the merged name or description exceeds its byte cap |
| `setCommunityImage("icon" \| "banner", file)` | `MANAGE_METADATA` | Encrypts and uploads via the configured uploader. Throws if none is configured                                              |
| `removeCommunityImage("icon" \| "banner")`    | `MANAGE_METADATA` | Drops the pointer only; the blob is not deleted from its host                                                               |

```ts
import type { ConcordCommunity } from "@applesauce/concord/client";

declare const community: ConcordCommunity;
declare const iconFile: Blob;

await community.admin.editMetadata({ description: "Weekly book club", custom: { theme: "dark" } });
await community.admin.setCommunityImage("icon", iconFile);
```

Put non-standard metadata under `custom`. CORD-02 §6 reserves every other top-level field for the protocol.

### Channels

| Method                                         | Required bit      | Notes                                                                                                           |
| ---------------------------------------------- | ----------------- | --------------------------------------------------------------------------------------------------------------- |
| `createChannel(name, { private? })`            | `MANAGE_CHANNELS` | Returns the new `channel_id`. `private` defaults to `false`. A private channel mints and persists its key first |
| `deleteChannel(channelId)`                     | `MANAGE_CHANNELS` | Terminal: the id is never reused. No-op if the channel is unknown                                               |
| `grantChannelAccess(channels, member)`         | `MANAGE_CHANNELS` | Sends the current key(s) of private channel(s) you hold as a Direct Invite                                      |
| `rotateChannel(channelId, { keep, exclude? })` | `MANAGE_CHANNELS` | See [Rotating a channel key](#rotating-a-channel-key)                                                           |

There is no `editChannel` (rename) method on the admin surface. Channel editions are versioned like any other entity,
but this library only writes creation and deletion.

```ts
import type { ConcordCommunity } from "@applesauce/concord/client";

declare const community: ConcordCommunity;
declare const alice: string;

const announcements = await community.admin.createChannel("announcements");
const mods = await community.admin.createChannel("mod-room", { private: true });

// Give Alice the private channel's key
await community.admin.grantChannelAccess(mods, alice);

// Later: retire the announcements channel for good
await community.admin.deleteChannel(announcements);
```

Private-channel keys and messaging are covered in [Messaging](./messaging). Invite links that grant private channels are
covered in [Invites](./invites).

### Roles and grants

| Method                                            | Required bit   | Notes                                                                                                                   |
| ------------------------------------------------- | -------------- | ----------------------------------------------------------------------------------------------------------------------- |
| `createRole(name, position, permissions, scope?)` | `MANAGE_ROLES` | Returns the new `role_id`. `permissions` is a `bigint`; `scope` defaults to `{ kind: "server" }`; `color` is set to `0` |
| `editRole(roleId, patch)`                         | `MANAGE_ROLES` | Merges `patch`; keeps the id. Throws `"role not found"` for an unknown role                                             |
| `deleteRole(roleId)`                              | `MANAGE_ROLES` | Flags it `deleted`. Grants are untouched. Undo with `editRole(id, { deleted: false })`                                  |
| `grantRoles(member, roleIds)`                     | `MANAGE_ROLES` | **Replaces** the member's entire role set. `[]` revokes everything                                                      |

```ts
import { ADMIN_PERMS, PERM } from "@applesauce/concord";
import type { ConcordCommunity } from "@applesauce/concord/client";
import { firstValueFrom } from "rxjs";

declare const community: ConcordCommunity;
declare const alice: string;
declare const bob: string;

// Two tiers under the owner (position 0)
const adminRole = await community.admin.createRole("Admin", 10, ADMIN_PERMS);
const modRole = await community.admin.createRole("Moderator", 20, PERM.KICK | PERM.MANAGE_MESSAGES);

await community.admin.grantRoles(alice, [adminRole]);
await community.admin.grantRoles(bob, [modRole]);

// editRole takes the Role shape, so permissions is a decimal string here
await community.admin.editRole(modRole, {
  permissions: (PERM.KICK | PERM.MANAGE_MESSAGES | PERM.CREATE_INVITE).toString(),
});

// Add a role without dropping existing ones: read the current grant first
const grants = await firstValueFrom(community.grants$);
const current = grants.get(bob) ?? [];
await community.admin.grantRoles(bob, [...new Set([...current, adminRole])]);
```

> **Gotcha:** `createRole` takes `permissions` as a `bigint`, but `editRole` patches the raw `Role`, whose `permissions`
> is a decimal **string**. Pass `mask.toString()` to `editRole`.

Role and grant writes are rank-checked by the fold, not locally. If Alice (position 10) tries to create a role at
position 5, or to grant the Admin role (position 10, not strictly below her), the edition publishes but every client
ignores it.

### Kicking, banning and leaving

| Method          | Required bit + rank    | Effect                                                                                                               |
| --------------- | ---------------------- | -------------------------------------------------------------------------------------------------------------------- |
| `kick(member)`  | `KICK`, outrank target | Revokes all their roles (Grant with `[]`), then publishes a Kick to the guestbook. They may rejoin with a new invite |
| `ban(member)`   | `BAN`, outrank target  | Adds them to the banlist, then revokes all their roles. Banned members are removed from `members$`                   |
| `unban(member)` | `BAN` (fold-checked)   | Removes them from the banlist. Roles stripped by `ban` are **not** restored                                          |

`kick` and `ban` throw before publishing if you lack the bit or do not strictly outrank the target.

Neither one cuts off access to keys. A kicked or banned member still holds the community root and every private-channel
key they had, so they can keep decrypting new traffic. Also, a kicked (not banned) member reappears in `members$` as
soon as they post something newer than the Kick. To actually remove read access, follow up with a key rotation:

- the community root: [`refound`](#refounding)
- a single private channel: [`rotateChannel`](#rotating-a-channel-key)

```ts
import type { ConcordCommunity } from "@applesauce/concord/client";
import { firstValueFrom } from "rxjs";

declare const community: ConcordCommunity;
declare const spammer: string;

await community.admin.ban(spammer);

// Enforce: rotate the root and deliver the new key to everyone except the banned member
const members = await firstValueFrom(community.members$);
const result = await community.admin.refound({ keep: [...members], exclude: [spammer] });
console.log("now at epoch", result.epoch);
```

To leave a community yourself, prefer `client.leave(communityId)`. It calls `community.leave()` (publishes a Leave to
the guestbook and disposes the engine) and also tombstones the membership in your Community List so other devices drop
it. Leaving does not revoke your roles. To drop them first, publish a self-targeting Grant with `grantRoles(self, [])`,
which only folds if you hold `MANAGE_ROLES`.

### Invites

`community.admin.createInvite(options)` / `revokeInvite(invite)` (also available as `community.admin.invites.create` /
`.revoke`) mint and retire public invite links. `registerInviteLink` / `unregisterInviteLink` manage the per-creator
link registry that those methods maintain. See [Invites](./invites).

### Low-level helpers

These methods are public, but you rarely need them directly:

- `latestEdition(eid)`: the current head `{ version, hash, content }` of a Control Plane entity.
- `publishEdition(vsk, eid, content, required?)`: publish the next chained version of an entity.
- `vacFor(actor)`: the `vac` citation of an actor's own Grant (`undefined` for the owner).
- `standingOf`, `canDo`, `hasPerm`: the same checks described above.

## Rotating a channel key

```ts
rotateChannel(channelId: string, opts: { keep: string[]; exclude?: string[] }): Promise<void>
```

Use this to cut someone out of a **private** channel without refounding the whole community, for example after removing
their channel-scoped role. It mints a new channel key and delivers it only to the recipients. Members who are not
recipients keep the history they already decrypted but cannot read anything new.

- Requires `MANAGE_CHANNELS` and a key you hold for that channel. Throws otherwise, and for public channels.
- Recipients are `keep` plus yourself (always added), minus `exclude`.
- Every pubkey in `exclude` must be strictly outranked by you, or the call throws before publishing.
- Anyone simply **left out of `keep`** gets no new key either, and the local rank check does not cover them. Pass the
  channel's full intended readership as `keep`, and name the members you mean to remove in `exclude`, so the rank guard
  applies.
- Receiving clients adopt the rotation only if the rotator holds `MANAGE_CHANNELS` in the folded roster and cites their
  Grant. A member with no blob treats themselves as removed only if the rotator also strictly outranks them, so an
  under-ranked channel manager cannot rekey a senior member out.
- Your local engine adopts the new key immediately.

```ts
import type { ConcordCommunity } from "@applesauce/concord/client";

declare const community: ConcordCommunity;
declare const modRoom: string;
declare const alice: string;
declare const bob: string;
declare const mallory: string;

await community.admin.rotateChannel(modRoom, { keep: [alice, bob], exclude: [mallory] });
```

## Refounding

A **Refounding** (CORD-06 §3) rotates the community root: it mints a new root at epoch `root_epoch + 1` and delivers it
only to the members you keep. It is the enforcement step behind a ban. Excluded members cannot derive the new epoch's
plane keys, so all new public-channel, control and guestbook traffic is invisible to them. Their client sees a complete
rotation with no blob addressed to them and moves the community to phase `"removed"`.

```ts
refound(opts: {
  keep: string[];
  exclude?: string[];
  channelRekeys?: Array<{ channelId: string; keep: string[] }>;
}): Promise<RefoundingResult>
```

- **Authority:** the owner, or any member holding `BAN`. Every pubkey in `exclude` must be strictly outranked (checked
  before anything is built or published).
- **`keep`:** who receives the new root. You are always included; `exclude` is subtracted. As with channel rekeys, a
  member with no blob accepts removal only if the rotator holds `BAN` and strictly outranks them.
- **`channelRekeys`:** private channels to rotate in the same operation, each with its own `keep` list. Only the named
  channels are rotated. Pass each channel's real membership, not the community-wide keep list, or members who were never
  in that channel will receive its key. Unnamed private channels keep their current key, so excluded members can still
  read them until you call `rotateChannel` separately.
- **Compaction:** the current Control Plane heads (metadata, roles, grants, channels, banlist, invite registries) are
  re-wrapped into the new epoch, and a guestbook member snapshot is published, so kept members start the new epoch with
  full state.

What it publishes, in order:

1. Mandatory artifacts: the root rekey, any channel rekeys, and the control compaction. These must all be accepted by a
   **common strict majority** of the community's relays (`floor(n / 2) + 1` relays that accepted every artifact).
   Otherwise `refound` throws `RefoundingPublicationError`, which carries `rotationId`, `evidence` (per-relay status for
   each artifact) and `failedArtifactIds`.
2. Local adoption: your engine switches to the new epoch, `epoch$` emits, and the client re-posts live invite bundles
   under their unchanged URLs.
3. The guestbook snapshot. This is best-effort; a failure becomes an entry in `result.warnings`, not an error.

The resolved `RefoundingResult` is `{ rotationId, epoch, warnings, evidence, commonRelays }`.

In-progress Refoundings are persisted (encrypted to you) in the client's `storage`. If a call fails or the process dies
partway through, the **next** `refound()` call resumes the stored operation from its last completed stage, using the
stored plan. The options you pass to that retry are not applied to it.

```ts
import { RefoundingPublicationError } from "@applesauce/concord/client";
import type { ConcordCommunity } from "@applesauce/concord/client";
import { firstValueFrom } from "rxjs";

declare const community: ConcordCommunity;
declare const mallory: string;
declare const modRoom: string;
declare const modRoomMembers: string[];

const members = await firstValueFrom(community.members$);
try {
  const result = await community.admin.refound({
    keep: [...members],
    exclude: [mallory],
    channelRekeys: [{ channelId: modRoom, keep: modRoomMembers }],
  });
  if (result.warnings.length) console.warn("snapshot did not reach a relay majority", result.warnings);
} catch (err) {
  if (err instanceof RefoundingPublicationError) {
    for (const row of err.evidence) {
      console.error(row.artifact.kind, row.relays.map((r) => `${r.relay}: ${r.status}`));
    }
    // Calling refound() again later resumes this same rotation
  } else throw err;
}
```

When **another** admin refounds, your engine follows automatically. Racing rotations at the same epoch converge on the
lowest key.

## Rotation diagnostics

Reading a rotation never throws: a candidate rekey that cannot be adopted is reported instead. `rotationDiagnostics$` on
`ConcordCommunity` emits a `RotationDiagnostic` for every root or private-channel rotation candidate that was **not**
adopted:

| Field         | Meaning                                                                                                                                                                                                    |
| ------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `scopeId`     | The community id for a root rotation, or the channel id for a channel rekey                                                                                                                                |
| `candidateId` | The candidate rotation's id                                                                                                                                                                                |
| `status`      | `"parked"` (may resolve when more events arrive) or `"rejected"` (final)                                                                                                                                   |
| `reason`      | `malformed`, `incomplete`, `inconsistent`, `continuity-gap`, `continuity-fork`, `citation-missing`, `citation-mismatch`, `unauthorized`, `owner-citation`, `decrypt-failed`, or `reconciliation-exhausted` |
| `attempt`     | Refetch attempts so far, while the engine is re-fetching to complete a parked candidate                                                                                                                    |
| `cause`       | The underlying error, if any (never contains key material)                                                                                                                                                 |

Parked candidates with a recoverable reason are re-fetched a bounded number of times. When that budget runs out, a
`"rejected"` diagnostic with reason `reconciliation-exhausted` is emitted. An `unauthorized` rejection means the rotator
did not hold the required authority in the folded roster, which is what you would see if a removed member who still
holds the old root tries to forge a rotation.

```ts
import type { ConcordCommunity } from "@applesauce/concord/client";

declare const community: ConcordCommunity;

community.rotationDiagnostics$.subscribe((d) => {
  if (d.status === "rejected") console.warn(`rotation ${d.candidateId} in ${d.scopeId} rejected: ${d.reason}`);
});
```

## Dissolving a community

`dissolve()` publishes the dissolution marker. It is **owner only** (it throws for anyone else) and **irreversible**.
The marker uses a plaintext seal on an epoch-independent plane, so every member sees it no matter which epoch they are
on. Afterwards `dissolved$` emits `true` and `status$` reports phase `"dissolved"`. Clients ignore dissolution markers
signed by anyone other than the owner.

```ts
import type { ConcordCommunity } from "@applesauce/concord/client";

declare const community: ConcordCommunity;

community.dissolved$.subscribe((dissolved) => dissolved && console.log("community closed"));
if (community.pubkey === community.material.owner) await community.admin.dissolve();
```

## Publishing raw plane rumors

`community.publishToPlane(target, rumor, opts?)` seals, wraps and publishes a rumor onto a plane:
`{ plane: "control" | "guestbook" | "dissolved" }` or `{ plane: "channel", channelId }`. The admin methods use it
internally. Use it only for documents the admin surface does not cover, and build the rumor with the
[factories](../reference/operations-factories). For channel content, prefer `sendEvent`, which adds the channel binding
tags. Options: `plaintext` (plaintext seal, needed for control editions so a Refounding can re-wrap them), `ephemeral`,
`ephemeralSk`, `requiredAckStage`. The fold applies the same authority rules to whatever you publish this way.

## See also

- [Concepts](./concepts): planes, epochs and the owner-rooted roster
- [Client](./client): getting a `ConcordCommunity`
- [Invites](./invites): invite links and direct invites
- [Kinds reference](../reference/kinds): `VSK` sub-kinds and event kinds
- [Helpers reference](../reference/helpers): `resolveStanding`, `foldControl`, `foldMembers`
