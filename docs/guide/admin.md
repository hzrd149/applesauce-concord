# Administering a community

Every authority action in a Concord community (metadata, channels, roles, grants, bans, kicks, key rotation,
dissolution) goes through `community.admin`. This page covers the permission model those actions are checked against,
the full admin surface, and the key-rotation tools that actually enforce removals.

It assumes you already have a running `ConcordCommunity` (see [Client](./client)) and know the plane vocabulary from
[Concepts](./concepts).

Stay on the community handle for every administrative write. It checks current permissions and strict rank before
publishing, cites your Grant, seals control editions with the plaintext seal a Refounding needs, and handles the key
material for channels, rotations and Refoundings. Drop to the lower layers only for read-side work or documents the
admin surface does not cover:

- `@applesauce/concord/helpers` (`resolveStanding`, `canActOn`, `hasPerm`, `permNames`, `foldControl`) for pure
  authority math over state you already hold.
- `community.state$` and granular observations for reactive reads; see [Client](./client#reading-community-state).
- `@applesauce/concord/factories` (`EditionFactory`, `KickFactory`) plus `community.publishToPlane` for documents the
  admin surface does not write; see [Publishing raw plane rumors](#publishing-raw-plane-rumors).

## The permission model

Authority is defined by CORD-04 and is rooted at the community owner. Every authority action is a signed edition on the
Control Plane, and **every client re-checks authority when it folds those editions**. Nothing a relay returns is trusted
on its own.

### Permission bits

`PERM` (exported from `@applesauce/concord`) is a `bigint` bitmask. A role's `permissions` field is the decimal string
of an OR of these bits.

- **`MANAGE_ROLES`** (`1n << 0`): create, edit and delete roles, and grant them to members.
- **`MANAGE_CHANNELS`** (`1n << 1`): create and delete channels; rotate private-channel keys; hand out private-channel
  keys.
- **`MANAGE_METADATA`** (`1n << 2`): edit name, description, icon, banner and relay list.
- **`KICK`** (`1n << 3`): remove a member (they can rejoin with a fresh invite). `kick()` also strips the target's
  roles, which needs `MANAGE_ROLES`.
- **`BAN`** (`1n << 4`): add/remove members on the banlist; run a Refounding. `ban()` and `banMembers()` also strip the
  targets' roles, which needs `MANAGE_ROLES`.
- **`MANAGE_MESSAGES`** (`1n << 5`): delete other members' messages.
- **`CREATE_INVITE`** (`1n << 6`): mint invite links (only registries from holders of this bit count toward "public").
- **`VIEW_AUDIT_LOG`** (`1n << 8`): read the audit log of authority actions.
- **`MENTION_EVERYONE`** (`1n << 9`): use `@everyone` / `@here`.
- **`PIN_MESSAGES`** (`1n << 11`): staff capability for Control Plane pins; see [proven pins](./messaging#proven-pins).

Bit 7 is retired and bits 10 and 12 are reserved by the spec. `ADMIN_PERMS` retains its original nine-bit "admin" role
mask and deliberately omits `PIN_MESSAGES`; see [Granting `PIN_MESSAGES`](#granting-pin-messages). Helpers in
`@applesauce/concord/helpers`:

- `hasPerm(perms, perm)`: true only if `perms` holds **every** bit in `perm` (all-of, safe for multi-bit masks).
- `permNames(perms)`: the `PermName[]` set in a mask, for display.
- `parsePermissions(value)`: parse a role's decimal string; malformed input yields `0n`.
- `isStaffPermissionMask(permissions)`: recognizes any of the six Control Plane staff bits: `MANAGE_ROLES`,
  `MANAGE_CHANNELS`, `MANAGE_METADATA`, `BAN`, `CREATE_INVITE`, or `PIN_MESSAGES`.

### Granting `PIN_MESSAGES`

`ADMIN_PERMS` does not include `PIN_MESSAGES`, on purpose:

- Under CORD-04 §3 a Role granted everything today does not inherit a permission added later, so changing the exported
  constant would silently add editorial power to every role already built from it.
- `PIN_MESSAGES` is a staff bit, so its holders receive the control root.
- A pin makes a message permanently attributable to future members.
- Automatic [pin upkeep](./messaging#automatic-pin-upkeep) needs at least one online holder of the bit.

Grant it explicitly: add it to an admin role with `ADMIN_PERMS | PERM.PIN_MESSAGES`, or create a dedicated curator role
with `createRole("Curator", 15, PERM.PIN_MESSAGES)`. The owner can always pin without a Role.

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
  `MANAGE_ROLES` cannot even revoke their own roles. Armada drops every self-targeting Grant a non-owner signs, so
  `grantRoles` refuses to write one; the fold still accepts them from other clients.
- **Grants to a member with no roles.** Their standing is the roleless position, which any role-holder outranks.

The owner bypasses all three rules. Nobody, the owner included, can issue a Grant targeting the owner; the writer
rejects it locally.

In split communities, each `grantRoles` issuance whose resulting role set contains a staff bit carries optional
`control_wrap` alongside `{ member, role_ids }`. The granter encrypts the current epoch and control root to that member
with pairwise NIP-44. Other readers cannot decrypt the root. Reissuing the same staff role set produces a fresh delivery
for recovery. Ordinary-only Grants omit it, and legacy Grants retain their historical behavior.

Delivery requires a matching held `control_root` and NIP-44 support. Staff authority without the secret fails with
`control signing capability unavailable` before signer or publication I/O. Permission, target rank, selected support and
key material are rechecked across encryption, draft preparation and final author lookup/seal signing, before local echo
or relay publication; stale delivery is rejected. A recipient must validate the authenticated Grant author, current
authority, epoch and derived `control_pk` before adopting its root. The pure delivery decoder checks only encoding,
length and safe epoch representation.

The community automatically adopts its own selected, authenticated staff Grant after backfill settles or during live
sync. It decrypts with the actual Grant seal author and accepts only the held epoch and matching control public key.
`onMaterialChange` completes before the signer becomes available. Invalid deliveries leave reads and existing keys
intact; a fresh Grant reissue can recover a failed delivery. `isCurrentStaff(state, member)` exposes the same verified
staff check. Holding a control root still requires current authority for every administrative write.

The spec is ambiguous about whether rule 3 applies to revokes (CORD-04 §2 vs §3/§5). This library implements the strict
reading. Each staff Grant also needs its exact historically authorized `vac` pin and current unbanned, unsuspended
owner-rooted support. Delegations have no fixed depth limit; unresolved cycles grant no authority. A revoke retracts
dependent authority, and an accepted removal floor prevents stale positive Grants from resurrecting it.

This strict target-rank interpretation follows
[pinned CORD-04 §§3–5](https://github.com/concord-protocol/concord/blob/f84d55523593688c70c1b1a1b765992103157f1b/04.md).
Historical `vac` evidence and possession of `control_root` are separate prerequisites from current permission:
synchronize the exact Grant coordinate, version and hash, then enforce current owner-rooted support, required bits,
strict target rank and bans before writing.

### The same rank rule everywhere

Every action that targets a member requires the bit **and** strict outranking:

- **Ban:** each banlist entry is honored only if its signer outranks that entry's target. The owner can never be banned.
  The banlist carries forward across versions: an editor rewrites only the entries it outranks, so leaving out a ban set
  by someone more senior does not lift it, and a banned member cannot edit the list. `ban` and `unban` write from the
  effective banlist, so they keep those carried entries, and `unban` of one you do not outrank rejects with
  `BanlistWriteBlockedError`. `CommunityState.bannedAt` records when each member was last banned; after an unban, their
  earlier Join and activity no longer make them a member until they rejoin or post again.
- **Moderator deletes:** `deleteMessage` on someone else's message needs `MANAGE_MESSAGES` and strict outranking, and
  carries your Grant citation (`vac`) so this library and Armada both honour it in the channel timeline.
- **Kick:** honored only if the signer holds `KICK` and outranks the target.
- **Exclusions** in `rotateChannel` and `refound`: checked locally before anything is published.

Target rank and unresolved support come from verified selected state and tracked gaps, not from the mere presence of a
candidate in history, so unauthorized raw Grant candidates do not give a roleless target immunity from a valid ban.
Suspended target Grants or Roles block staff revokes, bans and kicks until the exact missing chain is recovered. A
verified empty Grant or a member with no Grant remains a valid roleless target. Self-targeting Grants retain their
documented exception.

### Verified editions and local write checks

Relays can return anything, including editions signed by members who lack the bit, forged coordinates, and malformed
JSON. The fold is total: it drops unauthorized or malformed candidates, and editions whose names exceed the CORD-02 §6
caps (64-byte names, 10,000-byte descriptions, or an empty channel name), before resolving same-version ties. Two
authorized editions at the same version resolve by authority first (the owner, then the lower role position) and only
then by the lower rumor ID (CORD-04 §1), as Armada does, so a staff edition never displaces the owner's.

Admin writers check current permissions and strict target rank before publication. They derive outgoing `ev`, `ep` and
`vac` from selected verified heads, so a higher raw rumor cannot change the version or citation. Suspended entities,
missing verification and unsupported Grants/Roles reject writes; gate the UI with `can$` / `canDo` and handle a rejected
promise because authority can change while a draft is being built.

A `vac` must name the acting member's Grant coordinate, exact version and edition hash. Its original authorization is
checked against retained history, then the action is checked against current permissions, rank and bans. Historical pins
confer no permission after demotion or revocation. Missing pins park incoming actions until authenticated evidence
arrives; the client refetches that evidence with a finite attempt budget.

Tracking clients can keep an entity's last verified value visible during a chain gap while enforcement for that entity
is suspended. Other entities continue independently. A fresh joiner can bootstrap authorized compacted heads, but a
staff head lacking its exact Grant pin remains parked. Staff Role edits also need a verified predecessor to prove the
actor outranks the existing Role as well as its proposed position; a compacted staff Role with that witness pruned stays
parked until it arrives. Owner heads retain their intrinsic authority. See
[continuity storage](./storage#control-history-and-verification).

## Checking what the local user can do

`ConcordCommunity` exposes snapshot and reactive forms of the same checks. Use the snapshot form in event handlers and
the `$` form in render paths, so a role change re-renders the gated control.

- `standingOf(member)` (returns `Standing`): a member's resolved bits, position, `isOwner`, `roleIds`.
- `standing$(member)` (returns `Observable<Standing>`): same, re-emitted when roles or grants change.
- `canDo(perm, targetPosition?)` (returns `boolean`): you hold `perm` and strictly outrank `targetPosition`.
- `can$(perm, targetPosition?)` (returns `Observable<boolean>`): reactive `canDo`.
- `canModerate$(member, perm)` (returns `Observable<boolean>`): you hold `perm`, strictly outrank `member`, and `member`
  is not you.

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

- `roles$` (`Observable<Role[]>`): sorted by position (most senior first). Includes deleted roles.
- `grants$` (`Observable<Map<string, string[]>>`): member pubkey to role ids.
- `banlist$` (`Observable<Set<string>>`): banned pubkeys.
- `members$` (`Observable<Set<string>>`): present members: guestbook joins/leaves/kicks, plus anyone seen posting, minus
  banned.
- `inviteLinks$` (`Observable<Set<string>>`): live invite-link signer pubkeys; non-empty means the community is public.
- `metadata$` (`Observable<CommunityMetadata | undefined>`): name, description, relays, icon, banner.
- `channels$` (`Observable<ChannelView[]>`): live channels plus a local `accessible` flag.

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

- `editMetadata(patch)` (requires `MANAGE_METADATA`): merges `patch` over current metadata; unknown fields survive.
  Throws if the merged name or description exceeds its byte cap.
- `setCommunityImage("icon" | "banner", file)` (requires `MANAGE_METADATA`): encrypts and uploads via the configured
  uploader. Throws if none is configured.
- `removeCommunityImage("icon" | "banner")` (requires `MANAGE_METADATA`): drops the pointer only; the blob is not
  deleted from its host.
- `setPause(paused, until?)` (requires `MANAGE_CHANNELS`): publishes Armada's `pause` Community Signal (vsk 12). While
  `activePause(state, nowSeconds)` returns a pause, hide messages from non-staff members created at or after its
  `since`; `until` (unix seconds, at most 30 days ahead) ends it automatically. `CommunityState.pause` holds the folded
  signal, and Refoundings carry it into the new epoch.

```ts
import type { ConcordCommunity } from "@applesauce/concord/client";

declare const community: ConcordCommunity;
declare const iconFile: Blob;

await community.admin.editMetadata({ description: "Weekly book club", custom: { theme: "dark" } });
await community.admin.setCommunityImage("icon", iconFile);
```

Put non-standard metadata under `custom`. CORD-02 §6 reserves every other top-level field for the protocol.

### Channels

- `createChannel(name, { private?, view? })` (requires `MANAGE_CHANNELS`): returns the new `channel_id`. `private`
  defaults to `false`. `view: "forum"` creates a forum channel; `"chat"` or nothing creates a chat channel, and any
  other value throws a `TypeError` before a key is minted. Throws if `name` exceeds its byte cap; otherwise a private
  channel mints and persists its key first.
- `deleteChannel(channelId)` (requires `MANAGE_CHANNELS`): terminal; the id is never reused. No-op if the channel is
  unknown.
- `grantChannelAccess(channels, member)` (requires `MANAGE_CHANNELS`): sends the current key(s) of private channel(s)
  you hold as a Direct Invite.
- `rotateChannel(channelId, { keep, exclude? })` (requires `MANAGE_CHANNELS`): see
  [Rotating a channel key](#rotating-a-channel-key).

There is no `editChannel` (rename) method on the admin surface. Channel editions are versioned like any other entity,
but this library only writes creation and deletion. `deleteChannel` keeps every field the library does not know,
including a `view` value it does not recognise, so a deleted channel still reads back as another client wrote it.

```ts
import type { ConcordCommunity } from "@applesauce/concord/client";

declare const community: ConcordCommunity;
declare const alice: string;

const announcements = await community.admin.createChannel("announcements");
const mods = await community.admin.createChannel("mod-room", { private: true });
const forum = await community.admin.createChannel("ideas", { view: "forum" });

// Give Alice the private channel's key
await community.admin.grantChannelAccess(mods, alice);

// Later: retire the announcements channel for good
await community.admin.deleteChannel(announcements);
```

Private-channel keys and messaging are covered in [Messaging](./messaging). Invite links that grant private channels are
covered in [Invites](./invites).

### Roles and grants

- `createRole(name, position, permissions, scope?)` (requires `MANAGE_ROLES`): returns the new `role_id`. `permissions`
  is a `bigint`; `scope` defaults to `{ kind: "server" }`; `color` is set to `0`.
- `editRole(roleId, patch)` (requires `MANAGE_ROLES`): merges `patch`; keeps the id. Throws `"role not found"` for an
  unknown role.
- `deleteRole(roleId)` (requires `MANAGE_ROLES`): flags it `deleted` and clears its permissions, so clients that ignore
  `deleted` (Armada) also treat it as inert. Grants are untouched. Undo with
  `editRole(id, { deleted: false, permissions })`.
- `grantRoles(member, roleIds)` (requires `MANAGE_ROLES`): **replaces** the member's entire role set. `[]` revokes
  everything.

```ts
import { ADMIN_PERMS, PERM } from "@applesauce/concord";
import type { ConcordCommunity } from "@applesauce/concord/client";
import { firstValueFrom } from "rxjs";

declare const community: ConcordCommunity;
declare const alice: string;
declare const bob: string;

// Two tiers under the owner (position 0)
const adminRole = await community.admin.createRole("Admin", 10, ADMIN_PERMS);
// kick() strips the target's roles with a Grant, so moderators who kick also need MANAGE_ROLES
const modRole = await community.admin.createRole("Moderator", 20, PERM.KICK | PERM.MANAGE_ROLES | PERM.MANAGE_MESSAGES);

await community.admin.grantRoles(alice, [adminRole]);
await community.admin.grantRoles(bob, [modRole]);

// editRole takes the Role shape, so permissions is a decimal string here
await community.admin.editRole(modRole, {
  permissions: (PERM.KICK | PERM.MANAGE_ROLES | PERM.MANAGE_MESSAGES | PERM.CREATE_INVITE).toString(),
});

// Add a role without dropping existing ones: read the current grant first
const grants = await firstValueFrom(community.grants$);
const current = grants.get(bob) ?? [];
await community.admin.grantRoles(bob, [...new Set([...current, adminRole])]);
```

> **Gotcha:** `createRole` takes `permissions` as a `bigint`, but `editRole` patches the raw `Role`, whose `permissions`
> is a decimal **string**. Pass `mask.toString()` to `editRole`.

Role and Grant writers check current verified permissions, supported state and strict Role/target rank before
publication. If Alice (position 10) tries to create a Role at position 5 or to grant the Admin Role (position 10), the
operation rejects before publishing. Receiving folds independently enforce the authority rules. Handle rejected
promises: authority can change during asynchronous preparation, and the writer rechecks it before publication.

### Staff signing capability

New communities use independent community read and control signing roots. Ordinary invitees can read control state
without holding `control_root`. A currently authorized staff member without that root reads normally, but control
wrapping refuses with `control signing capability unavailable` before author signing or publication. Check current
permissions with `canDo`/`can$`; holding `control.signing` is a separate capability requirement.

For split epochs, `grantRoles(member, roleIds)` attaches fresh recipient-only NIP-44 `control_wrap` ciphertext whenever
the resulting supported Roles confer any of `MANAGE_ROLES`, `MANAGE_CHANNELS`, `MANAGE_METADATA`, `BAN`, `CREATE_INVITE`
or `PIN_MESSAGES`. Role names do not classify staff. `KICK` and `MANAGE_MESSAGES` alone do not qualify; `PIN_MESSAGES`
is recognized at bit 11 for delivery only, including Pin List editions. Ordinary-only and legacy Grants omit delivery.
The sender needs its held control root, a NIP-44-capable identity signer, current verified `MANAGE_ROLES` authority and
the strict Role/target rank checks. Reissuing the same role set creates fresh delivery for recovery; do not send the
root in an ordinary invite.

The engine processes its selected verified own Grant from backfill after reaching live state and from live updates. It
requires current unbanned, unsuspended staff support and decrypts against the authenticated Grant seal author. The
standard-base64 plaintext is exactly 40 bytes: an eight-byte big-endian safe epoch followed by the 32-byte control root.
Adoption requires the exact held epoch and a root deriving the held `control_pk`, with selected Grant, authority and
material rechecked across asynchronous work. It durably persists replacement material, rederives keys, registers the
held signer and emits `materialChanged$` before staff writes can use it.

Malformed, forged, stale or mismatched delivery leaves active keys unchanged and does not stop valid control folding or
reading. An eligible Grant is attempted once; if delivery failed, have an authorized staff holder reissue
`grantRoles(member, roleIds)` with the intended current roles. A device can also recover a matching validated held root
from its [private Community List](./storage#device-capabilities). After recovery every write still checks current
authority and strict rank; a root retained after revocation does not authorize staff actions.

### Kicking, banning and leaving

- `kick(member)` (requires `KICK`, `MANAGE_ROLES` and outranking the target): revokes all their roles (Grant with `[]`),
  then publishes a Kick to the guestbook. They may rejoin with a new invite.
- `banMembers(members, { refound? })` (requires `BAN`, `MANAGE_ROLES` and strictly outranking every target): bans
  several members in one Banlist edition. It validates every target first. If any target is an invalid key, the owner,
  yourself, someone you do not outrank, or someone whose roles you cannot strip, it throws `BanMembersError` and
  publishes nothing. `error.failures` lists each `{ member, reason }`, where `reason` is one of `"invalid-key"`,
  `"owner"`, `"self"`, `"not-outranked"`, `"cannot-strip-roles"`, `"refounding-pending"` or `"refounding-blocked"`
  (below). On success it publishes one Banlist edition, then revokes the roles of each target that holds any, and with
  `refound: true` runs one Refounding that excludes every target and keeps everyone else. It resolves
  `{ banned, refounding }`, where `banned` holds the lowercased keys. If a stored, unfinished Refounding would resume
  instead and still deliver the new root to a target, `refound: true` throws `BanMembersError` with `reason`
  `"refounding-pending"` for those targets and publishes nothing. Finish that Refounding with `refound()` first, then
  ban again. If the stored Refounding is one `refound()` refuses to finish (it is blocked, it belongs to another epoch,
  or the Control state it was prepared against has changed), no new Refounding can run, so `refound: true` refuses every
  target with `reason` `"refounding-blocked"` and publishes nothing. Remove that record with
  `admin.discardPendingRefounding()` and ban again, or ban with `refound: false`; see
  [Clearing a stored Refounding that cannot finish](#clearing-a-stored-refounding-that-cannot-finish).
- `ban(member)` is `banMembers([member])` without a Refounding. It still rejects with an error that mentions the outrank
  or `BAN` requirement when you may not ban that member. Banned members are removed from `members$`.
- `unban(member)` (requires `BAN` and strictly outranking the member, as banning does): removes them from the banlist.
  The owner can unban anyone. Anyone else who does not outrank the member gets a `BanlistWriteBlockedError` whose
  `reason` is `"not-outranked"`, and nothing is published. Roles stripped by a ban are **not** restored.

Every Banlist write follows the same rules:

- Writes on one community run one at a time in call order, each building on the list the previous write produced, so two
  `ban` calls made together keep both bans. The last call per member wins: an `unban` queued after a `ban` leaves the
  member unbanned. A write whose Banlist head changes while it publishes is planned again once; if the head changes
  again it rejects with `BanlistHeadChangedError` and publishes nothing, so retry.
- At most 10 Banlist editions are written per minute per community, counting writes still queued. Beyond that the call
  rejects at once with `BanlistRateLimitError` (`retryAfterMs`, `limit`, `windowMs`) and never waits.
- Each write waits for at least one relay to accept the edition. If none does, the call rejects with
  `RequiredPublishError` (`stage` is `"banlist publication"`) and nothing changes locally, so a failed ban is never
  shown as banned.
- A write never silently lifts a ban it cannot vouch for. If the list you would publish keeps a ban of a more senior
  member's target that you do not outrank, the call rejects with `BanlistWriteBlockedError` (`members`, and `reason`
  `"unvouched-entries"`) instead of publishing a list in which that ban would stop taking effect. A more senior member
  has to make that write.
- One Banlist edition fits about 880 members (the 65,535-byte envelope limit). A larger batch is rejected before
  anything is published, so split it.

#### Ban re-heal

When another admin edits the Banlist at the same moment as you, one of the two editions wins and the other's additions
drop out of the list. Your client puts a ban it published back on top of the winning list on its own:

- It acts about a second later for a ban made in this session, and after 5 to 30 seconds for a ban it finds in its own
  history after a restart or from another of your devices, so that device usually heals first.
- Only the account that published a ban re-applies it, never other admins.
- It checks everything again when it fires. It never re-adds a member you unbanned or that someone else removed on
  purpose, and it never lifts a ban. An `unban` call counts as soon as you make it, so even an unban that was
  rate-limited, refused by every relay or blocked stops this session from re-adding the member, including a
  re-application already waiting behind another write or on your signer.
- It gives up on a ban after three re-applications of it and reports a `BanlistReHealError` with `reason`
  `"non-convergence"` on `diagnostics$` (stage `banlist-reheal`, with the Banlist head hash as `key`). It refuses with
  `reason` `"blocked"` instead of carrying a ban you cannot vouch for, and publishes nothing.
- It shares the 10-per-minute Banlist limit but waits for a free slot instead of failing. If your own Banlist writes
  keep the window full through five such waits in a row (the count restarts whenever a re-application of that ban goes
  out), it gives up on that ban and reports `reason` `"rate-limited"`. A re-application that no relay accepts is retried
  a few times and then reported once as `duty-exhausted` with `duty` `banlist-reheal`.
- It stops on demotion, on losing rank over the member, on dissolution, on `dispose()`, while a Refounding you started
  is running, and when a Refounding is adopted (a ban lost before a Refounding is not re-applied afterwards).
- Nothing is stored, so after a restart only your newest Banlist edition is considered. Unbanning a member who is no
  longer on the Banlist but whom that edition still adds republishes the current list unchanged, so a restart cannot
  revive the ban. If that republish would carry a ban you cannot vouch for, `unban()` still resolves without publishing
  and reports a `BanlistReHealError` with `reason` `"unban-not-durable"`: this session never re-adds the member, but a
  restart may.

Drafted upstream question on mixed-rank carry-forward (not yet filed with the CORD authors): CORD-04 §4 does not say how
a writer should treat carried-forward Banlist entries whose original signer outranks the new head's signer. This library
refuses such a write rather than dropping the entries: an ordinary Banlist write rejects with `BanlistWriteBlockedError`
(`reason` `"unvouched-entries"`), and a re-application reports a `BanlistReHealError` with `reason` `"blocked"` on
`diagnostics$`. In both cases nothing is published. Proposed question: may a lower-ranked writer carry such entries
forward unchanged?

Banning a member who curated pins does not republish the channel's Pin List: readers fall back to the last list written
by someone still allowed to pin, and your next `setPins` replaces it. See [Writing pins](./messaging#writing-pins).

A Ban is cooperative moderation. Honest clients drop a banned member's events and refuse their rejoin, but a banned
member keeps every key they already hold and can keep decrypting new traffic. Only a Refounding removes read access
cryptographically (and `rotateChannel` for a private channel). With `refound: true`, private channels stay readable to
the excluded members unless you also rotate them, a stored unfinished Refounding that would still reach a target is
refused before anything is published (see above), and if the Refounding fails the ban stays published and `refound()`
can be called again to resume.

`kick` and `ban` throw before publishing anything if you lack `KICK`/`BAN`, do not strictly outrank the target, or lack
`MANAGE_ROLES` for the role-revoking Grant both of them publish. Gate both actions on `MANAGE_ROLES` as well, for
example `canModerate$(member, PERM.KICK | PERM.MANAGE_ROLES)`.

Neither one cuts off access to keys. A kicked or banned member still holds the community root and every private-channel
key they had. Also, a kicked (not banned) member reappears in `members$` as soon as they post something newer than the
Kick. To actually remove read access, follow up with a key rotation, or ban with `refound: true`:

- the community root: [`refound`](#refounding)
- a single private channel: [`rotateChannel`](#rotating-a-channel-key)

```ts
import type { ConcordCommunity } from "@applesauce/concord/client";

declare const community: ConcordCommunity;
declare const spammers: string[];

// Ban everyone in one edition, then rotate the root and deliver the new key to everyone else
const { banned, refounding } = await community.admin.banMembers(spammers, { refound: true });
console.log("banned", banned.length, "now at epoch", refounding?.epoch);
```

To leave a community yourself, prefer `client.leave(communityId)`. It calls `community.leave()` (publishes a Leave to
the guestbook and disposes the engine) and also tombstones the membership in your Community List so other devices drop
it. Leaving does not revoke your roles. To drop them first, publish a self-targeting Grant with `grantRoles(self, [])`,
which only folds if you hold `MANAGE_ROLES`.

### Invites

`community.admin.createInvite(options)` / `revokeInvite(invite)` (also available as `community.admin.invites.create` /
`.revoke`) mint and retire public invite links; both require `CREATE_INVITE` for the registry edition.
`registerInviteLink` / `unregisterInviteLink` manage the per-creator link registry that those methods maintain; both
reject without publishing when your current registry is not a JSON array of strings. Prefer `client.invites.create` /
`client.invites.revoke`, which also keep your private Invite List in sync. See [Invites](./invites).

### Low-level helpers

These methods are public, but you rarely need them directly:

- `latestEdition(eid)`: the selected verified head `{ version, hash, content }` of a Control Plane entity; rejects
  suspended or inconsistent verification instead of choosing a raw highest-version rumor.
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
- Publishing the rekey wraps is best-effort: relay failures are logged, not thrown.
- Your local engine adopts the new key immediately.
- Live invite links that grant this channel still carry the old key. Re-post them with
  `community.refreshInviteBundles(...)` if new joiners should receive the new one (see
  [Invites](./invites#refreshing-bundles)).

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

New base Refoundings mint independent read and control roots, including upgrades from legacy epochs. Members receive the
new public control address in a **104-byte base blob**; only verified current staff receive its signing root in the
**136-byte staff form**. The caller's `keep` list chooses read recipients; it confers no staff permission. Staff
classification uses the owner or verified current, unbanned and unsuspended support for any of the six Control-writing
bits listed above. Every new base rotation upgrades to split keys; a historical 72-byte base blob remains readable but
is never newly generated. These forms and the upgrade boundary follow
[pinned CORD-06 §§1–3](https://github.com/concord-protocol/concord/blob/f84d55523593688c70c1b1a1b765992103157f1b/06.md).

Refounding requires held current control signing capability as well as current authority. A split member gets
`control signing capability unavailable` before signer, storage or publication calls. Preparation captures material,
exact support, recipient classification, target ranks and channel scope, and aborts if any changes during a signer or
storage await. A stale operation that already reached storage stays explicitly blocked. Reads continue, and a selected
authenticated own-Grant delivery can restore a missing signer as described under [Grants](#grants). Independent
private-channel rotations remain 72-byte scoped operations. Material with neither split field retains its historical
derivation for reads; archived legacy rekeys do not prevent reading a split tip. For what the library provides for audio
and video, see [Audio and video](./audio-video).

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
  channels are rotated, and bundling also requires current `MANAGE_CHANNELS` authority and strict excluded-target rank.
  Pass each channel's real membership, not the community-wide keep list, or members who were never in that channel will
  receive its key. Unnamed private channels keep their current key, so excluded members can still read them until you
  call `rotateChannel` separately.
- **Compaction:** the current Control Plane heads (metadata, roles, grants, channels, banlist, invite registries) are
  re-wrapped into the new epoch, and a guestbook member snapshot is published, so kept members start the new epoch with
  full state.

What it publishes, in order:

1. Root and bundled channel rekeys. Every root artifact must first reach one **common strict majority** of the captured
   normalized protocol relays (`floor(n / 2) + 1`). Concord saves `root-confirmed` before sending any compaction.
2. Control compaction. The entire mandatory set—roots, bundled channel rekeys and compaction—must reach one common
   strict majority of those same protocol relays. Transport extras do not count. Settled partial acknowledgements are
   retained across retries for the exact signed artifacts. Otherwise `refound` throws `RefoundingPublicationError`,
   which carries `rotationId`, `evidence` (per-relay status for each artifact) and `failedArtifactIds`.
3. Durable local adoption: complete paired material is saved before your engine switches epoch, `epoch$` emits, or the
   client re-posts live invite bundles under their unchanged URLs.
4. The guestbook snapshot. This is best-effort; a failure becomes an entry in `result.warnings`, not an error.

Compaction includes only selected unsuspended verified identities, including accepted removals. It transports each
original authenticated plaintext seal verbatim, preserving the author's signature and the exact rumor content. Missing
original seals abort preparation before any artifact is published; unrelated cached wraps cannot independently select or
bootstrap a different head. Retain authenticated evidence as described in
[Storage](./storage#control-history-and-verification).

The resolved `RefoundingResult` is `{ rotationId, epoch, warnings, evidence, commonRelays }`.

In-progress Refoundings are persisted (encrypted to you) in the client's `storage`. If a call fails or the process dies
partway through, the **next** `refound()` call resumes the stored operation from its last completed stage, using the
stored plan. The options you pass to that retry are not applied to it. Stages are `prepared`, `root-confirmed`,
`mandatory-confirmed`, `adopted` and `snapshot-attempted`. Retry preserves the exact signed wraps, IDs, timestamps,
ciphertexts, selected original seals and complete key material; it does not re-sign or mint replacement base keys. Crash
recovery requires durable storage for both the pending record and membership material; the default memory fallback
cannot survive a process restart. See [durable adoption](./client#durable-base-adoption).

Recovery authenticates the original envelopes, actor, epoch, continuity and complete key pair, and recomputes evidence
for the captured relay set. Current authority and staff recipient classification are checked before resumed batches;
stale prepared work remains blocked with its signed bytes intact until you
[discard it](#clearing-a-stored-refounding-that-cannot-finish). Authentic historical version-1 legacy operations resume
their original 72-byte artifacts; the next fresh Refounding always emits split material.

`PendingRefoundingStore.load()` authenticates stored wire and material; a standalone load has no live roster and cannot
establish current authority. The owning community rechecks exact `vac`, current permissions, target ranks and staff
recipients before it publishes a resumed batch. Direct users of `buildRefounding` must supply the matching verified
`state`, guard later awaits with `assertCurrent`, and implement the ordered publication and durable adoption themselves.
Retry through `community.admin.refound()`; disposal prevents further local work but cannot retract published artifacts.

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

### Clearing a stored Refounding that cannot finish

A stored Refounding blocks every new one: each `refound()` call resumes it instead. When `refound()` refuses to finish
it, it rejects every time, until you remove the record with `community.admin.discardPendingRefounding()` (also available
as `community.discardPendingRefounding()`). `refound()` refuses a stored Refounding when:

- the record is marked blocked: it went stale after it reached storage, so it must never resume automatically;
- it belongs to another epoch, because the community has since moved on through other Refoundings;
- the Control state it was prepared against (roles, grants, bans, channels or verified heads) has changed since.

`discardPendingRefounding()` waits for any running `refound()`, removes the record only in those cases, and resolves
`true`. It resolves `false`, and keeps the record, when there is none or when `refound()` can still finish it; call
`refound()` to finish that one. A removal is reported on `diagnostics$` with stage `refounding-discarded`, the record's
`rotationId` as `key` and a `reason` of `blocked`, `other-epoch` or `preparation-changed`. Anything the discarded
operation already published stays on the relays, so start a new Refounding afterwards when its purpose still applies.

```ts
import type { ConcordCommunity } from "@applesauce/concord/client";

declare const community: ConcordCommunity;
declare const keep: string[];

if (await community.admin.discardPendingRefounding()) {
  await community.admin.refound({ keep });
}
```

### Competing rotations and losing-channel recovery

When **another** authorized admin refounds, your engine follows automatically. Continuous same-epoch candidates select
the lowest read root together with **that candidate's** control public key and any held matching signing root. Both
forks' complete descriptors remain readable history; losing control editions cannot become canonical authority. A late
sibling corrects an already-held epoch only downward to a strictly lower root, with persistence before exposure.

If your persisted local operation loses, calling `refound()` again recovers its original branch-only channel secrets
from authenticated self-recipient blobs. It keeps the winning base pair, never publishes the obsolete compaction, and
prepares separate signed channel successors on the authenticated winning chain. Each repair uses the named channel's
saved membership and independent epoch. All repairs must reach one common protocol-relay majority before one durable
material commit. Prepared, confirmed and adopted repair stages retry the same signed bytes; changed authority, material
or winning evidence blocks stale recovery. The encrypted original parent and completed repairs are archived before the
pending slot is cleared. See [pending storage](./storage#what-the-client-writes).

If the lowest read root carries conflicting valid control pairs, the library adopts the pair with the lowest control
address and reports each other pair as a rejected `paired-control-conflict`, so every reader lands on one pair instead
of staying on the old epoch while Armada members move on. If the root is already held, its complete pair is preserved
and conflicting replacement or signer enrichment is refused.

When one complete rotation includes you and a competing one excludes you, you adopt the lowest root you can decrypt, as
Armada does. Only a failure of your own signer to open your blob makes the library wait, since that blob may hold a
lower root.

Disposing the engine retires in-flight work before further batches or key exposure; signed artifacts already sent to
relays remain there. The protected pending record remains available for a later authorized retry. There is no separate
public `resumeRefounding` or cancellation method; `refound()` is the retry entrypoint.

## Rotation diagnostics

Reading a rotation never throws: a candidate rekey that cannot be adopted is reported instead. `rotationDiagnostics$` on
`ConcordCommunity` emits a `RotationDiagnostic` for every root or private-channel rotation candidate that was **not**
adopted:

- `scopeId`: the community id for a root rotation, or the channel id for a channel rekey.
- `candidateId`: the candidate rotation's id.
- `status`: `"parked"` (may resolve when more events arrive) or `"rejected"` (final).
- `reason`: `malformed`, `incomplete`, `inconsistent`, `continuity-gap`, `continuity-fork`, `citation-missing`,
  `citation-mismatch`, `unauthorized`, `owner-citation`, `paired-control-conflict`, `decrypt-failed`,
  `transition-failed`, or `reconciliation-exhausted`.
- `attempt`: refetch attempts so far, while the engine is re-fetching to complete a parked candidate.
- `cause`: local transition failures retain the original programmatic persistence error. Peer decrypt/validation
  diagnostics omit thrown values and plaintext; do not display arbitrary storage or signer error text to other users.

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
with the wrong owner, kind, community ID or chainless shape. A valid marker stops subscriptions, writes and epoch
adoption; held history remains readable and a member can still delete their own retained messages. Configure durable
`storage` to retain the verified signed tombstone across restarts. Old zero-ID markers no longer qualify: the owner must
call `dissolve()` again to publish a bound marker.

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
tags. Options: `plaintext` (defaults to the required plane policy and rejects conflicting values), `ephemeral`,
`ephemeralSk`, `requiredAckStage`. The fold applies the same authority rules to whatever you publish this way.

## See also

- [Concepts](./concepts): planes, epochs and the owner-rooted roster
- [Client](./client): getting a `ConcordCommunity`
- [Invites](./invites): invite links and direct invites
- [Kinds reference](../reference/kinds): `VSK` sub-kinds and event kinds
- [Helpers reference](../reference/helpers): `resolveStanding`, `foldControl`, `foldMembers`
