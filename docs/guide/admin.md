# Administering a community

Every authority action in a community (metadata, channels, roles, grants, kicks, bans, key rotation, dissolution) goes
through `community.admin`. This page explains the permission model those actions are checked against, how to call each
action, and the key rotations that actually cut someone off.

It assumes you have a running community from the [client](./client) and know the vocabulary from [concepts](./concepts).
Full signatures live in the [JSR API docs](https://jsr.io/@applesauce/concord/doc).

## Cancel a pending action

Administrative writes accept an optional caller `signal`, in existing options or a final cancellation-options argument:

```
await community.admin.editMetadata({ name: "Team" }, { signal })
await community.admin.createChannel("planning", { private: true, signal })
await community.admin.refound({ keep: remainingMembers, signal })
```

Cancellation abandons only preparation, not shared synchronization, and does not change when an action requires settled
authority. Once an action invokes its first durable write or relay dispatch, its remaining stages continue under the
usual authority checks and return their existing outcomes. This includes completing a role reduction, key rotation or
invite registration after its first committed step.

Refounding commits when saving its signed pending operation; resuming an existing saved operation continues its
reconciliation. A pre-aborted request starts neither new work nor a resume. An uncancellable external signer may hold a
bounded preparation slot until it settles; cancellation cannot force it to finish or make `drain` report completion.

`unban` is different: it records its suppression intent synchronously when called, which commits the operation even
while its publication is queued. Only a pre-aborted signal prevents that intent; aborting afterwards does not stop the
queued unban. Explicit pending-Refounding discard and writer-epoch minting do not accept caller cancellation.

## Changing relays

`community.admin.editMetadata({ relays })` publishes a relay change that members adopt automatically after folding it.
Connection status and public/private channel subscriptions follow the new set. Readers consider the first five distinct
entries and discard malformed or non-`ws(s)://` URLs and hosts the client's `networkPolicy` refuses (by default local
and private addresses); plain `ws://` and `.onion` relays are kept. An unusable or empty list leaves the current set
intact.

Subscribe to `community.communityRelays$` to display the community's own relays, or `community.relays$` for every relay
this device currently uses: the community's plus the client's `extraRelays` and, for the rest of the session, the relays
it moved away from. Both hold URLs in applesauce's normalized form (`wss://relay.example/`).

The adopted relays are saved in the membership snapshot and used in new invite bundles. Publish the updated Community
List with `client.saveCommunityList()`, or enable `autoSaveCommunityList`, to share that snapshot with your other
devices.

During the current session, previous relays remain additional read/write targets so lagging members can receive the
change and subsequent messages. The client attempts to rebroadcast retained Control history for fresh-device bootstrap;
this does not migrate old chat history. Existing invite links keep their published bootstrap snapshots.

## Permissions

Authority is rooted at the community owner. Every authority action is a signed edition on the Control Plane, and every
client re-checks authority when it folds those editions, so nothing a relay returns is trusted on its own.

`PERM` (from `@applesauce/concord`) is a bitmask. A role holds an OR of these bits:

- `MANAGE_ROLES`: create, edit and delete roles, and grant them to members.
- `MANAGE_CHANNELS`: create and delete channels, rotate private-channel keys, hand out private-channel keys.
- `MANAGE_METADATA`: edit name, description, icon, banner and relay list.
- `KICK`: remove a member; they can rejoin with a fresh invite.
- `BAN`: add and remove members on the banlist, and run a Refounding.
- `MANAGE_MESSAGES`: delete other members' messages.
- `CREATE_INVITE`: mint public invite links.
- `VIEW_AUDIT_LOG`: read the audit log of authority actions.
- `MENTION_EVERYONE`: use `@everyone` and `@here`.
- `PIN_MESSAGES`: curate a channel's pins; see [pins](./pins).

`ADMIN_PERMS` is a ready-made "admin" mask. It deliberately leaves out `PIN_MESSAGES`, so grant that bit explicitly
(`ADMIN_PERMS | PERM.PIN_MESSAGES`, or a dedicated curator role). The owner can always pin.

`hasPerm` and `permNames` in `/helpers` test a mask and list its bit names for display.

## Roles and rank

Roles v2 follows the
[pinned Concord specification](https://github.com/concord-protocol/concord/tree/e28efe0ae4e41eb635df29932c93b58ca84cac72).
Owners can call `await community.admin.activateRolesV2()` after all their members upgrade. Activation is permanent:
older clients cannot follow staff decisions after the change. Existing Roles retain their identities, and existing
channel-scoped access is carried into channel overwrites.

Activation stops if the source Roles, Channels or current epoch change while it is publishing. Retry `activateRolesV2()`
on the same community once its state settles; migration publishes `@everyone` last.

- Roles v2 compares rank keys bytewise, with lower ranks more senior. The owner is always first and a roleless member is
  always last. Peers cannot act on one another.
- Standing combines the bits from a member's Roles with `@everyone`; only higher Roles can support ranked changes.
- A deleted Roles v2 Role is a permanent tombstone and grants nothing.
- Legacy communities still use numeric positions and optional channel scope until their owner activates Roles v2. Check
  `community.state$.value.everyone` to choose the appropriate editor.

## The strict rank rule

Every action that targets a member needs the permission bit **and** a strictly higher rank than the target. Equal rank
cannot act on equal rank, and nobody can act on the owner.

For grants this means a non-owner grant only takes effect if the granter:

1. holds `MANAGE_ROLES`;
2. strictly outranks every role it hands out;
3. strictly outranks the target member's current standing.

Rule 3 also covers revokes and demotions: a junior role manager cannot strip a more senior member, even though an empty
role list hands out nothing. Members with no roles are outranked by anyone holding a role. The owner bypasses all three
rules.

The same rule applies to bans, kicks, moderator deletes, and the `exclude` lists of `rotateChannel` and `refound`. The
library checks it before publishing, and every receiving client checks it again when folding.

## Check what the local user can do

Use the snapshot form in event handlers and the `$` form in render paths, so a role change re-renders gated controls.

- `standingOf(member)` / `standing$(member)`: a member's bits, rank key (legacy position), owner flag and role ids.
- `canDo(perm, targetRank?)` / `can$(perm, targetRank?)`: you hold `perm` and outrank the rank key or legacy position
  (by default "I hold this bit").
- `canModerate$(member, perm)`: you hold `perm`, strictly outrank `member`, and `member` is not you.
- `community.admin.hasPerm(member, perm, targetPosition?)`: the same check for any member.

```ts
import { PERM } from "@applesauce/concord";

// Show "New channel" only to channel managers
community.can$(PERM.MANAGE_CHANNELS).subscribe((allowed) => showNewChannelButton(allowed));

// Kick also strips roles, so gate it on MANAGE_ROLES too
community.canModerate$(member, PERM.KICK | PERM.MANAGE_ROLES).subscribe((allowed) => showKick(allowed));
```

Gating UI is not enough: authority can change while a write is being prepared, so always handle a rejected promise.

### Recover missing Control evidence

A missing predecessor suspends that entity until its authenticated edition is recovered from a relay or a member's
retained copy. Keep the original signed evidence intact and let normal synchronization validate it; creating a
replacement edition or clearing local state does not repair the chain.

An unrelated invite-registry gap does not block an otherwise eligible kick of a roleless member. A kick that strips
Roles still waits for the evidence needed to preserve that member's decisions. Registry edits and Refounding are not
force-repair operations; if the matching predecessor cannot be recovered, the library has no forced-recovery path.

## Read roles, grants, bans and members

These observables on the community are derived from the folded state:

- `roles$`: roles sorted most senior first, including deleted ones.
- `grants$`: member pubkey to role ids.
- `banlist$`: banned pubkeys.
- `members$`: present members, minus banned ones.
- `inviteLinks$`: live invite-link signers; non-empty means the community is public.
- `metadata$` and `channels$`: community metadata and the channel list.

## Edit metadata

All of these need `MANAGE_METADATA`:

```ts
community.admin.editMetadata({ description: "Weekly book club", custom: { theme: "dark" } });
community.admin.setCommunityImage("icon", file); // encrypts it, then stores the ciphertext via the uploader
community.admin.removeCommunityImage("banner"); // drops the pointer; the blob stays on its host
community.admin.setMediaServers(["https://blossom.example.com"]); // where this community's uploads go; null clears
```

`editMetadata` merges the patch over the current metadata. Put app-specific fields under `custom`; other top-level
fields are reserved for the protocol. `custom` merges key by key, so other clients' keys survive: set a key to
`undefined` to remove it (`custom` disappears once empty). There is no call that replaces `custom` wholesale.

The community's media servers are stored in `custom.blossom_servers` until the Concord spec defines a field for media
servers; other clients' `custom` keys are kept. `setMediaServers` takes up to 8 http(s) URLs without credentials
(`.onion` included) and rejects anything else; read the list back with `community.mediaServers$`. To change servers and
other metadata in one edition, spread `mediaServersPatch` into the patch:

```ts
community.admin.editMetadata({ relays, ...mediaServersPatch(servers) });
```

Uploads are covered in [storage](./storage#media-uploads).

`setPause(paused, until?)` (needs `MANAGE_CHANNELS`) publishes a community pause. While `activePause(state, now)`
returns a pause, hide messages from non-staff members sent after it began.

## Manage channels

All of these need `MANAGE_CHANNELS`:

```ts
const general = await community.admin.createChannel("general");
const mods = await community.admin.createChannel("mod-room", { private: true });
const ideas = await community.admin.createChannel("ideas", { view: "forum", topic: "Share your ideas" });

community.admin.grantChannelAccess(mods, alice); // send the private channel's key as a Direct Invite
community.admin.deleteChannel(general); // permanent; the id is never reused
```

Pass `topic` to `createChannel` to include a non-empty topic of at most 1024 UTF-8 bytes in its first edition. Use
`editChannel` to rename a channel or change its topic. Pass `null` to clear `topic`, `category` or `position`; other
fields are kept. On Roles v2, use `createCategory` and `setChannelSync` to share a category's access rules, and
`setChannelOverwrite` to allow or deny bits for everyone, one Role or one member. Use `setChannelPrivacy` to switch
between public and private without replacing the channel. The switch does not make previously public messages secret,
and making a channel public keeps its private-era history readable to members who held its key. Making a channel private
proceeds from the relays that answer, waiting out a silent one, and refuses only when none could be read.
`community.channelPermissions(channelId, member)` resolves policy; confirm local accessibility separately before
offering private reads or writes. Access changes trigger key delivery or rotation. Restricted posting also needs a
writer key and certificate.

### Arrange channels and categories

Categories need Roles v2 (`rolesV2$`). A new Category or channel goes to the end of its group when every entry there
already has a position. Otherwise it is left without one and sorts by name among the other unpositioned entries. Use the
move calls for drag and drop:

```
staff = await community.admin.createCategory("Staff")
ops = await community.admin.createChannel("ops", { category: staff })   // a public channel also syncs to Staff

await community.admin.moveChannel(ops, { before: otherChannel })        // reorder within its group
await community.admin.moveChannel(ops, { category: team, after: x })    // re-file; Channel Sync is unchanged
await community.admin.moveChannel(ops, { category: null })              // unfile, to the end of uncategorized
await community.admin.moveCategory(staff, { before: team })
```

A move publishes one edit for the moved entry. Before that, it gives a position to any neighbour that lacks one or that
leaves no room. If a move stops part-way, it rejects with a `SidebarMoveError` that lists what was already published.
Calling it again finishes the move from the current state. `planChannelMove` and `planCategoryMove` (in `/helpers`)
return the same plan, so you can preview it without publishing.

Messaging in channels is covered in [messaging](./messaging), and invite links that include private channels in
[invites](./invites).

## Manage roles and grants

All of these need `MANAGE_ROLES` and respect the rank rule:

```ts
const admin = await community.admin.createRole("Admin", "V", ADMIN_PERMS);
const mod = await community.admin.createRole("Moderator", "W", PERM.KICK | PERM.MANAGE_ROLES | PERM.MANAGE_MESSAGES);

community.admin.grantRoles(alice, [admin]);
community.admin.editRole(mod, { permissions: newMask.toString() }); // editRole takes the mask as a decimal string
community.admin.deleteRole(mod); // flags it deleted and clears its bits
```

**`grantRoles` replaces the member's whole role set.** Passing `[]` revokes everything. To add a role, read the current
set from `grants$` and pass the union:

```ts
const current = (await firstValueFrom(community.grants$)).get(bob) ?? [];
community.admin.grantRoles(bob, [...new Set([...current, admin])]);
```

### Staff signing capability

Members can read Control Plane state, but only staff can write to it. Staff are members whose roles hold any of
`MANAGE_ROLES`, `MANAGE_CHANNELS`, `MANAGE_METADATA`, `BAN`, `CREATE_INVITE` or `PIN_MESSAGES`; these need the control
signing key on top of the permission bit. `grantRoles` delivers that key privately to the member whenever the new role
set makes them staff, and their client picks it up automatically. If delivery failed, re-issue the same `grantRoles`
call. Holding the key never replaces the permission and rank checks.

## Kick, ban and unban

- `kick(member)` needs `KICK`, `MANAGE_ROLES` and a higher rank. It revokes the member's roles and removes them from the
  guestbook; they can rejoin with a new invite.
- `ban(member)` needs `BAN`, `MANAGE_ROLES` and a higher rank. It adds them to the banlist and revokes their roles.
- `banMembers(members, { refound })` bans several members in one banlist edition. It checks every target first and
  publishes nothing if any one fails (`BanMembersError` lists why). With `refound: true` it also runs one Refounding
  that excludes all of them.
- `unban(member)` needs `BAN` and a higher rank. Roles stripped by the ban are not restored.

```ts
const { banned, refounding } = await community.admin.banMembers(spammers, { refound: true });
```

Good to know:

- **A ban is cooperative.** Honest clients drop a banned member's events and refuse their rejoin, but the member keeps
  every key they already hold and can still decrypt new traffic. **To actually remove access, refound** (or
  `banMembers(..., { refound: true })`); this also rotates every private channel whose key you hold.
- A kicked member also keeps their keys, and reappears in `members$` if they post again.
- If two admins edit the banlist at once and your ban is lost, your client re-applies it automatically.
- Banning a pin curator does not change the channel's pins; see [pins](./pins).
- To leave a community yourself, use `client.leave(communityId)` (see [client](./client)).

## Rotate a channel key

`rotateChannel(channelId, { keep, exclude })` cuts members out of a **private** channel without refounding the whole
community. It mints a new channel key and delivers it only to `keep` (plus you), minus `exclude`. Removed members keep
the history they already decrypted but cannot read anything new.

```ts
community.admin.rotateChannel(modRoom, { keep: [alice, bob], exclude: [mallory] });
```

Good to know:

- Needs `MANAGE_CHANNELS` and the channel's current key; public channels cannot be rotated.
- Pass the channel's full intended readership as `keep`, and name the people you mean to remove in `exclude` so the rank
  check applies to them. Anyone simply left out of `keep` also loses access, without a rank check.
- Live invite links that include this channel still carry the old key; refresh them with
  `community.refreshInviteBundles(...)` (see [invites](./invites)).

## Refound the community

A Refounding rotates the community root to a new epoch and delivers it only to the members you keep. It is the step that
enforces a ban: excluded members cannot read any new public-channel, control or guestbook traffic, and their client
moves the community to phase `"removed"`.

```ts
const members = await firstValueFrom(community.members$);
const result = await community.admin.refound({
  keep: [...members],
  exclude: [mallory],
});
```

- **Who can:** the owner, or a member with `BAN` who strictly outranks everyone in `exclude`.
- **`keep`:** who receives the new root. You are always included and `exclude` is subtracted. Being kept grants no staff
  power.
- **Private channels:** every held private channel rotates automatically for the kept members allowed to read it;
  `channelRekeys` is optional and cannot add recipients outside that readership.
- **Invite containment:** `banMembers(members, { refound: true })` always retires older invite links; use `sever: true`
  with `refound` to request the same behavior explicitly.
- **Legacy private access:** channel-role holders and explicit key deliveries recorded on this device receive the new
  key; unknown readers are not guessed from membership or join attribution, and `result.unrekeyedMembers` lists known
  retained members not rekeyed per channel so you can review and restore access.
- **Preflight:** a ban with refounding checks held-channel access and rotation authority before publishing the ban or
  stripping roles; a compatible saved operation keeps its original preparation on resume.
- **State carries over:** the current metadata, roles, grants, channels, banlist and invite registries move into the new
  epoch, so kept members start with full state.

Good to know:

- **Call `refound()` again to resume.** Progress is saved in the client's `storage`; if a call fails or the app dies
  partway, the next `refound()` call continues the stored operation (the options you pass are ignored for it). Use
  durable storage, or a crash loses that progress.
- Receiving your own prepared rotation does not by itself finish the call: `refound()` still confirms its mandatory
  publications before reporting success, and can resume that same signed operation after a restart.
- If `banMembers(members, { refound: true })` reports `refounding-pending` after a rotation, finish its saved operation
  with `refound()` first, then retry the ban so it gets a fresh rotation.
- If the stored operation can no longer finish (for example community state changed since), `refound()` keeps rejecting.
  Remove it with `community.admin.discardPendingRefounding()`, which resolves `true` when it discarded something, then
  start a new Refounding.
- When another admin refounds, your client follows automatically. If the Refounding leaves you out, the community's
  `removed$` emits once and the client drops the membership.
- `materialStatus$` reports current material-write failures; rejected rotation candidates are available through
  developer logging.

```ts
if (await community.admin.discardPendingRefounding()) {
  await community.admin.refound({ keep });
}
```

## Dissolve a community

`dissolve()` is **owner only** and **irreversible**. Every member sees it regardless of epoch. Afterwards `dissolved$`
emits `true`, `status$` reports phase `"dissolved"`, and subscriptions and writes stop. Already-held history stays
readable.

```ts
community.dissolved$.subscribe((dissolved) => dissolved && showClosedBanner());
if (community.pubkey === community.material.owner) await community.admin.dissolve();
```

## Invites

`community.admin.createInvite` and `revokeInvite` (also `community.admin.invites.create` / `.revoke`) need
`CREATE_INVITE`. Prefer `client.invites.create` and `client.invites.revoke`, which also keep your private Invite List in
sync. See [invites](./invites).

## Publish raw plane rumors

Use `community.admin` for Roles v2 Control writes so the library can verify authority and perform required key or
standing changes. `publishToPlane` still accepts legacy Control drafts and Guestbook or Chat drafts; for channel content
prefer `sendEvent`. See [entrypoints](../reference/entrypoints) for building a rumor by hand.

## See also

- [Concepts](./concepts): planes, epochs and the owner-rooted roster
- [Client](./client): getting a community handle
- [Invites](./invites): invite links and Direct Invites
- [Pins](./pins): pinning messages
- [Event kinds](../reference/kinds): control sub-kinds and event kinds
