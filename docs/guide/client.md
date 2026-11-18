# The client

`ConcordClient` runs one signed-in user's Concord session. It keeps the user's Community List and Invite List, shares
one relay pool and event store, and runs one `ConcordCommunity` engine per joined community. This page covers creating
and running the client, managing memberships, and reading and acting on a community.

```ts
import { ConcordClient } from "@applesauce/concord"; // or "@applesauce/concord/client"
```

## Run a session

Create one client per signed-in user. To switch accounts, dispose the old client and create a new one with the new
signer. See [Getting started](./getting-started) for the full setup.

```ts
const client = new ConcordClient({ signer, relays: ["wss://relay.example.com"] });
await client.start(); // restore memberships, then reconcile the Community List from relays

const community = await client.joinByLink(inviteUrl); // or createNewCommunity / joinByBundle / getCommunity
const sub = community.channels$.subscribe(renderChannelList);

// on sign-out
sub.unsubscribe();
client.dispose();
```

## Options

The constructor does no network or storage I/O. Only `signer` is required.

- `signer`: the user's signer. It needs NIP-44 to save the Community List and follow Refoundings.
- `pool` (default: a client-owned `RelayPool`): every subscription and publish goes through it.
- `eventStore` (default: a new `EventStore` wired to the pool): the shared store for gift wraps and the user's lists.
- `storage` (default `KeyValue.defaultStorage()`): key/value store for the membership mirror and recovery records. See
  [Storage](./storage).
- `databaseFactory` (default: in memory): per-plane databases for decrypted messages. See [Storage](./storage).
- `uploader` (default: none): encrypts and uploads files. Needed for attachments and community images.
- `draftStore` (default: in memory): keeps composer drafts and their attachments across reloads. See
  [Drafts](./messaging#drafts).
- `relays` (default: built-in relays): fallback relays for communities that define none and for the user's lists.
- `extraRelays` (default: none): extra relays added to every request and publish, never written into community state.
  Pass an array or a hot observable such as a `BehaviorSubject`.
- `autoUnlock` (default `false`): decrypt the user's lists and incoming Direct Invites with the signer automatically.
- `autoSaveCommunityList` (default `false`): republish the Community List after sync changes it.
- `watchDirectInvites` (default `true`): start reading the Direct Invite inbox during `start()`.
- `giftWrapReceiver` / `giftWrapReceiverOptions` (default: none): share an app-owned gift wrap receiver, or configure
  the client's own. See [Invites](./invites).
- `pinUpkeep` (default `true`): automatic Pin List upkeep. See [Pins](./pins).
- `logger` (default: the `applesauce:concord` logger): see [Debug logging](#debug-logging).

### Unlock the user's lists

Decrypting the user's own lists calls the signer, which can mean a browser-extension or bunker prompt. With the default
`autoUnlock: false` the client never calls the signer unless you ask:

```ts
await client.start();
await client.unlockCommunityListFragments(); // Community List; memberships$ reports locked until then
await client.invites.unlock(); // Invite List
await client.readPendingDirectInvites(); // incoming Direct Invites
```

Community messages use keys derived from the community, not the user's signer, so they always decrypt automatically.

Good to know:

- While a Community List on relays stays locked, `start()` waits a few seconds for it before resolving. Unlock during
  startup to avoid the wait.
- With `autoSaveCommunityList` off, sync changes set `communityListDirty$`; call `client.saveCommunityList()` yourself,
  for example from an "unsaved changes" banner.

## Lifecycle

- `start()`: restores memberships from the local mirror (so they work offline), reconciles the relay copy of the
  Community List, and starts invites. It resolves once memberships are reconciled; each community keeps syncing in the
  background. Safe to call again, including after it rejects.
- A newer membership restored from the Community List can replace an older community engine; observe `communities$` and
  resolve the current instance with `getCommunity` rather than keeping the old instance.
- `stop()`: pauses. Disposes every community engine and resets the client's observables. A later `start()` rebuilds the
  engines, so fetch them again with `getCommunity`.
- `dispose()`: stops for good and releases everything. Create a new client afterwards.
- `using`: clients, communities and private channels support `Symbol.dispose`, so a `using` declaration disposes them.
- `schedulePurge()`: opt-in periodic removal of expired messages on every community. See [Messaging](./messaging).

```ts
{
  using client = new ConcordClient({ signer });
  await client.start();
  // ...
} // disposed here
```

`client.pubkey` is the user's hex pubkey and throws before `start()`.

## Client observables

- `communities$`: the folded state of every running community (plain snapshots, not engines).
- `phase$`: `"idle"`, `"starting"` or `"ready"`.
- `status$`: phase plus aggregated syncing, live and connected flags across all communities.
- `memberships$` / `memberships()`: the user's Community List as one value. Entries carry community keys, so treat them
  as secrets.
- `communityListStatus$`: whether the Community List is known, partial or complete, and whether a save is held.
- `communityListDirty$`: `true` when the local Community List differs from the last published copy.
- `inviteList$`: the user's Invite List. `client.invites` manages it; see [Invites](./invites).
- `directInvites$`: pending, decrypted and dismissed Direct Invites.
- `diagnostics$`: reports background failures from the client and every community it runs.

To get the engine for a snapshot, look it up by id:

```ts
client.communities$.subscribe((states) => {
  for (const state of states) {
    const community = client.getCommunity(state.material.community_id);
    render(state.metadata?.name, community?.phase$.value);
  }
});
```

## Manage memberships

- `createNewCommunity(name, description, relays)`: creates a community with a `#general` channel and joins it. Pass `[]`
  to use the client's relays.
- `joinByLink(url)`: joins from an invite link. See [Invites](./invites).
- `joinByBundle(bundle)`: joins from an invite bundle, for example from a Direct Invite.
- `leave(communityId)`: leaves and records the leave for the user's other devices.
- `getCommunity(communityId)`: the running engine, or `undefined`.
- `saveCommunityList()`: publishes the Community List if it changed. It never throws; failures go to `diagnostics$`.

Call these after `start()` resolves; before that they reject.

Good to know:

- Joins return immediately. The engine is already started; watch `community.phase$` until it is `"live"`.
- Retrying a join is safe and finishes a join that failed part-way, for example when the signer declined.
- Always leave with `client.leave(id)`, not `community.leave()`, so the leave reaches your other devices.
- Leaving drops the community's keys. To keep reading old history, save `community.material` yourself first.
- Joins and leaves made offline apply locally at once; their Community List save is held until relays answer.

## The Community List

The client merges the local mirror and every relay copy of the Community List, and never overwrites one with the other.
A leave on another device removes the community here; a join that has not been published yet survives a restart; fields
written by other Concord clients are kept. `memberships$` is the read surface. The older `communityList$` cast exists
only to import a legacy list.

## The community engine

Each joined community runs as a `ConcordCommunity`. The client creates and starts it; you get it from
`createNewCommunity`, the join methods and `getCommunity`.

### Read community state

- `metadata$`: name, description, relays, icon, banner.
- `channels$`: stable channel objects for the live channels. See [Messaging](./messaging).
- `channelViews$`: channel metadata with an `accessible` flag (`false` for a private channel you hold no key for).
- `privateChannelStatus$`: a map from channel id to sync phase, epoch, connection and error state for spawned
  private-channel engines; use it for per-channel progress indicators independently of community sync. It starts empty
  until channel metadata and keys spawn engines, not as a complete inventory of held keys. Entries disappear when
  metadata is deleted or removed, or the key is dropped; the stream completes on disposal.
- `roles$`, `grants$`, `members$`, `banlist$`: roles, role assignments, members and banned users.
- `inviteLinks$`: live invite links; non-empty means the community is public.
- `dissolved$`: whether the owner dissolved the community.
- `state$`: the whole folded state. Prefer the streams above, which emit only when their part changes.
- `material`: the current key material. It changes on each Refounding, so read it fresh.
- `communityId`: a stable id that survives Refoundings.
- `controlStore`, `guestbookStore`, `channelStore(id)`: raw rumor stores, for inspection rather than rendering.

### Status

- `phase$`: `"idle"`, `"syncing"`, `"live"`, `"removed"` (a Refounding excluded you) or `"error"`.
- `epoch$`: the current epoch; it goes up with each Refounding.
- `error$`: the last sync error.
- `connected$`: whether any relay for this community has an open connection.
- `status$`: all of the above in one value; its phase becomes `"dissolved"` after dissolution.

The client does not retry an engine in `"error"`. Show `error$` and offer a retry that calls `community.start()`.

### Act

Each action is covered on its own page:

- **Messaging:** `sendMessage`, `replyToThread`, `react`, `editMessage`, `deleteMessage`. See [Messaging](./messaging).
- **Pins:** `setPins`. See [Pins](./pins).
- **Administration:** `community.admin` holds every action that needs authority: metadata, channels, roles, kick, ban,
  rekeys, Refounding and dissolution. See [Administration](./admin).
- **Invites:** `createInvite`, `revokeInvite`, `grantChannelAccess`. See [Invites](./invites).
- **Keys:** `receiveChannelKeys(keys)` merges private-channel keys delivered out of band.

### Check authority

Use the snapshot forms in event handlers and the reactive forms for rendering:

- `standingOf(member)` / `standing$(member)`: owner flag, position, permissions and roles.
- `canDo(perm, targetPosition)` / `can$(perm, targetPosition)`: do I hold `perm` and outrank the target?
- `canModerate$(member, perm)`: can I act on this member? Includes the rank and self checks.

```ts
import { PERM } from "@applesauce/concord";

community.canModerate$(memberPubkey, PERM.KICK).subscribe((allowed) => kickButton.disabled = !allowed);
```

Prefer `canModerate$` over combining `canDo` and `standingOf` yourself.

## How sync works

- **Catch up one epoch at a time.** The engine syncs every plane of an epoch to completion before moving to the next, so
  each step is checked against a complete member list.
- **Follow Refoundings.** At the end of each epoch it adopts a valid Refounding, notices that you were removed, or stops
  at the newest epoch.
- **Preserve a newer held epoch.** Rediscovering an older intermediate rotation does not roll back keys you already
  hold.
- **Go live at the tip.** Only then does it open one live subscription. Private channels sync the same way on their own.
- **Fail loudly.** If every relay fails, the engine enters `"error"` instead of going live on empty history.

Relays that require NIP-42 authentication are answered with the community's own keys, never the user's key.

## Debug logging

The library logs under the `applesauce:concord` namespace. Enable it with `localStorage.debug = "applesauce:concord*"`
in a browser or `DEBUG=applesauce:concord*` in Deno or Node. Each community logs under `:community:<id prefix>`. To tell
several clients apart, pass each a sub-logger:

```ts
import { ConcordClient, logger } from "@applesauce/concord";

const client = new ConcordClient({ signer, logger: logger.extend("alice") });
```
