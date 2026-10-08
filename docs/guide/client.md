# The client

`ConcordClient` manages one signed-in user's Concord session. It owns the user's Community List and Invite List, the
shared relay pool and event store, and one `ConcordCommunity` engine per joined community. This page covers its options,
lifecycle and observables, then the per-community engine and how sync works.

```ts
import { ConcordClient } from "@applesauce/concord"; // or "@applesauce/concord/client"
```

Create one client per signed-in user. To switch accounts, `dispose()` the old client and create a new one with the new
signer.

## Options

`new ConcordClient(options: ConcordClientOptions)`. The constructor does no network or storage I/O.

| Option                  | Type                               | Default                          | Purpose                                                                                                                         |
| ----------------------- | ---------------------------------- | -------------------------------- | ------------------------------------------------------------------------------------------------------------------------------- |
| `signer`                | `ISigner`                          | required                         | The user's signer. Needs NIP-44 to save the Community List and follow Refoundings.                                              |
| `pool`                  | `RelayPool`                        | required                         | Every subscription and publish goes through it.                                                                                 |
| `eventStore`            | `EventStore`                       | `new EventStore()`               | Shared wrap-level store: deduplicates kind 1059 wraps, holds the 13302/13303 lists, local NIP-77 store.                         |
| `storage`               | `ConcordStorage`                   | `Storage.defaultStorage()`       | Async key/value store for the membership mirror and pending Refoundings. Wraps `localStorage` when available, otherwise memory. |
| `uploader`              | `ConcordUploader`                  | none                             | Encrypts and uploads media. Required for file attachments and community icons/banners.                                          |
| `storeFactory`          | `ConcordStoreFactory`              | in-memory `RumorStore` per plane | `(communityId, planeKey) => RumorStore \| AsyncRumorStore`. Return a persistent store to cache decrypted rumors.                |
| `relays`                | `string[]`                         | built-in stock relays            | Fallback relays for communities that define none and for the user's lists. An empty array also falls back.                      |
| `extraRelays`           | `string[] \| Observable<string[]>` | none                             | Extra transport targets added to every request and publish. Never written into protocol state.                                  |
| `autoUnlock`            | `boolean`                          | `false`                          | Decrypt the user's lists and incoming Direct Invites automatically with the signer.                                             |
| `autoSaveCommunityList` | `boolean`                          | `false`                          | Republish the Community List after sync-time changes (debounced).                                                               |
| `watchDirectInvites`    | `boolean`                          | `true`                           | Start the Direct Invite inbox watcher during `start()`.                                                                         |
| `logger`                | `Debugger`                         | the `applesauce:concord` logger  | Debug logger. Sub-namespaces such as `:invite`, `:publish` and `:community:<id>` extend from it.                                |

`Storage`, `ConcordStorage`, `ConcordStoreFactory` and `ConcordUploader` are covered in [Storage](./storage).

### `autoUnlock`

The user's Community List (kind 13302) and Invite List (kind 13303) are encrypted to the user, and so are incoming
Direct Invites. Decrypting them calls the signer, which can mean a prompt from a browser extension or a remote bunker.
With the default `autoUnlock: false` the client never calls the signer unless you ask:

- **Community List:** unlock the cast from `client.communityList$` with `.unlock(client.signer)`. The client reconciles
  memberships as soon as it is decrypted, no matter who unlocked it.
- **Invite List:** call `client.invites.unlock()`.
- **Direct Invites:** call `client.directInviteWatcher?.readPending()`.

```ts
// Subscribe before start() so the list is unlocked while start() waits for it
client.communityList$.subscribe(async (list) => {
  if (list && !list.unlocked) await list.unlock(client.signer);
});

await client.start();
await client.invites.unlock();
```

Community-plane decryption uses keys derived from the community material, not the user's signer, so it always happens
automatically.

> **Gotcha:** if a Community List exists on relays and is still locked, `start()` waits up to about 8 seconds for it to
> be decrypted before it resolves. This keeps an auto-save from overwriting a newer remote copy. Unlock during startup
> (as above) to avoid the wait. Until it is unlocked, only memberships from the local mirror are running.

### `autoSaveCommunityList`

Sync can change the Community List locally. For example, an epoch catches up after a Refounding, or a Refounding removes
you. These changes set `communityListDirty$` to `true` but are not published by default, so the initial sync has no side
effects: no signer calls and no publishes. With `autoSaveCommunityList: true`, one `saveCommunityList()` runs 200 ms
after the dirty flag settles. Auto-save is only switched on after the remote copy has been merged.

Explicit membership changes (`createNewCommunity`, `joinByLink`, `joinByBundle`, `leave`) **always** publish the list,
whatever this flag is set to.

### `watchDirectInvites`

When enabled, `start()` creates an `InviteWatcher` on the user's NIP-17 inbox relays and the client's relays, and
exposes it as `directInviteWatcher` / `directInviteWatcher$`. Once a Direct Invite is decrypted (automatically with
`autoUnlock`, otherwise through `readPending()`), the client handles it like this:

- If it grants private-channel keys for a community you're **already in**, the keys are merged into that community
  automatically.
- If it invites you to a **new** community, nothing happens automatically. Your app decides whether to call
  `client.joinByBundle(invite.bundle)`.

You can start the watcher later with `client.startDirectInviteWatcher()` (idempotent). See [Invites](./invites).

### `extraRelays`

Extra relays are added to every network target the client and its engines use: list fetches, invite bundle lookups,
community sync, live subscriptions and publishes. They are never written into community metadata, invite bundles or the
Community List, and they don't count toward Refounding relay coverage. Pass an `Observable` to change them at runtime.
Every engine subscribes on its own, so use a hot source such as a `BehaviorSubject`.

> An always-reachable extra relay (for example a local cache relay) keeps `connected$` reporting `true` even when every
> community relay is down.

## Status and lifecycle

| Member      | Description                                                                                                                                                                                                                                                           |
| ----------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `start()`   | Resolves the user's pubkey and restores memberships from the local mirror, so they work offline. Then it fetches and reconciles the relay copy of the Community List, starts the invite manager and, if enabled, the Direct Invite watcher and auto-save. Idempotent. |
| `stop()`    | Pauses. Disposes every community engine and the invite watcher, then resets `communities$` and `phase$` to `"idle"`. `start()` restarts from the mirror.                                                                                                              |
| `dispose()` | `stop()` plus releasing every `extraRelays` subscription. The client **cannot** be restarted afterwards.                                                                                                                                                              |
| `pubkey`    | The user's hex pubkey. **Throws before `start()`.**                                                                                                                                                                                                                   |
| `signer`    | The signer passed in, shared with every engine.                                                                                                                                                                                                                       |

Methods that publish (`createNewCommunity`, `joinByLink`, `joinByBundle`, `leave`) need the pubkey, so call them only
after `start()` resolves.

### Observables

| Observable             | Type                                               | Emits                                                                                              |
| ---------------------- | -------------------------------------------------- | -------------------------------------------------------------------------------------------------- |
| `communities$`         | `BehaviorSubject<CommunityState[]>`                | The folded state of every running community whenever any of them changes.                          |
| `phase$`               | `BehaviorSubject<"idle" \| "starting" \| "ready">` | Client lifecycle.                                                                                  |
| `status$`              | `Observable<ConcordClientStatus>`                  | `{ phase, communities, syncing, live, connected }`, aggregated across every community engine.      |
| `communityListDirty$`  | `BehaviorSubject<boolean>`                         | `true` when the in-memory Community List differs from the last published copy.                     |
| `communityList$`       | `Observable<ConcordCommunityList \| undefined>`    | The user's kind 13302 cast. Safe to subscribe to before `start()` (emits `undefined` until ready). |
| `inviteList$`          | `Observable<ConcordInviteList \| undefined>`       | The user's kind 13303 cast (same as `client.invites.event$`).                                      |
| `directInviteWatcher$` | `BehaviorSubject<InviteWatcher \| undefined>`      | The Direct Invite watcher once started, for example to show `pendingCount$` as a badge.            |

`communities$` emits plain `CommunityState` snapshots, not engines. To get the engine, look it up by id:

```ts
client.communities$.subscribe((states) => {
  for (const state of states) {
    const engine = client.getCommunity(state.material.community_id);
    console.log(state.metadata?.name ?? state.material.name, engine?.phase$.value);
  }
});
```

`client.invites` is the `ConcordInviteManager` for the user's Invite List (`entries$`, `live$`, `revoked$`, `create`,
`revoke`, ...). See [Invites](./invites).

## Managing memberships

| Method                                          | Returns                         | Notes                                                                                                                                                           |
| ----------------------------------------------- | ------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `getCommunity(cid)`                             | `ConcordCommunity \| undefined` | The running engine for a community id.                                                                                                                          |
| `createNewCommunity(name, description, relays)` | `Promise<ConcordCommunity>`     | Mints the keys and publishes genesis (metadata plus a public `#general` channel) and your Join, then publishes the list. `relays: []` uses the client's relays. |
| `joinByLink(url)`                               | `Promise<ConcordCommunity>`     | Fetches the newest bundle at the link's coordinate, refuses revoked, expired or unverifiable bundles, then joins.                                               |
| `joinByBundle(bundle)`                          | `Promise<ConcordCommunity>`     | Validates a bundle (for example from a Direct Invite) and joins.                                                                                                |
| `leave(cid)`                                    | `Promise<void>`                 | Publishes your Leave, disposes the engine, tombstones the membership and publishes the list. A no-op for unknown ids.                                           |
| `saveCommunityList()`                           | `Promise<void>`                 | Encrypts, signs and publishes kind 13302 when its content differs from the last known relay copy, then clears `communityListDirty$`.                            |
| `startDirectInviteWatcher()`                    | `void`                          | Starts the Direct Invite watcher if `watchDirectInvites` was off.                                                                                               |

Behavior worth knowing:

- **Joins return immediately.** The returned engine has already started, and its epoch walk runs in the background.
  Watch `community.phase$` or `status$` to see when it reaches `"live"`.
- **Joining twice is safe.** If you're already a member, `joinByLink` and `joinByBundle` return the existing engine and
  publish nothing.
- **Join errors** are thrown as `Error`s: the bundle was not found or was revoked, owner verification failed, the invite
  expired, or the 50-membership cap was reached.
- **Use `client.leave(cid)`, not `community.leave()`.** The engine's own `leave()` only publishes the Leave and disposes
  itself. Only the client writes the tombstone that carries the leave to your other devices.
- **`saveCommunityList()` never throws.** It does nothing when the signer has no NIP-44 support or the content hasn't
  changed. Failures are logged and passed to `console.warn`, and the relay publish is fire-and-forget.

## The Community List

The client keeps the authoritative Community List (CORD-02 §8) as two arrays that it merges and never overwrites:
entries and tombstones. The local mirror (in `storage`, keyed by the user's pubkey) and every relay copy are merged with
the same functions. As a result:

- A leave on another device removes the engine here rather than being undone by a stale local copy.
- A join that hasn't been published yet survives a restart through the mirror.
- Fields written by other Concord clients are preserved when the list is republished.
- A save is skipped when its plaintext matches what is already on the relay. NIP-44 ciphertext is randomized, so the
  comparison uses the plaintext.

Run `client.saveCommunityList()` yourself to publish sync-time changes without enabling auto-save, for example from an
"unsaved changes" banner bound to `communityListDirty$`.

## The community engine

Each joined community runs as a `ConcordCommunity`. The client creates and starts these for you. You get them back from
`createNewCommunity`, `joinByLink`, `joinByBundle` and `getCommunity`.

### Reading community state

| Member             | Type                                         | Description                                                                                                          |
| ------------------ | -------------------------------------------- | -------------------------------------------------------------------------------------------------------------------- |
| `state$`           | `BehaviorSubject<CommunityState>`            | The whole folded state. Prefer the granular streams below, which emit only when their slice changes.                 |
| `metadata$`        | `Observable<CommunityMetadata \| undefined>` | Name, description, relays, icon, banner, `custom`.                                                                   |
| `channels$`        | `Observable<ChannelView[]>`                  | Live (non-deleted) channels with a client-side `accessible` flag: `false` for a private channel you hold no key for. |
| `roles$`           | `Observable<Role[]>`                         | Roles, highest authority first.                                                                                      |
| `grants$`          | `Observable<Map<string, string[]>>`          | Member pubkey to role ids.                                                                                           |
| `banlist$`         | `Observable<Set<string>>`                    | Banned pubkeys.                                                                                                      |
| `members$`         | `Observable<Set<string>>`                    | The complete member list (guestbook plus observed authors, minus banned).                                            |
| `inviteLinks$`     | `Observable<Set<string>>`                    | Live invite-link coordinates. Non-empty means the community is Public (CORD-05 §5).                                  |
| `dissolved$`       | `Observable<boolean>`                        | Whether the owner has dissolved the community.                                                                       |
| `material`         | `JoinMaterial`                               | Current key material. It is replaced on each Refounding, so read it fresh each time.                                 |
| `communityId`      | `string`                                     | Stable id that survives Refoundings.                                                                                 |
| `controlStore`     | `RumorStore \| AsyncRumorStore`              | Control-plane rumors, e.g. `.timeline([{ kinds: [3308] }])`.                                                         |
| `guestbookStore`   | `RumorStore \| AsyncRumorStore`              | Current-epoch guestbook rumors (Join, Leave, Kick, Snapshot).                                                        |
| `channelStore(id)` | `RumorStore \| AsyncRumorStore`              | One channel's decrypted rumors. Query it with any applesauce filter or model.                                        |

Stores hold decrypted, verified **rumors**: unsigned inner events whose `pubkey` is the real author.

### Status

| Member                 | Type                                 | Description                                                                                          |
| ---------------------- | ------------------------------------ | ---------------------------------------------------------------------------------------------------- |
| `phase$`               | `BehaviorSubject<ConcordSyncPhase>`  | `"idle"` → `"syncing"` → `"live"`, or `"removed"` (a Refounding excluded you) or `"error"`.          |
| `epoch$`               | `BehaviorSubject<number>`            | Current root epoch. Increases with each adopted Refounding.                                          |
| `error$`               | `BehaviorSubject<string \| null>`    | The last fatal sync or rotation error.                                                               |
| `connected$`           | `Observable<boolean>`                | Whether any community relay (or extra relay) has an open socket.                                     |
| `status$`              | `Observable<ConcordCommunityStatus>` | `{ phase, epoch, connected, error }`. `phase` becomes `"dissolved"` once the community is dissolved. |
| `rotationDiagnostics$` | `Observable<RotationDiagnostic>`     | Why a candidate rekey was parked or rejected, for this community and its private channels.           |

When a Refounding removes you, the engine switches to `"removed"`, disposes itself, and the client tombstones the
membership and marks the list dirty.

### Acting

The engine also publishes. Each action is covered in detail on its own page:

- **Messaging:** `sendMessage`, `sendEvent`, `sendThread`, `replyToThread`, `react`, `editMessage`, `deleteMessage`,
  `leaveChannel`. See [Messaging](./messaging). Sending to a private channel you hold no key for throws
  `MissingChannelKeyError` (with `.channelId`) before anything is published.
- **Administration:** the `community.admin` object (`ConcordCommunityAdmin`) holds every action that needs authority.
  For convenience the engine also exposes flat versions: `editMetadata`, `createChannel`, `createRole`, `grantRoles`,
  `kick`, `ban`, `rotateChannel`, `refound`, `dissolve`, and more. See [Administration](./admin).
- **Invites:** `createInvite`, `revokeInvite`, `grantChannelAccess`. See [Invites](./invites).

### Authority checks

Snapshot checks are for event handlers, and the reactive forms are for rendering:

| Snapshot                       | Reactive                      | Answers                                                               |
| ------------------------------ | ----------------------------- | --------------------------------------------------------------------- |
| `standingOf(member)`           | `standing$(member)`           | `{ isOwner, position, permissions, roleIds }`                         |
| `canDo(perm, targetPosition?)` | `can$(perm, targetPosition?)` | Do I hold `perm` and strictly outrank `targetPosition`?               |
|                                | `canModerate$(member, perm)`  | Can I act on `member` with `perm`? Includes the rank and self checks. |

```ts
import { PERM } from "@applesauce/concord";

community.canModerate$(memberPubkey, PERM.KICK).subscribe((allowed) => (kickButton.disabled = !allowed));
```

Prefer `canModerate$` over combining `canDo` with `standingOf` yourself. It applies the strict rank rule and refuses
self-targeting for you.

## How sync works

Each community engine syncs in two stages: a catch-up walk, then a live subscription.

1. **Sequential epoch walk.** Starting from the oldest root it holds (`held_roots`, then the current root), the engine
   handles one epoch at a time:
   - sync the control, guestbook, dissolved and next-rekey planes **to completion** (NIP-77 negentropy when the relay
     supports it, otherwise paged REQs),
   - fold the control plane to find the public channels, then sync those channels to completion,
   - fold the roster and read the rekey plane to decide what happens next: **adopt** a Refounding into the next epoch,
     detect that you were **removed**, or stop at the **tip**.

   No epoch starts before the previous one has finished (the per-epoch plane barrier). Each step's authority checks
   therefore run against a complete roster.
2. **Live at the tip.** Only after the walk reaches the tip does the engine open one live subscription, to the current
   epoch's addresses. A Refounding that arrives while live is verified the same way and followed forward. Newly revealed
   public channels are caught up and added to the subscription.

Private channels have independent keys and epochs, so each one runs its own sub-engine with its own walk and live
subscription. A sub-engine is spawned for every private channel you hold a key for, including keys that arrive later
through a Direct Invite.

Every decrypted wrap goes through one path: it is decoded with the plane's conversation key, checked against the
channel/epoch binding for chat planes, and added to the plane's rumor store. The folds in `/models` turn those stores
into `state$`. The engine has no fold logic of its own.

If your signer lacks NIP-44, the walk stops at the last epoch it can read (`"cannot-follow"`) instead of failing.

### Relay authentication

Relays that gate access with NIP-42 are answered with the **derived stream keys**, and only for the pubkeys the relay
reports as missing for that request. Each community and each private channel keeps its own key holder (`StreamSigners`),
so scopes sharing a relay never authenticate each other's keys. The user's own key is used only for user-signed traffic:
the Community and Invite Lists, invite bundle lookups and Direct Invite delivery.

`StreamSigners` is exported for advanced use, for example a custom engine built on the exported `syncEpochs` and
`syncAuthors` primitives. Apps using `ConcordClient` never need to touch it.

## Debug logging

The library logs through applesauce's `debug`-based logger under the `applesauce:concord` namespace. Enable it with the
`debug` package's usual switches, for example `localStorage.debug = "applesauce:concord*"` in a browser or
`DEBUG=applesauce:concord*` in Deno or Node. Useful sub-namespaces include `:sync`, `:publish`, `:invite`, `:auth` and
`:community:<id prefix>`. To tell several clients apart (for example, two accounts in one app), pass each a sub-logger:

```ts
import { ConcordClient, logger } from "@applesauce/concord";

const client = new ConcordClient({ signer, pool, logger: logger.extend("alice") });
```
