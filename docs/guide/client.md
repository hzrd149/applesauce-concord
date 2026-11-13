# The client

`ConcordClient` manages one signed-in user's Concord session. It owns the user's Community List and Invite List, the
shared relay pool and event store, and one `ConcordCommunity` engine per joined community. This page covers its options,
lifecycle and observables, then the per-community engine and how sync works.

```ts
import { ConcordClient } from "@applesauce/concord"; // or "@applesauce/concord/client"
```

Create one client per signed-in user. To switch accounts, `dispose()` the old client and create a new one with the new
signer. A typical session looks like this (see [Getting started](./getting-started) for the full setup):

```ts
const client = new ConcordClient({ signer, pool, storage, relays: ["wss://relay.example.com"] });
await client.start(); // restore memberships, reconcile the Community List

const community = await client.joinByLink(inviteUrl); // or createNewCommunity / joinByBundle / getCommunity
const sub = community.channels$.subscribe(renderChannelList);

// On sign-out:
sub.unsubscribe();
client.dispose();
```

## Channel objects

`community.channels$` emits stable `ConcordChannel` objects. `community.getChannel(id)` returns the same object for a
listed channel, or `undefined` for an unknown channel. Looking up a channel does not allocate a message store or start
network work. Use `community.channelViews$` when you only need metadata records.

```ts
const channel = community.getChannel(channelId);
if (!channel) throw new Error("Unknown channel");

const metadata = channel.metadata$.subscribe(renderChannelMetadata);
const messages = channel.messages$.subscribe(renderMessages);
await channel.sendMessage({ text: "Hello", subject: "Optional post title" });

metadata.unsubscribe();
messages.unsubscribe();
```

- `metadata$` emits current metadata and key accessibility, or `undefined` after the channel disappears.
- `accessible$` reports whether locally held keys allow reading current traffic; it is not a posting-permission check.
- `messages$` emits messages and threaded replies with bans, expiration, deletions and edits applied; each entry keeps
  the authenticated `rumor`, optional `edit`, and display `content` separate.
- `lastMessage$` emits the newest locally retained visible message or reply, not a guarantee of complete relay history.
- `timeline$(filters?)` exposes scoped, ban- and moderation-aware inputs, including edits, reactions and deletion
  events. Limits apply after scoping to the channel; display effects are judged before the caller's filters.
- `pins$` exposes verified displayable pins, and `sending$` tracks active `sendMessage` calls on the handle.
- `sendEvent`, `replyToThread`, `react`, `editMessage`, `deleteMessage`, `setPins` and `delete` scope actions to this
  channel; message-target actions reject a target from another channel.
- `grantAccess(member)`, `rotate({ keep, exclude })` and `leave()` operate on private channels, using the community's
  existing authority and key-persistence checks; calling them on a public channel rejects.

Public handles share `community.rumorStore`; private handles use dedicated stores backed by `databaseFactory`. These raw
stores include diagnostic inputs; use channel observations for rendering. A handle keeps its identity across metadata
and privacy changes, and its timeline includes retained history from both storage locations. The community owns sync and
disposal; disposing it completes channel observations. `ConcordPrivateChannel` remains the lower-level independent
private sync engine, rather than the UI handle.

Restricted-channel writer ledgers, keys and certificates from newer upstream CORD-03 are not implemented by these
handles yet; a channel object does not imply support for restricted posting.

## Options

`new ConcordClient(options: ConcordClientOptions)`. The constructor does no network or storage I/O.

- `signer` (`ISigner`, required): the user's signer. Needs NIP-44 to save the Community List and follow Refoundings.
- `pool` (`RelayPool`, default `new RelayPool()`): every subscription and publish goes through it; `dispose()` closes
  the pool only when the client created it.
- `eventStore` (`EventStore`, default `new EventStore()`): shared wrap-level store: deduplicates kind 1059 wraps, holds
  the 33302 fragments, the 13303 list and a legacy 13302 list, local NIP-77 store. Automatically created stores use
  `createEventLoaderForStore` with the selected pool and fallback/extra relays; supplied stores retain their loader.
- `storage` (`ConcordStorage`, default `Storage.defaultStorage()`): async key/value store for the membership mirror,
  Community List fragments, pending Refoundings and the Direct Invite watcher's state. Wraps `localStorage` when
  available, otherwise memory.
- `uploader` (`ConcordUploader`, default none): encrypts and uploads media. Required for file attachments and community
  icons/banners.
- `databaseFactory` (`ConcordDatabaseFactory`, default an in-memory `RumorStore` per plane):
  `(communityId, planeKey) => IAsyncEventDatabase<Rumor> | undefined`. Return an isolated database partition to persist
  decrypted rumors; Concord constructs the store. Return `undefined` to keep a plane in memory.
- `relays` (`string[]`, default built-in stock relays): fallback relays for communities that define none and for the
  user's lists. An empty array also falls back.
- `extraRelays` (`string[] | Observable<string[]>`, default none): extra transport targets added to every request and
  publish. Never written into protocol state.
- `autoUnlock` (`boolean`, default `false`): decrypt the user's lists and incoming Direct Invites automatically with the
  signer.
- `autoSaveCommunityList` (`boolean`, default `false`): republish the Community List after sync-time changes
  (debounced).
- `watchDirectInvites` (`boolean`, default `true`): start reading the Direct Invite inbox during `start()`.
- `giftWrapReceiver` (`GiftWrapReceiver`, default none): an app-owned `applesauce-extra/gift-wrap` receiver to read
  Direct Invites from, such as the one your NIP-17 messages client uses. See
  [Sharing a gift wrap receiver](./invites#sharing-a-gift-wrap-receiver).
- `giftWrapReceiverOptions` (`ConcordGiftWrapReceiverOptions`, default none): settings for the client's own receiver,
  such as a `decryptionCache` or `processingStore` so invites are not decrypted again after a reload.
- `pinUpkeep` (`boolean`, default `true`): automatic Pin List upkeep; see [`pinUpkeep`](#pinupkeep).
- `logger` (`Debugger`, default the `applesauce:concord` logger): debug logger. Sub-namespaces such as `:invite`,
  `:publish` and `:community:<id>` extend from it.

`Storage`, `ConcordStorage`, `ConcordDatabaseFactory` and `ConcordUploader` are covered in [Storage](./storage).

### `autoUnlock`

The user's Community List (kind 33302 fragments, plus a legacy kind 13302 list that is only imported) and Invite List
(kind 13303) are encrypted to the user, and so are incoming Direct Invites. Decrypting them calls the signer, which can
mean a prompt from a browser extension or a remote bunker. With the default `autoUnlock: false` the client never calls
the signer unless you ask:

- **Community List:** call `client.unlockCommunityListFragments()` to decrypt the current kind 33302 fragments,
  including fragments restored from storage (see [Fragments survive restarts](#managing-memberships)).
  `client.memberships$` reports `locked: true` until you do. A legacy kind 13302 list is imported by unlocking the
  deprecated `client.communityList$` cast with `.unlock(client.signer)`. The client reconciles memberships as soon as
  either is decrypted, no matter who unlocked it.
- **Invite List:** call `client.invites.unlock()`.
- **Direct Invites:** call `client.readPendingDirectInvites()`.

```ts
// Subscribe before start() so a legacy list is unlocked while start() waits for it
client.communityList$.subscribe(async (list) => {
  if (list && !list.unlocked) await list.unlock(client.signer);
});

await client.start();
await client.unlockCommunityListFragments();
await client.invites.unlock();
```

Community-plane decryption uses keys derived from the community material, not the user's signer, so it always happens
automatically.

> **Gotcha:** if a Community List exists on relays and is still locked, `start()` waits up to about 8 seconds for it to
> be decrypted before it resolves. This keeps an auto-save from overwriting a newer remote copy. Unlock during startup
> (as above) to avoid the wait. Until it is unlocked, only memberships from the local mirror are running.

### `autoSaveCommunityList`

Sync can change the Community List locally. For example, an epoch catches up after a Refounding, or a valid own-Grant
delivery restores staff signing capability. These changes set `communityListDirty$` to `true` but are not published by
default. Rekey and promotion delivery can call the user's NIP-44 signer and persist held material during sync. With
`autoSaveCommunityList: true`, one `saveCommunityList()` runs 200 ms after the dirty flag settles. Auto-save is only
switched on after the remote copy has been merged.

Explicit membership changes (`createNewCommunity`, `joinByLink`, `joinByBundle`, `leave`) publish the list whatever this
flag is set to, unless the save is held. A join or leave held because no relay completed the read is published once when
a later read completes. One held because the newest Community List fragment is still locked (with `autoUnlock` off,
every join on a device whose relays hold a list) is published once `unlockCommunityListFragments()` makes the fragments
readable. Both releases happen whatever this flag is set to.

With the flag on, the client also repairs the leftovers of an interrupted repack once the list is complete and
decrypted: one bounded background task, cancelled by `stop()`, `dispose()` and by losing the list, empties stale
fragment indexes and merges duplicates. With it off, `start()` stays free of side effects: the leftovers are reported
once on `diagnostics$` as `community-list-residue`, and the next `saveCommunityList()`, join or leave repairs them. A
locked or incomplete list is never repaired.

### `watchDirectInvites`

When enabled, `start()` starts the client's own gift wrap receiver, which reads the user's NIP-17 inbox relays and the
client's relays. Either way the client folds the inbox into `directInvites$`. Once a Direct Invite is decrypted
(automatically with `autoUnlock`, otherwise through `readPendingDirectInvites()`), the client handles it like this:

- If it grants private-channel keys for a community you're **already in**, the keys are merged into that community
  automatically.
- If it invites you to a **new** community, nothing happens automatically. Your app decides whether to call
  `client.joinByBundle(invite.bundle)`.

With it off, the receiver is still created but reads nothing until you call `client.giftWrapReceiver.start()`. A shared
`giftWrapReceiver` is always yours to start. See [Invites](./invites).

### `pinUpkeep`

Pin upkeep is on by default. A community whose user holds `PIN_MESSAGES` and can sign Control editions omits
self-deleted pins, refreshes the proof of edited pinned messages and re-seals a rekeyed private channel's Pin List.
`pinUpkeep: false` turns all three off for every community the client runs; the same option on `ConcordCommunity` does
it for one engine. Reading is unaffected: `pins$` and `pins()` keep hiding deleted pins and showing the newest edit
either way. Skipped and exhausted work is reported on `diagnostics$`. The timing, limits and stop conditions are in
[Proven pins](./messaging#proven-pins).

### `extraRelays`

Extra relays are added to every network target the client and its engines use: list fetches, invite bundle lookups,
community sync, live subscriptions and publishes. They are never written into community metadata, invite bundles or the
Community List, and they don't count toward Refounding relay coverage. Pass an `Observable` to change them at runtime.
Every engine subscribes on its own, so use a hot source such as a `BehaviorSubject`.

> An always-reachable extra relay (for example a local cache relay) keeps `connected$` reporting `true` even when every
> community relay is down.

## Status and lifecycle

- `start()`: resolves the user's pubkey and restores memberships from the local mirror, so they work offline. Then it
  fetches and reconciles the relay copy of the Community List, starts the invite manager and, if enabled, the Direct
  Invite watcher and auto-save. Idempotent. It resolves once memberships are reconciled; each community's epoch walk
  keeps running in the background. If it rejects (for example, the signer's `getPublicKey` failed), the client is left
  stopped, so call `start()` again to retry.
- `stop()`: pauses. Disposes every community engine and stops the client's own gift wrap receiver, then resets
  `communities$` to `[]`, `communityListDirty$` to `false` and `phase$` to `"idle"`. `start()` restarts from the mirror
  with fresh engines, so re-fetch engines with `getCommunity` afterwards.
- `dispose()`: `stop()` plus releasing every `extraRelays` subscription and the invite manager. The client **cannot** be
  restarted afterwards: `start()` and the Direct Invite methods reject with `ConcordClientDisposedError`, so create a
  new client. Clients, communities and private channels also implement `Symbol.dispose`, so a `using` declaration
  disposes them at scope exit.
- `schedulePurge(options?)`: opts in to a periodic purge of expired messages on every community, including ones joined
  later and the engines a later `start()` rebuilds. It is off by default. `intervalMs` defaults to 300000 (five minutes)
  and must be an integer from 60000 to 2147483647, otherwise the call throws (`RangeError`, or `TypeError` for a
  non-number) before anything runs. One sweep runs at once, another when an engine that was still syncing finishes, then
  one per interval, never two at once; a failed sweep is reported on `diagnostics$` as `expiration-purge` and the next
  one retries. It returns a disposer, a second call replaces the first (the earlier disposer then does nothing), it
  survives `stop()` and `start()`, and it throws `ConcordClientDisposedError` after `dispose()`.
  `community.schedulePurge()` does the same for one engine, except that after `dispose()` or dissolution it arms nothing
  and returns a disposer that does nothing instead of throwing. See
  [Disappearing messages](./messaging#disappearing-messages).
- Library-owned timers and retries: `stop()`, `dispose()` and a community's dissolution cancel every timer and retry the
  library started, including the purge schedule (the client purge schedule resumes on the next `start()`) and ban
  re-heal, and once `dispose()` has run no library-owned duty runs again.
- `pubkey`: the user's hex pubkey. **Throws before `start()`.**
- `signer`: the signer passed in, shared with every engine.

Start the client before changing memberships. `createNewCommunity`, `joinByLink`, `joinByBundle` and `leave` reject with
`ConcordClientNotStartedError` before `start()` and after `stop()`, and with its subclass `ConcordClientDisposedError`
after `dispose()` (as does `unlockCommunityListFragments()`), and change nothing locally, in the mirror or on relays.
Call them after `start()` resolves; while the client is started but offline they apply locally and their save is held
until relays answer (see below). A call still queued when `stop()` or `dispose()` runs rejects with the same error at
once, even behind a signer prompt that never settles, and never asks the signer afterwards. A call already in progress,
for example waiting on its own signer prompt or on a relay, settles when that step does, possibly with the engine's own
error. Nothing either call does after `stop()` takes effect in a later lifecycle; a membership change it had already
recorded stays, and the next `start()` saves it.

### Observables

- `communities$` (`BehaviorSubject<CommunityState[]>`): the folded state of every running community whenever any of them
  changes.
- `phase$` (`BehaviorSubject<"idle" | "starting" | "ready">`): client lifecycle.
- `status$` (`Observable<ConcordClientStatus>`): `{ phase, communities, syncing, live, connected }`, aggregated across
  every community engine.
- `communityListDirty$` (`BehaviorSubject<boolean>`): `true` when the in-memory Community List differs from the last
  published copy.
- `communityListStatus$` (`Observable<ConcordCommunityListStatus>`): `{ knowledge, pending }` for the kind 33302
  Community List. `knowledge` is `"unknown"` (no relay has completed the read), `"confirmed-empty"`, `"partial"` (some
  fragments are missing, or the newest one is still locked) or `"complete"`; `pending` is `true` while a save is held.
  The shape may gain fields.
- `memberships$` (`Observable<ConcordMemberships>`) and `memberships()`: the user's Community List as one value.
  `entries` are the live memberships and carry community key material, like the local mirror, so treat them as secrets;
  `tombstones` are the permanent leave records; `knowledge` is the same value as `communityListStatus$`; `locked` is
  `true` while a held fragment is undecrypted; `pending` is `true` while a save is held. Both return copies, so changing
  them never changes the client, and both are safe before `start()` (they report an empty, unknown list). `memberships$`
  completes on `dispose()`; subscribing after that emits the current value, then completes. A membership that the
  client's own repair of an interrupted repack brings back appears in both as soon as the repair finishes. This is the
  current read surface.
- `communityList$` (`Observable<ConcordCommunityList | undefined>`): deprecated. It is the user's legacy kind 13302
  cast, kept to import an old list; the client never publishes or dual-writes a kind 13302 list. Safe to subscribe to
  before `start()` (emits `undefined` until ready).
- `inviteList$` (`Observable<ConcordInviteList | undefined>`): the user's kind 13303 cast (same as
  `client.invites.event$`).
- `directInvites$` (`BehaviorSubject<ConcordDirectInvites>`): the user's Direct Invites as `pending` wraps, decrypted
  `invites`, `all` invites including dismissed and expired ones, and the `dismissed` ids. Empty before `start()`.
- `giftWrapReceiver` (`GiftWrapReceiver | undefined`): the receiver Direct Invites are read through, for its
  `authRequests$`, `decryptionState$` or `loadHistory()`. The client's own exists once `start()` resolved the user.
- `diagnostics$` (`Observable<ConcordDiagnostic>`): typed background failures from the client, its invite manager and
  gift wrap receiver, and every community engine it owns (those carry `communityId`; a community's own stream is
  `community.diagnostics$`). Each value has a `stage`, the original `error`, and optionally `communityId`, `key` (a
  public identifier such as a channel id or an invite link signer pubkey, never a token), `attempt`, `plane` (for
  `plane-publish`) or `duty` (for `duty-exhausted`). Stages cover Community List saves, restores, unlocks, reads and
  held writes (`community-list-save`, `community-list-restore`, `community-list-unlock`, `community-list-read`,
  `community-list-write-blocked`), fragment sync (`fragment-subscription`, `fragment-reconcile`), stored fragments
  (`fragment-restore` for a stored record that was dropped, refused or could not be read, `fragment-persist` for a
  failed or refused write of the record), list-level fields kept on a fragment above zero
  (`fragment-extension-retained`), repack recovery (`community-list-repair` for a failed repair attempt,
  `community-list-residue` for leftovers that wait for a save), the local mirror (`mirror-read`, `mirror-write`),
  invites (`invite-refresh`, `invite-list-publish`, `invite-bundle-publish`, `invite-bundle-refresh-publish`,
  `invite-bundle-refresh-skipped`, `direct-invite-dismissed-persist`, and `direct-invite-receive` for an inbox read,
  cache or decryption failure of the client's own gift wrap receiver), fire-and-forget publishes (`plane-publish`,
  `channel-rekey-publish`, `channel-grant-publish`; these and `invite-list-publish`, `invite-bundle-publish` and
  `invite-bundle-refresh-publish` fire when the pool throws or when no relay accepts the event, the latter with a
  `RequiredPublishError` that carries each relay's response), expired-message sweeps (`expiration-purge`: a channel
  store, with its channel id as `key`, or the retained wraps could not be swept), channel keys received through a Direct
  Invite or dropped after a channel Rekey that could not be saved (`material-persist`, with the channel id as `key` when
  there is one), Banlist re-heal (`banlist-reheal`: the error is a `BanlistReHealError`, its `key` is the Banlist head
  hash and its `reason` is `non-convergence` when three re-applications of a ban did not make it stick, `blocked` when
  the re-application would carry a ban this account cannot vouch for, `rate-limited` when local Banlist writes kept the
  rate window full through every allowed deferral, or `unban-not-durable` when an `unban()` could not republish the
  Banlist, so a restart may re-apply the ban), a removed stored Refounding (`refounding-discarded`, not a failure:
  `discardPendingRefounding()` removed a record `refound()` refuses; its `key` is the rotation id and its `reason` is
  `blocked`, `other-epoch` or `preparation-changed`) and exhausted background duties (`duty-exhausted`). It completes on
  `dispose()`, not `stop()`. `community.rotationDiagnostics$` and `client.invites.diagnostics$` are separate streams.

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

- `getCommunity(cid)` (returns `ConcordCommunity | undefined`): the running engine for a community id.
- `createNewCommunity(name, description, relays)` (returns `Promise<ConcordCommunity>`): mints the keys and publishes
  genesis (metadata plus a public `#general` channel) and your Join, then publishes the list. `relays: []` uses the
  client's relays.
- `joinByLink(url)` (returns `Promise<ConcordCommunity>`): fetches the newest bundle at the link's coordinate, refuses
  revoked, expired or unverifiable bundles, authenticates the delivered root against the community's genesis anchor,
  then joins.
- `joinByBundle(bundle)` (returns `Promise<ConcordCommunity>`): validates a bundle (for example from a Direct Invite),
  authenticates its root and joins.
- `leave(cid)` (returns `Promise<void>`): publishes your Leave, disposes the engine, tombstones the membership and
  publishes the list. A no-op for unknown ids.
- `memberships()` (returns `ConcordMemberships`): the current Community List, synchronously (see `memberships$`).
- `saveCommunityList()` (returns `Promise<void>`): encrypts, signs and publishes the kind 33302 fragments that changed
  when the content differs from the last known relay copy, then clears `communityListDirty$`. It also repairs repack
  leftovers.
- `readPendingDirectInvites()` (returns `Promise<ConcordDirectInvite[]>`), `unlockDirectInvite(wrapOrId)`,
  `dismissDirectInvite(target)` and `restoreDirectInvite(target?)`: decrypt and hide Direct Invites; see
  [Reading Direct Invites](./invites#reading-direct-invites).

Behavior worth knowing:

- **Joins return immediately.** The returned engine has already started, and its epoch walk runs in the background.
  Watch `community.phase$` or `status$` to see when it reaches `"live"`.
- **Joining twice is safe, and finishes a failed join.** If you're already a member, `joinByLink` and `joinByBundle`
  re-send your standing guestbook Join (the same signed event: a client never publishes a second Join while one of its
  own stands, CORD-02 §5), or publish one with this invite's attribution when none stands, save your Community List and
  return the existing engine. Calling it again therefore finishes a join whose Join never reached the relays. The bundle
  must keep the base you hold (`community_root`, `control_pk`, `root_epoch`), or the call throws
  `HeldCommunityMismatchError`; a matching one may only add Channel keys you lack.
- **A new join authenticates the root first.** Before anything is recorded, the owner's genesis metadata edition must
  open under the delivered keys (CORD-05 §1). An anchor already in the client's event store counts; otherwise the client
  reads the Control Plane. When no relay completes that read, the plane is empty, or it holds no anchor, the join throws
  `CommunityRootUnverifiedError` (`reason`: `"unreachable"`, `"empty"` or `"no-anchor"`) and records and publishes
  nothing, so an offline join of a community you have never seen waits until you can retry online.
- **Join errors** are thrown as `Error`s: the bundle was not found or was revoked, owner verification failed, the invite
  expired, the root could not be authenticated, or the bundle does not match a held community. There is no membership
  cap: a Community List that outgrows one fragment is split across several.
- **A rejected join or create keeps the membership.** If `joinByLink`, `joinByBundle` or `createNewCommunity` rejects
  after recording the membership (for example, the signer declines to sign your Join), the community stays in
  `communities$` and the local mirror, your Community List is still saved (or held until a relay completes the read),
  and the original error is rethrown. Retry `joinByLink` or `joinByBundle` to publish the missing Join. Retrying
  `createNewCommunity` founds another community, so `leave()` the half-created one if you want to start over.
- **Joins and leaves of one community run in call order.** A `joinByLink`, `joinByBundle` or `leave` call for a
  community waits until earlier calls for that community have settled. A join you call while a leave is publishing joins
  the community again after the leave, and a leave you call during a join leaves after it. Your guestbook membership and
  your Community List therefore agree, a failed call never blocks later ones, and a later join or leave always applies.
  `stop()` and `dispose()` release the queue, so a prompt left unanswered before a restart never blocks the next one.
- **Use `client.leave(cid)`, not `community.leave()`.** The engine's own `leave()` only publishes the Leave and disposes
  itself. Only the client writes the tombstone that carries the leave to your other devices.
- **Leaving drops the community's keys.** `client.leave(cid)` removes the membership entry, keys included, and the
  library keeps no other copy, so history from before the leave cannot be decrypted afterwards. If your users expect to
  keep reading it, read `community.material` (or the entry in `memberships()`) and store it yourself before calling
  `leave()`. CORD-02 §8 recommends this capture; the library leaves it to the app and accepts it as a residual risk.
- **`saveCommunityList()` never throws.** It does nothing when the client is not started, the signer has no NIP-44
  support or the content hasn't changed. Failures are logged and reported on `diagnostics$` as `community-list-save`.
- **An offline start holds Community List saves.** When `start()` runs offline, no relay completes the Community List
  read, or a fragment it fetched cannot be loaded (for example, a reconnecting remote signer), `communityListStatus$`
  reports `knowledge: "unknown"`; such a fragment is loaded again by the next read before that read can count. Fragments
  loaded before a `stop()` do not count until the next `start()` completes its read. Joins and leaves still apply
  locally and to the mirror, but nothing is published and `pending` stays `true`, so a fresh fragment can never
  overwrite a fragmented list. The next `start()` that completes the read publishes, even in a new process: a join or
  leave recorded in the local mirror that no completed relay copy holds is published once, whatever
  `autoSaveCommunityList` is set to, while epoch catch-ups still follow `autoSaveCommunityList`. A running client does
  not wait for a restart: it retries the read after about 5 seconds with jitter, up to three attempts within a minute,
  and publishes the held change as soon as a relay completes the read, retrying that publish within the same budget when
  no relay accepts it because of a timeout, a lost connection or an `error:` or `rate-limited:` answer. Every failed
  publish is reported as `community-list-save`; a signer refusal, a declined relay AUTH prompt, a relay refusal starting
  with `blocked:`, `restricted:`, `invalid:`, `pow:` or `auth-required:`, or an oversized list is not retried, so a user
  who declines is not prompted again. An exhausted retry is reported once as `duty-exhausted` on `diagnostics$` and
  stays quiet until new input: the next `start()`, a relay-set change, a fragment that newly fails to load or that
  another device writes, or an app call while the list is unknown (a join, leave or `createNewCommunity`,
  `unlockCommunityListFragments()`, `saveCommunityList()` or a repeated `start()`, even when it changes nothing).
  Reconnecting relays alone do not restart it. Losing read evidence while the client is started (for example, a failed
  `unlockCommunityListFragments()`) re-arms the read. Community List reads, unlocks and saves run one at a time per
  `start()`, so a save requested while `start()` is still reading the list waits for that read. A save first loads every
  Community List fragment already in the event store, and a save interrupted by another device's fragment or a newer
  local change runs again afterwards.
- **Fragments survive restarts.** Every verified fragment is stored on `storage` (see [Storage](./storage)) and restored
  on the next `start()` before the first relay read. A restored fragment stays locked until
  `unlockCommunityListFragments()` (or `autoUnlock`) decrypts it, and it never counts as a relay read: `knowledge` still
  reports what the relays confirmed. A restarted device never demotes its own fragmented list, so an empty relay answer
  cannot make it publish a smaller list over what it held. A fragment is published only once every earlier accepted
  fragment is stored, and the signer is asked only after the record caught up. A failed write of the record is reported
  as `fragment-persist` (a write still unfinished after 10 seconds counts as failed); it pauses repacks and repairs
  until a write succeeds, or until the next `start()` when the record could not be read at start (the error is then
  named `FragmentRecordUnreadableError`). A join or leave that would make its fragment too large needs a repack, so it
  pauses too, before the signer is asked; other joins, leaves and saves still publish. A new device, or one whose
  storage was wiped, has nothing stored and still relies on the first relay that completes the read; if that relay is
  wrong the device can briefly see an empty list (a residual risk).
- **A locked relay copy defers saves.** While a legacy kind 13302 Community List from relays is still encrypted (not yet
  unlocked and merged), `saveCommunityList()` leaves `communityListDirty$` set and publishes nothing, so it cannot
  overwrite a newer copy from another device. Unlock the list and the deferred save runs after reconciliation. While the
  newest kind 33302 fragment is locked, a join or leave is held (`knowledge: "partial"`, `pending: true`) and is
  published once `unlockCommunityListFragments()` (or `autoUnlock`) decrypts it; after a restart, unlock again to
  publish it.

## The Community List

The client keeps the authoritative Community List (CORD-02 §8) as two arrays that it merges and never overwrites:
entries and tombstones. The local mirror (in `storage`, keyed by the user's pubkey) and every relay copy are merged with
the same functions. As a result:

- A leave on another device removes the engine here rather than being undone by a stale local copy.
- A join that hasn't been published yet survives a restart through the mirror.
- Fields written by other Concord clients are preserved when the list is republished.
- Private lists retain current and historical control capabilities the device actually holds. A member's list carries
  `control_pk` without a signing root; a staff list also retains its held `control_root`. Legacy coordinates remain
  readable.
- A stale read-only snapshot cannot erase a validated staff root for the same identity, owner proof, read root, epoch
  and control address. The client persists newly restored capabilities before enabling them on the existing engine.
  Storage failure leaves its signing ability unchanged; repeated application and saves settle without a publish loop.
- Complete winning and losing epoch descriptors keep their read root, control public key, held signing root and
  predecessor provenance together. The owning engine's selected current pair survives stale device merges; archive
  candidates supply historical reads rather than permission to select a different canonical chain.
- A save is skipped when its plaintext matches what is already on the relay. NIP-44 ciphertext is randomized, so the
  comparison uses the plaintext.

Run `client.saveCommunityList()` yourself to publish sync-time changes without enabling auto-save, for example from an
"unsaved changes" banner bound to `communityListDirty$`.

The engine's `restoreHeldControl(material): Promise<void>` is an internal reconciliation seam for private device
snapshots. It accepts only a validated root matching the engine's current split coordinate and waits for its material
persistence callback before exposing signing. It preserves the engine object and stores. This restores held
capabilities; current roster authority still decides which administrative actions the user may perform.

## The community engine

Each joined community runs as a `ConcordCommunity`. The client creates and starts these for you. You get them back from
`createNewCommunity`, `joinByLink`, `joinByBundle` and `getCommunity`.

- `start()` (returns `Promise<void>`): runs the epoch walk, then opens the live subscription. The client calls it for
  you. It never rejects: failures set `phase$` to `"error"` and `error$` to the message, and calling `start()` again
  retries the walk.
- `dispose()`: closes subscriptions, private-channel sub-engines and plane stores. An engine cannot be restarted;
  `client.stop()`, `client.leave()` and removal by a Refounding dispose engines for you.
- `pubkey` / `signer`: the user's pubkey and signer, as passed by the client.

### Control capabilities

`JoinMaterial.control_pk` is the split control read address; `control_root` is present only when the device holds the
independent staff signer. `deriveConcordKeys` and `deriveKeys` expose `ControlKey` with `pk`, read `convKey` and
optional `signing`. Members can start and read without `signing`; every control write requires it in addition to the
action's current verified permissions, exact Grant citation and strict target rank.

The control `convKey` derives from `community_root`, independently of the held staff signer. For historical reads,
`buildChain` keeps each epoch's own read root and control address; authentication registers only signers actually held
at that epoch. A current member descriptor never supplies a historical staff secret. These capabilities follow
[pinned CORD-02 §5 and Appendix A](https://github.com/concord-protocol/concord/blob/f84d55523593688c70c1b1a1b765992103157f1b/02.md).

Missing signing capability rejects with `control signing capability unavailable` before author signer I/O, local echo,
relay authentication or publication. If the roster already makes you staff but no signer is held, continue reading while
awaiting valid delivery. The engine decrypts only its selected authenticated own staff Grant's `control_wrap`, verifies
the 40-byte epoch/root payload and derived public key against the held coordinate, then persists before exposing the
signer. Invalid or stale deliveries preserve reads and existing keys; recovery Grants can retry. Holding a root never
restores revoked authority. See [promotion](./admin#grants) and [the private device vault](./storage).

Only absence of both split fields selects historical legacy coordinates. `buildChain(material)` preserves each retained
epoch's own `control_pk`, optional root and refounder. An explicit split coordinate without a root stays read-only.
Fresh base rotation always produces split paired material. It requires held current signing capability and shared
current authority; asynchronous preparation aborts if captured support, recipients or material changes. Independent
channel transitions retain their scoped 72-byte form; historical legacy reads remain supported.

Base reads accept historical 72-byte legacy material and the split 104-byte member / 136-byte staff forms. Every fresh
base writer emits the split forms with independent roots; a private channel keeps its own epoch and 72-byte payload
across that base change. See [Refounding](./admin#refounding) for recipient classification and original signed retries.

### Durable base adoption

Startup, live receive, late same-epoch correction and local Refounding all save the complete reconciled material before
replacement keys become active. State, `epoch$`, authentication signers and new live/private subscriptions follow that
save. Each epoch's planes finish before the walk advances, and live subscriptions open only at the settled tip.

`ConcordClient` supplies the owning engine's awaited material callback: its serialized membership lane writes the local
mirror before assigning the new list/current material. Relay Community List publication can remain dirty until
`saveCommunityList()` or auto-save; that is separate from the local durable commit. Use a durable `storage`
implementation for restart guarantees. `Storage.defaultStorage()` uses localStorage when available and otherwise memory;
pending Refounding protection alone cannot make an in-memory membership mirror durable.

A standalone `ConcordCommunity` accepts `onMaterialChange?: (material: JoinMaterial) => void | Promise<void>`. Provide
an async callback that saves the **complete** supplied value before resolving, plus durable `storage` for protected
pending operations. Returning early while a background write runs breaks that barrier. Without a callback, or with only
memory storage, the engine can adopt in memory but cannot guarantee crash recovery. Rejecting the callback preserves
active material and allows retry; see [transition failures](#status) and [storage](./storage).

After an awaited save, lifecycle, current authority, signed candidate evidence and local channel/capability changes are
checked again. A superseded candidate is retired; if its write already succeeded, held material is saved again before
reevaluation. Disposal closes pending sync transports and prevents delayed completion from opening streams or installing
keys. It does not retract already published artifacts or erase protected pending work.

At a continuity point, the lowest authorized unambiguous read root selects its whole control pair. Same-epoch healing is
down-only. Conflicting valid control pairs at the lowest root park under the accepted D-13 defensive policy, preserving
evidence and held reads; an already-held pair rejects conflicting replacement/enrichment. A strictly lower unambiguous
pair can still be adopted. This policy adds no protocol control-key comparator. Losing descriptors remain available for
historical decryption, while `buildChain` uses established canonical continuity rather than provisional candidate
history. See [competing rotations](./admin#competing-rotations-and-losing-channel-recovery).

### Reading community state

- `state$` (`BehaviorSubject<CommunityState>`): the whole folded state. Prefer the granular streams below, which emit
  only when their slice changes.
- `metadata$` (`Observable<CommunityMetadata | undefined>`): name, description, relays, `blossom_servers`, icon, banner,
  `custom`.
- `channels$` (`Observable<ConcordChannel[]>`): stable handles for live channels; see
  [Channel objects](#channel-objects).
- `channelViews$` (`Observable<ChannelView[]>`): live channel metadata with a client-side `accessible` flag: `false` for
  a private channel you hold no key for.
- `roles$` (`Observable<Role[]>`): roles, highest authority first.
- `grants$` (`Observable<Map<string, string[]>>`): member pubkey to role ids.
- `banlist$` (`Observable<Set<string>>`): banned pubkeys.
- `members$` (`Observable<Set<string>>`): the complete member list (guestbook plus observed authors, minus banned).
- `inviteLinks$` (`Observable<Set<string>>`): live invite-link coordinates. Non-empty means the community is Public
  (CORD-05 §5).
- `dissolved$` (`Observable<boolean>`): whether the owner has dissolved the community.
- `material` (`JoinMaterial`): current key material. It is replaced on each Refounding, so read it fresh each time.
- `communityId` (`string`): stable id that survives Refoundings.
- `controlStore` (`RumorStore | AsyncRumorStore`): control-plane rumors, e.g. `.timeline([{ kinds: [3308] }])`.
- `guestbookStore` (`RumorStore | AsyncRumorStore`): current-epoch guestbook rumors (Join, Leave, Kick, Snapshot).
- `channelTimeline(id, filters = [{}])` (`Observable<Rumor[]>`): public or private channel inputs excluding currently
  banned authors from every requested kind. Use this before message/edit/reaction/delete projections.
- `rumorStore` (`RumorStore | AsyncRumorStore`): shared raw inputs for public channels, including banned authors.
- `channelStore(id)` (`RumorStore | AsyncRumorStore`): the shared public store or a private channel's dedicated store;
  public-channel results are not scoped to the requested id. Use `getChannel(id).timeline$()` for scoped reads.

Stores hold decrypted, verified **rumors**: unsigned inner events whose `pubkey` is the real author.

```ts
// One filtered input snapshot for messages and their effects.
const chatSubscription = community.channelTimeline(channelId, [{ kinds: [9, 3302, 7, 5] }])
  .subscribe((inputs) => renderChat(inputs));

// Raw inspection is separate from rendering.
const diagnosticSubscription = community.channelStore(channelId).timeline([{}])
  .subscribe((rumors) => inspectRawRumors(rumors));

// On view teardown:
chatSubscription.unsubscribe();
diagnosticSubscription.unsubscribe();
```

Current ban changes refilter cached inputs without new chat traffic. Rebuild cached effects from each emitted snapshot;
filtering only the displayed messages leaves stale reactions or deletion effects behind. The timeline model preserves
its input store; it cannot restore rumors that a custom or default store already discarded. See
[Applying deletes](./messaging#applying-deletes) for retention and projection responsibilities.

Private channels are read through `community.channelTimeline(id)` like public ones; the community does not expose its
internal sub-engines. A `ConcordPrivateChannel` you construct yourself exposes the same filtered input as
`privateChannel.timeline(filters = [{}])`, with `.store` for raw diagnostics. Community-created sub-engines receive
`community.banlist$` automatically. When you construct a standalone sub-engine, supply `bans: community.banlist$` (or
another current resolved `Observable<ReadonlySet<string>>`) in its options. Omitting `bans` uses an empty set and
excludes no authors. Disposing the private engine completes its timelines and detaches the bans source while leaving its
injected raw store available; unsubscribe view subscriptions when the view closes.

### Status

- `phase$` (`BehaviorSubject<ConcordSyncPhase>`): `"idle"` → `"syncing"` → `"live"`, or `"removed"` (a Refounding
  excluded you) or `"error"`.
- `epoch$` (`BehaviorSubject<number>`): current root epoch. Increases with each adopted Refounding.
- `error$` (`BehaviorSubject<string | null>`): the last sync, rotation or durable material transition error.
- `connected$` (`Observable<boolean>`): whether any community relay (or extra relay) has an open socket.
- `status$` (`Observable<ConcordCommunityStatus>`): `{ phase, epoch, connected, error }`. `phase` becomes `"dissolved"`
  once the community is dissolved.
- `rotationDiagnostics$` (`Observable<RotationDiagnostic>`): why a candidate rekey was parked or rejected, for this
  community and its private channels. A `"transition-failed"` diagnostic carries the original local persistence failure
  in `cause`, while the held pair and live reads remain available. Storage recovery allows the identical candidate to
  retry. A startup storage failure sets `phase$` to `"error"`; `start()` retries after storage recovers.
  `"paired-control-conflict"` (status `"rejected"`) reports a candidate dropped because the same lowest root arrived
  with a lower control address, without exposing root values or decrypted data.

When a Refounding removes you, the engine switches to `"removed"`, disposes itself, and the client tombstones the
membership and marks the list dirty.

The client does not retry an engine in `"error"` on its own. Show `error$` and offer a retry that calls
`community.start()` again, for example after relays or storage recover.

### Acting

The engine also publishes. Each action is covered in detail on its own page:

- **Messaging:** `sendMessage` (pass `{ subject }` for a titled forum post), `sendEvent`, `sendThread` (deprecated in
  favor of `sendMessage` with `subject`), `replyToThread`, `react`, `editMessage`, `deleteMessage`, `leaveChannel`. See
  [Messaging](./messaging). Sending to a private channel you hold no key for throws `MissingChannelKeyError` (with
  `.channelId`) before anything is published.
- **Administration:** the `community.admin` object (`ConcordCommunityAdmin`) holds every action that needs authority.
  For convenience the engine also exposes flat versions: `editMetadata`, `setCommunityImage`, `removeCommunityImage`,
  `createChannel`, `deleteChannel`, `createRole`, `editRole`, `deleteRole`, `grantRoles`, `kick`, `ban`, `unban`,
  `rotateChannel`, `refound` and `dissolve`. See [Administration](./admin).
- **Invites:** `createInvite`, `revokeInvite`, `refreshInviteBundles`, `grantChannelAccess`. See [Invites](./invites).
- **Keys:** `receiveChannelKeys(keys)` merges private-channel keys delivered out of band and returns `true` when any
  were new. The client calls it for Direct Invites to communities you are already in.
- **Raw planes:** `publishToPlane(target, rumor, opts)` seals, wraps, echoes and publishes a rumor on a control,
  guestbook or channel plane without channel binding. Prefer the methods above; see
  [Publishing raw plane rumors](./admin#publishing-raw-plane-rumors).

### Authority checks

Snapshot checks are for event handlers, and the reactive forms are for rendering:

- **Standing:** `standingOf(member)` (snapshot) / `standing$(member)` (reactive) answer
  `{ isOwner, position, permissions, roleIds }`.
- **Permission:** `canDo(perm, targetPosition?)` (snapshot) / `can$(perm, targetPosition?)` (reactive) answer "do I hold
  `perm` and strictly outrank `targetPosition`?"
- **Moderation:** `canModerate$(member, perm)` (reactive only) answers "can I act on `member` with `perm`?" It includes
  the rank and self checks.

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
   therefore run against a complete roster. Selected transitions are checked against current verified authority and
   signed evidence before and after durable material storage. A revoked intermediate rotator retires the whole walk's
   proposed tip; the engine restores held material and reevaluates before opening live.
2. **Live at the tip.** Held private channels are reconciled once when the tip settles, even without later traffic. Only
   after the walk reaches the tip does the engine open one live subscription, to the current epoch's addresses. A
   Refounding that arrives while live is verified the same way and followed forward. Newly revealed public channels are
   caught up and added to the subscription.

Private channels have independent keys and epochs, so each one runs its own sub-engine with its own walk and live
subscription. A sub-engine is spawned for every private channel you hold a key for, including keys that arrive later
through a Direct Invite.

Every decrypted wrap goes through one path: it is decoded with the plane's conversation key, checked against the
channel/epoch binding for chat planes, and added to the plane's rumor store. Client-owned observations turn those stores
into `state$`. The engine has no fold logic of its own.

If your signer lacks NIP-44, the walk stops at the last epoch it can read (`"cannot-follow"`) instead of failing.

Each plane fold also includes verified wraps already in the shared `eventStore`, so cached history is restored even when
negentropy reports nothing missing. If **every** relay fails or is skipped for a plane, the walk fails and the engine
enters `"error"` rather than going live on an empty history; call `community.start()` again once relays are reachable.
One completed relay is enough to advance, so a partial outage can still leave gaps (failed relays appear in the `:sync`
debug log).

### Relay authentication

Relays that gate access with NIP-42 are answered with **held signing keys**, and only for the pubkeys the relay reports
as missing for that request. Each community and each private channel keeps its own key holder (`StreamSigners`), so
scopes sharing a relay never authenticate each other's keys. The user's own key is used only for user-signed traffic:
the Community and Invite Lists, invite bundle lookups and Direct Invite delivery.

`StreamSigners` is exported for advanced use, for example a custom engine built on the exported `syncEpochs` and
`syncAuthors` primitives. Apps using `ConcordClient` never need to touch it.

Split `control_pk` remains in read filters even when no signer is held. Register `keys.control.signing` only when
present; never register the read descriptor as a `GroupKey`. A relay's refusal cannot manufacture missing capability.

## Standalone engines and direct sync

Most apps only use `ConcordClient`. This section is for code that constructs `ConcordCommunity` itself or drives the
exported `syncEpochs`, `syncEpoch` and `syncAuthors` primitives from `/client`.

### Restoring control verification

Standalone `ConcordCommunity` construction accepts `controlVerification?: ControlVerification`. Save the most recent
`community.state$.value.controlVerification` alongside a truncated control cache and restore it with this option.
Complete control histories reconstruct floors automatically. The engine retains continuity across material changes,
model rewiring and epoch sync; a missing chain keeps the last verified display head and suspends its enforcement. Fresh
compacted non-owner heads always require their exact historical Grant and current authority.

Epoch sync accumulates authenticated control history and awaits bounded missing-pin/gap fetches before advancing. Within
one attempt, each community/entity/version/hash request is fetched at most once per already-held control epoch. New
unresolved dependencies can retry on a later epoch or explicit sync. `SyncContext`, `EpochResult` and `EpochWalkResult`
expose optional `controlVerification` and `controlHistory` continuation fields for direct sync callers; only supply
history already authenticated for that community. Relay filters alone do not establish evidence.

A fresh consumer holding only a split tip can fetch that tip's signed compaction even when the material records its
predecessor root. The predecessor secret is unnecessary for this initial read; when multiple epochs are held, the walk
still requires continuity between them and excludes provisional candidates from canonical authority.

### Receive verification

Live receive and sync independently verify outer wrap bytes and author-signed seals before retaining either wraps or
rumors, even when a custom event store accepts everything or an input carries cached SDK verification. Both NIP-77 and
paginated REQ reject invalid signatures, unrequested authors and unsupported wrap kinds before canonical store
insertion. Direct `syncAuthors(ctx, authors, planes?)` callers can supply held plane descriptors to enforce inner seal
bindings too; omitting descriptors still checks current outer signatures, requested authors and retained wrap kinds.
`syncAuthors` rejects when every relay fails or is skipped. Control input must use a plaintext seal containing kind
`3308`; encrypted control seals are rejected. A rejected live store insertion does not fall back to its input. The same
envelope verification applies to private-channel live receive and backfill.

Manual consumers can import `decodeReceivedWrap` and `verifyReceiveEnvelope` from `/client`. Check requested authors and
supported kinds before retention; the former verifies current wire bytes, inner signatures and control seal/kind
bindings using a held `PlaneInfo`. It returns `null` on rejection. Check chat channel/epoch bindings with
`checkChatBinding` from `/helpers` before routing to a rumor store. `verifyReceiveEnvelope` checks only the supported
outer envelope; it does not authenticate the inner rumor. For NIP-77 or paged REQ, use
`syncAuthors(ctx, authors,
planes)` so verification guards canonical store insertion before the loader emits events. A
downstream filter alone is too late. Complete all planes before advancing an epoch, and open live subscriptions only
after reaching the tip.

## Debug logging

The library logs through applesauce's `debug`-based logger under the `applesauce:concord` namespace. Enable it with the
`debug` package's usual switches, for example `localStorage.debug = "applesauce:concord*"` in a browser or
`DEBUG=applesauce:concord*` in Deno or Node. Client-level sub-namespaces are `:invite` and `:publish`; each community
logs under `:community:<id prefix>` with its own `:sync`, `:publish` and `:fold` children, and private channels under
`:community:<id prefix>:channel:<id prefix>`. Relay authentication logs under `applesauce:concord:auth`. Background
failures are logged there and are no longer printed to the console; subscribe to `diagnostics$` to handle them
programmatically. To tell several clients apart (for example, two accounts in one app), pass each a sub-logger:

```ts
import { ConcordClient, logger } from "@applesauce/concord";

const client = new ConcordClient({ signer, pool, logger: logger.extend("alice") });
```

## Fragmented membership synchronization

`ConcordClient` reads a legacy kind `13302` list for import only and writes self-encrypted kind `33302` fragments, with
decimal `d` indexes. Read memberships from `client.memberships$`; the deprecated `communityList$` cast is only an import
surface. New fragment state is available through `client.communityListSync.fragments`: `count`, `complete`, `indexes`,
and the merged `document`. With `autoUnlock: false`, call `await client.unlockCommunityListFragments()` explicitly;
while the newest copy is locked, writes are held, and the unlock publishes a held join or leave once.

A membership save updates its containing fragments, merging their newest held content first. Missing unrelated fragments
allow scoped writes but block splits and repacks. Fragment timestamps strictly increase, and the final encrypted signed
event must fit 65,536 bytes; oversized writes split only when the complete list is available. A shrinking write can
repair an oversized fragment. There is no membership-count limit. Unknown extensions survive, and repacking collects
list extensions onto fragment zero and empties dropped indexes before they can become dormant stale state.

List-level fields (the ones that belong to the whole list, not to one entry) are written only on fragment zero, and a
scoped write to another fragment never copies them there. A field that only a higher fragment carries is moved onto
fragment zero first, in the same write; if fragment zero is not held and readable, the field stays where it is and the
write reports `fragment-extension-retained` once per fragment until fragment zero is held. Unknown fields inside
entries, tombstones and fragments survive every write and repack byte for byte.

For an explicit repack, pass the complete local membership document to
`await client.communityListSync.repack(document)`. Its publication callback uses the client's relay configuration and
requires a positive acknowledgment before retaining the write. Repacking publishes in an order where every acknowledged
step leaves a complete list: the staging copies keep declaring the old count, so a device that stops there still reads
the old list in full; the count rises only once every index below it is held; then the final fragments are written; then
the dropped indexes are emptied. Content found in indexes above the declared count (dormant content) is merged into the
new list before it is emptied, and a locked or partial copy blocks repacks, so nothing is dropped unread. Interrupted
repacks may leave duplicate memberships, which merge by identity.

Leftovers of an interrupted repack are repaired by the rule described under `autoSaveCommunityList`: automatically when
it is on, otherwise reported as `community-list-residue` and repaired by the next `saveCommunityList()`, join or leave.
A repair that keeps failing is retried a bounded number of times, reported once as `duty-exhausted`, and stays quiet
until the held state changes.

The standalone `ConcordCommunityListSync(signer, publish, options)` also supports authenticated
`receive(event, unlock?)`, scoped `write(document, communityIds)` and `repack(document)`, plus the persistence and
recovery seam:

- `restore(events)` re-verifies stored events like a relay arrival and keeps them locked; it never counts as a relay
  read. That holds the write gate only with `requireCompletedRead`: without it, restored copies count like any held
  fragment, so once they are decrypted `knowledge` can reach `"complete"` and writes are allowed with no relay read.
- `locked` and `locked$` report an undecrypted held fragment.
- The `persist` option receives the verified fragments and the advisory count after every accepted fragment. A write or
  repack waits for it before its first signer call and before each fragment, so every earlier accepted fragment is
  stored before the next is published. A rejected `persist` stops a repack before its next fragment and the call
  rejects. A scoped `write` whose fragments fit still publishes; one that would overflow a fragment runs as a repack and
  stops before any signer call. Report failures from the callback.
- The `onDiagnostic` option receives the `fragment-restore`, `fragment-extension-retained` and related diagnostics.
- `abandon()` releases a serial task parked behind a signer prompt that never settles, when the caller has made that
  task's work refuse to continue.
- `client.communityListSync.fragments` offers `residue`, `dormantResidue` and `duplicateResidue` (leftovers of an
  interrupted repack), `documentAll` (every held version, dormant included), `strandedExtensionKeys(index)` and an
  optional `scoped` parameter that decides where list-level fields are written.

Await publication failures and retry from the retained state.

`client.communityListSync.write()` and `repack()` wait for the client's other Community List work and first load every
fragment already in the event store, so they never overwrite another device's fragment that arrived meanwhile. While a
newer fragment is locked they reject with `CommunityListUnknownError` until you unlock it with
`unlockCommunityListFragments()`. They need a started client: before `start()` finishes and after `stop()` or
`dispose()` they reject with `ConcordClientNotStartedError`. A call still waiting or publishing when `stop()` runs
rejects with it at once, even behind a signer prompt that never settles, and publishes no further fragment; one that had
not started signing never asks the signer afterwards. Call them again after `start()`.

`client.communityListSync` leaves `beginRead`, `markReadComplete` and `clearReadEvidence` out of its type, because the
client records read evidence itself, and it leaves out `abandon()` and `restore()`, which the client's Community List
work owns. All five are standalone-only and throw if called on the client's view. `client.communityListSync.receive()`
hands the client a fragment you fetched yourself: it waits for the client's other Community List work, checks the
fragment like a relay arrival, adds it to the client's event store and loads it, so `unlockCommunityListFragments()` can
decrypt it later. Standalone callers can opt into the same offline safety with
`new ConcordCommunityListSync(signer, publish,
{ requireCompletedRead: true })`. Until `markReadComplete(token)` has
recorded a completed read and the newest held fragment is decrypted, `write` and `repack` reject with
`CommunityListUnknownError` before any signer call, and `status` and `status$` report `{ knowledge, pending }`.
Fragments held before the last `beginRead()` or `clearReadEvidence()` read as `"unknown"`, because the relay may hold
newer ones. Locked ciphertext never permits a write, and a locked newest declaration holds every write, because fragment
zero would otherwise declare a stale count over the held declarations. Call `const token = sync.beginRead()` before each
read, then `receive(event, false)` every returned fragment and every fragment in `sync.unreceived`, and call
`markReadComplete(token)` once a relay has finished the author's kind `33302` query. It returns `false` and records
nothing when a newer `beginRead()`, a `clearReadEvidence()` or a failed `receive` came after `beginRead()`, or while a
fragment that failed to be received is still in `unreceived`; such a fragment stays there until a `receive` of it
succeeds. An empty list then reads as `"confirmed-empty"` and the first fragment may be written. A successful write
clears `pending`; call `clearPending()` when you skip a held write because the relay copy already carries the change.
