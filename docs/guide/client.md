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

## Options

`new ConcordClient(options: ConcordClientOptions)`. The constructor does no network or storage I/O.

- `signer` (`ISigner`, required): the user's signer. Needs NIP-44 to save the Community List and follow Refoundings.
- `pool` (`RelayPool`, required): every subscription and publish goes through it.
- `eventStore` (`EventStore`, default `new EventStore()`): shared wrap-level store: deduplicates kind 1059 wraps, holds
  the 13302/13303 lists, local NIP-77 store.
- `storage` (`ConcordStorage`, default `Storage.defaultStorage()`): async key/value store for the membership mirror,
  pending Refoundings and the Direct Invite watcher's state. Wraps `localStorage` when available, otherwise memory.
- `uploader` (`ConcordUploader`, default none): encrypts and uploads media. Required for file attachments and community
  icons/banners.
- `storeFactory` (`ConcordStoreFactory`, default an in-memory `RumorStore` per plane):
  `(communityId, planeKey) => RumorStore | AsyncRumorStore`. Return a persistent store to cache decrypted rumors.
- `relays` (`string[]`, default built-in stock relays): fallback relays for communities that define none and for the
  user's lists. An empty array also falls back.
- `extraRelays` (`string[] | Observable<string[]>`, default none): extra transport targets added to every request and
  publish. Never written into protocol state.
- `autoUnlock` (`boolean`, default `false`): decrypt the user's lists and incoming Direct Invites automatically with the
  signer.
- `autoSaveCommunityList` (`boolean`, default `false`): republish the Community List after sync-time changes
  (debounced).
- `watchDirectInvites` (`boolean`, default `true`): start the Direct Invite inbox watcher during `start()`.
- `logger` (`Debugger`, default the `applesauce:concord` logger): debug logger. Sub-namespaces such as `:invite`,
  `:publish` and `:community:<id>` extend from it.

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

Sync can change the Community List locally. For example, an epoch catches up after a Refounding, or a valid own-Grant
delivery restores staff signing capability. These changes set `communityListDirty$` to `true` but are not published by
default. Rekey and promotion delivery can call the user's NIP-44 signer and persist held material during sync. With
`autoSaveCommunityList: true`, one `saveCommunityList()` runs 200 ms after the dirty flag settles. Auto-save is only
switched on after the remote copy has been merged.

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

- `start()`: resolves the user's pubkey and restores memberships from the local mirror, so they work offline. Then it
  fetches and reconciles the relay copy of the Community List, starts the invite manager and, if enabled, the Direct
  Invite watcher and auto-save. Idempotent. It resolves once memberships are reconciled; each community's epoch walk
  keeps running in the background.
- `stop()`: pauses. Disposes every community engine and the invite watcher, then resets `communities$` to `[]`,
  `communityListDirty$` to `false` and `phase$` to `"idle"`. `start()` restarts from the mirror with fresh engines, so
  re-fetch engines with `getCommunity` afterwards.
- `dispose()`: `stop()` plus releasing every `extraRelays` subscription and the invite manager. The client **cannot** be
  restarted afterwards.
- `pubkey`: the user's hex pubkey. **Throws before `start()`.**
- `signer`: the signer passed in, shared with every engine.

Methods that publish (`createNewCommunity`, `joinByLink`, `joinByBundle`, `leave`) need the pubkey, so call them only
after `start()` resolves.

### Observables

- `communities$` (`BehaviorSubject<CommunityState[]>`): the folded state of every running community whenever any of them
  changes.
- `phase$` (`BehaviorSubject<"idle" | "starting" | "ready">`): client lifecycle.
- `status$` (`Observable<ConcordClientStatus>`): `{ phase, communities, syncing, live, connected }`, aggregated across
  every community engine.
- `communityListDirty$` (`BehaviorSubject<boolean>`): `true` when the in-memory Community List differs from the last
  published copy.
- `communityList$` (`Observable<ConcordCommunityList | undefined>`): the user's kind 13302 cast. Safe to subscribe to
  before `start()` (emits `undefined` until ready).
- `inviteList$` (`Observable<ConcordInviteList | undefined>`): the user's kind 13303 cast (same as
  `client.invites.event$`).
- `directInviteWatcher$` (`BehaviorSubject<InviteWatcher | undefined>`): the Direct Invite watcher once started, for
  example to show `pendingCount$` as a badge.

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
  revoked, expired or unverifiable bundles, then joins.
- `joinByBundle(bundle)` (returns `Promise<ConcordCommunity>`): validates a bundle (for example from a Direct Invite)
  and joins.
- `leave(cid)` (returns `Promise<void>`): publishes your Leave, disposes the engine, tombstones the membership and
  publishes the list. A no-op for unknown ids.
- `saveCommunityList()` (returns `Promise<void>`): encrypts, signs and publishes kind 13302 when its content differs
  from the last known relay copy, then clears `communityListDirty$`.
- `startDirectInviteWatcher()` (returns `void`): starts the Direct Invite watcher if `watchDirectInvites` was off.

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
- **A locked relay copy defers saves.** While a Community List edition from relays is still encrypted (not yet unlocked
  and merged), `saveCommunityList()` leaves `communityListDirty$` set and publishes nothing, so it cannot overwrite a
  newer copy from another device. Unlock the list and the deferred save runs after reconciliation.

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
[pinned CORD-02 §5 and Appendix A](https://github.com/concord-protocol/concord/blob/173e97041f0689c9c75e72d7489c5c1d6320478c/02.md).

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
- `channels$` (`Observable<ChannelView[]>`): live (non-deleted) channels with a client-side `accessible` flag: `false`
  for a private channel you hold no key for.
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
- `channelStore(id)` (`RumorStore | AsyncRumorStore`): raw decrypted channel data for diagnostics and retained history,
  including banned authors. Query it with any applesauce filter or model.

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
  `"paired-control-conflict"` reports the parked lowest-root class without exposing root values or decrypted data.

When a Refounding removes you, the engine switches to `"removed"`, disposes itself, and the client tombstones the
membership and marks the list dirty.

The client does not retry an engine in `"error"` on its own. Show `error$` and offer a retry that calls
`community.start()` again, for example after relays or storage recover.

### Acting

The engine also publishes. Each action is covered in detail on its own page:

- **Messaging:** `sendMessage`, `sendEvent`, `sendThread`, `replyToThread`, `react`, `editMessage`, `deleteMessage`,
  `leaveChannel`. See [Messaging](./messaging). Sending to a private channel you hold no key for throws
  `MissingChannelKeyError` (with `.channelId`) before anything is published.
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
channel/epoch binding for chat planes, and added to the plane's rumor store. The folds in `/models` turn those stores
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
`:community:<id prefix>:channel:<id prefix>`. Relay authentication logs under `applesauce:concord:auth`. To tell several
clients apart (for example, two accounts in one app), pass each a sub-logger:

```ts
import { ConcordClient, logger } from "@applesauce/concord";

const client = new ConcordClient({ signer, pool, logger: logger.extend("alice") });
```
