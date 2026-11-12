# Models

`@applesauce/concord/models` contains applesauce `Model`s that fold plane rumor stores into community state. A model is
a function from a store to an `Observable`. Models do no network I/O. You (or the client engine) decode wraps and add
the rumors to one store per plane. The models handle the folding. Observed-author models update activity incrementally
and ignore ephemeral events; removing the newest retained event restores that author's previous activity time. Community
state avoids duplicate notifications when newer activity leaves membership unchanged, while control and guestbook
changes still recompute membership.

## Inputs: one `RumorStore` per plane

All models are `Model<T, Rumor>`. They run on an applesauce-core `RumorStore` (or `AsyncRumorStore`). In applesauce v7
these are `EventStore`s of unsigned rumors, so you host a model the usual way with `store.model(Model, ...args)`. Do not
run them on the shared signed `EventStore` you pass to the client: that store only holds gift wraps (kind 1059), so an
inner-kind model there matches nothing. Keep a separate rumor store per plane: control, guestbook, and one per channel.

## With the client

If you use `ConcordClient` or `ConcordCommunity`, the engine already decodes wraps into per-plane stores and runs
`ConcordCommunityStateModel` for you. Prefer its observables: `community.state$`, `metadata$`, `channels$`, `roles$`,
`banlist$`, `members$`, and `community.channelTimeline(channelId, filters?)` for chat. To run a model yourself, host it
on the engine's stores:

```ts
import { ConcordRolesModel } from "@applesauce/concord/models";
import type { ConcordCommunity } from "@applesauce/concord/client";

declare const community: ConcordCommunity;

const roles$ = community.controlStore.model(ConcordRolesModel, community.material);
```

`community.material` is replaced on each adopted Refounding, so recreate self-hosted models from the fresh value
afterwards; the engine's own observables already follow it.

The client's stores come from your `storeFactory`, so the same models work over a persistent `AsyncRumorStore` (see
[Storage and media](../guide/storage#rumor-stores-concordstorefactory)).

## Without the client

Authenticate received wire with the public `decodeReceivedWrap(wrap, plane)` before inserting rumors. It checks current
outer bytes independently of cached verification, verifies the seal/rumor author binding, and requires a plaintext kind
20014 seal containing kind 3308 on the Control Plane, plaintext community-bound dissolution, and encrypted seals on
Chat, Guestbook and rekey planes; each nested plaintext layer must fit 65,535 UTF-8 bytes. Select `plane` from your held
key descriptors by the actual wrap author; relay filters alone are insufficient. The client reuses authenticated decodes
within a receive operation only when the wire bytes and plane key match. Models trust `rumor.pubkey` and do not
authenticate envelopes. The lower-level `decodeWrap` / `decodeWrapCached` helpers do not replace this receive gate. For
channel planes, also reject rumors that fail `checkChatBinding(rumor.tags, channelId, epoch)` before insertion. The
client applies these rules.

```ts
import { RumorStore } from "applesauce-core";
import { checkChatBinding, deriveConcordKeys } from "@applesauce/concord/helpers";
import { decodeReceivedWrap } from "@applesauce/concord/client";
import { ConcordCommunityStateModel } from "@applesauce/concord/models";
import type { JoinMaterial } from "@applesauce/concord";
import type { NostrEvent } from "applesauce-core/helpers/event";

declare const material: JoinMaterial;
declare const wraps: NostrEvent[];

const control = new RumorStore();
const guestbook = new RumorStore();
const general = new RumorStore(); // one store per channel
declare const generalId: string;

// Pass the folded channels instead of [] to derive channel stream keys (see "Things to know").
const keys = deriveConcordKeys(material, []);
for (const wrap of wraps) {
  const plane = keys.planes.get(wrap.pubkey);
  const decoded = plane && decodeReceivedWrap(wrap, plane);
  if (!decoded) continue;
  if (plane.type === "control") control.add(decoded.rumor);
  else if (plane.type === "guestbook") guestbook.add(decoded.rumor);
  else if (
    plane.type === "channel" && plane.channelId === generalId &&
    checkChatBinding(decoded.rumor.tags, generalId, plane.epoch ?? 0)
  ) general.add(decoded.rumor);
}

const sub = control
  .model(ConcordCommunityStateModel, material, { guestbook, observed: [general] })
  .subscribe((state) => {
    console.log(state.metadata?.name, state.channels.length, state.members.size);
  });
```

Run the model on the **control** store. Pass the other stores as arguments. On teardown, unsubscribe `sub` and the chat
subscription shown below before disposing all three owned rumor stores.

## Model reference

### `ConcordCommunityStateModel(material, stores?, nowMs?)`

Run on the control store; emits `CommunityState`. The control fold plus the memberlist. `stores` is a
`ConcordCommunityStores` (`{ guestbook?, observed?, controlVerification? }`, see below). Emits again when any input
store changes.

### `ConcordControlModel(material, previous?)`

Run on the control store; emits `CommunityState`. `foldControl` over every kind 3308 rumor. `members` is empty and
`dissolved` is `false`.

The model retains per-entity verified floors across emissions. During an authorized chain gap, the previous head remains
visible while `state.controlVerification.suspended` excludes that entity from enforcement. Filling the exact missing
link restores authority; replayed lower versions cannot downgrade the floor. A fresh compacted entity can bootstrap, but
non-owner editions still require an exact authorized Grant citation and current standing.

Pass the last `ControlVerification` as `previous` when recreating a model after truncating its cache. Complete retained
history reconstructs tracking automatically. Verification belongs to one community; a different community's state is
ignored. Helpers and models never fetch missing evidence themselves.

Malformed JSON or unsafe supplied edition tags cannot terminate the fold or grant authority. Authorized candidates are
filtered before same-version rumor-ID selection; finite owner-rooted delegation has no fixed depth cap, while unresolved
support cycles stay parked. Staff actions require exact historically authorized Grant coordinate/version/hash plus
current permission, strict target rank and unbanned, unsuspended support. An accepted removal floor survives restoration
and prevents stale positive history from reviving revoked authority. See
[exact evidence and continuity](./helpers#exact-evidence-and-continuity) and
[pinned CORD-04 §§1–5](https://github.com/concord-protocol/concord/blob/f84d55523593688c70c1b1a1b765992103157f1b/04.md).

### `ConcordChannelsModel(material)`

Run on the control store; emits `ChannelMetadata[]`. `state.channels` from the control fold, deleted channels included
(check `deleted`).

### `ConcordRolesModel(material)`

Run on the control store; emits `Role[]`. `state.roles`, sorted by position (ties by `role_id`), deleted roles included
(check `deleted`).

### `ConcordBanlistModel(material)`

Run on the control store; emits `Set<string>`. `state.banlist`.

### `ConcordChatTimelineModel(bans, filters?, canManageMetadata?, canModerate?)`

Run on a channel store; emits retained rumors whose authors are absent from the current resolved bans, dropping messages
removed by a moderator delete that `canModerate` (a `ModerationAuthority`, `(moderator, author, vac) => boolean`)
accepts. `moderatorDeleted(rumors, canModerate)` returns those removed ids for custom folds. Its explicit signature
(without the optional authority streams) is:

```ts
import type { Model } from "applesauce-core/event-store";
import type { Rumor } from "applesauce-core/helpers/event";
import type { Filter } from "applesauce-core/helpers/filter";
import type { Observable } from "rxjs";

declare function ConcordChatTimelineModel(
  bans: Observable<ReadonlySet<string>>,
  filters?: Filter[], // default: [{}], every kind
): Model<Rumor[], Rumor>;
```

```ts
import { map } from "rxjs";
import { ConcordChatTimelineModel } from "@applesauce/concord/models";

const bans$ = control.model(ConcordCommunityStateModel, material, { guestbook, observed: [general] })
  .pipe(map((state) => state.banlist));
const chat$ = general.model(ConcordChatTimelineModel, bans$, [{ kinds: [9, 3302, 7, 5] }]);
const chatSubscription = chat$.subscribe((inputs) => renderChat(inputs));
// On view teardown:
chatSubscription.unsubscribe();
```

The model combines `store.timeline(filters)` with `bans`. Either input re-emits, so a ban-only change removes cached
messages, edits, reactions and deletion requests before downstream projections. Removing a ban restores eligible
retained inputs. Rebuild cached effects from each snapshot. Relative timeline ordering and rumor object identity are
preserved; the model adds no sorting, authority checks, network requests or message/effect fold.

The host store stays raw for diagnostics. The client retains authenticated deletion requests before projecting them;
manual ingestion must also preserve requests without applying destructive upstream delete handling. Filtering cannot
restore data a store has already discarded. See [Applying deletes](../guide/messaging#applying-deletes).

`community.channelTimeline(channelId, filters?)` hosts this model on the public or private channel's raw
`community.channelStore(channelId)`. `privateChannel.timeline(filters?)` uses the same model over `.store`.
Community-created private engines receive the current community ban source automatically. For standalone
`ConcordPrivateChannel` construction, supply the `bans` option as a current `Observable<ReadonlySet<string>>`; omission
uses an empty set, with no author exclusion. Private disposal completes timeline consumers and detaches its ban input,
while the injected raw store remains available. Unsubscribe view subscriptions normally and dispose owned stores when
finished.

### `ConcordMembersModel(material, control, observed?, nowMs?)`

Run on the guestbook store; emits `Set<string>`. `foldMembers` over kinds 3306/3309/3312, using a fixed
`control: CommunityState` snapshot and `observed` map. Not reactive to control changes.

### `ConcordObservedAuthorsModel()`

Run on any store; emits `Map<string, number>`. Latest ms timestamp per author. Ignores ephemeral kinds (20000-29999).

### `ConcordPinsModel(channelId, list, options?)`

Run on a channel store; emits `VerifiedPin[]`. It folds the store's kind `5` deletions and kind `3302` edits together
with a `PinListRead` stream (the channel's current Pin List) into the pins a reader should see; the pure form is
`projectPins` in [Helpers](./helpers#proven-pins). With the client, prefer `community.pins$(channelId, options)`.

- Inputs: `list` is an `Observable<PinListRead>`. `options.bans` is an `Observable<ReadonlySet<string>>` whose authors'
  local edits are ignored and whose pins are hidden unless `options.showBanned`. `options.verify` replaces
  `verifyPinEntry` for callers that cache verification. `options.now` is a clock in Unix seconds.
- Output: each pin shows the newest author-valid edit its author has not deleted as `text`. Pins whose author deleted
  the message are dropped. A message listed more than once appears once, from its newest bundled copy. An unavailable
  list emits an empty array.
- Banned authors: a pin whose proven message author is in `options.bans` is hidden unless `options.showBanned` is set
  (CORD-04 §7 moderation suppression). It reappears when the author leaves the ban set; the model never changes the Pin
  List, so a writer that rebuilds the list for `setPins` must read with `showBanned: true` to keep it.
- Expiry: a pin is expired when the original or the shown newest edit has expired; it is hidden unless
  `options.showExpired` is set, in which case `expiresAt` is exposed. Superseded text is never shown as current.
- Re-emission: when an edit or deletion arrives, when the list or bans change, and once at the next expiry boundary.
  There is no polling, and no timer is left after unsubscribe.

### `ConcordCommunityStores`

- `guestbook` (`RumorStore | AsyncRumorStore`, optional): current-epoch Guestbook. Its authors also count as observed
  activity.
- `observed` (`Iterable<RumorStore | AsyncRumorStore>`, optional): stores whose authors count as present, normally the
  channel stores. Control is not counted.
- `controlVerification` (`ControlVerification`, optional): retained floors forwarded to the control model during
  recreation, especially after cache truncation.

## Utilities

- `decodedFromRumor(rumor, sealKind?): DecodedEvent`: wrap a stored rumor in the `DecodedEvent` shape the folds take.
  `author` = `rumor.pubkey`. `sealKind` defaults to 20013.
- `observedAuthors(rumors): Map<string, number>`: latest `rumorMs` per author.
- `mergeObserved(maps): Map<string, number>`: merge several observed maps, keeping each author's latest time.

## Things to know

- **`dissolved` is not computed by any model.** It comes from the dissolved plane (an owner-signed kind 3308 with `vsk`
  10 at `keys.dissolved.pk`). The client combines it with the model output.
- **`nowMs` is fixed when the model is created** (default `Date.now()`). `foldMembers` ignores guestbook entries dated
  more than one hour after `nowMs`, so a model created long ago will stop applying new joins, leaves and kicks. In a
  long-running process, recreate the model periodically or pass a fresh `nowMs`.
- **Re-derive keys after the control fold.** The channel list comes from the control fold, and channel stream keys come
  from the channel list. Call `deriveConcordKeys(material, state.channels, prior)` again when channels change, and open
  stores for any new channels.
- applesauce caches models per store by a hash of their arguments. While a model is subscribed, and for a keep-warm
  window (60 seconds by default) after its last subscriber leaves, calling `store.model(...)` again with equal arguments
  returns the existing observable, including its original `nowMs`. To refresh the clock, pass an explicit new `nowMs`.
- `ConcordChannelsModel`, `ConcordRolesModel` and `ConcordBanlistModel` host `ConcordControlModel(material)` without
  `previous`. If you need restored verification, select from `ConcordControlModel(material, previous)` or
  `ConcordCommunityStateModel` with `controlVerification` instead.

The client engine (`ConcordCommunity.state$`) runs `ConcordCommunityStateModel` for you. See
[the client guide](../guide/client) and [the storage guide](../guide/storage) for plugging in persistent rumor stores.
