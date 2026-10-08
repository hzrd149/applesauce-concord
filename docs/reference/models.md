# Models

`@applesauce/concord/models` contains applesauce `Model`s that fold plane rumor stores into community state. A model is
a function from a store to an `Observable`. Models do no network I/O. You (or the client engine) decode wraps and add
the rumors to one store per plane. The models handle the folding.

## Inputs: one `RumorStore` per plane

All models are `Model<T, Rumor>`. They run on an applesauce-core `RumorStore` (or `AsyncRumorStore`), not on a signed
`EventStore`. Keep a separate store per plane: control, guestbook, and one per channel.

Add only rumors that came out of `decodeWrap` (or `decodeWrapCached`). The models trust `rumor.pubkey` as the author;
`decodeWrap` is what checks that against the seal signer. For channel planes, also drop rumors that fail
`checkChatBinding(rumor.tags, channelId, epoch)` before you add them. The client engine applies both rules.

```ts
import { RumorStore } from "applesauce-core";
import { decodeWrap, deriveConcordKeys } from "@applesauce/concord/helpers";
import { ConcordCommunityStateModel } from "@applesauce/concord/models";
import type { JoinMaterial } from "@applesauce/concord";
import type { NostrEvent } from "applesauce-core/helpers/event";

declare const material: JoinMaterial;
declare const wraps: NostrEvent[];

const control = new RumorStore();
const guestbook = new RumorStore();
const general = new RumorStore(); // one store per channel

const keys = deriveConcordKeys(material, []);
for (const wrap of wraps) {
  const plane = keys.planes.get(wrap.pubkey);
  const decoded = plane && decodeWrap(wrap, plane.convKey);
  if (!decoded) continue;
  if (plane.type === "control") control.add(decoded.rumor);
  else if (plane.type === "guestbook") guestbook.add(decoded.rumor);
}

const sub = control
  .model(ConcordCommunityStateModel, material, { guestbook, observed: [general] })
  .subscribe((state) => {
    console.log(state.metadata?.name, state.channels.length, state.members.size);
  });
```

Run the model on the **control** store. Pass the other stores as arguments.

## Model reference

| Model                                                       | Run on          | Emits                 | Description                                                                                                                                    |
| ----------------------------------------------------------- | --------------- | --------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------- |
| `ConcordCommunityStateModel(material, stores?, nowMs?)`     | control store   | `CommunityState`      | Control fold plus memberlist. `stores: ConcordCommunityStores` = `{ guestbook?, observed? }`. Emits again when any input store changes.        |
| `ConcordControlModel(material)`                             | control store   | `CommunityState`      | `foldControl` over every kind 3308 rumor. `members` is empty and `dissolved` is `false`.                                                       |
| `ConcordChannelsModel(material)`                            | control store   | `ChannelMetadata[]`   | `state.channels` from the control fold, deleted channels included (check `deleted`).                                                           |
| `ConcordRolesModel(material)`                               | control store   | `Role[]`              | `state.roles`, sorted by position.                                                                                                             |
| `ConcordBanlistModel(material)`                             | control store   | `Set<string>`         | `state.banlist`.                                                                                                                               |
| `ConcordMembersModel(material, control, observed?, nowMs?)` | guestbook store | `Set<string>`         | `foldMembers` over kinds 3306/3309/3312, using a fixed `control: CommunityState` snapshot and `observed` map. Not reactive to control changes. |
| `ConcordObservedAuthorsModel()`                             | any store       | `Map<string, number>` | Latest ms timestamp per author. Ignores ephemeral kinds (20000-29999).                                                                         |

`ConcordCommunityStores`:

| Field       | Type                                      | Use                                                                                         |
| ----------- | ----------------------------------------- | ------------------------------------------------------------------------------------------- |
| `guestbook` | `RumorStore \| AsyncRumorStore`           | Current-epoch Guestbook. Its authors also count as observed activity.                       |
| `observed`  | `Iterable<RumorStore \| AsyncRumorStore>` | Stores whose authors count as present, normally the channel stores. Control is not counted. |

## Utilities

| Export                                             | Description                                                                                                              |
| -------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| `decodedFromRumor(rumor, sealKind?): DecodedEvent` | Wrap a stored rumor in the `DecodedEvent` shape the folds take. `author` = `rumor.pubkey`. `sealKind` defaults to 20013. |
| `observedAuthors(rumors): Map<string, number>`     | Latest `rumorMs` per author.                                                                                             |
| `mergeObserved(maps): Map<string, number>`         | Merge several observed maps, keeping each author's latest time.                                                          |

## Things to know

- **`dissolved` is not computed by any model.** It comes from the dissolved plane (an owner-signed kind 3308 with `vsk`
  10 at `keys.dissolved.pk`). The client combines it with the model output.
- **`nowMs` is fixed when the model is created** (default `Date.now()`). `foldMembers` ignores guestbook entries dated
  more than one hour after `nowMs`, so a model created long ago will stop applying new joins, leaves and kicks. In a
  long-running process, recreate the model periodically or pass a fresh `nowMs`.
- **Re-derive keys after the control fold.** The channel list comes from the control fold, and channel stream keys come
  from the channel list. Call `deriveConcordKeys(material, state.channels, prior)` again when channels change, and open
  stores for any new channels.
- applesauce caches models by a hash of their arguments. While a model is subscribed, calling `store.model(...)` again
  with equal arguments returns the existing observable, including its original `nowMs`. To refresh the clock, pass an
  explicit new `nowMs`.

The client engine (`ConcordCommunity.state$`) runs `ConcordCommunityStateModel` for you. See
[the client guide](../guide/client) and [the storage guide](../guide/storage) for plugging in persistent rumor stores.
