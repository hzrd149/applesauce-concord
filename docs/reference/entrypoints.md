# Entrypoints

`@applesauce/concord` publishes seven import specifiers. Each one is a barrel for a single layer. There are no other
public paths.

The library targets CORD revision `f84d55523593688c70c1b1a1b765992103157f1b`, covering CORD-01 to CORD-08. CORD-07 is
limited to key and transport primitives: the library derives call keys and carries presence, and your app supplies the
broker client, SFU, frame encryption and presence logic. See [Audio and video](../guide/audio-video).

## How the layers fit together

Each layer builds on the ones before it. Lower layers never import higher ones.

1. **Helpers** (`/helpers`): pure protocol math and codecs. Key derivation, the wrap/seal decoders, permission and rank
   math, the Control and Guestbook folds, the list CRDTs, invite codecs and the rekey codec. No I/O, no state.
2. **Operations** (`/operations`): `EventOperation` steps that fill one draft's content and tags, plus the seal/wrap
   envelope (`giftWrap`, `sealRumor`, `wrapSeal`).
3. **Factories** (`/factories`): `EventFactory` classes that chain operations onto a blank template for each Concord
   rumor or document.
4. **Casts and models** (`/casts`, `/models`): the read side. Casts wrap the outside-the-envelope documents (lists,
   invite bundles, Direct Invites); models fold plane `RumorStore`s into reactive community state.
5. **Client** (`/client`): the engine. It syncs epochs from relays, verifies and decodes wraps into per-plane stores,
   runs the models, builds and publishes rumors with the factories, enforces authority and rank before writing, and
   persists key material.

When to use which:

- **Building an app**: use `ConcordClient` and `ConcordCommunity` from the root or `/client`. They cover joining,
  sending, admin, invites, rekeys and Refoundings, and handle versions, `vac` citations, relay authentication and
  durable key commits for you. Start with [the client guide](../guide/client).
- **Rendering state you already have**: use `/models` and `/casts` over your own `EventStore` or `RumorStore`s.
- **Custom pipelines, bots, tests or protocol tooling**: use `/factories` and `/operations` to build a rumor or
  document, and `/helpers` to derive keys, wrap it for a plane and decode what comes back. You then own sync order,
  authority checks and persistence; see [manual consumers](../guide/client#relay-authentication).

## The seven specifiers

Each specifier below lists its extra runtime dependencies, beyond `applesauce-core`, `applesauce-common`, `rxjs` and the
noble libraries.

### `@applesauce/concord`

Layer namespaces (`Helpers`, `Operations`, `Factories`, `Casts`, `Models`), the shared protocol types and constants
([below](#where-the-shared-types-and-constants-live)), everything from `/client`, and `logger` (the `applesauce:concord`
debug namespace; call `logger.extend("myapp")` to pass a child as a client `logger` option).

Importing the root registers the hidden-content encryption for kinds 13302 and 13303 and the `User` list getters
([import side effects](#import-side-effects)).

Extra runtime dependencies: `applesauce-signers`, `applesauce-loaders`.

### `@applesauce/concord/client`

The engine. Grouped by purpose:

- **Engines**: `ConcordClient` (multi-community manager, Community List, Direct Invite watching), `ConcordCommunity`
  (one community's stores, state observables and actions), `ConcordPrivateChannel` (one private channel, synced and
  rotated on its own epochs), `ConcordCommunityAdmin` and `ConcordCommunityAdminInvites` (reached as `community.admin`
  and `community.admin.invites`), `ConcordInviteManager` (the user's Invite List). Direct Invites are read through the
  client's `directInvites$`. See [the client guide](../guide/client), [admin](../guide/admin) and
  [invites](../guide/invites).
- **Errors and publication evidence**: `CommunityRootUnverifiedError` (a join could not authenticate the delivered root
  against the community's genesis anchor; `reason` is `"unreachable"`, `"empty"` or `"no-anchor"`; nothing was
  recorded), `HeldCommunityMismatchError` (a bundle for a community you hold names a different root, `control_pk` or
  epoch; nothing changed) and `bundleMatchesHeld(held, bundle)` (the check behind it), `MissingChannelKeyError` (send to
  a private channel you hold no key for), `MessageAlreadyExpiredError` (a send whose message timer ran out before its
  wrap was finished; nothing was sent; the same class `/helpers` exports), `RequiredPublishError` (no relay acknowledged
  a publication that requires one; `stage` and `responses` say which step failed and what each relay answered),
  `InviteRevocationPublishError` (its subclass, for a required invite-revocation stage), `BanMembersError` (a batch ban
  was refused before anything was published; `failures` lists each member and why), `BanlistRateLimitError` (more than
  10 Banlist editions per minute; `retryAfterMs`), `BanlistWriteBlockedError` (a Banlist write would carry or lift a ban
  the writer does not outrank; `members` and `reason`), `BanlistHeadChangedError` (the Banlist head kept changing during
  a write; retry), `BanlistReHealError` (reported on `diagnostics$` when an automatic ban re-heal gives up or is
  blocked, or an unban only holds for this session; `reason` and `members`), `RefoundingPublicationError` (Refounding
  artifacts not accepted by a relay majority), `CommunityListUnknownError` (a Community List write was refused because
  no completed read backs it or the newest held fragment is not decrypted), `ConcordClientNotStartedError` (a join,
  leave or `createNewCommunity` was called while the client was not started, so nothing changed),
  `ConcordClientDisposedError` (its subclass, thrown by `start()`, those membership changes,
  `unlockCommunityListFragments()` and the Direct Invite methods after `dispose()`), and
  `evaluateCommonRelayCoverage(publications, relays)`, the majority check behind it.
- **Sync primitives**: `syncEpochs(ctx, material)` walks every epoch to the tip; `syncEpoch` syncs one; `syncAuthors`
  fetches exact stream addresses and verifies each wrap before retention (NIP-77, then paged REQ);
  `buildChain(material)` splits material into per-epoch material for legacy and split history; `planeStoreKey(info)`
  names the per-plane store; `syncChannelEpochs` and `channelLiveAuthors` do the same for one private channel. Manual
  `SyncContext` callers can provide `onCancel(cancel)`, returning listener cleanup, to close pending transports
  immediately; contexts using only `alive` keep cooperative polling. Community engines register immediate cancellation
  automatically. Verified dissolution stops the epoch walk before other events in its fetched core batch are routed;
  `EpochResult.transition` is `"dissolved"`, and `EpochWalkResult.dissolved` is true with no live `tipKeys`.
- **Receive boundaries**: `verifyReceiveEnvelope(event)` checks the wrap's current wire bytes;
  `decodeReceivedWrap(event,
  info)` authenticates both envelopes and the plane binding, returning a `DecodedEvent` or
  `null`. See [manual consumers](../guide/client#relay-authentication).
- **Relay authentication**: `StreamSigners`, a per-scope map of held stream keys that answers NIP-42 challenges only for
  the wrap addresses it holds signers for.
- **`Storage` namespace**: `memoryStorage()`, `defaultStorage()` (wrapped `localStorage`, else memory),
  `MAX_CHANNEL_CACHE`, and the adapter types. `ConcordStorage`, `ConcordStoreFactory`, `ConcordRumorStore`,
  `ConcordUploader`, `ConcordUploadOptions` and `ConcordUploadProgress` are also exported as top-level types. See
  [storage](../guide/storage).
- **Types**: options and views for each engine (`ConcordClientOptions`, `ConcordCommunityOptions`,
  `ConcordSendMessageOptions`, `ChannelView`, `ConcordPrivateChannelOptions`, `ConcordCommunityAdminOptions`,
  `ConcordPurgeScheduleOptions`, `CreateChannelOptions`, `EditionHead`, `BanMembersOptions`, `BanMembersResult`,
  `BanTargetFailure`, `BanTargetFailureReason`, `ConcordInviteManagerOptions`, `CreateInviteOptions`,
  `ConcordInviteLink`, `InviteListDiagnostic`, `ConcordDirectInvites`, `ConcordGiftWrapReceiverOptions`,
  `StreamSignersOptions`), background failure reports (`ConcordDiagnostic`, `ConcordDiagnosticBase`,
  `ConcordDiagnosticStage`), Community List knowledge (`CommunityListKnowledge`, `ConcordCommunityListStatus`,
  `ConcordMemberships`, `ConcordCommunityListSyncOptions`), sync results (`SyncContext`, `EpochResult`,
  `EpochWalkResult`, `EpochTransition`, `ChannelSyncContext`, `ChannelWalkResult`), Refounding records
  (`RefoundingResult`, `RefoundingWarning`, `RefoundingCoverage`, `RefoundingArtifact`, `RefoundingArtifactKind`,
  `RefoundingArtifactPublication`, `RefoundingArtifactEvidence`, `RefoundingRelayStatus`, `RefoundingRelayEvidence`,
  `PendingRefoundingRecord`, `PendingRefoundingStage`, `PendingRefoundingRefusal`) and rotation diagnostics
  (`RotationDiagnostic`, `RotationDiagnosticReason`).

Rotation and revocation runtime helpers stay internal. Importing `/client` also loads `/casts`, so it has the same side
effects as the root.

Extra runtime dependencies: `applesauce-signers`, `applesauce-loaders`.

### `@applesauce/concord/models`

RxJS `Model`s that fold plane `RumorStore`s into community state ([models](./models)). Extra runtime dependencies: none.

### `@applesauce/concord/casts`

`EventCast` classes for the Community List, Invite List, invite bundle and Direct Invite ([casts](./casts)). Extra
runtime dependencies: none.

### `@applesauce/concord/factories`

`EventFactory` subclasses per plane and document ([operations and factories](./operations-factories)). Extra runtime
dependencies: none.

### `@applesauce/concord/operations`

Composable `EventOperation`s, including the seal/wrap envelope ([operations and factories](./operations-factories)).
Extra runtime dependencies: none.

### `@applesauce/concord/helpers`

Pure protocol code: key derivation, crypto, folds, permissions, invite codecs ([helpers](./helpers)). Extra runtime
dependencies: none.

The explicit `ControlKey`, `ControlKeyMaterial`, `GroupKey`, `ConcordKeys` and `CommunityKeys` types live here. Control
descriptors have `pk`, read `convKey` and optional held `signing`; `controlKeyFor`, `controlSignerGroupKey`,
`deriveKeys` and `deriveConcordKeys` expose the split contract. `planeKeyFor`/`wrapForTarget` reject missing control
signing capability before signer I/O. Types can also be referenced through the root `Helpers` namespace without adding
any public path.

Base transitions use `encodeBaseWrappedKey`, `decodeBaseWrappedKey`, `currentBaseRekeys`, `readRekey`, `rollForward` and
`buildRefounding` from this barrel. `BaseRekeyMaterial`, `RekeyOutcome` and `RefoundingPlan` describe complete delivered
material and prepared artifacts. `JoinMaterial` and `HeldRootEntry` remain root protocol types;
`PendingRefoundingRecord` and `PendingRefoundingStage` are client types, also available through the root. Use these
existing barrels rather than deep imports. See [rekey contracts](./helpers#rekey-and-refounding-cord-06) and
[durable material commits](../guide/storage#material-commit-contract).

`buildRefounding` requires the current verified `CommunityState` in its options. Fresh base writes mint independent read
and control roots and deliver 104-byte member or 136-byte currently authorized staff records. Historical 72-byte base
reads and genuine saved legacy operations remain supported; retry republishes the original signed artifacts. Including
someone in a keep list does not grant staff authority or a control signing secret.

### Pure barrels and the client

The `/client` option types also reference `applesauce-relay` (you pass a `RelayPool`), so an app using the client
installs it as well. The five pure barrels never touch the network. Use them on their own when you want the protocol
layer without the client engine.

```ts
// Pure protocol layer only: no client, signers or loaders are loaded
import { deriveConcordKeys, foldControl } from "@applesauce/concord/helpers";
import { ConcordCommunityStateModel } from "@applesauce/concord/models";

// The full engine
import { ConcordClient, Storage } from "@applesauce/concord";
```

## Where the shared types and constants live

The shared protocol types and constants are exported **only from the root** `@applesauce/concord`. They are not
re-exported from `/helpers`:

- **Constants**: `PERM` (permission bits, `bigint`), `PermName`, `ADMIN_PERMS`, `VSK` (Control Plane sub-kinds; see
  [kinds](./kinds#control-plane-vsk-values)).
- **Key material**: `JoinMaterial`, `HeldRootEntry`, `ChannelKey`, `HeldKeyEntry`, `BlobPointer`.
- **Folded state**: `CommunityState`, `CommunityMetadata`, `ChannelMetadata`, `Role`, `RoleScope`, `Grant`, plus the
  verification evidence `ControlVerification`, `VerifiedControlHead`, `VerifiedGrantEdition`, `ControlPendingEvidence`.
- **Events**: `DecodedEvent` (a verified rumor with its author, wrap id, seal kind and `ms`), `RumorTemplate`,
  `RawEvent`.
- **Lists and invites**: `CommunityListCommunity`, `CommunityTombstone`, `InviteBundle`, `InviteListInvite`,
  `InviteListTombstone`.
- **Status**: `ConcordClientStatus`, `ConcordCommunityStatus`, `ConcordPrivateChannelStatus`, `ConcordSyncPhase`.

- Type-only imports from the root cost nothing at runtime: `import type { JoinMaterial } from "@applesauce/concord"`.
- A value import such as `import { PERM } from "@applesauce/concord"` loads the root module, which includes the client
  layer and its dependencies.

## No deep imports

Only the seven specifiers above are in `deno.json` `exports`. Paths like `@applesauce/concord/helpers/keys.ts` or
`@applesauce/concord/src/...` are not public and will not resolve from JSR. Every public symbol can be reached through a
barrel. The root also re-exports each layer as a namespace (`Helpers.foldControl`, `Models.ConcordControlModel`, ...).

## Import side effects

Five barrels change global applesauce state when they are imported: the root, `/client`, `/casts`, `/factories` and
`/operations` (which only performs the hidden-content registration below, not the `User` getters).

### Hidden-content encryption for kinds 13302 and 13303

The Community List (kind 13302) and Invite List (kind 13303) are replaceable events that a user encrypts to themselves.
Importing any of these barrels registers both kinds with applesauce-core's
`setHiddenContentEncryptionMethod(kind, "nip44")`:

- `@applesauce/concord` (root)
- `@applesauce/concord/client`
- `@applesauce/concord/casts`
- `@applesauce/concord/factories`
- `@applesauce/concord/operations`

applesauce's hidden-content helpers (`unlockHiddenContent` and the functions built on it) need this registration.
`/helpers` and `/models` do **not** register it. If you call `unlockCommunityList` or `unlockInviteList` from `/helpers`
without one of the barrels above, import `/casts` or `/factories` too, or register the kinds yourself:

```ts
import { setHiddenContentEncryptionMethod } from "applesauce-core/helpers";
import { COMMUNITY_LIST_KIND, INVITE_LIST_KIND } from "@applesauce/concord/helpers";

setHiddenContentEncryptionMethod(COMMUNITY_LIST_KIND, "nip44");
setHiddenContentEncryptionMethod(INVITE_LIST_KIND, "nip44");
```

### `User` getters from `/casts`

Importing `@applesauce/concord/casts` (or the root or `/client`, which import it) also imports `applesauce-common/casts`
and defines two getters on applesauce-core's `User.prototype`:

- `concordCommunityList$`: emits `ConcordCommunityList | undefined`, the user's legacy kind 13302 event, loaded from
  outboxes (import only; read current memberships from `client.memberships$`).
- `concordInviteList$`: emits `ConcordInviteList | undefined`, the user's kind 13303 event, loaded from outboxes.

The getters are registered only if they are not already defined, so the import is idempotent.

JSR does not allow ambient module augmentation in published packages, so these getters do not appear on the `User` type
automatically. Cast to the exported interfaces:

```ts
import "@applesauce/concord/casts";
import { castUser } from "applesauce-core/casts";
import type { EventStore } from "applesauce-core";
import type { ConcordCommunityListUser, ConcordInviteListUser } from "@applesauce/concord/casts";

declare const pubkey: string;
declare const eventStore: EventStore;

const user = castUser(pubkey, eventStore);
const communityList$ = (user as ConcordCommunityListUser).concordCommunityList$;
const inviteList$ = (user as ConcordInviteListUser).concordInviteList$;
```

Or declare the augmentation once in your own app code (allowed outside JSR-published packages):

```ts
import "@applesauce/concord/casts";
import type { ChainableObservable } from "applesauce-core/observable";
import type { ConcordCommunityList, ConcordInviteList } from "@applesauce/concord/casts";

declare module "applesauce-core/casts" {
  interface User {
    readonly concordCommunityList$: ChainableObservable<ConcordCommunityList | undefined>;
    readonly concordInviteList$: ChainableObservable<ConcordInviteList | undefined>;
  }
}
```

See [casts](./casts) for the cast APIs and [the client guide](../guide/client) for the engine that consumes them.
