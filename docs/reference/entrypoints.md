# Entrypoints

`@applesauce/concord` publishes seven import specifiers. Each one is a barrel for a single layer. There are no other
public paths.

These imports expose the six reviewed remediation behaviors and the supported consumer layers. They do not imply full
coverage of the current upstream CORD specifications, Community List fragmentation, or every reserved kind.

## The seven specifiers

Each specifier below lists its extra runtime dependencies, beyond `applesauce-core`, `applesauce-common`, `rxjs` and the
noble libraries.

### `@applesauce/concord`

Layer namespaces (`Helpers`, `Operations`, `Factories`, `Casts`, `Models`), protocol types and constants (`PERM`, `VSK`,
`ADMIN_PERMS`, `JoinMaterial`, ...), everything from `/client`, and `logger`.

Extra runtime dependencies: `applesauce-signers`, `applesauce-loaders`.

### `@applesauce/concord/client`

`ConcordClient`, `ConcordCommunity`, `ConcordPrivateChannel`, admin and invite engines, `InviteWatcher`,
`StreamSigners`, the `Storage` namespace, sync primitives and verified receive boundaries (`decodeReceivedWrap`,
`verifyReceiveEnvelope`). `buildChain` reconstructs epoch-local material for legacy and split history; `syncAuthors`
guards retention through NIP-77 and paged REQ. Manual `SyncContext` callers can provide `onCancel(cancel)`, returning
listener cleanup, to close pending transports immediately; contexts using only `alive` retain cooperative polling.
Community engines register immediate cancellation automatically. See
[manual consumers](../guide/client#relay-authentication).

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

The protocol types (`JoinMaterial`, `CommunityState`, `InviteBundle`, `Role`, `ChannelMetadata`, `DecodedEvent`, ...)
and the constants `PERM`, `VSK`, `ADMIN_PERMS` are exported **only from the root** `@applesauce/concord`. They are not
re-exported from `/helpers`.

- Type-only imports from the root cost nothing at runtime: `import type { JoinMaterial } from "@applesauce/concord"`.
- A value import such as `import { PERM } from "@applesauce/concord"` loads the root module, which includes the client
  layer and its dependencies.

## No deep imports

Only the seven specifiers above are in `deno.json` `exports`. Paths like `@applesauce/concord/helpers/keys.ts` or
`@applesauce/concord/src/...` are not public and will not resolve from JSR. Every public symbol can be reached through a
barrel. The root also re-exports each layer as a namespace (`Helpers.foldControl`, `Models.ConcordControlModel`, ...).

## Import side effects

Three barrels change global applesauce state when they are imported.

### Hidden-content encryption for kinds 13302 and 13303

The Community List (kind 13302) and Invite List (kind 13303) are replaceable events that a user encrypts to themselves.
Importing any of these barrels registers both kinds with applesauce-core's
`setHiddenContentEncryptionMethod(kind, "nip44")`:

- `@applesauce/concord` (root)
- `@applesauce/concord/casts`
- `@applesauce/concord/factories`

applesauce's hidden-content helpers (`unlockHiddenContent` and the functions built on it) need this registration.
`/helpers` does **not** register it. If you call `unlockCommunityList` or `unlockInviteList` from `/helpers` without one
of the barrels above, import `/casts` or `/factories` too, or register the kinds yourself:

```ts
import { setHiddenContentEncryptionMethod } from "applesauce-core/helpers";
import { COMMUNITY_LIST_KIND, INVITE_LIST_KIND } from "@applesauce/concord/helpers";

setHiddenContentEncryptionMethod(COMMUNITY_LIST_KIND, "nip44");
setHiddenContentEncryptionMethod(INVITE_LIST_KIND, "nip44");
```

### `User` getters from `/casts`

Importing `@applesauce/concord/casts` (or the root, which imports it) also imports `applesauce-common/casts` and defines
two getters on applesauce-core's `User.prototype`:

- `concordCommunityList$`: emits `ConcordCommunityList | undefined`, the user's kind 13302 event, loaded from outboxes.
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
