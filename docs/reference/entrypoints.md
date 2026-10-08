# Entrypoints

`@applesauce/concord` publishes seven import specifiers. Each one is a barrel for a single layer. There are no other
public paths.

## The seven specifiers

| Specifier                        | Contains                                                                                                                                                                                          | Runtime dependencies beyond `applesauce-core`/`applesauce-common`/`rxjs`/noble |
| -------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------ |
| `@applesauce/concord`            | Layer namespaces (`Helpers`, `Operations`, `Factories`, `Casts`, `Models`), protocol types and constants (`PERM`, `VSK`, `ADMIN_PERMS`, `JoinMaterial`, ...), everything from `/client`, `logger` | `applesauce-signers`, `applesauce-loaders`                                     |
| `@applesauce/concord/client`     | `ConcordClient`, `ConcordCommunity`, `ConcordPrivateChannel`, admin and invite engines, `InviteWatcher`, `StreamSigners`, the `Storage` namespace, sync primitives                                | `applesauce-signers`, `applesauce-loaders`                                     |
| `@applesauce/concord/models`     | RxJS `Model`s that fold plane `RumorStore`s into community state ([models](./models))                                                                                                             | none                                                                           |
| `@applesauce/concord/casts`      | `EventCast` classes for the Community List, Invite List, invite bundle and Direct Invite ([casts](./casts))                                                                                       | none                                                                           |
| `@applesauce/concord/factories`  | `EventFactory` subclasses per plane and document ([operations and factories](./operations-factories))                                                                                             | none                                                                           |
| `@applesauce/concord/operations` | Composable `EventOperation`s, including the seal/wrap envelope ([operations and factories](./operations-factories))                                                                               | none                                                                           |
| `@applesauce/concord/helpers`    | Pure protocol code: key derivation, crypto, folds, permissions, invite codecs ([helpers](./helpers))                                                                                              | none                                                                           |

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

| Getter                  | Emits                                                                                  |
| ----------------------- | -------------------------------------------------------------------------------------- |
| `concordCommunityList$` | `ConcordCommunityList \| undefined`: the user's kind 13302 event, loaded from outboxes |
| `concordInviteList$`    | `ConcordInviteList \| undefined`: the user's kind 13303 event, loaded from outboxes    |

The getters are registered only if they are not already defined, so the import is idempotent.

JSR does not allow ambient module augmentation in published packages, so these getters do not appear on the `User` type
automatically. Cast to the exported interfaces:

```ts
import { castUser } from "applesauce-core/casts";
import type { ConcordCommunityListUser, ConcordInviteListUser } from "@applesauce/concord/casts";

const user = castUser(pubkey, eventStore);
const communityList$ = (user as ConcordCommunityListUser).concordCommunityList$;
const inviteList$ = (user as ConcordInviteListUser).concordInviteList$;
```

Or declare the augmentation once in your own app code (allowed outside JSR-published packages):

```ts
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
