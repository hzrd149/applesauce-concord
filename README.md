# @applesauce/concord

A [Concord protocol](https://github.com/concord-protocol/concord) (CORD-01…06) implementation for
[applesauce](https://hzrd149.github.io/applesauce/) — protocol helpers, rumor operations, factories, casts, RxJS models
and a reactive `ConcordClient` for building Discord-style end-to-end-encrypted communities over Nostr.

Every community document — control editions, guestbook joins and leaves, chat, invites — travels inside a gift-wrap
envelope keyed from the community root, so a relay only ever stores opaque wraps and never a community's contents.

## Install

```sh
deno add jsr:@applesauce/concord
```

## Entrypoints

JSR export maps carry no wildcards, so these seven barrels are the package's entire public surface. There are no
`@applesauce/concord/helpers/*`-style deep subpaths — import from a barrel instead.

The whole package builds on `applesauce-core` and `applesauce-common`. The last column lists what a barrel needs
_beyond_ those two.

| Import specifier                 | Contains                                                                                                                                                    | Extra dependencies                                             |
| -------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------- |
| `@applesauce/concord`            | Each layer below as a namespace (`Helpers`, `Operations`, `Factories`, `Casts`, `Models`), plus the protocol types, the client engine and the shared logger | Same as `./client` — the root re-exports the client layer      |
| `@applesauce/concord/helpers`    | The pure protocol core: key derivation, permission math, the control and guestbook folds, the community-list CRDT, the rekey codec and invite bundles       | `applesauce-signers`, types only                               |
| `@applesauce/concord/operations` | Composable `EventOperation`s that fill a rumor draft's content and tags, including the seal/wrap envelope itself                                            | none                                                           |
| `@applesauce/concord/factories`  | An `EventFactory` subclass per plane and per document, chaining those operations onto blank rumor templates                                                 | none                                                           |
| `@applesauce/concord/casts`      | `EventCast` accessors over the community documents that live outside the envelope                                                                           | none                                                           |
| `@applesauce/concord/models`     | RxJS models that fold plane rumor stores into derived community state                                                                                       | none                                                           |
| `@applesauce/concord/client`     | The reactive engine: multi-community management, epoch-atomic sync, per-plane NIP-42 auth, the admin surface and the invite subsystem                       | `applesauce-relay`, `applesauce-signers`, `applesauce-loaders` |

Importing the root entrypoint registers hidden-content encryption for kinds 13302 and 13303 at import time, so the
Community List and Invite List casts can unlock their self-encrypted payloads with no further setup.

## Imports

```ts
import { ConcordClient, Helpers, PERM } from "@applesauce/concord";
import { buildInviteBundle, deriveConcordKeys, foldControl } from "@applesauce/concord/helpers";
import { includeEdition, mintInvite, sealRumor } from "@applesauce/concord/operations";
import { EditionFactory, InviteBundleFactory, InviteListFactory } from "@applesauce/concord/factories";
import { ConcordCommunityList, ConcordInviteBundle } from "@applesauce/concord/casts";
import { ConcordCommunityStateModel, ConcordControlModel } from "@applesauce/concord/models";
import { ConcordCommunity, StreamSigners } from "@applesauce/concord/client";
```

## The `./client` dependency footprint

`applesauce-relay`, `applesauce-signers` and `applesauce-loaders` are ordinary entries in this package's Deno import
map, with no optional-dependency distinction from any other dependency. A Deno import map is a resolution table, not an
install manifest — nothing under a specifier is fetched or executed until a module actually imports it.

The pure layers never reach the network stack: `@applesauce/concord/operations`, `/factories`, `/casts` and `/models`
contain no reference to any of the three packages at all.

Only the client layer does, and its value-level surface is exactly two imports:

- `PrivateKeySigner` from `applesauce-signers`, in `src/client/auth.ts`
- `createSyncLoader` from `applesauce-loaders/loaders`, in `src/client/sync.ts`

Everything this package takes from `applesauce-relay` is an `import type`, so it loads nothing from that package at
runtime — but the engine is handed a `RelayPool` to work with, so a consumer using the client depends on it in practice.

**The root barrel carries the same footprint as `./client`.** `@applesauce/concord` re-exports the client layer, so
importing the root pulls the client module graph with it. Import a pure barrel directly if you want the protocol layer
without the engine.

**Type-only imports carry a separate, narrower cost.** `src/helpers/keys.ts` imports `ISigner` from `applesauce-signers`
as an `import type`. That is erased at runtime — it costs a `./helpers`-only consumer nothing when running — but the
package still needs to be resolvable whenever a consumer type-checks against `./helpers`, or when this package's own JSR
publish typecheck runs. A consumer who only type-checks the pure helper layers therefore still needs
`applesauce-signers` present as a resolvable dependency; a consumer who only runs those layers, without type-checking,
does not.

## Typing the `User` getters

Importing `@applesauce/concord/casts` registers `concordCommunityList$` and `concordInviteList$` getters on applesauce's
`User` prototype at import time. JSR rejects ambient module augmentations in published source, so the package no longer
augments the `User` type itself. Cast to the exported interface instead:

```ts
import type { ConcordCommunityListUser } from "@applesauce/concord/casts";

const list$ = (user as ConcordCommunityListUser).concordCommunityList$;
```

`ConcordInviteListUser` types `concordInviteList$` the same way. Alternatively, declare the augmentation in your own
code — consumer code is not published, so `declare module` is available there:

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

The getters are registered at runtime either way; only the typing differs.

## Running the examples

This repository ships a Vite app with six live examples that run against the library source in `src/`.

The examples currently need a sibling checkout of the [applesauce](https://github.com/hzrd149/applesauce) monorepo at
`../applesauce`, because this repository's `deno.json` links the applesauce packages from there rather than resolving
them from a registry.

```sh
deno install
deno task dev
```

Then open the local URL the dev server prints. Vite falls back to the next free port when its default is already in use,
and takes `--port` to select one explicitly.

| Route              | What it shows                                                                 |
| ------------------ | ----------------------------------------------------------------------------- |
| `community-list`   | Unlock and manage your reactive Concord community list.                       |
| `direct-invites`   | Watch for and accept Concord direct invites.                                  |
| `invite-manager`   | Create and revoke permission-gated Concord invite links.                      |
| `admin-management` | Manage Concord community metadata, members, roles, channels, and refoundings. |
| `rumor-stores`     | Decrypt Concord history into live per-plane rumor timelines.                  |
| `crypto-history`   | Trace a Concord community's encrypted history from an invite.                 |

Edits under `src/` hot-reload in the browser.

## Development

```sh
deno task check
deno task lint
deno task fmt
deno task test
```

`deno task check` type-checks `src/`; `deno task --cwd examples check` type-checks the examples app against the real
barrels.

## License

MIT — see [LICENSE](./LICENSE).
