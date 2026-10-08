# @applesauce/concord

A [Concord protocol](https://github.com/concord-protocol/concord) (CORD-01…06) implementation for
[applesauce](https://hzrd149.github.io/applesauce/). Use it to build Discord-style, end-to-end-encrypted communities
over Nostr. Every community document travels inside a gift wrap keyed from the community root, so relays only ever store
opaque wraps.

## Install

```sh
deno add jsr:@applesauce/concord
# or, with npm / pnpm / yarn
npx jsr add @applesauce/concord
```

## Quick start

```ts
import { EventStore } from "applesauce-core";
import { RelayPool } from "applesauce-relay";
import { ConcordClient, Storage } from "@applesauce/concord";

const client = new ConcordClient({
  signer, // any applesauce ISigner
  pool: new RelayPool(),
  eventStore: new EventStore(),
  storage: Storage.memoryStorage(),
  relays: ["wss://relay.example.com"],
  autoUnlock: true, // decrypt the user's community and invite lists as they arrive
});

await client.start();

// Join a community from an invite link, then chat in its first channel
const community = await client.joinByLink(inviteUrl);
community.channels$.subscribe((channels) => console.log(channels.map((c) => c.name)));

const channelId = "…"; // a channel_id from channels$
community.channelStore(channelId).timeline([{ kinds: [9] }]).subscribe((messages) => render(messages));
await community.sendMessage(channelId, "hello");

// Or create your own
const mine = await client.createNewCommunity("My community", "A place to talk", ["wss://relay.example.com"]);
```

Call `client.stop()` to pause syncing and `client.dispose()` to release all subscriptions.

## Entrypoints

| Import                           | Contents                                                                                             |
| -------------------------------- | ---------------------------------------------------------------------------------------------------- |
| `@applesauce/concord`            | `ConcordClient`, protocol types, and every layer below as a namespace (`Helpers`, `Operations`, ...) |
| `@applesauce/concord/client`     | The reactive engine: multi-community sync, admin actions, invites                                    |
| `@applesauce/concord/models`     | RxJS models that fold plane rumor stores into community state                                        |
| `@applesauce/concord/casts`      | `EventCast` accessors for the Community List, Invite List and invite bundles                         |
| `@applesauce/concord/factories`  | Event factories for each plane and document type                                                     |
| `@applesauce/concord/operations` | Composable `EventOperation`s, including the seal/wrap envelope                                       |
| `@applesauce/concord/helpers`    | Pure protocol code: key derivation, permissions, folds, invite bundles                               |

There are no deep imports; use these barrels. The root and `/client` entrypoints pull in `applesauce-relay`,
`applesauce-signers` and `applesauce-loaders`. If you only need the protocol layer, import the other barrels directly.

## Typing the `User` getters

Importing `@applesauce/concord/casts` adds `concordCommunityList$` and `concordInviteList$` getters to applesauce's
`User`. JSR does not allow published type augmentation, so cast to the exported interfaces:

```ts
import type { ConcordCommunityListUser } from "@applesauce/concord/casts";

const list$ = (user as ConcordCommunityListUser).concordCommunityList$;
```

`ConcordInviteListUser` works the same way for `concordInviteList$`. You can also declare the augmentation in your own
code:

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

## Documentation

Guides and API reference live in [`docs/`](./docs), a VitePress site. Run it locally with `deno task docs:dev`. The
build also emits `llms.txt` and `llms-full.txt` for AI agents.

## Examples

The [`examples/`](./examples) app covers community lists, direct invites, invite links, admin management, rumor stores
and encrypted history. To run it:

```sh
deno install
deno task dev
```

## License

MIT, see [LICENSE](./LICENSE).
