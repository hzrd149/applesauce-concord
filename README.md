# @applesauce/concord

A [Concord protocol](https://github.com/concord-protocol/concord) (CORD-01 to CORD-08; CORD-07 key and transport
primitives only) implementation for [applesauce](https://hzrd149.github.io/applesauce/). Use it to build Discord-style,
end-to-end-encrypted communities over Nostr. Every community document travels inside a gift wrap keyed from the
community root, so relays only ever store opaque wraps.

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
  signer, // any applesauce ISigner with NIP-44 support
  pool: new RelayPool(),
  eventStore: new EventStore(), // optional: defaults to a fresh store
  storage: Storage.memoryStorage(), // optional: defaults to localStorage when present, else memory
  relays: ["wss://relay.example.com"],
  autoUnlock: true, // decrypt the user's community and invite lists as they arrive
});

// Restores the user's memberships and starts one sync engine per community
await client.start();

// Join a community from an invite link, then chat in one of its channels
const community = await client.joinByLink(inviteUrl);
community.channels$.subscribe((channels) => console.log(channels.map((c) => c.name)));

const channelId = "…"; // a channel_id from channels$
community.channelTimeline(channelId, [{ kinds: [9] }]).subscribe((messages) => render(messages));
await community.sendMessage(channelId, "hello");

// Or create your own
const mine = await client.createNewCommunity("My community", "A place to talk", ["wss://relay.example.com"]);
```

`ConcordClient` manages the user's memberships; each joined community is a `ConcordCommunity` handle (from `joinByLink`,
`createNewCommunity` or `client.getCommunity(communityId)`) that exposes folded state as observables, decrypted rumor
stores per plane, and methods for sending and administration (`community.admin`). Call `client.stop()` to pause syncing
and `client.dispose()` to release all subscriptions.

## Entrypoints

- `@applesauce/concord`: everything from `/client`, the protocol types and constants (`PERM`, `VSK`, `ADMIN_PERMS`),
  `logger`, and every pure layer as a namespace (`Helpers`, `Operations`, `Factories`, `Casts`, `Models`)
- `@applesauce/concord/client`: the reactive engine: `ConcordClient`, `ConcordCommunity`, sync, admin actions, invites,
  `Storage`
- `@applesauce/concord/models`: RxJS models that fold plane rumor stores into community state
- `@applesauce/concord/casts`: `EventCast` accessors for the Community List, Invite List, invite bundles and Direct
  Invites
- `@applesauce/concord/factories`: event factories for each plane and document type
- `@applesauce/concord/operations`: composable `EventOperation`s, including the seal/wrap envelope
- `@applesauce/concord/helpers`: pure protocol code: key derivation, permissions, folds, invite bundles

There are no deep imports; use these barrels. Only the root and `/client` entrypoints load `applesauce-signers` and
`applesauce-loaders` at runtime (and the client needs an `applesauce-relay` `RelayPool`). If you only need the protocol
layer, import the other barrels directly.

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

## Releasing

1. Move the `Unreleased` changelog entries into a dated version section and update `version` in `deno.json`.
2. Commit the release changes.
3. Run `deno task release:check`.
4. Run `deno task publish` when authorized to publish.

Run `deno install` first on a fresh checkout. The release check runs type checking, lint, formatting, tests, the
VitePress build, and `deno publish --dry-run`. It stops on the first failure and does not publish. The dry run requires
a clean working tree and checks the seven public entrypoints, package contents, and JSR type requirements.

Keep public API JSDoc current when changing code. Standalone `deno doc --lint` is not a release gate because it reports
private-type errors through installed dependency declarations; we do not maintain a custom declaration resolver to work
around those errors.

## License

MIT, see [LICENSE](./LICENSE).
