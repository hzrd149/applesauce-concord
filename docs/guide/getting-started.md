# Getting started

Install `@applesauce/concord`, start a client with an applesauce signer, and send your first end-to-end-encrypted
community message. To try Concord from a terminal instead, see the [CLI guide](./cli).

## Install

The package is published on [JSR](https://jsr.io/@applesauce/concord) as TypeScript source.

```sh
# Deno: library and dependencies used in the examples below
deno add jsr:@applesauce/concord npm:applesauce-signers@^7.3.0 npm:rxjs@^7.8.2

# npm
npx jsr add @applesauce/concord
npm install applesauce-signers@^7.3.0 rxjs@^7.8.2
```

Concord is built on the applesauce v7 packages. Add the ones your app constructs directly:

- `applesauce-signers`: a signer, such as `PrivateKeySigner`, `ExtensionSigner` or `NostrConnectSigner`.
- `applesauce-relay` and `applesauce-core`: only if you want to share your own `RelayPool` or `EventStore`.
- `rxjs`: for subscribing to and composing the client's observables.

> **Match versions.** Install the same applesauce versions that `@applesauce/concord` depends on. Two copies of
> `applesauce-core` give you two incompatible `EventStore` classes.

If you only need the protocol layer, import `/helpers`, `/operations`, `/factories` or `/casts`; those do not pull in
the relay stack. See [Entrypoints](../reference/entrypoints).

Apps can optionally configure a shared [crypto backend](./crypto) alongside their group-key cache.

## Start a client

One `ConcordClient` per signed-in user owns the user's memberships and runs one `ConcordCommunity` per community. You
read state from and act through the community handles the client gives you.

```ts
import { PrivateKeySigner } from "applesauce-signers";
import { ConcordClient, KeyValue } from "@applesauce/concord";

const client = new ConcordClient({
  signer: new PrivateKeySigner(), // fresh demo identity; use the signed-in user's signer in an app
  storage: KeyValue.memoryStorage(), // use durable storage in a real app
  autoUnlock: true, // decrypt the user's Community and Invite Lists without an extra step
});

await client.start();
```

- `new ConcordClient({ signer })` is enough: the client creates its own relay pool and event store when you omit them.
- Storage defaults to `localStorage` when available, otherwise memory. That default keeps community keys in plaintext,
  so real apps should pass an encrypted or otherwise protected store. See [Storage](./storage#what-is-sensitive).
- Nothing touches the network before `start()`, which restores saved memberships and starts syncing them.

## Create a community

```ts
const community = await client.createNewCommunity(
  "My community",
  "A place to talk",
  [], // use the client's default relays
);
```

This creates a community with a `general` channel readable by every member and joins you to it.

## Or join one

```ts
const community = await client.joinByLink("https://example.com/invite/naddr1...#...");
```

`joinByLink` checks the invite and refuses expired or revoked links. To accept a Direct Invite, use
`client.joinByBundle(bundle)`. See [Invites](./invites).

## Send and read messages

In the community you just created, the first channel is `general`. In an existing community, let the user choose a
channel. Each channel exposes its messages and reports when it can accept a send.

```ts
import { filter, firstValueFrom, timeout } from "rxjs";

const channels = await firstValueFrom(community.channels$.pipe(filter((list) => list.length > 0), timeout(30_000)));
const general = channels[0];

// Read: newest first, with edits applied and banned authors hidden
const sub = general.messages$.subscribe((messages) => {
  for (const message of messages) console.log(message.rumor.pubkey.slice(0, 8), message.content);
});

// Write: sealed, wrapped and published to the channel
await firstValueFrom(general.writeReadiness$().pipe(filter((state) => state.ready), timeout(30_000)));
await general.sendMessage({ text: "hello, world" });
```

Your own messages appear straight away, before relays acknowledge them. Replies, reactions, edits and private channels
are covered in [Messaging](./messaging).

## Shut down

```ts
sub.unsubscribe();

client.dispose();
```

Call `stop()` when the app goes to the background or the user switches accounts, and `dispose()` when you are done with
the client. The client also supports `using` declarations.

## Next steps

- [Concepts](./concepts): keys, planes, epochs, editions and authority.
- [The client](./client): options, observables and lifecycle.
- [Messaging](./messaging): channels, replies, reactions, edits and private channels.
- [Pins](./pins): pinning messages in a channel.
- [Invites](./invites): invite links, Direct Invites and the Invite List.
- [Administration](./admin): roles, bans, key rotation, Refounding and dissolution.
- [Storage](./storage): durable storage and media upload.
- [Entrypoints](../reference/entrypoints): what each import path exports.
