# Getting started

Install `@applesauce/concord`, start a client with an applesauce signer, and send your first end-to-end-encrypted
community message. [Concepts](./concepts) explains what happens underneath.

## Install

The package is published on [JSR](https://jsr.io/@applesauce/concord) as TypeScript source.

```sh
# Deno
deno add jsr:@applesauce/concord

# npm / pnpm / yarn (via the JSR CLI)
npx jsr add @applesauce/concord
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
  signer: new PrivateKeySigner(), // any applesauce signer with NIP-44 support
  storage: KeyValue.memoryStorage(), // use durable storage in a real app
  relays: ["wss://relay.example.com"], // fallback relays for communities that define none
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
  ["wss://relay.example.com"], // the community's relays; [] falls back to the client's relays
);
```

This publishes the community with a public `#general` channel, joins you to it and saves your Community List.

## Or join one

```ts
const community = await client.joinByLink("https://example.com/invite/naddr1...#...");
```

`joinByLink` checks the invite and refuses expired or revoked links. To accept a Direct Invite, use
`client.joinByBundle(bundle)`. See [Invites](./invites).

## Find your communities

After `start()`, every saved membership already has a running engine. `client.communities$` emits each community's
state; look up the handle with `client.getCommunity(communityId)`.

```ts
client.communities$.subscribe((states) => {
  for (const state of states) {
    const community = client.getCommunity(state.material.community_id);
    console.log(state.metadata?.name, community?.communityId);
  }
});
```

## Send and read messages

`community.channels$` emits channel objects. Each one exposes its messages and send methods.

```ts
import { filter, firstValueFrom } from "rxjs";

const channels = await firstValueFrom(community.channels$.pipe(filter((list) => list.length > 0)));
const general = channels[0];

// Read: newest first, with edits applied and banned authors hidden
const sub = general.messages$.subscribe((messages) => {
  for (const message of messages) console.log(message.rumor.pubkey.slice(0, 8), message.content);
});

// Write: sealed, wrapped and published to the channel
await general.sendMessage({ text: "hello, world" });
```

Your own messages appear straight away, before relays acknowledge them. Replies, reactions, edits and private channels
are covered in [Messaging](./messaging).

## Administer

Admin actions live on `community.admin`. Check permission with `community.can$(PERM.X)` before showing a control.

```ts
import { PERM } from "@applesauce/concord";

community.can$(PERM.MANAGE_CHANNELS).subscribe((allowed) => toggleNewChannelButton(allowed));
const channelId = await community.admin.createChannel("announcements");
```

Ordinary invites let members read and chat but not change community state; staff gain that when promoted. See
[Administration](./admin).

## Watch status

```ts
client.status$.subscribe((s) => console.log(`${s.live}/${s.communities} live, connected=${s.connected}`));
community.status$.subscribe((s) => console.log(s.phase, "epoch", s.epoch, s.error ?? ""));
```

A community moves `idle → syncing → live`, or ends in `removed`, `error` or `dissolved`. See [The client](./client).

## Shut down

```ts
sub.unsubscribe();

client.stop(); // pause: stops every community; start() brings them back
client.dispose(); // final: releases everything; the client cannot restart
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
