# Getting started

Install `@applesauce/concord`, wire it to an applesauce signer, relay pool and event store, and send your first
end-to-end-encrypted community message. This page gets a working client running; [Concepts](./concepts) explains what is
happening underneath.

## Install

The package is published on [JSR](https://jsr.io/@applesauce/concord) as TypeScript source.

```sh
# Deno
deno add jsr:@applesauce/concord

# npm / pnpm / yarn (via the JSR CLI)
npx jsr add @applesauce/concord
```

### Applesauce dependencies

Concord is built on the applesauce v7 packages. JSR installs them for you as dependencies, but your app constructs the
objects it hands to the client, so add the ones you use directly:

- `applesauce-core`: `EventStore` (the shared wrap-level store).
- `applesauce-relay`: `RelayPool` (every subscription and publish).
- `applesauce-signers`: a signer, such as `PrivateKeySigner`, `ExtensionSigner`, `NostrConnectSigner`, ...
- `rxjs`: subscribing to and composing the client's observables.

`applesauce-common` and `applesauce-loaders` are used internally and don't need to be imported by most apps.

> **Match versions.** Install the same applesauce versions that `@applesauce/concord` depends on (see its `deno.json`
> import map). Two copies of `applesauce-core` give you two incompatible `EventStore` classes, which fail type checks or
> break at runtime.

If you only need the protocol layer (key derivation, folds, codecs), import `@applesauce/concord/helpers`,
`/operations`, `/factories`, `/casts` or `/models`. Those don't pull in `applesauce-relay`, `applesauce-signers` or
`applesauce-loaders`. Only the root and `/client` entrypoints do. See [Entrypoints](../reference/entrypoints).

## A minimal client

One `ConcordClient` per signed-in user owns the user's community memberships and runs one sync engine per community.

```ts
import { EventStore } from "applesauce-core";
import { RelayPool } from "applesauce-relay";
import { PrivateKeySigner } from "applesauce-signers";
import { ConcordClient, Storage } from "@applesauce/concord";

const signer = new PrivateKeySigner(); // any applesauce ISigner (NIP-07, NIP-46, ...)

const client = new ConcordClient({
  signer,
  pool: new RelayPool(),
  eventStore: new EventStore(),
  storage: Storage.memoryStorage(), // use durable storage in a real app
  relays: ["wss://relay.example.com"],
  autoUnlock: true, // decrypt the user's Community/Invite Lists without an extra step
});

await client.start();
```

`start()` reads the local membership mirror, fetches the user's Community List (kind 13302) from relays, and starts a
sync engine for every community the user belongs to. Nothing touches the network before `start()`.

The signer needs NIP-44 support. The client uses it to encrypt the Community List and to follow key rotations.

## Create a community

```ts
const community = await client.createNewCommunity(
  "My community",
  "A place to talk",
  ["wss://relay.example.com"], // the community's own relays; [] falls back to the client's relays
);
```

This mints independent community read and staff control signing roots and publishes its genesis (metadata plus one
public `#general` channel). It also publishes your Join and saves the updated Community List. The returned value is a
`ConcordCommunity`, the per-community engine.

## Or join one

```ts
const community = await client.joinByLink("https://example.com/invite/naddr1...#...");
```

`joinByLink` fetches the invite bundle and verifies the owner. It refuses expired or revoked links, then joins: it
publishes your Join and saves your Community List. To accept a Direct Invite instead, use `client.joinByBundle(bundle)`.
See [Invites](./invites).

Ordinary invites carry the split `control_pk` read address and exclude `control_root`. Members can start, sync, read
control state and send channel messages without a control signer. An administrative control write still needs both
current authority and held signing capability; otherwise it refuses before signing with
`control signing capability unavailable`. A validated staff Grant delivery can enable those writes after durable
persistence. See [control capabilities](./client#control-capabilities), [promotion](./admin#grants) and
[private device storage](./storage).

Legacy control epochs remain readable. Fresh base Refounding, including a legacy upgrade, mints independent split roots
and requires held current signing capability and current authority. Preparation aborts if those captured facts change
during signer or storage awaits; independent channel rotation remains supported.

## Send and read messages

Channels come from the community's folded control plane. Each channel's messages live in its own rumor store, which you
query with the normal applesauce store API.

```ts
import { filter, firstValueFrom } from "rxjs";

// Wait for the folded channel list, then pick #general
const channels = await firstValueFrom(community.channels$.pipe(filter((list) => list.length > 0)));
const general = channels[0];

// Read: kind 9 chat messages (decrypted rumors), newest first
const sub = community
  .channelStore(general.channel_id)
  .timeline([{ kinds: [9] }])
  .subscribe((messages) => {
    for (const message of messages) console.log(message.pubkey.slice(0, 8), message.content);
  });

// Write: sealed, wrapped and published to the channel's stream
await community.sendMessage(general.channel_id, "hello, world");
```

Your own messages appear in the timeline straight away, because the engine echoes every publish into the local store
before relays acknowledge it. Replies, reactions, edits, threads and private channels are covered in
[Messaging](./messaging).

## Watch status

```ts
client.status$.subscribe((s) => console.log(`${s.live}/${s.communities} live, connected=${s.connected}`));
community.status$.subscribe((s) => console.log(s.phase, "epoch", s.epoch, s.error ?? ""));
```

A community moves `idle → syncing → live` (or ends in `removed`, `error` or `dissolved`). See
[The client](./client#status-and-lifecycle).

## Shut down

```ts
sub.unsubscribe();

client.stop(); // pause: tears down every community engine; start() brings them back
client.dispose(); // final: also releases extraRelays subscriptions; the client cannot restart
```

Call `stop()` when the app goes to the background or the user switches accounts. Call `dispose()` when you are done with
the client instance.

## Next steps

- [Concepts](./concepts): community keys, planes, epochs, the gift-wrap envelope, editions and authority.
- [The client](./client): every `ConcordClient` option, observable and lifecycle detail.
- [Messaging](./messaging): channels, replies, reactions, threads, edits and private channels.
- [Invites](./invites): invite links, Direct Invites and the Invite List.
- [Administration](./admin): roles, grants, bans, kicks, rotation, refounding and dissolution.
- [Storage](./storage): durable storage, persistent rumor caches and media upload.
