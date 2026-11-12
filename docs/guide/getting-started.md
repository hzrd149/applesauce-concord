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
`/operations`, `/factories` or `/casts`. Those don't pull in `applesauce-relay`, `applesauce-signers` or
`applesauce-loaders`. Only the root and `/client` entrypoints do. See [Entrypoints](../reference/entrypoints).

## A minimal client

One `ConcordClient` per signed-in user owns the user's community memberships and runs one sync engine per community.
Each engine is a `ConcordCommunity`: the handle you read state from and act through. You rarely construct one yourself;
the client hands them out.

```ts
import { PrivateKeySigner } from "applesauce-signers";
import { ConcordClient, Storage } from "@applesauce/concord";

const signer = new PrivateKeySigner(); // any applesauce ISigner (NIP-07, NIP-46, ...)

const client = new ConcordClient({
  signer,
  storage: Storage.memoryStorage(), // use durable storage in a real app
  relays: ["wss://relay.example.com"],
  autoUnlock: true, // decrypt the user's Community/Invite Lists without an extra step
});

await client.start();
```

`start()` reads the local membership mirror, restores any stored Community List fragments, fetches the user's Community
List (kind 33302 fragments, plus a legacy kind 13302 list to import) from relays, and starts a sync engine for every
community the user belongs to. Nothing touches the network before `start()`.

`pool`, `eventStore` and `storage` are optional: `new ConcordClient({ signer })` is enough. The client creates its own
`RelayPool` and `EventStore` when omitted, and wires a newly created store to the selected pool with
`createEventLoaderForStore` so missing events load on demand. The loader uses `relays` (or the stock defaults) and
`extraRelays`. App-supplied stores retain their existing loader configuration. `dispose()` stops the created loader and
closes a client-owned pool; shared pools remain app-owned.

Storage defaults to `localStorage` when the runtime has it, otherwise memory. `relays` are also the fallback relays for
communities that define none.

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

`joinByLink` fetches the invite bundle, verifies the owner and authenticates the delivered root against the community's
genesis edition. It refuses expired or revoked links, then joins: it publishes your Join and saves your Community List.
To accept a Direct Invite instead, use `client.joinByBundle(bundle)`. See [Invites](./invites).

Ordinary invites give members read access to the control plane but not its staff signing key, so members can sync, read
community state and chat, while administrative writes refuse with `control signing capability unavailable` until a staff
Grant delivers that key. See [control capabilities](./client#control-capabilities), [promotion](./admin#grants) and
[private device storage](./storage).

## Find your communities

After `start()`, every membership restored from storage or the Community List already has a running engine.
`client.communities$` emits each community's folded state; look up the handle with `client.getCommunity(communityId)`.

```ts
client.communities$.subscribe((states) => {
  for (const state of states) {
    const community = client.getCommunity(state.material.community_id);
    console.log(state.metadata?.name, community?.communityId);
  }
});
```

## Send and read messages

Channels come from the community's folded control plane. Each channel's decrypted messages live in its own rumor store;
`channelTimeline` reads it with currently banned authors filtered out, which is what you want for rendering.

```ts
import { filter, firstValueFrom } from "rxjs";

// Wait for the folded channel list, then pick #general
const channels = await firstValueFrom(community.channels$.pipe(filter((list) => list.length > 0)));
const general = channels[0];

// Read: kind 9 chat messages (decrypted rumors), newest first
const sub = community
  .channelTimeline(general.channel_id, [{ kinds: [9] }])
  .subscribe((messages) => {
    for (const message of messages) console.log(message.pubkey.slice(0, 8), message.content);
  });

// Write: sealed, wrapped and published to the channel's stream
await community.sendMessage(general.channel_id, "hello, world");
```

Your own messages appear in the timeline straight away, because the engine echoes every publish into the local store
before relays acknowledge it. `community.channelStore(id)` is the raw store (banned authors included) for diagnostics.
Replies, reactions, edits, threads, ordering and private channels are covered in [Messaging](./messaging).

## Administer

Authority-gated actions (metadata, channels, roles, bans, invites, rotation) live on `community.admin`. Check permission
reactively with `community.can$(PERM.X)` before showing a control.

```ts
import { PERM } from "@applesauce/concord";

community.can$(PERM.MANAGE_CHANNELS).subscribe((allowed) => toggleNewChannelButton(allowed));
const channelId = await community.admin.createChannel("announcements");
```

See [Administration](./admin) and [Invites](./invites).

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
- [Entrypoints](../reference/entrypoints): what each import path exports, for work below the client.
