# @applesauce/concord

Build Discord-style, end-to-end-encrypted communities on Nostr. This library implements the
[Concord protocol](https://github.com/concord-protocol/concord) (CORD-01 to CORD-08; CORD-07 key and transport
primitives only) on top of [applesauce](https://hzrd149.github.io/applesauce/), and gives you one reactive client that
handles keys, sync, encryption and authority so your app only deals with communities, channels and messages.

## How it works

- **Relays only see gift wraps.** Every community document (metadata, channels, roles, joins, messages) is a rumor that
  is sealed and gift-wrapped with a key derived from the community root. Relays store opaque kind 1059 events and never
  learn who is talking or what was said. A relay filter on an inner kind such as chat (9) matches nothing.
- **Planes split a community.** The control plane holds metadata, channels, roles and bans; the guestbook plane holds
  membership; each channel has its own plane. Private channels have their own keys.
- **State is folded, not trusted.** The client decrypts each plane into a local rumor store and folds it into state.
  Admin edits only count when the author holds the right permission and outranks the target, traced back to the owner.
- **Epochs handle removals.** Kicks, bans and rotations advance a plane to a new epoch with a new key. The client walks
  epochs in order and then subscribes live at the tip.
- **Your memberships follow you.** The user's Community List is stored encrypted on relays, so any device with the same
  signer restores the same communities.

[Concepts](./docs/guide/concepts.md) explains each of these in depth.

## Install

```sh
deno add jsr:@applesauce/concord
# or, with npm / pnpm / yarn
npx jsr add @applesauce/concord
```

Your app also constructs a few applesauce objects: an `EventStore` (`applesauce-core`), a `RelayPool`
(`applesauce-relay`) and a signer with NIP-44 support (`applesauce-signers`). Use the same applesauce versions this
package depends on.

## Build a simple chat app

The whole app is one `ConcordClient` per signed-in user. It hands out a `ConcordCommunity` handle for each community,
and you read state from observables and act through methods. The sketch below is pseudocode for the UI parts (`render`,
`showInvite`, ...); the Concord calls are real.

```ts
import { EventStore } from "applesauce-core";
import { RelayPool } from "applesauce-relay";
import { ExtensionSigner } from "applesauce-signers";
import { ConcordClient, KeyValue, PERM } from "@applesauce/concord";

// 1. One client per signed-in user
const client = new ConcordClient({
  signer: new ExtensionSigner(), // any NIP-44 capable applesauce signer
  pool: new RelayPool(),
  eventStore: new EventStore(),
  storage: KeyValue.memoryStorage(), // use durable storage in a real app
  relays: ["wss://relay.example.com"], // fallback relays
  autoUnlock: true, // decrypt the user's Community and Invite Lists as they arrive
});

// 2. Restore memberships and start syncing every community
await client.start();

// 3. Sidebar: the user's communities
client.communities$.subscribe((states) => {
  renderSidebar(states.map((s) => ({ id: s.material.community_id, name: s.metadata?.name })));
});

// 4. Create a community, or join one from an invite link
const community = inviteUrl
  ? await client.joinByLink(inviteUrl)
  : await client.createNewCommunity("My community", "A place to talk", ["wss://relay.example.com"]);
// later: client.getCommunity(communityId)

// 5. Channel list and messages
community.channels$.subscribe((channels) => renderChannelList(channels)); // channel_id, name, ...

function openChannel(channelId: string) {
  return community
    .channelTimeline(channelId, [{ kinds: [9] }]) // decrypted chat rumors, banned authors removed
    .subscribe((messages) => renderMessages(messages));
}

onSend((channelId, text) => community.sendMessage(channelId, text));

// 6. Admin controls, gated on computed permissions
community.can$(PERM.MANAGE_CHANNELS).subscribe((allowed) => showNewChannelButton(allowed));
onNewChannel((name) => community.admin.createChannel(name));

community.can$(PERM.CREATE_INVITE).subscribe((allowed) => showInviteButton(allowed));
onInvite(async () => {
  const invite = await community.createInvite({ base: "https://myapp.example/invite" });
  showInvite(invite.url);
});

// 7. Status and shutdown
client.status$.subscribe((s) => renderConnection(s.connected));
onBackground(() => client.stop()); // pause; start() resumes
onLogout(() => client.dispose()); // release everything
```

Beyond this sketch, the same handle covers replies, reactions, edits, forum posts, pins, private channels, roles, bans,
kicks, key rotation, Direct Invites and media uploads. See the guides below.

## Entrypoints

Import only from these six barrels; there are no deep imports.

- `@applesauce/concord`: everything from `/client`, protocol types and constants (`PERM`, `VSK`, `ADMIN_PERMS`), and
  each lower layer as a namespace (`Helpers`, `Operations`, `Factories`, `Casts`)
- `@applesauce/concord/client`: `ConcordClient`, `ConcordCommunity`, sync, administration, invites, and the `KeyValue`,
  `Databases`, `Drafts` and `Media` storage namespaces
- `@applesauce/concord/casts`: accessors for the Community List, Invite List, invite bundles and Direct Invites
- `@applesauce/concord/factories`: rumor factories for each plane and document type
- `@applesauce/concord/operations`: composable event operations, including the seal and wrap envelope
- `@applesauce/concord/helpers`: pure protocol code such as key derivation, permissions, folds and invite bundles

Most apps only need the root import. Only the root and `/client` load `applesauce-signers`, `applesauce-loaders` and
need a `RelayPool`; use the other barrels for protocol work without the client.

## For AI agents

Read [`docs/agents.md`](./docs/agents.md) before writing code against this library. It lists the rules that are easy to
get wrong, such as reading messages from `channelTimeline` instead of relay filters, getting community handles from the
client, and the unit of each `expiresAt` field. The docs build also emits `llms.txt` and `llms-full.txt`.

## Documentation

Guides and API reference live in [`docs/`](./docs), a VitePress site (`deno task docs:dev`):

- [Getting started](./docs/guide/getting-started.md)
- [Concepts](./docs/guide/concepts.md)
- [The client](./docs/guide/client.md)
- [Messaging](./docs/guide/messaging.md)
- [Pins](./docs/guide/pins.md)
- [Invites](./docs/guide/invites.md)
- [Administration](./docs/guide/admin.md)
- [Storage](./docs/guide/storage.md)
- [Audio and video](./docs/guide/audio-video.md)
- [Reference](./docs/reference/entrypoints.md) and the [full API on JSR](https://jsr.io/@applesauce/concord/doc)

## Development

Run `deno install` on a fresh checkout. `deno task check`, `deno task lint`, `deno fmt --check` and `deno task test` are
the library gates; `deno task release:check` runs them all plus the docs build and a publish dry run. To release, move
the `Unreleased` changelog entries into a dated version section, bump `version` in `deno.json`, commit, run
`deno task release:check`, then `deno task publish`.

## License

MIT, see [LICENSE](./LICENSE).
