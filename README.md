# @applesauce/concord

[![JSR](https://jsr.io/badges/@applesauce/concord)](https://jsr.io/@applesauce/concord)

End-to-end-encrypted, Discord-style communities on Nostr. This package implements the
[Concord protocol](https://github.com/concord-protocol/concord) on top of
[applesauce](https://hzrd149.github.io/applesauce/) and gives your app one reactive client that handles keys, sync,
encryption and permissions, so you only deal with communities, channels and messages.

Runs in browsers, Deno, Node.js and Bun.

## What you can build

- **Communities** that users create, join from invite links, and restore on any device with the same signer.
- **Chat and forum channels** with replies, reactions, edits, attachments, pins and disappearing messages.
- **Private channels** with their own keys, shared through invites or Direct Invites.
- **Roles and moderation**: permissions, ranks, kicks, bans and key rotation, enforced by every client.
- **Pluggable storage** for sync state, drafts and media uploads (memory, `localStorage`, IndexedDB, SQLite).

Relays only ever see opaque gift wraps, never who is talking or what was said.

## Install

```sh
deno add jsr:@applesauce/concord     # Deno
npx jsr add @applesauce/concord      # npm
pnpm add jsr:@applesauce/concord     # pnpm
bunx jsr add @applesauce/concord     # Bun
```

You also need an [applesauce signer](https://hzrd149.github.io/applesauce/) with NIP-44 support (`applesauce-signers`)
and `rxjs` to subscribe to state.

## Usage

Create one client per signed-in user, then read state from observables and act through community handles.

```ts
import { ExtensionSigner } from "applesauce-signers";
import { ConcordClient } from "@applesauce/concord";

const client = new ConcordClient({ signer: new ExtensionSigner(), relays: ["wss://relay.example.com"] });
await client.start(); // restores the user's communities and starts syncing

// Sidebar
client.communities$.subscribe((communities) => renderSidebar(communities));

// Create a community or join one from an invite link
const community = await client.joinByLink(inviteUrl);

// Channels and messages
community.channels$.subscribe((channels) => renderChannels(channels));
community.channelTimeline(channelId, [{ kinds: [9] }]).subscribe((messages) => renderMessages(messages));
await community.sendMessage(channelId, "Hello!");

// Admin and invites
await community.admin.createChannel("general");
const invite = await community.createInvite({ base: "https://myapp.example/invite" });

// Shutdown
client.dispose();
```

The [getting started guide](./docs/guide/getting-started.md) walks through a full app.

## CLI

Use `concord` to create or join communities, send messages and manage invites from a terminal or an agent. Install a
[Linux or macOS binary from GitHub Releases](./docs/guide/cli.md#install-and-run) or use Deno:

```sh
deno run -A jsr:@applesauce/concord-cli --help
deno install -g -A -n concord jsr:@applesauce/concord-cli

concord signer set-key --generate
concord community join "<invite-url>" --wait-live
concord message send "<community>" general "Hello!"
concord status --json
```

Keep `~/.deno/bin` on your `PATH`. The daemon starts automatically; use `--json` for agent-readable output. From a
checkout, run `deno task cli --help` or build a standalone binary with `deno task cli:compile`. See the
[CLI guide](./docs/guide/cli.md) for GitHub execution, signer options and all commands.

## Entrypoints

Most apps only need the root import, which includes the client. `/client` exposes the client alone, and `/casts`,
`/factories`, `/operations` and `/helpers` offer the protocol layers without the relay stack. See
[Entrypoints](./docs/reference/entrypoints.md).

## Documentation

- [Getting started](./docs/guide/getting-started.md) and [Concepts](./docs/guide/concepts.md)
- Guides: [client](./docs/guide/client.md), [messaging](./docs/guide/messaging.md), [pins](./docs/guide/pins.md),
  [invites](./docs/guide/invites.md), [administration](./docs/guide/admin.md), [storage](./docs/guide/storage.md),
  [audio and video](./docs/guide/audio-video.md)
- [Command line](./docs/guide/cli.md): run the latest CLI directly from GitHub with Deno, or build a standalone binary
- [API reference on JSR](https://jsr.io/@applesauce/concord/doc)

**AI agents:** read [`docs/agents.md`](./docs/agents.md) before writing code against this library. The docs site also
publishes `llms.txt` and `llms-full.txt`.

## Development

Run `deno install`, then `deno task check`, `deno task lint`, `deno fmt --check` and `deno task test`.

Tests run in four isolated workers, with operation and resource sanitizers enabled. Use `deno task test:unit` or
`deno task test:e2e` for one layer, and append a file path or `--filter "text"` to `deno task test` for focused runs.
Use `deno task test:serial` to diagnose timing issues without parallel workers. `deno task release:check` runs every
gate plus the docs build and a publish dry run.

## License

MIT, see [LICENSE](./LICENSE).
