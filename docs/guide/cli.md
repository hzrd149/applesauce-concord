# Command line

`@applesauce/concord-cli` is a `concord` command for working with live communities from a terminal or an agent: create
or join communities, read and send messages, mint invites and moderate. It drives the same `ConcordClient` an app would,
so it is also a quick way to test the library against real relays.

## Install and run

Use Deno 2.9 or newer on Linux or macOS. To run the latest repository version without cloning or installing it:

```sh
deno run -A --no-config --no-lock \
  --reload=https://raw.githubusercontent.com/hzrd149/applesauce-concord/master/ \
  https://raw.githubusercontent.com/hzrd149/applesauce-concord/master/cli/run.ts --help
```

Replace `--help` with any command and its arguments. `--reload` refreshes the launcher and repository configuration; the
launcher also refreshes CLI and library source from the same repository. Replace `master` in both URLs with a commit SHA
to pin a revision. After updating, run `daemon restart` so an already-running daemon uses the new code.

For repeated agent calls, define a shell function:

```sh
concord() {
  deno run -A --no-config --no-lock \
    --reload=https://raw.githubusercontent.com/hzrd149/applesauce-concord/master/ \
    https://raw.githubusercontent.com/hzrd149/applesauce-concord/master/cli/run.ts "$@"
}
concord status --json
```

Published releases and local checkouts can also be run with Deno:

```sh
deno run -A jsr:@applesauce/concord-cli --help

# install a `concord` command (requires Deno at runtime)
deno install -g -A -n concord jsr:@applesauce/concord-cli

# from a checkout of this repository
deno install
deno task cli --help
```

### Compile a standalone binary

From a checkout:

```sh
deno install
deno task cli:compile
./.artifacts/concord --help
```

The single executable includes the runtime, CLI, library and dependencies; copy it to another machine with the same OS
and architecture and run it without Deno or a checkout. Both commands and the background daemon use that executable. It
still uses the host's `sh` to detach the daemon.

To choose an output path or cross-compile, invoke Deno directly:

```sh
deno compile --allow-read --allow-write --allow-env --allow-net --allow-sys --allow-run \
  --target aarch64-apple-darwin --output .artifacts/concord-macos-arm64 cli/main.ts
```

## The daemon

Sync, signer sessions and publishing need to stay alive between commands, so a background daemon owns the signer and the
`ConcordClient`. Every command talks to it over a Unix socket, and the first command starts it automatically.

```sh
concord status              # daemon, signer, and each community's phase and epoch
concord daemon logs -f      # follow the daemon log
concord daemon restart --debug   # restart with library debug traces in the log
concord daemon stop
```

- One daemon runs per data directory: `~/.local/share/concord`, `$CONCORD_HOME`, or `--data-dir <dir>`.
- A data directory is one identity. Use a separate one for each identity you want to run side by side.
- Storage is SQLite inside the data directory, so memberships and message history survive restarts. The directory is
  owner-only; the signer file is mode 0600 and stores the key unencrypted.
- `--no-autostart` makes a command fail instead of starting the daemon.

## Choose a signer

```sh
concord signer login                    # remote signer app: scan a QR code
concord signer connect "bunker://…"     # remote signer from a bunker URI
concord signer connect nbunksec1…       # resume an exported remote signer session
concord signer set-key --generate       # new local key
concord signer set-key --stdin < key    # existing nsec or hex key
```

`signer login` asks which relays the signer app should use, then shows a QR code and a `nostrconnect://` link to open in
Amber, nsec.app or another NIP-46 signer. Pass `-r <relay>` to skip the question. `CONCORD_NSEC` supplies a key to the
daemon without storing it. A remote signer session is saved and restored when the daemon restarts.

## Configure relays

```sh
concord config set relays wss://relay.one wss://relay.two
concord config set invite-base https://chat.example.com
concord config                     # show everything
```

Changing a setting restarts the client with the new value. `invite-base` is the URL that minted links are built on; it
defaults to a placeholder, so set it before sharing links with people. Agents can join with the placeholder links.

## Communities, channels and messages

Communities, channels and messages accept a full id, a unique id prefix (at least 4 characters) or a name (or a name
prefix of at least 3 characters). An ambiguous reference fails and lists the candidates.

```sh
concord community create "Team" --description "…" -r wss://relay.example.com
concord community join "https://…/invite/naddr1…#…" --wait-live
concord community list
concord community info Team        # relays, authority and sync coverage
concord channel list Team
concord category list Team
concord channel move Team general --category Lobby --after welcome   # or --no-category, --before

concord message send Team general "hello"
concord message send Team general --reply-to 049d8fdf "agreed"
concord message list Team general -n 20
concord message react Team general 049d8fdf "+"
concord message follow Team general --history 5   # stream new messages
```

## Forum threads

A forum channel holds threads: titled posts with threaded replies. A thread is named by its root id, a unique id prefix
or its title; titles and other names need at least three characters to match as a prefix.

```sh
concord channel create Team ideas --forum
concord thread new Team ideas "Release plan" "What ships in 0.4?"
concord thread list Team ideas            # threads, most recently active first, with reply counts
concord thread show Team ideas "Release"  # the post and its replies, oldest first
concord thread reply Team ideas "Release" "Docs first"
concord thread reply Team ideas 5ccbc695 "Answering that reply"   # a reply to a reply
```

In `--json` output a thread reply has `kind: 1111`, `thread` (the root) and `replyTo` (its direct parent). Reactions,
edits and deletes use the `message` commands with the reply's id.

Writes wait until the community's authority has settled, which takes a moment after a join or a daemon start.

## Invites and moderation

```sh
concord invite create Team --label "for bob" --expires 7d
concord invite list
concord invite revoke <token-or-url>
concord invite direct              # Direct Invites sent to you
concord invite accept <id>

concord member kick Team npub1…
concord member ban Team npub1… --refound
concord role grant Team npub1… Moderator   # replaces the member's whole role set
```

## Profile and nicknames

Your public Nostr profile is shared by every app. `profile set` merges your changes into the newest profile found on
your relays, keeps the fields you did not touch, and publishes to your outbox relays. It refuses to start a profile from
scratch unless you pass `--create`, so an unreachable relay cannot blank an existing one.

```sh
concord profile show                 # or: concord profile show npub1…
concord profile set --name alice --about "builds things" --picture https://…/me.png
concord profile set --unset website
concord profile set --name alice --create   # first profile for a new key
```

A nickname is a per-community display name (up to 32 characters) that only members see. Renaming someone else needs
`MANAGE_NICKNAMES`. `community members` shows nicknames.

```sh
concord nickname set Team "Alice (ops)"
concord nickname show Team npub1…
concord nickname clear Team
concord nickname set Team "Bob" --member npub1…
```

## Use it from an agent

Every command takes `--json`. Results print as one JSON document; streaming commands (`message follow`, `watch`,
`status --watch`) print one JSON object per line. Errors go to stderr as `{"error":{"code","message","hint"}}` with a
non-zero exit code; codes include `NO_SIGNER`, `NOT_FOUND`, `AMBIGUOUS`, `NOT_READY` and `TIMEOUT`.

A two-identity test:

```sh
concord -d /tmp/alice signer set-key --generate
concord -d /tmp/bob signer set-key --generate
concord -d /tmp/alice community create "test"
url=$(concord -d /tmp/alice invite create test --json | jq -r .url)
concord -d /tmp/bob community join "$url" --wait-live
concord -d /tmp/bob message send test general "hello from bob"
concord -d /tmp/alice message list test general
```

`concord watch <community> --json` streams status changes, channel-list changes and new messages, which suits agents
that react to activity.
