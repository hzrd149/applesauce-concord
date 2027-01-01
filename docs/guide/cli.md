# Command line

`@applesauce/concord-cli` is a `concord` command for working with live communities from a terminal or an agent: create
or join communities, read and send messages, mint invites and moderate. It drives the same `ConcordClient` an app would,
so it is also a quick way to test the library against real relays.

## Install and run

Choose one install method. On Linux or macOS (x64 or ARM64), the direct binary, npm and Bun options all use the same
native executable from [GitHub Releases](https://github.com/hzrd149/applesauce-concord/releases); none needs Deno. These
downloads start with the first stable `vX.Y.Z` release that includes `install.sh` and the platform assets. Earlier tags
do not gain binaries. Until a suitable release is available, [run from source](#run-from-source).

**Direct binary** — the installer selects the platform, verifies SHA-256 and writes `~/.local/bin/concord`. Put
`~/.local/bin` on your `PATH`.

```sh
curl -fsSL https://github.com/hzrd149/applesauce-concord/releases/latest/download/install.sh | sh
```

To pin a release, set `tag` to a published version that has CLI assets. Pin both the installer and the binary:

```sh
tag=vX.Y.Z
curl -fsSL "https://github.com/hzrd149/applesauce-concord/releases/download/$tag/install.sh" | CONCORD_VERSION="$tag" sh
```

**Global npm or Bun** — choose your manager. The installer gives it the tagged, platform-specific `.tgz` from GitHub;
the package is not fetched by name from the npm registry.

```sh
# npm
curl -fsSL https://github.com/hzrd149/applesauce-concord/releases/latest/download/install.sh | sh -s -- npm

# Bun
curl -fsSL https://github.com/hzrd149/applesauce-concord/releases/latest/download/install.sh | sh -s -- bun
```

**Deno / JSR** — once `@applesauce/concord-cli` is published to JSR, install the command below. It uses Deno at runtime
and is released separately from the GitHub binaries.

```sh
deno install -g -A --no-config --no-lock -n concord jsr:@applesauce/concord-cli
```

Run `concord --help` to check the installation. Then [choose a signer](#choose-a-signer) and
[join or create a community](#communities-channels-and-messages).

## Update

```sh
concord update --dry-run --json   # show which install method was detected
concord update
```

The updater replaces a direct binary at its current path, reinstalls a GitHub tarball through npm or Bun, or reinstalls
the current JSR release through Deno. If it cannot identify the manager, select the one you used, for example
`concord update --method npm` (choices: `npm`, `bun`, `deno`, `binary`).

Restart each **running** daemon with the same profile or data directory it started with so it picks up the new code:

```sh
concord daemon restart                 # default directory, or the current CONCORD_HOME
concord --profile work daemon restart  # example named profile
```

## Uninstall

First stop the daemon for each identity you use. `daemon stop` is safe if that daemon is already stopped:

```sh
concord daemon stop
concord --profile work daemon stop                # repeat for your named profiles
concord --data-dir /path/to/profile daemon stop   # repeat for custom directories
```

Then run the command for your installation:

| Installation  | Uninstall command                                  |
| ------------- | -------------------------------------------------- |
| Direct binary | `rm "$HOME/.local/bin/concord"` (or your own path) |
| Deno / JSR    | `deno uninstall -g concord`                        |
| Global npm    | `npm uninstall --global @applesauce/concord-cli`   |
| Global Bun    | `bun remove --global @applesauce/concord-cli`      |

These commands remove the executable and leave your identity, configuration, memberships and history in the profile data
directories. Keep those directories to reuse them after reinstalling.

## Run from source

::: details Repository launcher, local checkout and compilation

With Deno 2.9 or newer you can also run the latest repository version without installing it:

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

From a local checkout:

```sh
deno install
deno task cli --help
```

To compile a standalone binary from that checkout:

```sh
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

:::

## The daemon

Sync, signer sessions and publishing need to stay alive between commands, so a background daemon owns the signer and the
`ConcordClient`. Every command talks to it over a Unix socket, and the first command starts it automatically.

```sh
concord status              # daemon, signer, and each community's phase and epoch
concord status --watch      # keep printing client and community status changes
concord daemon logs -f      # follow the daemon log
concord daemon restart --debug   # restart with library debug traces in the log
concord daemon restart --debug startup   # only the startup timing trace
concord daemon stop
```

- One daemon runs per data directory: `~/.local/share/concord`, `$CONCORD_HOME`, or `--data-dir <dir>`.
- `daemon restart` waits for the old daemon to release the data directory and reports the replacement's status.
- A data directory is one identity. Use a separate one for each identity you want to run side by side;
  `--profile <name>` is shorthand for the directory `concord-<name>` beside the default one.
- Storage is SQLite inside the data directory, so memberships and message history survive restarts. The directory is
  owner-only; the signer file is mode 0600 and stores the key unencrypted.
- `--no-autostart` makes a command fail instead of starting the daemon.
- A daemon keeps running the code it started with. When it runs from a git checkout, every command warns once the
  checkout has moved on with CLI or library changes (`concord daemon restart` loads them), and `concord status` shows
  the daemon's commit. Over the socket, `daemon.source` and `daemon.status` report `current`, `stale` or `unknown`.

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

A data directory holds one identity. Once it has one, the signer commands fail with `SIGNER_EXISTS` rather than replace
it, and so does `logout` of a local key. For another identity, use another `--profile` or `--data-dir` (or
`CONCORD_HOME`). `--force` replaces the identity anyway, keeping the old one as `signer.json.<time>.bak`.

## Configure relays

```sh
concord config set relays wss://relay.one wss://relay.two
concord config set invite-base https://chat.example.com
concord config                     # show everything
```

Changing a setting restarts the client with the new value. `invite-base` is the URL that minted links are built on; it
defaults to a placeholder, so set it before sharing links with people. Agents can join with the placeholder links.

`ws://` and `.onion` relays work anywhere. Relays you configure here are always used, even on `localhost` or a LAN.
Addresses that arrive from other people (relays in invite links and community metadata, invitees' inbox relays, media
downloads, and the community's upload servers) are refused on local or private hosts unless you allow those hosts; your
own kind 10063 server list is always used:

```sh
concord config set allow-hosts localhost 192.168.1.20   # ports and schemes are ignored
concord config unset allow-hosts
```

For example, with a relay at `ws://localhost:10547` and a Blossom server at `http://localhost:24242/`, set
`allow-hosts localhost`, then `concord community create "Test" -r ws://localhost:10547` and list
`http://localhost:24242/` in the community's media servers or your kind 10063 list. Downloads, and sends with files
whose community servers are all refused, fail with `PERMISSION` and a hint naming `allow-hosts`.

## Communities, channels and messages

Communities, channels and messages accept a full id, a unique id prefix (at least 4 characters) or a name (or a name
prefix of at least 3 characters). An ambiguous reference fails and lists the candidates. A message id prefix matches
among the latest 2000 messages in the channel, the same range `thread list` reads; a full 64-character id (in `--json`
output) reaches any locally held message.

```sh
concord community create "Team" --description "…" -r wss://relay.example.com
concord community join "https://…/invite/naddr1…#…" --wait-live
concord community list
concord community overview Team    # description, channels by category with topics, roles
concord community info Team        # relays (plus any others it also uses), media servers, authority, sync coverage
concord community edit Team --description "What this is for"   # or --name, --no-description
concord channel list Team
concord channel edit Team general --topic "Say hi"              # or --name, --no-topic
concord category list Team
concord channel move Team general --category Lobby --after welcome   # or --no-category, --before
concord channel sync Team tasks --priority foreground   # catch this channel up first; no flags shows its sync state

concord message send Team general "hello"
concord reply Team 049d8fdf "agreed"     # answer any message: its channel, in its thread when it has one
concord message send Team general --reply-to 049d8fdf "agreed"   # a thread message needs `thread reply` (or --inline)
concord message list Team general -n 20
concord message show Team general 049d8fdf    # one message in full; a full id reaches any age
concord message react Team general 049d8fdf "+"
concord watch Team -c general --self --since 1h   # stream new messages
concord message pins Team general         # --all adds expired pins and banned authors' pins
concord message pin Team general 049d8fdf      # needs PIN_MESSAGES
concord message unpin Team general 049d8fdf
```

If `message list` or `thread list` warns that a read failed or closed early, results include only pages already read.
“Still loading” means the page timed out. For repeated local failures, run `concord daemon restart --debug window`,
repeat the command and check `concord daemon logs` for the failing stage and timing.

`channel sync` changes how this daemon fetches one channel: `--priority foreground|background` and
`--current|--live|--history on|off`, or `--reset` for the defaults. Overrides last until the daemon restarts, and
"settled" activity is local, not proof that every relay was read.

`concord community dissolve Team --confirm <full-id>` ends a community you own, permanently. The full id must be typed
back. Members see the community turn read-only once their clients verify the dissolution; nobody loses held history, and
nobody is left automatically. `community leave` is separate: it removes the community from your own list.

### Mentions

Write `@` and a member's community nickname or profile name, their npub, or their hex pubkey; `@` and a Role's name
mentions the Role. Names match case-insensitively and may contain spaces; the longest matching name wins.

```sh
concord community members Team     # the name column is what follows @
concord message send Team general "@alice @Moderators the deploy is stuck"
concord message send Team general "@npub1… thanks"
```

Members are sent as `nostr:npub1…` links, which tag them; Roles keep their `@Name` text and add a role tag. Text in
backticks, emails, scoped package names like `@scope/pkg`, `@everyone` and `@here` are left alone. An `@word` that
matches nobody is sent as plain text with a warning, and a name shared by several members fails as `AMBIGUOUS` until you
use an npub. Edits and thread replies resolve members but not Roles. Pass `--no-mentions` to send the text verbatim.

The daemon keeps every member's nickname and public profile indexed locally (loaded in the background and kept across
restarts), so sending never waits on relays; `community info` shows how many profiles it knows. Read commands show
mentions and authors by name, and `--json` messages carry `authorName`, `mentions` and `roles`.

### Files and images

Attach files with `--file` (repeatable); the text may then be left out. The daemon encrypts each file with a fresh key
and uploads only the ciphertext to the community's media servers when it sets any, otherwise to the Blossom server list
(kind 10063) your identity publishes. There are no built-in defaults: with neither list, sending files fails with a
hint, and if every community server refuses, the send fails rather than using your own servers. The error names the
servers tried: `REFUSED` when a server turned the file down, so a retry would be refused again, or `TIMEOUT` when none
could be reached or each failed with a server error, so a retry may get through. Uploads never follow redirects. A file
may be just under 32 MiB, the most other clients download by default.

```sh
concord message send Team general "screenshot of the bug" --file ./bug.png
concord message send Team general --file report.pdf --file data.csv
concord reply Team 049d8fdf --file fix.patch      # or `message reply`; in its thread when the message has one
concord thread reply Team ideas "Release" --file plan.pdf
```

Set where files go with these commands; each upload picks up a list changed elsewhere without a daemon restart.

```sh
concord community media-servers show Team
concord community media-servers set Team https://blossom.example https://cdn.example   # needs MANAGE_METADATA
concord community media-servers clear Team       # members upload to their own lists again
concord profile blossom show                     # or: concord profile blossom show npub1…
concord profile blossom set https://blossom.example   # publishes to your outboxes and configured relays
```

Messages with files show `[2 files: image/png, application/pdf]` in `message list`, without the file URLs the message
text carries, and `message show` lists them with their index. In `--json` output each message keeps its full `content`
and carries `attachments`, never the decryption keys:

- `index`, `url`, `type` (of the decrypted file), `dim`, `alt` and `encrypted`;
- `sha256`, the hash of the decrypted file;
- `size`, the size in bytes of the encrypted blob on the server.

`media get` downloads one, checks its hash, decrypts it and saves it, printing the path; a thread reply's attachments
are fetched by the reply's id like any message's:

```sh
concord media get Team general 049d8fdf             # the first attachment, saved under <data dir>/media/<pubkey>/<community id>/
concord media get Team general 049d8fdf -i 1 -o ~/Downloads/
concord --json media get Team general 049d8fdf | jq -r .path   # then open the file
```

Files are named by their content hash, so fetching one twice reuses the same path. Downloads come from any public HTTP
or HTTPS server, including `.onion` hosts when the daemon runs behind a Tor proxy, and from local or private addresses
only when `allow-hosts` lists them, and a refused host fails before any download starts; attachments sent without
encryption are refused. Downloads stop at 32 MiB unless you pass `--max-bytes`.

Files saved to the default location are a local cache of decrypted content, and the daemon deletes them:

- for one community, when it is left, here or on another device, or a Refounding removes you;
- all of them, when the identity logs out or changes, including a daemon restarted with another key.

Rejoining a community starts with an empty cache. A dissolved community stays joined, so its files stay. Files saved
with `-o` are yours, and the CLI never touches them, unless you save them inside `media/`: the CLI manages that folder
and may delete anything placed there.

## Forum threads

A forum channel holds threads: titled posts with threaded replies. A thread is named by its root id, a unique id prefix
or its title; titles and other names need at least three characters to match as a prefix.

```sh
concord channel create Team ideas --forum --topic "Pitch features here"
concord thread new Team ideas "Release plan" "What ships in 0.4?"
concord thread list Team ideas            # threads, most recently active first, with reply counts
concord thread show Team ideas "Release"  # the post and its replies, oldest first
concord thread reply Team ideas "Release" "Docs first"
concord thread reply Team ideas 5ccbc695 "Answering that reply"   # a reply to a reply
concord thread reply Team ideas "Release" "Draft attached" --file draft.md   # files as in `message send`
```

Threads work in chat channels too: `thread reply` takes any message id and starts a thread off it, and `thread list`
shows titled posts plus every message that has replies.

In `--json` output a thread reply has `kind: 1111`, `thread` (the root) and `replyTo` (its direct parent). Reactions,
edits and deletes use the `message` commands with the reply's id.

Chat writes (send, reply, thread reply, react, edit, delete) wait only until their channel is ready, which usually takes
seconds after a join or a daemon start, and print why if the wait lasts. Nothing is published while they wait. Admin,
invite, pin, nickname and dissolve commands still wait for the whole community's authority to settle.

## Invites and moderation

```sh
concord invite create Team --label "for bob" --expires 7d
concord invite list
concord invite revoke <id>       # the id `invite list` prints; or the label or full URL
concord invite direct              # Direct Invites sent to you
concord invite accept <id>

concord member kick Team npub1…
concord member ban Team npub1… --refound     # new community and private-channel keys; older invite links stop working
concord role list Team                    # also: community roles
concord role create Team Moderator -p kick,ban,manage_messages --above Member --mentionable
concord role edit Team Moderator --add pin_messages --remove ban   # or -p to replace, --name, --below, --color
concord role delete Team Moderator        # retired: holders lose what it granted
concord role grant Team npub1… Moderator   # replaces the member's whole role set
concord role revoke Team npub1… Moderator  # removes just these roles (deleted roles too)
concord role grant Team npub1… --none      # removes every role

concord category create Team Projects
concord category rename Team Projects "Active projects"
concord category move Team "Active projects" --before Lobby
concord category delete Team "Active projects"   # its channels become uncategorized
```

A new role ranks below every other role unless you pass `--above`, `--below` or `--rank`; you can only create or edit
roles ranked below your own. Permission names are those `role list` prints, in any case.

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

Every command takes `--json`. Results print as one JSON document; streaming commands (`watch`, `status --watch`) print
one JSON object per line. Errors go to stderr as `{"error":{"code","message","hint"}}` with a non-zero exit code; codes
include `NO_SIGNER`, `SIGNER_EXISTS`, `NOT_FOUND`, `AMBIGUOUS`, `NOT_READY`, `TIMEOUT` and `REFUSED` (a server refused
and retrying will not help). A result that is usable but possibly partial, such as a read while the daemon is still on
its first sync, comes with `warning: …` on stderr (`{"warning": "…"}` with `--json`), and the command still exits 0. A
write that has to wait, typically the first one after a daemon start while the community syncs, says so on stderr with a
`… waiting` line (`{"progress": "…"}` with `--json`).

Message writes print the verb and then the id of the event just published, such as `sent 8e62…` or
`replied 6179… in dd270b92`. Reactions, edits and deletes add `on` and the message they acted on. With `--json` the new
event is `id` and the message acted on is `target`, so `awk '{print $2; exit}'` or `jq -r .id` gets the new id.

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

Mention people with `@name` or `@npub1…` in message text (see [Mentions](#mentions)); the `--json` send result lists who
was mentioned and any `unresolved` tokens.

## Watch for activity

`concord watch` streams new messages as one line each (one JSON object with `--json`), naming the community, channel,
author and, for thread replies, the thread title. It reconnects on its own when the daemon restarts or replaces its
client in-process (a `config set` reload, a signer change) and resumes where it stopped, so nothing is missed or
repeated.

```sh
concord watch Team                       # every new message in Team
concord watch                            # every joined community, including ones joined or created later
concord watch Team Lab                   # exactly these communities
concord watch Team -c general -c dev     # only these channels
concord watch Team --thread 049d8fdf     # one thread
concord watch Team --for-me              # only what concerns you
concord watch Team --since 2h            # replay from two hours ago, then go live
```

Your own messages are left out unless you pass `--self`. With `--for-me`, a message passes when it mentions you (a
`nostr:` link, or `@` and your nickname or profile name), mentions a Role you hold, quotes or replies to you, or
continues a thread you own (you started it, or the first line of its first post mentions you); its `reasons` field says
which. Replying in someone else's thread does not subscribe you to it; `--threads joined` also wakes you for every reply
in threads you replied in. Reactions to your messages come too (`--reactions` adds them without `--for-me`).
`--channels` and `--status` add channel-list and status changes.

A watched community that is left, dissolved or removed is dropped with a `community-removed` event (`reason` `left`,
`dissolved`, or `removed` when a ban with `--refound` excluded you; the daemon log notes a removal too). Watching every
joined community, one joined or created later arrives as `community-added` and is watched from the same cursor. `-c` and
`--thread` need exactly one community.

Agents wake on this feed in one of two ways:

```sh
# Keep it running under a process monitor: each stdout line is one event; reconnect notes go to stderr.
concord watch Team --for-me --cursor me

# Or block until something arrives, handle it, and run it again (exit code 3: nothing within 30 minutes).
concord watch Team --for-me --cursor me --once --timeout 30m
```

`--cursor <name>` saves the resume point in the data directory, so a later run picks up exactly after the last event it
printed. The cursor remembers which signer it was saved under: when the daemon signs as someone else, the watch starts
over from now (with a note on stderr) instead of silently resuming another identity's cursor. `--once` prints the
waiting backlog and exits, or waits for the next event when there is none; `--count n` exits after n events; `--timeout`
exits with code 3 when nothing arrived in time. `--heartbeat 5m` prints a `heartbeat` line (`{"type":"heartbeat"}` with
`--json`) after five minutes without output, so a supervisor can tell an idle feed from a hung one; it never counts as
an event.

```sh
concord cursor list                  # saved cursors and where each resumes
concord cursor reset me --since 1h   # replay the last hour on the next run
concord cursor reset me              # forget it: the next run starts from now
```

### Watch over the daemon socket

Programs can call the daemon's `watch` method directly (NDJSON JSON-RPC over `daemon.sock`; methods and types are in
`cli/src/rpc/`). It takes `since` (unix seconds) and `skip` (ids already delivered at or after `since`), catches up,
emits `{"type":"ready"}`, then streams live events until the caller disconnects. Message ids are rumor ids, so they are
stable across restarts and safe for deduplication. Keep your own cursor:

- Messages can arrive late and out of order, so resume from about ten minutes before the newest event you have handled
  and pass the ids you handled in that window as `skip`. A message that arrives later than that window is not delivered.
- Pass `signer` (the pubkey your cursor belongs to) with the resume point: if the daemon signs as someone else, the
  stream ends instead of resuming, so drop your cursor and start over.
- The stream also ends when the daemon replaces its client in-process (a config reload or signer change): reconnect and
  resume as after a restart, re-checking `signer.status` first.
- With `forMe`, a `{"type":"seen","id","createdAt"}` event marks a message judged and left out. Count it as handled: it
  needs no action, and recording it stops a later change (you join its thread) from delivering an old message.
- Catch-up reads at most 2,000 messages per channel from what the daemon holds locally. A `gap` event identifies the
  channel and `since` cursor if catch-up stops early. Its `reason` is `limit`, `loading` (timeout), `failed` (read
  error) or `closed` (stream ended early). Use `message.list` to check for missing messages older than `oldest`, or from
  `since` if no page arrived.
