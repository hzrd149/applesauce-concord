# For AI agents

This page is for coding agents, and the people prompting them, writing code against `@applesauce/concord`. It lists the
rules that are easy to get wrong and where to find the rest.

## Machine-readable docs

The site is also published as plain markdown:

- [`/llms.txt`](/llms.txt): an index of every page with a one-line summary.
- [`/llms-full.txt`](/llms-full.txt): every page concatenated into one file.
- Any page URL with `.md` appended returns that page's markdown source.

Feed `llms-full.txt` to your context when you need the whole guide at once. Exact types and signatures are in the
generated [JSR API docs](https://jsr.io/@applesauce/concord/doc).

To exercise the library against live relays without writing code, use the [`concord` command line](./guide/cli): it runs
a background client per identity and prints `--json` for scripting. Mention members there with `@name` or `@npub1…`.

## Rules

- **Do** import only from the six barrels (root, `/helpers`, `/operations`, `/factories`, `/casts`, `/client`); deep
  paths do not exist. See [entrypoints](./reference/entrypoints).
- **Do** create one `ConcordClient` per signed-in user and get communities from it (`joinByLink`, `createNewCommunity`,
  `client.getCommunity(id)`); don't construct `ConcordCommunity` yourself. See [the client](./guide/client).
- **Do** call `start()` before joining or leaving, and `dispose()` when the session ends; a disposed client cannot be
  restarted. See [the client](./guide/client).
- **Don't** filter relays on inner kinds such as 9 or 3308: relays only see gift wraps. Read decrypted state from the
  community's observables (`metadata$`, `channels$`, `roles$`, `members$`). See [concepts](./guide/concepts).
- **Do** render messages with `channel.messages$`; use `community.channelTimeline(id)` for custom projections. See
  [messaging](./guide/messaging).
- **Do** use channel handles for [pins](./guide/pins) and for leaving an individual private channel.
- **Do** write messages through channel handles or `community.messaging` and administer communities through
  `community.admin`; don't sign rumors yourself. See [administration](./guide/admin).
- **Do** gate UI with `community.can$(perm)` and `canModerate$(member, perm)`, and still handle rejected writes:
  authority needs the permission bit and a strictly higher rank. See [administration](./guide/admin).
- **Don't** treat a ban as removing access: it is cooperative until you refound. Use
  `admin.banMembers(members, { refound: true })`, and call `refound()` again to resume a failed one. See
  [administration](./guide/admin).
- **Do** remember `grantRoles` replaces a member's whole role set, and `ADMIN_PERMS` omits `PIN_MESSAGES`. See
  [administration](./guide/admin).
- **Do** send forum posts with `channel.sendMessage({ text, subject })`, never kind 11. See
  [messaging](./guide/messaging).
- **Do** read invite expiry with `getInviteBundleExpiry`: the bundle stores milliseconds, but every API field uses
  seconds. See [invites](./guide/invites).
- **Do** read memberships from `client.memberships$`; the legacy `communityList$` and `CommunityListFactory` are
  import-only. See [the client](./guide/client).
- **Do** use durable, encrypted-at-rest `storage` in real apps: it holds keys and the verified sources of cached
  messages. Use it alongside a durable message database. See [storage](./guide/storage).
- **Do** supply an `envelopeDatabaseFactory` for durable history and pair it with durable account-scoped key/value
  storage. Leave and revocation fence the old generation before erasing it; see
  [storage](./guide/storage#when-history-is-deleted).
- **Do** keep composer text in `channel.draft()` and send it with `draft.send()`, which keeps edits made while sending;
  pass a `draftStore` to keep drafts across reloads. See [drafts](./guide/messaging#drafts).
- **Do** await action rejections and observe resource-owned current statuses for background failures; use the logger for
  developer tracing.
- **Don't** equate `start()` or `"live"` with complete messages: inspect community `syncCoverage$` for per-author
  data-plane attempts and relay outcomes; terminal coverage awaits admitted writes and can retain partial results
  despite failures. See [sync](./guide/client#how-sync-works).
- **Do** use `historySync: "off"` to disable automatic backward message reads when needed; the default is
  `"background"`, and required current authority reads still run. Historical channel definitions can reveal older public
  message streams without changing current authority. See [sync](./guide/client#how-sync-works).
- **Do** call `dispose()` then await community or private-channel `drain()` before deleting app-managed database
  partitions; default in-memory live replay is not crash-durable. See [lifecycle](./guide/client#lifecycle).
- **Don't** expect the library to run calls: it derives voice keys and carries presence; the app supplies the media
  stack. See [audio and video](./guide/audio-video).

## Where to look

- [Getting started](./guide/getting-started): a first working client.
- [Core concepts](./guide/concepts): planes, epochs, the envelope and roles.
- [The client](./guide/client): options, lifecycle, memberships and reading state.
- [Channels and messages](./guide/messaging): sending and rendering messages.
- [Pins](./guide/pins): reading and writing pinned messages.
- [Invites](./guide/invites): invite links and Direct Invites.
- [Administration](./guide/admin): roles, bans, key rotation and Refounding.
- [Storage and media](./guide/storage): persistence and uploads.
- [Audio and video](./guide/audio-video): what the library provides for calls.
- [Entrypoints](./reference/entrypoints), [event kinds](./reference/kinds) and [casts](./reference/casts): reference.
