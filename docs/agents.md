# For AI agents

This page is for coding agents (and the people prompting them) writing code against `@applesauce/concord`. It lists the
rules that are easy to get wrong and where to find the rest.

## Machine-readable docs

The site is also published as plain markdown:

- [`/llms.txt`](/llms.txt): an index of every page with a one-line summary.
- [`/llms-full.txt`](/llms-full.txt): every page concatenated into one file.
- Any page URL with `.md` appended returns that page's markdown source.

Feed `llms-full.txt` to your context when you need the whole API at once. The JSR package page also has generated API
docs from the source JSDoc: [jsr.io/@applesauce/concord](https://jsr.io/@applesauce/concord/doc).

## Rules

**Imports**

- Import only from the seven barrels: `@applesauce/concord`, `/helpers`, `/operations`, `/factories`, `/casts`,
  `/models`, `/client`. Deep paths such as `@applesauce/concord/helpers/keys` do not exist.
- The root and `/client` barrels load `applesauce-signers` and `applesauce-loaders`, and the client needs an
  `applesauce-relay` `RelayPool`. Use the other barrels for pure protocol work. `PERM`, `VSK`, `ADMIN_PERMS` and the
  protocol types are exported only from the root; import types with `import type` to avoid loading the client.
- The `User` getters `concordCommunityList$` and `concordInviteList$` are not on applesauce's `User` type. Cast to
  `ConcordCommunityListUser` / `ConcordInviteListUser` from `/casts`. See [Entrypoints](./reference/entrypoints).

**Reading data**

- Relays only see gift wraps (kind 1059, plus ephemeral 21059 for live traffic). A relay filter on an inner kind such as
  chat (9) or control editions (3308) matches nothing. Read decrypted rumors from the community's stores instead:
  `community.channelStore(id)`, `community.controlStore`, `community.guestbookStore`.
- Use the derived observables (`metadata$`, `channels$`, `roles$`, `members$`, ...) for community state. Do not fold
  control or guestbook rumors yourself unless you are working below the client layer.
- Authority is computed, not trusted. Editions from members without the right permission bit and strict rank are ignored
  by the folds, so a published edition may never take effect.

**Writing data**

- Use the `ConcordCommunity` methods (`sendMessage`, `react`, `admin.*`, `createInvite`, ...). They build unsigned
  rumors, seal and wrap them, and publish to the right plane.
- Rumors are never signed. Signing happens only at the seal/wrap boundary. Do not call `signer.signEvent` on a rumor.
- `expires_at` on invites is in Unix **seconds**, not milliseconds.

**Client lifecycle**

- `ConcordClient` defaults are side-effect free: `autoUnlock` and `autoSaveCommunityList` are `false`. Without
  `autoUnlock`, the user's relay-published Community List stays locked until you call `.unlock(signer)` on it, so only
  communities already in the local `storage` mirror load.
- `watchDirectInvites` defaults to `true`.
- `stop()` pauses syncing; `dispose()` releases every subscription. Call `dispose()` when the session ends.
- One `ConcordClient` per signed-in user.

## Where to look

| Task                                         | Page                                                         |
| -------------------------------------------- | ------------------------------------------------------------ |
| First working client                         | [Getting started](./guide/getting-started)                   |
| Planes, epochs, envelope, roles              | [Core concepts](./guide/concepts)                            |
| Client options and lifecycle                 | [The client](./guide/client)                                 |
| Sending and rendering messages               | [Channels and messages](./guide/messaging)                   |
| Invite links and direct invites              | [Invites](./guide/invites)                                   |
| Roles, bans, key rotation, refounding        | [Administration](./guide/admin)                              |
| Persistence and media upload                 | [Storage and media](./guide/storage)                         |
| Event kind numbers                           | [Event kinds](./reference/kinds)                             |
| Low-level codecs, folds and envelope helpers | [Helpers](./reference/helpers)                               |
| Building rumors by hand                      | [Operations and factories](./reference/operations-factories) |
