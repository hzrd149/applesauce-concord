# @applesauce/concord

## Unreleased

### Breaking Changes

- The library no longer reads or writes a top-level `blossom_servers` metadata field: a community's media servers are
  stored in `custom.blossom_servers` until the Concord spec defines a field for them, read with
  `getCommunityMediaServers` or `community.mediaServers$` (entries that are not http(s) URLs, carry credentials, or come
  after the first 8 valid ones are ignored) and written with `community.admin.setMediaServers` or
  `mediaServersPatch(urls)`, which keep other `custom` keys.

- `community.admin.editMetadata` now merges `custom` key by key instead of replacing it, so other clients' keys survive
  an edit; set a key to `undefined` to remove it.

- The library now encrypts every attachment and community image itself, so `ConcordUploader` becomes
  `upload(blob, { sha256, communityId, targets, signal }) => Promise<{ url }>`: it receives only the ciphertext and must
  store it (on `targets.servers`, in order) and return its http(s) URL, any other returned field is ignored, a URL whose
  path ends in a different 64-hex hash is refused, and `onProgress` is gone because the library reports both the
  `"encrypting"` and `"uploading"` phases.

- `sendMessage`, `replyToThread`, draft sends and `setCommunityImage` now reject a file larger than the new
  `Media.MAX_UPLOAD_BYTES` (32 MiB less 16 bytes) with a `RangeError` before encrypting or uploading it, since members
  on the default read limit could not open it.

- A custom `CryptoBackend` built without `createCryptoBackend` must now also provide `encryptAesGcm`, which the library
  uses with the backend's `randomBytes` and `digest` to encrypt uploads.

- Call `channel.unreadMessages$()` and `community.unreadMentions$()` instead of subscribing to the properties directly;
  each returns the newest 100 unread rows by default and accepts `{ limit }` independently of badge counts.

- The custom envelope storage seam is removed: `Envelopes.createEnvelopeDatabase`, `Backend`, `Transaction`,
  `envelopeTableSchema`, `compareKey` and `ENVELOPE_SCHEMA_VERSION` are gone, so use the built-in memory, IndexedDB or
  SQLite envelope databases.
- The SQLite envelope database's `tablePrefix` option is removed: give each account and community its own database file,
  whose tables now have plain names such as `envelopes` and `rumors` (files with the default prefix are renamed in place
  on open, and files with a custom prefix are refused with an error naming it).
- Relays from invite links, invite bundles, community metadata and a Direct Invite recipient's inbox lists are refused
  by `joinByLink`, `joinByBundle`, community relay adoption and invite delivery when they point at the local machine or
  a private network, whatever the scheme (including `wss://localhost`, single-label names such as `nas`, `.local`,
  `.internal`, `.lan` and private IP literals); pass a `networkPolicy` to allow your own LAN hosts.
- `isSafeInviteRelayURL` is removed, and `decodeFragment`, `parseInviteLink`, `validateInviteBundle` and
  `rebuildByRules` now check only that relays are well-formed `ws://`/`wss://` URLs, so apps that dial relays from them
  directly should pass them through `filterRelays`.
- `ConcordClient` and `ConcordCommunity` now refuse media URLs (attachments, icons and banners) on local or private
  hosts before calling the app's `mediaTransport`, reporting the new unavailable reason `"refused"`, and drop such
  community upload servers, failing uploads with a `ConcordMediaRefused` error when none is left (the user's own kind
  10063 list is never filtered), so LAN media and uploads need a `networkPolicy` that allows those hosts.

### Changed

- A community's relay URLs are now held and exposed in one normalized form (`wss://relay.example/`, as applesauce's
  `normalizeRelayUrl` writes them) in `community.material.relays`, `community.relays$`, the Community List, invite
  bundles and new community metadata, and the client's configured `relays` are normalized the same way, so compare relay
  URLs with `sameRelaySet` or normalize your own before matching them; invite links still use the stock-set flag and the
  short relay codes, and their bootstrap relays decode as before.

- `Media.createFetchMediaTransport` (and the CLI's `concord media get`) now downloads from allowlisted plain `http://`
  origins as well as `https://`, so communities can use self-chosen HTTP or `.onion` media servers.

- Envelope database `count()` uses a single snapshot and returns filtered totals without paging through results or
  accumulating the matching rumors in memory.

- Small exact-ID envelope and rumor queries use bounded primary-key lookups instead of scanning unrelated stored rows.

- Channel windows preserve cached reads across unrelated-channel commits and recycle unused dependency-query slots.

- Covered resident and window views reuse committed matching wraps for retention updates and skip rereads for removals
  outside their resident rows.

- Channel timelines reuse bounded candidates and effect evidence across committed changes, refill missing edges, and
  share matching subscriptions while isolating their outputs.

- SQLite and IndexedDB envelope databases use a much smaller layout (SQLite stores messages in indexed columns so
  channel, source and tag reads and scoped counts seek directly; IndexedDB drops two unused envelope indexes) and
  migrate existing data in place on first open; run SQLite `VACUUM` once afterwards to shrink the file.

- Covered envelope evidence views apply retention changes and removals without rereading storage, preserving other
  retained wraps of the same rumor and reusing cached size and identity calculations for unchanged wraps.

- Covered membership activity applies committed envelope changes without replaying its partition, keeping unaffected
  members visible during removals and source changes.

- Public and private channel admission reuses committed envelope rows for durable-input notifications, avoiding
  redundant storage reads when complete receipts are available.

### Added

- `encryptMedia(bytesOrBlob)` in `@applesauce/concord/helpers` encrypts one file with AES-256-GCM under a fresh key and
  nonce and returns the ciphertext, its `sha256`, the plaintext's `originalSha256` and the `encryption` fields that
  `decryptMedia` and `parseImeta` read, using the installed crypto backend (its new `encryptAesGcm` capability,
  `randomBytes` and `digest`) so apps without WebCrypto can supply their own.
- Thread replies can carry encrypted file attachments: pass `files` (and optionally `onUploadProgress`) in the options
  of `channel.replyToThread`, `community.messaging.replyToThread` or `community.reply`, or save them on a thread reply
  draft, and they upload and land in `imeta` tags exactly as on `sendMessage`, readable with `channel.media.load`.
- `concord thread reply` takes `--file`, and `concord reply`/`message reply --file` to a message in a thread now sends a
  thread reply with the files instead of failing; the daemon's `thread.reply` method takes an optional `files` list.
- `channel.media.load` takes an `onDownload` callback that fires only when the file is actually fetched, never for a
  cached file or a host the network policy refuses.
- `community.communityRelays$` emits the community's own relays (what its invites carry), separate from
  `community.relays$`, which also includes `extraRelays` and the previous relays a relay change keeps using for the rest
  of the session; `concord community info` now lists the former as `relays` and the extra dialed ones as `also using`
  (`transportRelays` in `--json`).

- `concord community media-servers show|set|clear` reads and changes the servers a community's uploads go to, and
  `community info` lists them; `concord profile blossom show|set` reads and publishes your own Blossom server list (kind
  10063); the daemon serves them as `community.mediaServers`, `community.setMediaServers`, `profile.blossomServers` and
  `profile.setBlossomServers`.
- `concord message reply` is the same command as `concord reply`, including `--file`.

- `networkPolicy` option on `ConcordClient`, `ConcordCommunity` and `Media.createFetchMediaTransport`, with an exported
  `defaultNetworkPolicy` (and `NetworkPolicy`/`NetworkUse` types) that apps wrap to allow local-network relays, media
  and upload servers, and a `filterRelays(relays, policy)` helper for relays taken from invites.

- The CLI's `concord config set allow-hosts <host…>` lets relays from invites and metadata, media downloads and upload
  servers use the listed local or private hosts.

- The CLI provides Linux and macOS binaries on tagged GitHub Releases and `concord update` for binary, Deno, npm and Bun
  installs.

- Communities can set their own media servers with `community.admin.setMediaServers(urls | null)` (http and https,
  `.onion` included) and every upload's `ConcordUploader` call now gets `options.targets`: the community's servers, else
  the user's kind 10063 Blossom list, also available as `community.uploadTargets$` and
  `community.resolveUploadTargets()` for apps that call their uploader directly.

- Envelope database `envelopes()` queries accept `rumorIds` to read the wraps of up to 32 rumors in one page, grouped by
  rumor; channel windows and Control floor restoration now use it instead of one read per message.

- Use `unread$` for badges, `unreadMessages$` and `unreadMentions$` for lists, and `markRead` or `markAllRead` to
  acknowledge the local snapshot a user saw.

- `ConcordClient` now reuses every signer decryption through `decryptionCache` (and in memory without one), so rekeys,
  channel key deliveries and other protocol material are no longer sent to the user's signer again after a reload.

- Refounding results report `unrekeyedMembers` per private channel so administrators can review and restore access that
  could not be established from local evidence.

- `admin.refound({ sever: true })` retires older creator-owned invite links, while links minted at the new epoch or
  later remain usable.

- Invite links expose their original community `epoch`, preserved in the encrypted Invite List and unchanged by bundle
  refreshes.

- Envelope retention transitions expose bounded final rows and removals through per-partition receipts and `changes$`,
  allowing consumers to use committed effects without confirmation reads.

- `client.restored$` signals when local memberships and their engines are available so community consumers can start
  before relay-list reconciliation finishes.

- `channel.writeReadiness$(action)` exposes reactive channel-write dependencies, with `ConcordChannelNotReadyError` for
  transient refusals before publication effects, so chat writes can proceed without the global authority wait.

- `attentionReasons` accepts a caller-verified `root` for thread ownership and mentions, with `null` suppressing
  unverified author-tag fallback when the root cannot be resolved.

- Opt-in `:startup` debug traces distinguish local replay, relay and AUTH-handler work, dependencies, durable drainage
  and readiness milestones without event content or key material.

- `community.findMessage` finds an exact message in readable local channel storage, and `community.reply` chooses its
  channel and inline or threaded reply route while returning the published id and route.

- Channel handles expose `setSync`, `resetSync` and `syncStatus$` for independent current, live and historical message
  acquisition, with client/community `channelSync` defaults and shared foreground-aware catchup admission.

- Messaging and community administration writes accept an optional `signal` to cancel preparation while preserving
  existing return values and completing delivery after their first committed step.

- `groupThreads` in `/helpers` groups projected message rows into local threads with reply counts and millisecond
  activity ordering while preserving caller metadata.

- `attentionReasons` in `/helpers` selects mention, Role, reply and participated-thread attention from original message
  tags, current edited text and caller-supplied context without loading data or owning notification state.

- `effectiveRoleMentions` in `/helpers` applies current Role notification rules using caller-supplied standing Roles,
  author permissions and ban state.

- `standingRoles(state)` in `/helpers` and `community.standingRoles$` select verified current Roles without copying
  authority filtering into apps.

- `channel.pinEntry(id)` builds a pin proof from a locally visible message or threaded reply without exposing channel
  keys.

- `ConcordMessageDraft.roles` preserves Role mentions in every draft store and sends them through `sendMessage`.

- `admin.createChannel` accepts a `topic` option of at most 1024 UTF-8 bytes in the channel's first edition.

- `messageWindow$` and `timelineWindow$` take a `since` option (unix seconds) that reads only messages created at or
  after that time and stops the local store scan there, so catching up costs only what is new.

- Channel writes (`sendMessage`, `replyToThread`, `react`, `editMessage`, `deleteMessage`, and the community `messaging`
  equivalents) now resolve to the published rumor id instead of nothing, as `sendEvent` already did.

- `concord watch` is now a resumable wake-up feed for agents: it survives daemon restarts without losing or repeating
  messages, filters to what concerns you with `--for-me` (mentions, Role mentions, replies, your threads, reactions),
  narrows by channel or thread, and can block until the next event with `--once`, `--cursor` and `--timeout`.

- `concord message send`, `message edit` and `thread` posts resolve `@name`, `@npub` and hex-pubkey mentions of members
  and `@Role` mentions from a locally indexed member directory, and read commands show authors and mentions by name.

- `sendMessage` takes a `roles` option to mention Roles by id, written as role tags beside text that names each Role.

- The CLI can now run directly from a GitHub checkout URL with `cli/run.ts` or as a standalone executable built with
  `deno task cli:compile`, including automatic background daemon startup.

- New `@applesauce/concord-cli` package: a `concord` command backed by a per-identity background daemon that keeps a
  `ConcordClient`, its signer (local key or NIP-46) and SQLite storage alive, for creating, joining, messaging, inviting
  and moderating communities and managing your public profile and community nicknames from a terminal or an agent, with
  `--json` output; see the Command line guide.

### Fixed

- `concord media get` no longer prints a downloading line for an attachment whose host the network policy refuses, and
  the `message send --reply-to` hint for a thread message now quotes community and channel names that need it.
- `concord community info` (and `community.relays$`) no longer lists a community's relays differently after a restart
  that lets the client adopt relays its network policy used to refuse than after a fresh join.

- `concord message list` and the other human message views no longer show the file URLs a message with attachments
  carries as its text; `--json` content is unchanged.

- Uploads now see a Blossom server list (kind 10063) the user published from another app without a restart:
  `community.resolveUploadTargets()` and file sends ask relays for the user's newest list each time, use a cached list
  at once, and stop waiting as soon as relays answer without one.

- `onUploadProgress` from `sendMessage` and `community.reply` now reports each file's phase once, even when the uploader
  also announces the phase the library already reported.
- `concord message send --file` and `concord reply --file` report each file's encrypting and uploading once and in
  order, fail with a hint before encrypting anything when there is no upload server, and report every server refusing
  the files with an error naming them instead of `INTERNAL`: the new `REFUSED` code when retrying would be refused
  again, `TIMEOUT` when the servers were unreachable or failed with server errors; uploads never follow redirects.

- `concord message send --file` and `concord reply --file` now upload to Blossom servers that refuse the BUD-06 upload
  check or the unpadded authorization token, such as flower-cache and `nak serve --blossom`.

- `concord daemon restart` now starts a usable replacement even when the previous daemon takes time to shut down.
- `concord watch` reconnects when the daemon replaces its client in-process (a `config set` reload or a signer change)
  instead of silently watching the disposed one, and never resumes a cursor across signers: `watch` takes a `signer`
  parameter, saved cursors record the signer they belong to, and the CLI starts the cursor over when the daemon's
  identity changed.

- Community-level `messaging.replyToThread`, `react`, `editMessage` and `deleteMessage` now reject a full rumor target
  whose `channel` tag names a different channel before anything is signed, matching the channel-handle guard, while
  bare-id and `{ id, kind }` edit targets keep publishing without a cross-channel lookup.

- Invite previews and joins now always read bundle expiry in Unix milliseconds; Invite List entries and `expiresAt` API
  fields remain in Unix seconds.

- Resident and window envelope views preserve `beforeProtocol` paging boundaries when applying committed updates.

- Fresh bundle and Direct Invite recovery, including upgraded saved memberships without retirement history,
  conservatively retire creator links older than the acquired root epoch and preserve that floor through ordinary
  refoundings.

- `banMembers(..., { refound: true })` checks held private-channel rotation authority and access before publishing the
  ban or stripping roles.

- `banMembers(..., { refound: true })` always blocks older invite links from receiving fresh keys, preserving that
  protection across retries, late evidence and restarts.

- Refounding installs the initiator's confirmed private-channel successors before completing, without requiring a relay
  echo.

- `admin.refound()` also rotates held legacy private-channel keys to evidenced channel-role holders and recorded
  explicit deliveries, excluding banned members.

- Rekey helpers validate severing marks and preserve them across chunk replacements so callers can identify rotations
  that retire older invite links.

- Envelope views filtered by `hasHeldSource` withdraw unconfirmed rows while reconciling updates from receipt-less
  storage adapters.

- Membership activity reconciles rejected committed updates instead of reporting stale ready state after a storage
  revision gap or resident-budget overflow.

- Channel windows retry stale local reads with capped backoff during sustained shared-storage changes without waiting
  for another message in that channel.

- Plane publications, including channel messages and community creation recovery, proceed after the first relay accepts
  while remaining relay sends stay owned for drainage and delivery tracking.

- `client.createNewCommunity` keeps setup private until confirmed and resumes interrupted creation with its saved
  identity and publications on the next start instead of listing an incomplete community.

- `client.leave` can remove a dissolved community while retaining verified dissolution evidence to reject stale
  invitations and rejoining after cleanup or restart.

- Community startup dispatches current authority acquisition before bulk catchup without waiting for every relay, and
  `historySync: "off"` stops new predecessor message reads after epoch transitions while admitted writes drain.

- Community and private channel live subscriptions now ask relays only for new gift wraps instead of re-downloading each
  plane's full history every time they open, which cut redundant startup traffic and relay load.

- Your own channel messages, Control changes and Guestbook entries that failed to publish, or reached only some relays,
  are now re-sent unchanged to the missing community relays (with backoff, on reconnect and after restart) instead of
  staying local, which also stops other members seeing gaps in role and invite history.
- Role, Grant, overwrite and kick writes no longer fail with "channel policy mutation requires settled Control evidence"
  while only an unrelated entity (such as a member's invite registry) is waiting on missing history.
- `admin.activateRolesV2()` now stops an in-flight migration when its source Roles, Channels, epoch or verified state
  changes.

- The CLI's `concord status --watch` now asks its watch stream for status changes, so it keeps printing client and
  community phase updates after the initial snapshot instead of falling silent.

## 0.3.0 - 2026-11-30

### Breaking Changes

- `channelViews$` and `channels$` now emit channels in sidebar order instead of fold order.
- Public diagnostic streams, callbacks and types are removed; use action rejections and operation-specific status
  streams for current failures and recovery.
- Explicit list saves, invite refreshes and creation, dismissals, expiration purges and unbans now reject failed work;
  optional membership-list synchronization remains visible on `communityListStatus$`.
- Message and plane publication now await relay outcomes and reject with `ConcordPublicationError` identifying the rumor
  and wrap, while local echo remains immediate.
- Public `BehaviorSubject` state streams become read-only `ValueStream`s, preserving subscriptions and `.value` but
  removing `.next()`, and `community.state$` must be updated through action APIs.
- `ExtraRelays` moved from `@applesauce/concord/helpers` to `@applesauce/concord/client` (and the root barrel), so
  update its import path; `ExtraRelaysOption`, `toRelaysObservable` and `sameRelaySet` stay in helpers.
- Community and private-channel `start()` and `"live"` indicate usable current reads, with no second `"live"` emission
  when authority settles; use `syncCoverage$` for coverage and `authoritative$` or `can$()` for permissions.
- Control edition APIs now use `EditionVersion`: safe counters remain numbers and larger counters are exact decimal
  strings, so use `BigInt(version)` for arithmetic across the full range.
- `Role` now covers both legacy positions and Roles v2 rank keys; narrow the role before reading `position` or `scope`,
  and publish Roles v2 Control edits through `community.admin` rather than `publishToPlane`.
- Replace `databaseFactory` and raw plane stores with `envelopeDatabaseFactory` and the channel timeline APIs.
- Use `community.admin` and `community.messaging` or channel handles instead of flat administration and messaging
  aliases.
- Move community pin queries, pin updates and private-channel leave calls to `channel.getPins()`,
  `channel.observePins()`, `channel.pinList()`, `channel.setPins()` and `channel.leave()`.
- `community.receiveChannelKeys()` now resolves asynchronously, after the new keys are durable.
- After a fork correction, inherited private keys remain readable, but writes require verified current-branch
  authorization.
- Standalone `ConcordPrivateChannel` replaces rumor stores with `partition` and `commitRemoval`, separate authority
  options with `authority`, and `prepareKeyChange` with `commitKeyChange` (`onKeyChange` is deprecated).
- Private channels announce stored messages on `admission$` instead of the removed `onChannelInput` option, and the
  unused `onRemoved` option is gone (watch `phase$` for `"removed"`).
- `SyncSigners` no longer includes `addSecretKey`.
- Custom `SyncContext` and `ChannelSyncContext` integrations must replace `alive`/`onCancel` with `signal` and the
  separate AUTH callback with `signers.onAuthRequired`.

### Added

- Channel categories and sidebar ordering are available through `community.categories$`, `arrangement$`,
  `admin.createCategory()`, `moveChannel()`/`moveCategory()` and `/helpers` ordering utilities.
- Channel permission UIs can use `channelOverwrites$`, `channelSync$`, `rolesV2$`, `channelPermissions$()` and exported
  category, rank-key and permission types and constants.
- `admin.createChannel()` and `createCategory()` append to fully positioned groups by default, accept an explicit
  `position`, and sidebar moves report partial completion through `SidebarMoveError`.
- Community and private-channel NIP-77 synchronization reuse retained envelope IDs across relays and restarts, including
  progress persisted before an interrupted synchronization.
- Optional historical synchronization remembers finished attempts in the envelope database across restarts, and
  `community.retryHistory()` schedules a fresh pass without deleting retained messages.
- Community List seeds now recover accessible historical epochs concurrently with current startup, with local key
  caching, reinvitation-gap support, a standalone `ConcordCommunity` `seed` option, and `historySync: "off"` opt-out.
- `ConcordClient.id`, `client.log` and `community.log` expose scoped debugging, with automatic client-instance and full
  community-ID namespaces for library and application logs.
- A shared crypto backend API in `/helpers` configures signing, verification, key derivation and media implementations.
- Operation-specific status streams expose current failures and recovery, including `ingestionStatus$`,
  `expirationStatus$`, `cleanupStatus$` and `communityListStatus$`.
- Process-wide plane-key caching supports custom caches and derivation through `setGroupKeyCache()`,
  `createGroupKeyCache()` and `setGroupKeyDeriver()` in `/helpers`.
- `foldControl()` accepts `{ nowMs }` as its fourth argument for reproducible time-dependent folds.
- `Envelopes` provides account-scoped memory, IndexedDB and SQLite databases, custom backends through
  `createEnvelopeDatabase()`, and configurable per-community, channel and author retention.
- Custom `ConcordEnvelopeDatabase` backends implement `inventory()` for retained wrap lookups, and
  `EnvelopeSourceAdmission` describes verified sources in envelope projections.
- Envelope `view$` combines stored rows with loading progress in `"window"`, `"resident"` or `"evidence"` mode, and
  `changes$` identifies additive-only updates.
- `community.view$` emits material and derived state together, while `usable$` and `authoritative$` distinguish current
  reads from settled authority.
- `ConcordCommunity.removed$` reports removal by refounding, replacing the deprecated `onRemoved` option.
- Community and private-channel `drain()` let apps await admitted writes after disposal before deleting external
  database partitions.
- Communities using Roles v2 support rank keys, channel and category permissions, sealed decisions, and restricted
  posting with writer certificates.
- `ConcordChannel.ephemeral$` receives verified typing and voice signals without retaining them in history.
- Client and engine `historySync` options default to background message backfill with an `"off"` opt-out.
- Community `syncCoverage$` reports per-author storage outcomes, ingestion counts and routing failures.
- `createGenesisAnchorTracker()` supports incremental genesis-anchor verification.
- `shouldAdoptRotation(existing, candidate)` in `/helpers` reports whether a rekey should replace the held key, using
  the same rule the client applies to root and channel rotations.
- `ConcordPrivateChannelOptions.now` lets a standalone private channel judge time-limited evidence against your own
  clock instead of the wall clock.

### Changed

- Faster plane-key derivation and a shared cache of 32,768 keys reduce startup and synchronization work.
- Community synchronization starts from accepted current keys and resolves required older control evidence without
  waiting for guestbook or message backfill, keeping current reads independent of gaps in older held keys.
- The Community List syncs oldest and current key snapshots; intermediate keys stay local and other devices can recover
  available history from the oldest snapshot without delaying current reads.
- Making a private channel public keeps its existing holders' private-era message history without retaining private
  posting keys.

### Fixed

- Community and Community List synchronization preserve author filters when fetching missing events so relays can
  enforce author-based authentication.
- `admin.editChannel()` clears `category`, `position` or `topic` when given `null`, and channels now expose typed,
  validated `topic`, `position` and `category` fields on every community, so a malformed value reads as absent.
- Updated Applesauce dependencies prevent concurrent relay authentication attempts and stale challenges from disrupting
  community synchronization.
- Envelope storage and synchronization queue received work by default instead of rejecting download bursts, avoiding
  local-capacity failures that force reconciliation to fall back to downloading history again.
- Channel timelines refresh after membership changes during startup instead of remaining empty after a superseded read.
- Community writer reads authenticate with delivered writer capabilities before the first local publication, and private
  scoped reads use the same key holder for lookup and relay authentication.
- Community and private-channel live subscriptions isolate read-only stream addresses so relay AUTH refusals do not
  interrupt other streams whose signing keys are held.
- `members$` retains activity-derived members during history-preserving storage updates instead of briefly removing and
  restoring them.
- Channel timelines consistently hide restricted messages during concurrent updates and avoid reloads for unrelated
  channels, relay observations and readiness-only changes.
- Envelope views and retained-message queries reduce database reads during cached startup and history loading.
- Community synchronization uses NIP-77 on supporting relays again to avoid downloading retained events.
- `foldControl()` and community startup reuse verified evidence to reduce processing for large rosters and grant
  histories.
- Debug logs summarize failures and rotation decisions instead of dumping objects.
- Community and private-channel reads progress alongside slow relays and background history, including when sharing an
  `EventStore`.
- `metadata$` and `channels$` update as missing evidence arrives during startup while `authoritative$` tracks settled
  authority separately.
- `syncCoverage$` reports incomplete pagination separately from transport failures and keeps incomplete reads retryable.
- Synchronization, Community List reads and private-channel recovery stay responsive during incoming message bursts.
- Channel timelines emit promptly during sustained traffic, while `messages$`, `lastMessage$` and `pins$` avoid
  redundant updates and unnecessary history scans.
- Automatic Pin List upkeep handles retired messages without rewriting pins incorrectly or stalling verification.
- A community joined into a running `ConcordClient` starts from the latest `extraRelays` value instead of waiting for
  the next emission.
- Community leave and removal consistently clean up local data in managed and standalone clients, retaining failures for
  recovery.
- Community startup and joining progress from verified current state without waiting for silent relays or unrelated list
  reads.
- Owner-authorized root rotations can advance from one decryptable delivery chunk while removal still requires a
  complete proof, and unresolved delegated rotations remain recoverable with message history disabled.
- Required-ack publication throws `PublishedLocalEchoError` when a relay accepted the event but local retention did not
  settle, so apps can distinguish it from relay refusal.
- Community membership observations retain accepted historical activity until a complete successor snapshot omits it,
  without counting readable messages from a losing branch.
- Private channel grant delivery keeps a member's inbox relays found within the lookup window instead of falling back to
  the community relays when another relay stays silent.
- Public and private channel history no longer applies permanent writer take-backs from provisional startup state.
- Rotated communities keep Control caches separate across forks so stale permissions do not carry onto the winning
  branch.
- Verified stream events remain readable when their signed rumor omits its ID.
- `admin.refound()` recognizes its own received rotation and resumes pending publication without mistaking that progress
  for a competing state change.
- Background history can recover messages from channels that were public in a held epoch without changing the current
  channel list or delaying readiness.
- Cached channel messages preserve their verified source across restarts so messages dated after that source's
  retirement are no longer shown.
- Private-channel rekeys use the same verified retirement timestamp for both the publishing device and recipients.
- Fork corrections preserve current access until replacement evidence is verified, without retaining losing-branch
  permissions or dropping unresolved authority requirements.

## 0.2.0 - 2026-11-18

### Added

- Community and channel `editMessage` and `replyToThread` now accept custom emoji definitions, including thread reply
  drafts.
- `ConcordCommunity.privateChannelStatus$` exposes sync, connection, epoch and error snapshots for active private
  channels.
- `channel.media.load` and `community.media.readImage` verify encrypted downloads, with optional encrypted caching
  through `mediaFactory` and download policies through `mediaTransport`.
- `client.retryStorageCleanup()` and `community.retryStorageCleanup()` retry failed local deletions while preventing
  affected storage from reopening.
- `ConcordCommunity.relays$` exposes the current transport relay set, including extra relays and migration overlap.
- `decryptionCache` lets clients reuse decrypted Community and Invite Lists across sessions, with optional cache support
  on list casts and unlock helpers.

### Changed

- Leaving or losing access to a private channel, deleting it, or making it public now erases its cached messages and
  media instead of retaining them until community leave.

### Fixed

- `ConcordClient` restores newer Community List memberships without letting older removals delete reinvited memberships
  or their saved data.
- Community startup and live key rotation preserve newer keys when loading older history, keeping recent channel
  messages available.
- `ConcordClient.joinByLink()` rejects unauthenticated invite and revocation events and allows time for relay
  authentication approval.
- Direct Invite delivery verifies recipient relay lists and consistently selects between lists with the same timestamp.
- Private-channel `status$` releases relay observers on unsubscribe and disposal, including subscriptions made after
  disposal.
- `admin.editMetadata({ relays })` updates community and channel connections, saved relay settings, connection status
  and new invite bundles reactively.
- `communityListDirty$` no longer flags unchanged memberships restored at startup, while auto-save still recovers
  unsaved membership and key updates.

## 0.1.0 - 2026-11-17

First public release for application integration and testing.

### Added

- `ConcordClient` creates, joins and restores encrypted Nostr communities with reactive community, channel and
  membership state.
- Community and channel APIs support chat, forums, replies, reactions, edits, attachments, pins and disappearing
  messages.
- Invite APIs support shareable links, private-channel access and Direct Invites.
- `community.admin` manages metadata, channels, roles, permissions, moderation and community key rotation.
- `KeyValue`, `Databases`, `Drafts` and `Media` expose pluggable storage, persistent composer drafts and media uploads.
- Typed diagnostics, explicit disposal and configurable relay connections support application lifecycle management.
- Six public entrypoints provide the client, casts, factories, operations and protocol helpers as Deno-native TypeScript
  on JSR.
- Consumer guides cover setup, messaging, invites, administration, storage and audio/video primitives.
