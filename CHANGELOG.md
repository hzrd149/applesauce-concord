# @applesauce/concord

## Unreleased

### Added

- `sendMessage` takes a `roles` option to mention Roles by id, written as role tags beside text that names each Role.

- The CLI can now run directly from a GitHub checkout URL with `cli/run.ts` or as a standalone executable built with
  `deno task cli:compile`, including automatic background daemon startup.

- New `@applesauce/concord-cli` package: a `concord` command backed by a per-identity background daemon that keeps a
  `ConcordClient`, its signer (local key or NIP-46) and SQLite storage alive, for creating, joining, messaging, inviting
  and moderating communities and managing your public profile and community nicknames from a terminal or an agent, with
  `--json` output; see the Command line guide.

### Fixed

- `admin.activateRolesV2()` now stops an in-flight migration when its source Roles, Channels, epoch or verified state
  changes.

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
