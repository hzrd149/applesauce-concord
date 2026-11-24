# @applesauce/concord

## Unreleased

### Added

- Envelope database `changes$` events carry `additive: true` when a change can only add evidence (a new arrival, a
  relay-only observation, or a first judgment of a row never admitted as history), so readers can keep results that
  overlapped it.
- `Envelopes.ConcordEnvelopeStore.view$` and `ConcordEnvelopePartition.view$` take a `mode` (`"window"`, `"resident"` or
  `"evidence"`) and emit rows and their `hydration` together, replacing the now-deprecated `window$`, `resident$`,
  `residentEvidence$`, `residentEvidenceView$`, `hydration$` and `evidenceHydration$`.
- The memory, IndexedDB and SQLite envelope factories and `Envelopes.createEnvelopeDatabase` accept a `retention` option
  overriding some of the held-message caps in `Envelopes.DEFAULT_RETENTION_POLICY` (per community, channel and author),
  rejecting values that are not positive whole numbers.
- `createGenesisAnchorTracker()` checks Control Plane events for the genesis anchor one at a time, so a streaming read
  can stop at the first anchor.
- Communities using Roles v2 support rank keys, channel and category permissions, sealed decisions, and restricted
  posting with writer certificates.
- Community `syncCoverage$` includes ingestion counts separating confirmed channel retention, rejected inputs, duplicate
  wraps and routing failures.
- Client and engine `historySync` options default to background message backfill with an `"off"` opt-out, while
  community `syncCoverage$` reports per-author data-plane outcomes after storage writes settle, independently of live
  readiness.
- Community and private-channel `drain()` let apps await admitted writes after disposal before deleting external
  database partitions.
- `community.view$` emits material and derived state together, while `usable$` and `authoritative$` distinguish current
  reads from settled authority.
- `Envelopes` provides account-scoped memory, IndexedDB and SQLite factories for storing verified community evidence.
- `Envelopes.createEnvelopeDatabase(backend, identity)` builds a full message database on your own storage engine, which
  only implements the small `Backend`/`Transaction` table interface over the frozen `envelopeTableSchema` (versioned by
  `ENVELOPE_SCHEMA_VERSION`) instead of all of `ConcordEnvelopeDatabase`.
- `shouldAdoptRotation(existing, candidate)` in `/helpers` reports whether a rekey latch should take a candidate key,
  the same down-only rule the client applies to root and channel rotations.
- `ConcordChannel.ephemeral$` receives verified typing and voice signals without retaining them in history.
- `ConcordPrivateChannelOptions.rotationDiagnostics` accepts any object with `next`, not only a `Subject`.
- `ConcordCommunity.removed$` emits once when a Refounding excluded the user and the engine shut itself down, replacing
  the now-deprecated `onRemoved` option (whose `false` result still keeps local data).

### Breaking Changes

- Client `communities$`, `phase$`, `directInvites$` and `communityListDirty$` and community `phase$`, `epoch$`, `error$`
  and `syncCoverage$` are now read-only `ValueStream`s (an `Observable` with `.value`) instead of writable
  `BehaviorSubject`s, so code that called `.next()` on them must stop; subscribing and `.value` work as before.
- The exported `SyncRead` type now requires a `signal: AbortSignal` instead of the `alive` and `onCancel` callbacks, and
  `SyncCancellation` gains an optional `signal` beside its now-deprecated callbacks.
- Community `phase$` no longer emits `"live"` a second time when authority settles after reads are already live; watch
  `authoritative$` or `can$()` for that moment.
- Control edition APIs now use `EditionVersion`: safe counters remain numbers and larger counters are exact decimal
  strings, so use `BigInt(version)` for arithmetic across the full range.
- `Role` now covers both legacy positions and Roles v2 rank keys; narrow the role before reading `position` or `scope`,
  and publish Roles v2 Control edits through `community.admin` rather than `publishToPlane`.
- Community and private-channel `start()` and `"live"` signal usable current reads, not complete relay coverage; use
  coverage and permission observations separately.
- Replace `databaseFactory` and raw plane stores with `envelopeDatabaseFactory` and the channel timeline APIs.
- Use `community.admin` and `community.messaging` or channel handles instead of flat administration and messaging
  aliases.
- Move community pin queries, pin updates and private-channel leave calls to `channel.getPins()`,
  `channel.observePins()`, `channel.pinList()`, `channel.setPins()` and `channel.leave()`.
- After a community fork correction, inherited private keys remain readable but writes require a locally created or
  verified current-branch rekey capability, whose authorization is preserved in account storage.
- `community.receiveChannelKeys()` now resolves asynchronously, after the new keys are durable.
- `community.state$` is read-only; update community data through the administration, messaging and channel APIs.
- Standalone `ConcordPrivateChannel` takes a scoped envelope partition and a durable removal callback instead of a raw
  rumor store.
- `ConcordPrivateChannelOptions` takes community material and rotation, removal, vac, metadata and moderation authority
  as one `authority` value stream (a `BehaviorSubject<PrivateChannelAuthority>` works; its `canModerate` is the exported
  `ModerationAuthority` type) instead of the `material`, `authorityMaterial`, `isAuthorized`, `canRemoveSelf`,
  `verifyVac`, `canManageMetadata`, `canModerate` and `authorityChanges` options.
- Private channels announce stored inputs on `admission$` instead of the removed `onChannelInput` and
  `onDurableChannelEnvelope` options, and the unused `onRemoved` and `writerChat.onWriterVisibilityChanged` options are
  gone (watch `phase$` for `"removed"`).
- Private channels commit key changes only through `commitKeyChange`: `prepareKeyChange` is removed and `onKeyChange` is
  deprecated, still honoured as a persist-then-install commit.
- `ConcordPrivateChannel` `phase$` and `epoch$` are now read-only `ValueStream`s instead of writable `BehaviorSubject`s.

### Changed

- Community synchronization starts from accepted current keys and resolves required older control evidence without
  waiting for guestbook or message backfill, keeping current reads independent of gaps in older held keys.
- The Community List syncs oldest and current key snapshots; intermediate keys stay local and other devices can recover
  available history from the oldest snapshot without delaying current reads.
- Making a private channel public keeps its existing holders' private-era message history without retaining private
  posting keys.
- Manual `SyncContext` and `ChannelSyncContext` values are now composed from the exported `SyncTransport`,
  `SyncCancellation`, `PlaneIngress` and `EpochWalkInputs` parts, type `signers` as the narrower `SyncSigners` (only
  `get`, `register` and `onAuthRequired`, so read `addSecretKey` from your own `StreamSigners`) and answer relay AUTH
  through `signers.onAuthRequired`, making their `onAuthRequired` field optional and deprecated.
- `syncAuthors`, `syncEpoch`, `syncEpochs` and `syncChannelEpochs` take cancellation as an `AbortSignal` in the
  context's new `signal` field, deprecating `alive` and `onCancel` (still honoured).
- Community `diagnostics$` completes after `dispose()` only once a leave's or removal's local-data cleanup and the work
  it already accepted (publications, writer deliveries, hydration; at most about 10 seconds) have settled, so their
  failures still arrive there, and the `onDiagnostic` option is deprecated in favour of subscribing to it.
- `ConcordClient` subscribes to its `extraRelays` source once and shares it with its invite manager and every community
  it runs, so a community joined after an emission starts from the latest extras instead of waiting for the next one.

### Fixed

- Channel timelines (`timeline$`, `timelineWindow$`, `messages$`) keep emitting while new messages arrive continuously.
- Channel timelines (`timelineWindow$`, `messages$`) show retained messages much sooner after a community starts or
  catches up.
- Communities no longer report `storage-cleanup` diagnostics for membership-history reads cut short by their own
  disposal.
- Automatic Pin List upkeep no longer drops or rewrites a pin from channel evidence whose source a newly accepted
  rotation cutoff has retired, including an upkeep edition that was already being signed.
- Owner-authorized root rotations can advance from one decryptable delivery chunk while removal still requires a
  complete proof, and unresolved delegated rotations remain recoverable with message history disabled.
- Required-ack publication throws `PublishedLocalEchoError` when a relay accepted the event but local retention did not
  settle, so apps can distinguish it from relay refusal.
- Community membership observations retain accepted historical activity until a complete successor snapshot omits it,
  without counting readable messages from a losing branch.
- Cold community startup rebuilds long retained Control histories faster while continuing to process live updates.
- Open channel `messages$` and chat timeline models no longer recompute every second; they re-check only when a held
  message or Edit expires, and edits and deletions are matched per message without rescanning the whole history.
- Joining a new community settles root authentication on the first genesis anchor instead of waiting for every relay,
  and client `start()` runs the legacy Community List import and Invite List reads beside the fragment read rather than
  one after another.
- Community authority checks, history sync and the Direct Invite inbox no longer re-verify and re-decrypt the same gift
  wraps on every pass, and a burst of Community List fragment arrivals is unlocked and adopted once.
- IndexedDB rumor databases and retained channel stores now load only the newest rows a limited query needs, and
  addressable lookups read one coordinate instead of every version from that author.
- Private channel grant delivery keeps a member's inbox relays found within the lookup window instead of falling back to
  the community relays when another relay stays silent.
- Channel `pins$` no longer recomputes on every ordinary chat message, and community startup no longer reads the whole
  cached Control history to restore verified floors.
- Public and private channel history no longer applies permanent writer take-backs from provisional startup state.
- Rotated communities keep Control caches separate across forks so stale permissions do not carry onto the winning
  branch.
- Community startup serves verified current state and follows an owner-signed successor without waiting for silent
  relays to finish.
- Verified stream events remain readable when their signed rumor omits its ID.
- `admin.refound()` recognizes its own received rotation and resumes pending publication without mistaking that progress
  for a competing state change.
- Community rekey checks reuse successful signer decryptions within the client session without reusing authority
  decisions.
- Channel `messages$` and `lastMessage$` suppress equivalent updates while preserving message, edit and visibility
  changes.
- Background history can recover messages from channels that were public in a held epoch without changing the current
  channel list or delaying readiness.
- Cached channel messages preserve their verified source across restarts so messages dated after that source's
  retirement are no longer shown.
- Private-channel rekeys use the same verified retirement timestamp for both the publishing device and recipients.
- Community synchronization reconciles adjacent fork corrections without retaining losing-branch authority or discarding
  unresolved authority requirements.
- Historical fork corrections follow a verified continuation through the accepted current epoch before replacing
  community material, preserving current access while required evidence is unavailable.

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
