# @applesauce/concord

## Unreleased

### Breaking Changes

- Client `communities$`, `phase$`, `directInvites$` and `communityListDirty$`, community `phase$`, `epoch$`, `error$`
  and `syncCoverage$`, private-channel `phase$` and `epoch$`, and `ConcordInviteManager` `event$`, `entries$`, `live$`,
  `revoked$` and `dirty$` are now read-only `ValueStream`s (an `Observable` with `.value`) instead of
  `BehaviorSubject`s, so stop calling `.next()` on them; subscribing and `.value` work as before.
- `ExtraRelays` moved from `@applesauce/concord/helpers` to `@applesauce/concord/client` (and the root barrel), so
  update its import path; `ExtraRelaysOption`, `toRelaysObservable` and `sameRelaySet` stay in helpers.
- Community and private-channel `start()` and `"live"` now mean usable current reads rather than complete relay
  coverage, and community `phase$` no longer emits `"live"` a second time when authority settles, so watch
  `syncCoverage$` for coverage and `authoritative$` or `can$()` for settled permissions.
- Control edition APIs now use `EditionVersion`: safe counters remain numbers and larger counters are exact decimal
  strings, so use `BigInt(version)` for arithmetic across the full range.
- `Role` now covers both legacy positions and Roles v2 rank keys; narrow the role before reading `position` or `scope`,
  and publish Roles v2 Control edits through `community.admin` rather than `publishToPlane`.
- Replace `databaseFactory` and raw plane stores with `envelopeDatabaseFactory` and the channel timeline APIs.
- Use `community.admin` and `community.messaging` or channel handles instead of flat administration and messaging
  aliases.
- Move community pin queries, pin updates and private-channel leave calls to `channel.getPins()`,
  `channel.observePins()`, `channel.pinList()`, `channel.setPins()` and `channel.leave()`.
- `community.state$` is read-only; update community data through the administration, messaging and channel APIs.
- `community.receiveChannelKeys()` now resolves asynchronously, after the new keys are durable.
- After a community fork correction, inherited private keys remain readable but writes require a locally created or
  verified current-branch rekey capability, whose authorization is preserved in account storage.
- Standalone `ConcordPrivateChannel` now takes a scoped envelope `partition` and a `commitRemoval` callback instead of a
  rumor store, one `authority` value stream (`PrivateChannelAuthority`) instead of the separate `material`,
  `isAuthorized`, `canRemoveSelf`, `verifyVac`, `canManageMetadata`, `canModerate` and `authorityChanges` options, and
  `commitKeyChange` instead of the removed `prepareKeyChange` (`onKeyChange` still works but is deprecated).
- Private channels announce stored messages on `admission$` instead of the removed `onChannelInput` option, and the
  unused `onRemoved` option is gone (watch `phase$` for `"removed"`).

### Added

- `foldControl()` accepts a fourth `{ nowMs }` argument (`ControlFoldOptions`) so a Control fold that includes channel
  Writers ledgers is reproducible for a given time instead of reading the wall clock.
- `Envelopes` provides account-scoped memory, IndexedDB and SQLite message databases for `envelopeDatabaseFactory`, and
  `Envelopes.createEnvelopeDatabase()` builds one on your own storage engine, which then only implements the small
  `Backend`/`Transaction` table interface.
- Envelope database factories and `MemoryEnvelopeDatabase` accept a `retention` option that changes the held-message
  limits in `Envelopes.DEFAULT_RETENTION_POLICY` per community, channel and author.
- Envelope stores and partitions read stored rows through `view$`, which emits the rows and their loading progress
  together in `"window"`, `"resident"` or `"evidence"` mode.
- Envelope database `changes$` events carry `additive: true` when a change can only add rows, so readers can keep
  results computed while it happened.
- `community.view$` emits material and derived state together, while `usable$` and `authoritative$` distinguish current
  reads from settled authority.
- `ConcordCommunity.removed$` emits once when a Refounding excluded the user and the community shut itself down,
  replacing the now-deprecated `onRemoved` option (whose `false` result still keeps local data).
- Community and private-channel `drain()` let apps await admitted writes after disposal before deleting external
  database partitions.
- Communities using Roles v2 support rank keys, channel and category permissions, sealed decisions, and restricted
  posting with writer certificates.
- `ConcordChannel.ephemeral$` receives verified typing and voice signals without retaining them in history.
- Client and engine `historySync` options default to background message backfill with an `"off"` opt-out.
- Community `syncCoverage$` reports per-author message outcomes once storage writes settle, plus ingestion counts
  separating retained, rejected and duplicate messages and routing failures.
- `createGenesisAnchorTracker()` checks Control Plane events for the genesis anchor one at a time, so a streaming read
  can stop at the first anchor.
- `shouldAdoptRotation(existing, candidate)` in `/helpers` reports whether a rekey should replace the held key, using
  the same rule the client applies to root and channel rotations.
- `ConcordPrivateChannelOptions.rotationDiagnostics` accepts any object with `next`, not only a `Subject`.

### Changed

- Community synchronization starts from accepted current keys and resolves required older control evidence without
  waiting for guestbook or message backfill, keeping current reads independent of gaps in older held keys.
- The Community List syncs oldest and current key snapshots; intermediate keys stay local and other devices can recover
  available history from the oldest snapshot without delaying current reads.
- Making a private channel public keeps its existing holders' private-era message history without retaining private
  posting keys.
- Manual `SyncContext` and `ChannelSyncContext` values are built from the exported `SyncTransport`, `SyncCancellation`,
  `PlaneIngress` and `EpochWalkInputs` parts, cancel through an `AbortSignal` in `signal` (deprecating `alive` and
  `onCancel`), and answer relay AUTH through `signers.onAuthRequired`, whose narrower `SyncSigners` type omits
  `addSecretKey` (the separate `onAuthRequired` field is deprecated).
- Community `diagnostics$` now stays open after `dispose()` until a leave's or removal's local-data cleanup and already
  accepted work have settled, so late failures still arrive there, and the `onDiagnostic` option is deprecated in favour
  of subscribing.

### Fixed

- `community.authoritative$` no longer briefly drops to `false` after each of your own Control writes or relay echoes of
  them, so back-to-back `community.admin` calls (and `admin.refound()` right after other admin changes) no longer fail
  with "community authority is still synchronizing".
- `community.admin.setChannelPrivacy(channelId, true)` no longer fails with "private channel rotation history is
  incomplete" when one configured relay is offline or silent; it proceeds from the relays that answered once the
  unresponsive one times out, and still refuses when no relay could be read.
- A private channel made public keeps its private-era history readable even when the change arrives while the community
  is still starting up or is quickly followed by another channel edit.
- Private channel key rotation no longer re-reads without limit while rekey evidence keeps changing; it backs off, stops
  on disposal, and waits for the next change instead of spinning.
- Communities holding more than 64 private channels now open every one of them at startup instead of leaving the extra
  channels closed until a later Control change.
- A `ConcordCommunity` whose construction throws now closes its envelope database handle and stops the services it had
  already started, so a client retrying a failed join or restore no longer leaks storage connections.
- Channel timelines (`timeline$`, `timelineWindow$`, `messages$`) keep emitting while new messages arrive continuously
  and show retained messages much sooner after a community starts or catches up.
- Open channel `messages$` and chat timeline models no longer recompute every second; they re-check only when a held
  message or Edit expires, and edits and deletions are matched per message without rescanning the whole history.
- Channel `messages$` and `lastMessage$` suppress equivalent updates while preserving message, edit and visibility
  changes.
- Channel `pins$` no longer recomputes on every ordinary chat message, and community startup no longer reads the whole
  cached Control history to restore verified floors.
- Automatic Pin List upkeep no longer drops or rewrites a pin based on channel messages that a newly accepted rotation
  has retired, and no longer stalls on a channel whose pins could not be verified once such a retirement happens.
- A community joined into a running `ConcordClient` starts from the latest `extraRelays` value instead of waiting for
  the next emission.
- Leaving or being removed from a community runs the same local-data cleanup whether it runs inside `ConcordClient` or
  standalone, attempting every stored key and reporting all failures together.
- Communities no longer report `storage-cleanup` diagnostics for membership-history reads cut short by their own
  disposal.
- Community startup, history checks and channel access reuse derived keys instead of recomputing them, shortening
  startup for communities with many channels or long histories.
- Cold community startup rebuilds long retained Control histories faster while continuing to process live updates.
- Community startup serves verified current state and follows an owner-signed successor without waiting for silent
  relays to finish.
- Joining a new community settles root authentication on the first genesis anchor instead of waiting for every relay,
  and client `start()` runs the legacy Community List import and Invite List reads beside the fragment read rather than
  one after another.
- Community authority checks, history sync and the Direct Invite inbox no longer re-verify and re-decrypt the same gift
  wraps on every pass, and a burst of Community List fragment arrivals is unlocked and adopted once.
- Community rekey checks reuse successful signer decryptions within the client session without reusing authority
  decisions.
- IndexedDB rumor databases and retained channel stores now load only the newest rows a limited query needs, and
  addressable lookups read one coordinate instead of every version from that author.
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
