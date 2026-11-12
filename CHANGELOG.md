# @applesauce/concord

## Unreleased

### Breaking (major)

- Rotation adoption now follows Armada: a member adopts the lowest root it can decrypt even when a competing rotation
  excludes it (it still waits when its own signer failed to decrypt), and a lowest root announced with two control
  addresses resolves to the lower address instead of parking with `paired-control-conflict`.
- Outer gift wraps are stamped with the time of wrapping rather than the rumor's bind time, so `WrapOptions.created_at`
  now defaults to now.
- Invite links and bundles now keep `ws://` relays on non-loopback hosts, which Armada communities may use, and
  `parseInviteLink()` refuses an naddr that is not kind 33301 with an empty `d`.
- `ConcordCommunity.deleteMessage()` on someone else's message is now a moderator delete that needs MANAGE_MESSAGES and
  a higher rank than the author, and throws otherwise.
- Control editions at the same version now resolve by authority first (the owner, then the lower role position) and only
  then by the lower rumor id, matching Armada, so a staff edition no longer replaces the owner's at the same version and
  `CommunityState` heads can differ from earlier releases.
- The banlist now carries entries forward across versions, so an editor who does not outrank a banned member cannot lift
  that ban by leaving it out, and an unban no longer restores members whose Join or activity predates the ban.
- `admin.grantRoles()` refuses a non-owner editing their own Grant (Armada drops those editions), and the Control fold
  now drops metadata, channel and role editions whose names break the CORD-02 §6 caps instead of only refusing to write
  them.
- `InviteWatcher` is removed: read Direct Invites from `ConcordClient.directInvites$` (`pending`, `invites`, `all`,
  `dismissed`) and act on them with `readPendingDirectInvites()`, `unlockDirectInvite()`, `dismissDirectInvite()` and
  `restoreDirectInvite()`, which replace `directInviteWatcher`, `directInviteWatcher$` and `startDirectInviteWatcher()`.
- Dismissed Direct Invites are stored under `concord:direct-invites:<pubkey>:dismissed` for any client and can be
  matched by invite id as well as wrap id, there is no `lock()`, and the `invite-watcher-start` and
  `direct-invite-cursor-persist` diagnostic stages are gone.
- Invite bundles now write `expires_at` in Unix milliseconds as CORD-05 requires, so read a bundle's expiry with the new
  `getInviteBundleExpiry()` (Unix seconds, also accepting older seconds-valued bundles), `isInviteBundleExpired()` or
  `inviteBundleExpiryFromSeconds()` instead of comparing `bundle.expires_at` to `unixNow()`, while `createInvite`'s
  `expiresAt` and every other API field stay in seconds.
- Joining a community you have not joined before now authenticates the invite's `community_root` against the community's
  genesis edition and rejects with the new `CommunityRootUnverifiedError` (recording nothing) when no relay completes
  that read or the anchor is missing, so an offline join of an unseen community must be retried online.
- `joinByLink()` and `joinByBundle()` for a community you already hold reject with the new `HeldCommunityMismatchError`
  when the bundle names a different root, `control_pk` or epoch, and otherwise re-send your standing guestbook Join
  instead of publishing a new one.
- `validateInviteBundle()` now refuses a bundle without a `name`, and `decodeFragment()` refuses a fragment that names
  more than 3 relays or carries bytes after its token.

### Added (minor)

- Moderator deletes (kind 5 carrying the moderator's `vac` Grant citation) are honoured in `channelTimeline()` and sent
  by `deleteMessage()`, with `moderatorDeleted()` (models) for custom timelines.
- `parseVoicePresence()`, `activeVoiceParticipants()`, `VOICE_HEARTBEAT_MS` and `VOICE_STALE_MS` (helpers) read CORD-07
  call presence, including Armada's screen-share identities and raised hands.
- Invite bundles carry the community `banner` and `description` for join previews, and `readDirectInviteRumor()`,
  `inboxRelaysFrom()` and `inviteDeliveryRelays()` (helpers) expose the Direct Invite reading and delivery rules.
- `admin.setPause()`, `CommunityState.pause` and `activePause()` read and write Armada's community pause signal (vsk 12,
  `VSK.SIGNALS`, `signalLocator()`), and Refoundings keep it.
- `snapshotAuthorities()` (helpers) returns every held epoch's refounder, and `foldMembers()` accepts that set plus the
  new `CommunityState.bannedAt` map.
- `/helpers` exports `hasGenesisAnchor()` and `/client` exports `bundleMatchesHeld()`, the checks behind root
  authentication and the held-community guard, for apps that accept invites without `ConcordClient`.

- `ConcordClient` reads Direct Invites through an `applesauce-extra` `GiftWrapReceiver`, exposed as `giftWrapReceiver`,
  and accepts an app's own receiver as the `giftWrapReceiver` option (for example one shared with a NIP-17 messages
  client) or settings for its own as `giftWrapReceiverOptions`; read failures are reported as `direct-invite-receive`.
- `ConcordDirectInvitesModel` (models) and `getDirectInviteRumor` (helpers) fold Direct Invites from any store of gift
  wraps, including invites sent without the `k` index tag once another reader has decrypted them.
- `ConcordClient.createNewCommunity`, `joinByLink`, `joinByBundle` and `leave` reject with
  `ConcordClientNotStartedError` and change nothing before `start()` or after `stop()`, so start the client before
  changing memberships.
- A disposed `ConcordClient` cannot be restarted: `start()`, membership changes, `unlockCommunityListFragments()` and
  the Direct Invite methods reject with `ConcordClientDisposedError` (a subclass of `ConcordClientNotStartedError`), so
  create a new client instead.
- A `ConcordClient.start()` that rejects, for example when the signer's `getPublicKey` fails, leaves the client stopped
  so the next `start()` runs normally, and a `start()` cut short by `stop()` or `dispose()` reads and publishes nothing
  afterwards.
- `joinByBundle()`, `joinByLink()` and `leave()` calls for one community take effect in the order you make them, and
  calls still queued when `stop()` or `dispose()` runs reject at once and never prompt the signer in a later lifecycle.
- A join or create that rejects after recording the membership, for example because the signer declines your Join, keeps
  the membership and still saves your Community List, and joining a community you already joined re-publishes your Join,
  so retrying finishes a failed join.
- `ConcordClient.diagnostics$` and `ConcordCommunity.diagnostics$` report background failures as typed
  `ConcordDiagnostic` values with a `stage` label, such as `community-list-save` or `duty-exhausted`, instead of
  printing to the console, while text logs stay available through the `applesauce:concord` logger.
- Messages and other background publishes (channel rekeys and grants, invite bundles and the Invite List) that no relay
  accepts are reported on `diagnostics$` as `plane-publish` or their own publish stage with a `RequiredPublishError`
  holding each relay's response, not only when the relay pool throws.
- A later `ConcordInviteManager.save()` republishes an Invite List that no relay accepted, tombstones included, and
  `dirty$` turns back to `true` after such a publish so you know to call `save()` again.
- `ConcordClient` syncs your Community List as kind 33302 fragments with scoped writes, size-based splitting and
  complete-list repacks, reads legacy kind 13302 lists without ever writing them, and `/helpers` exposes the wire codecs
  `encodeCommunityListFragment`, `decodeCommunityListFragment`, `encodeCommunityListSnapshot` and
  `decodeLegacyCommunityList`.
- `ConcordClient.memberships$` and `memberships()` report your live memberships, tombstones, how complete the relay copy
  is, whether a fragment is locked and whether a save is held, replacing the deprecated read-only `communityList$` and
  `CommunityListFactory`.
- `ConcordClient.communityListStatus$` and `ConcordCommunityListSync.status$` report whether the Community List is
  unknown, confirmed empty, partial or complete and whether a save is pending.
- Joins and leaves made while no relay has completed the Community List read, or while the newest fragment is locked,
  apply locally and are published once a read completes, through a bounded background retry or the next `start()`, so an
  offline device never overwrites another device's list.
- An exhausted Community List read retry is reported once as `duty-exhausted` and restarts on the next membership call,
  unlock, save, `start()`, relay-set change or another device's fragment, and a save interrupted by another device or a
  newer local change runs again on its own.
- Standalone `ConcordCommunityListSync` users get the same protection with `requireCompletedRead`, `beginRead()`,
  `markReadComplete(token)`, `clearReadEvidence()`, `unreceived` and `clearPending()`, and writes before a completed
  read reject with `CommunityListUnknownError`.
- `client.communityListSync.write()`, `repack()` and `receive()` run in turn with the client's other Community List
  work, and `write()` and `repack()` reject with `ConcordClientNotStartedError` or `ConcordClientDisposedError` when the
  client is not started or stops before they run.
- `ConcordClient` stores verified Community List fragments in `storage` under `concord:list-fragments:<pubkey>` and
  restores them, still locked, after a restart (reporting `fragment-restore` and `fragment-persist`), and
  `ConcordCommunityListSync` gains `restore()`, `locked`, `locked$` and the `persist` and `onDiagnostic` options.
- Community List repacks keep a complete list at every step and an interrupted repack is repaired later (reported as
  `community-list-repair` and `community-list-residue`), with `CommunityListFragments.residue`, `dormantResidue`,
  `duplicateResidue`, `documentAll` and `ConcordCommunityListSync.abandon()` for standalone use.
- List-level fields written by another client are kept on the first fragment and never copied onto others (reported as
  `fragment-extension-retained` while they cannot move yet), through `CommunityListFragments.strandedExtensionKeys` and
  an optional `scoped` parameter.
- `communityListDirty$` returns to `false` once a held save is published or the relay copy already matches, and with
  `autoSaveCommunityList` off a held join or leave is still published once the read completes or
  `unlockCommunityListFragments()` decrypts the fragments it waited for.
- Encrypted Community Lists carry complete key history and staff signing keys across devices, `mergeCommunities` picks
  between equal-epoch snapshots deterministically while keeping held staff keys, and standalone communities can persist
  new key material through `onMaterialChange` before it is used.
- Importing only `/operations` sets up Community List and Invite List encryption, so `modifyCommunityList` and
  `modifyInviteList` work without importing another barrel.
- Community Chat sends and timelines enforce disappearing-message timers with `setMessageExpiration` notices, judging
  each message by its own signed expiry, so a relay-facing expiration tag that was tampered with can neither hide nor
  keep a message.
- `wrapForTarget` and every community send keep the send time recorded when a message, membership event or snapshot is
  built, and rotations keep the time their rekey chunks were built, so quick successive sends keep their order, and a
  timed message whose timer ran out before its wrap was finished, even while a slow signer was answering, is refused
  with `MessageAlreadyExpiredError`.
- `MessageAlreadyExpiredError` is exported from the root and `/client` as well as `/helpers`, so apps can catch it from
  every send method with one `instanceof` check.
- `purgeExpiredMessages()` removes expired messages from every channel the community still lists, including persistent
  stores not opened this session, private channels you hold or left and older key epochs, and reports a store it could
  not sweep as `expiration-purge` while the rest still runs.
- `ConcordCommunity.schedulePurge()` and `ConcordClient.schedulePurge()` (with `ConcordPurgeScheduleOptions`) opt in to
  a periodic purge, every five minutes unless you pass `intervalMs`, that stops with `dispose()`, dissolution or its
  disposer, while the client schedule pauses on `stop()` and covers communities joined later.
- Opening a channel's rumor store deletes the expired messages your persistent store already held, while keeping
  deletion requests so deleted messages cannot come back.
- Pin proof helpers and the community `pinList()`, `pins()` and `setPins()` APIs verify pinned messages, enforce
  `PIN_MESSAGES` curator authority and keep public and private Pin Lists through control compaction.
- `ConcordCommunity.pins$(channelId, options)`, `pins()` and `ConcordPinsModel` list verified pins with the newest edit
  their author has not deleted, drop self-deleted pins, hide expired pins unless you pass `showExpired: true` and pins
  by banned authors unless you pass `showBanned: true`, show a message listed twice once, and return fresh objects on
  every read.
- `newestValidEdit`, `projectPins`, `verifiedPins` and `describePinList` in `/helpers` and the `VerifiedPin` fields
  `edited`, `behind`, `text` (required, so custom `verify` functions must set them) and `expiresAt` let custom renderers
  apply the same rules as `pins$`; republish `VerifiedPin.entry`, never the display-only `edit`.
- `setPins` publishes a channel's first Pin List once the community is live and no list can still verify, publishes each
  message once with its newest bundled edit, and otherwise rejects with `PinListNotReadyError` and a
  `PinListNotReadyReason` (`not-synced`, `suspended`, `unreadable`, `changed` or `unverified-edition`) instead of
  overwriting a list it cannot trust.
- With the `pinUpkeep` option (on by default) of `ConcordClient` and `ConcordCommunity`, `PIN_MESSAGES` holders
  automatically remove self-deleted pins, refresh pins to the newest author edit and re-seal a rekeyed private channel's
  Pin List, reporting skipped work as `pin-upkeep-skipped` on `diagnostics$`.
- Purging expired messages also removes expired pinned messages and their expired edits locally without publishing
  anything, so the pin stays hidden, though a pin whose list entry bundles only older text can show that text again.
- A dissolved community still accepts an author's deletion of their own pinned message, even one not stored locally,
  which hides the pin without publishing a Pin List or any other Control edition.
- `sendMessage()` takes a `subject` option (also inside an options object as the third argument) to send a titled forum
  post, `/helpers` adds `getSubject` (which also reads older kind 11 thread titles), `displaySubject`, `assertSubject`
  and `SUBJECT_MAX_BYTES`, and `/operations` adds `includeSubject`.
- `sendThread()` is deprecated and sends a titled chat message instead of a kind 11 thread so other CORD clients show
  your forum posts, keeps existing threads readable and rejects a title over 256 UTF-8 bytes with a `RangeError`.
- Channels from `channels$` have a `view` of `chat` or `forum` (`ChannelViewMode`, with `channelViewMode` in
  `/helpers`), `createChannel()` accepts `{ view }`, and `channels$` updates when a channel is renamed or changes view.
- `editMessage()` accepts the message itself as well as its id and marks the edit with the edited message's kind, as
  other CORD clients expect.
- `banMembers()` on a community and its `admin` bans several members in one Banlist edition, checks every target first
  and throws `BanMembersError` listing each refusal without publishing anything, and can also remove their access with a
  single Refounding.
- `ban()` and `unban()` run one at a time in call order and wait until a relay accepts the change, rejecting with
  `RequiredPublishError`, `BanlistRateLimitError`, `BanlistWriteBlockedError` or `BanlistHeadChangedError` when they
  cannot publish safely, and `unban()` refuses a member you do not outrank and throws a `TypeError` for an invalid key.
- A ban your client made that another admin's simultaneous edit wiped out is put back automatically, and `diagnostics$`
  reports a `BanlistReHealError` (stage `banlist-reheal`) when that cannot succeed.
- Staff admin actions are rejected unless the actor's current verified role, permissions and rank allow them, `ban()`
  rejects before publishing when the caller lacks `MANAGE_ROLES`, and `createInvite()` does when the caller lacks
  `CREATE_INVITE`.
- `ConcordCommunityAdmin.publishEdition` accepts an optional `EditionGuard` (`expectedHead`, `check`, `headChanged`,
  `chainOver`) so a publication can refuse to build on a head that moved.
- `classifyEditionLineage` (which walks up to `DEFAULT_EDITION_LINEAGE_DEPTH` versions) and `editionAdditions` in
  `/helpers` tell you whether your own control edition still leads to the current head or was displaced, and what an
  edition added, while `walkEditionChain()` returns a setting's checked version history.
- `RequiredPublishError` is the exported base class for publications that need at least one relay to accept them,
  carrying the failing `stage` and relay `responses`, and `InviteRevocationPublishError` extends it and is exported from
  `/client` and the root.
- New communities give members a read-only control key and reserve control signing for staff (`controlKeyFor`,
  `controlSignerGroupKey`), so `ConcordKeys.control` and `CommunityKeys.control` are read descriptors: read with
  `control.convKey` and check `control.signing` before signing control documents.
- Base rotations can upgrade older communities to separate member and staff keys while keeping history readable
  (`assertBaseRotationSupported`, `currentBaseRekeys`), and staff Grants deliver the control signing key through
  `encodeControlRootDelivery`, `decodeControlRootDelivery`, `isCurrentStaff`, `isStaffPermissionMask` and the new
  `PERM.PIN_MESSAGES` bit.
- `buildRefounding` requires the current verified community `state` and held control signing capability and its plan
  must be published and adopted in order, while `community.admin.refound()` resumes an interrupted Refounding when
  durable pending and membership storage is configured.
- `ConcordCommunity.discardPendingRefounding()` (also on `community.admin`) removes a stored Refounding that `refound()`
  refuses to finish, reports it as `refounding-discarded`, and is the way out when `banMembers({ refound: true })`
  refuses with `refounding-blocked`.
- `DissolutionFactory.create`, `.dissolution` and `setDissolution` require a community ID, and a validated dissolution
  stops subscriptions and writes and survives restarts while still allowing verified deletions of your own old messages,
  so owners must republish dissolutions made without a community ID.
- `decodeReceivedWrap` and `verifyReceiveEnvelope` let apps verify incoming events before storing them, invalid events
  are rejected before reaching any store, including custom stores, and sync accepts `controlVerification`,
  `controlHistory` and `SyncContext.onCancel`.
- `ConcordPrivateChannelOptions.onChannelInput` is an optional callback that receives every authenticated, unexpired
  channel input just before it is stored, and a callback that throws never stops the input from being stored.
- Envelope builders and readers enforce the CORD 65,535-byte plaintext limit at every layer, including rewraps, invites
  and self-encrypted list writes, and community sends and receives enforce the seal type each plane requires.
- `ConcordChatTimelineModel`, `community.channelTimeline` and a private channel's `timeline` give message timelines that
  update when bans or authority change, and channel stores keep deletion requests beside the original events, so render
  through these timelines rather than raw stores.
- Historical sync includes previously cached events, handles relays that cap results, time out or require
  authentication, reports an error when every relay fails (call `start()` again to retry) or a public channel cannot
  catch up, and opens live subscriptions only once it completes.
- Malformed or unauthorized control documents never crash community state or hide valid settings, circular role
  delegation grants nothing, revoked, banned or suspended staff cannot act through stale permissions, and removed roles,
  grants and bans stay removed.
- Key changes are saved before use and survive failed saves, disposal and concurrent updates, and one bad rotation
  message never blocks valid key updates.
- `sendMessage()` to an unknown channel fails before uploading any attachments.
- Receiving, syncing, key derivation and member-state updates reuse verified work and update incrementally, reducing
  signature checks, decryption and CPU use in busy communities.
- The library depends on stable Applesauce `^7` releases, so use stable Applesauce v7 packages alongside it.

### Fixed (patch)

- `ban()` and `unban()` keep bans the banlist carries forward past its newest edition, so banning someone else no longer
  lifts them and `unban()` can lift them, rejecting with `BanlistWriteBlockedError` (`not-outranked`) when you do not
  outrank that member; ban re-heal never drops them either.
- Direct Invites sent by Armada, whose sealed rumor has no `id`, now unlock and appear in `directInvites$`.
- `grantChannelAccess()` now delivers the Direct Invite to the recipient's kind 10050 or NIP-65 read relays (else the
  stock relays) as well as the community relays, so Armada users receive it.
- Rekeys and Refoundings of communities with more than about 100 members no longer fail with an envelope-size error,
  because rekey rumors are now split by size (`REKEY_RUMOR_MAX_BYTES`) as well as by count.
- A rotation whose chunks were published twice with different timestamps, as Armada's retries do, now completes instead
  of parking as inconsistent.
- Messages posted under a retired epoch after its rotation are dropped, matching Armada, and retired roots record
  `retired_at` in the Community List.
- Edits keep the expiration of the message they replace instead of restarting the disappearing-message timer.
- Community List fragments written by Armada now decode even when they omit empty `relays`, `channels`, `entries` or
  `tombstones`, and rewrites keep Armada's `held_roots`, `refounder`, channel `priors`, `channel_cuts` and
  `excluded_at_epoch` instead of dropping or rolling them back.
- Merging two copies of a Community List membership now unions their Private Channel keys, so a partial copy cannot drop
  a key the other device holds.
- Compacted Refoundings no longer park staff editions whose cited Grant version was superseded, and the 100-role cap now
  applies only to authorized roles, so role spam cannot push out real roles.
- `admin.deleteRole()` also clears the role's permissions so clients that ignore `deleted` (Armada) treat it as inert.
- Community List snapshots now carry the CORD-02 §8 revision (`rev`), so a same-epoch update such as your first private
  Channel key or a rename wins on every device. Equal snapshots are compared by their decoded hex bytes as other clients
  do, entries written with hex keys or with keyless Private Channel entries now decode, and `channels` are written in id
  order. `/helpers` adds `reviseSnapshot()`, `snapshotRevision()` and `canonicalSnapshotBytes()`, and `JoinMaterial`
  gains the optional `rev` and `unheld_channels` fields.

- `validateInviteBundle()` now accepts bundles with no `channels` or `relays`, reads an invalid `control_pk` as absent,
  keeps the first 5 distinct relays, and drops a `label` over 64 bytes or a `creator_npub` that is not a hex key, so
  invites minted by other Concord clients open and hostile ones cannot bloat your Join.
- A Direct Invite for a community you already hold is ignored when its base differs from yours, and one that matches
  adds its missing Channel keys through `joinByBundle()` as well as automatically.
- `joinByLink()` fetches an invite bundle by kind and author only, so relays that index an empty `d` tag inconsistently
  no longer hide the bundle.

- Concord now depends on applesauce 7.1.1 packages, and its models (`metadata$`, `channels$`, `roles$`, `members$`, chat
  timelines and pins) still update as soon as a rumor arrives instead of adopting 7.1's batched timeline updates.
- `decodeWrap`, `getWrapRumor` and `getSealRumor` now return `null` for a malformed rumor, so one bad guestbook entry
  can no longer stop a community from syncing its member list.
- `createChannel({ private: true })` and `leaveChannel()` now wait for `onMaterialChange` to save the key change and
  reject when it fails, and a failed save of keys received through a Direct Invite or dropped after a channel Rekey is
  reported on `diagnostics$` as `material-persist` instead of surfacing as an unhandled rejection.
- `admin.registerInviteLink()` and `admin.unregisterInviteLink()` now reject when your existing invite registry cannot
  be read, instead of publishing a registry that drops your earlier invite links.
- `ConcordClient` now applies channel keys from a Direct Invite that arrives before you join its community once you join
  it, instead of ignoring that invite.
- Overlapping `ConcordInviteManager.save()` calls, including those made by quick successive invite creations and
  revocations, now publish in order so relays keep your newest Invite List.

See the [admin](docs/guide/admin.md), [audio and video](docs/guide/audio-video.md), [client](docs/guide/client.md),
[messaging](docs/guide/messaging.md) and [storage](docs/guide/storage.md) guides for migration and durability
requirements.

## 0.1.0 (never published)

Prepared as the first JSR release of `@applesauce/concord`, a hard fork of the unreleased npm package
`applesauce-concord`, but never published, so the first published version is the baseline and includes these notes
together with the Unreleased entries above. The package version resets from the monorepo's `6.2.0` to `0.1.0`; the npm
name is retired. The earlier history below is retained for provenance, not a published npm upgrade path.

### Distribution

- Deno-native TypeScript published directly to JSR, with no build step or separate declaration output.
- Seven supported entrypoints: `@applesauce/concord` and `/helpers`, `/operations`, `/factories`, `/casts`, `/models`
  and `/client`. Replace wildcard/deep imports with these barrels.

### API changes

- Removed runtime exports `RotationCoordinator`, `shouldAdoptRotation` and `requireInviteRevocationAck`
  (`InviteRevocationPublishError` was restored before any publish and is exported from `/client` and the root; see
  Unreleased). Rotation types remain available; use `StreamSigners` for supported auth integration.
  `createUserAuthHandler`, `lookupRelayStatus` and `connectedRelays$` remain internal.
- Replaced ambient `User` getter augmentation with `ConcordCommunityListUser` and `ConcordInviteListUser` from
  `@applesauce/concord/casts`. Import that barrel at runtime to register the getters, then cast to the relevant
  interface or declare a local augmentation. Getter behavior is unchanged.
- Added named type exports for `ConcordRumorStore`, `ConcordStorage`, `ConcordStoreFactory`, `ConcordUploader`,
  `ConcordUploadProgress` and `ConcordUploadOptions` in `/client`, and `RuleKind`, `RuleForPresent`, `AssertNever` and
  `RuleTableKeysExactly` in `/helpers`. These add no runtime exports.

## 6.2.0

Initial release as a standalone package.
