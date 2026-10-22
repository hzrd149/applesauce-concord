# @applesauce/concord

## Unreleased

### Breaking (major)

- Applesauce dependencies now require v7, including the React and accounts packages used by the examples.
- `buildRefounding` now requires verified current `state` and held control signing capability. Pass `state`, use
  `assertCurrent` to guard authority changes, and publish/adopt the returned plan in order.
- `ConcordKeys.control` and `CommunityKeys.control` are read descriptors with optional `signing`. Use `control.convKey`
  for reads and check `control.signing` before signing or registering a signer. Member reads work without a signer;
  control writes reject with `control signing capability unavailable`.
- Staff actions require exact verified Grant citations and current permissions, rank and unbanned, unsuspended support.
  Handle rejected admin calls when authority changes. Missing verification denies staff kicks and rotations; owner
  authority remains intrinsic.
- Channel ingestion retains authenticated deletion requests and original events. Use `channelTimeline` or private
  `timeline` to render messages, edits, reactions and deletions under current bans and authority. Raw stores are
  diagnostic; direct `store.add(delete)` retains upstream destructive behavior.

### Added (minor)

- New communities separate member read keys from staff control signing keys. Invites retain `control_pk` without leaking
  staff secrets, including historical secrets. Use `controlKeyFor` for reads and `controlSignerGroupKey` for held
  signing capability.
- Base rotations read 104-byte member, 136-byte staff and legacy 72-byte records. New base rotations upgrade legacy
  communities to split keys; channel rotations keep their 72-byte format and independent epochs. Paired history stays
  readable, and ambiguous conflicting control pairs are parked until safely resolved.
- Staff Grants deliver recipient-encrypted, epoch-bound control roots and restore matching signing capability after
  persistence. Public helpers support the 40-byte delivery format and current staff checks. Secret possession alone
  grants no authority. Staff classification includes `PERM.PIN_MESSAGES`; pin actions remain deferred.
- Encrypted Community Lists preserve complete key history and staff capabilities across devices. Standalone communities
  can await `onMaterialChange` before exposing new material; persist the complete supplied material in durable storage.
- Refounding supports durable, signature-preserving retries and recovery of losing-branch channel secrets. Publication
  requires a common protocol-relay majority across mandatory artifacts before durable adoption. Retry saved operations
  with `community.admin.refound()`; new options do not replace them. Configure durable pending and membership storage
  for crash recovery.
- `decodeReceivedWrap` and `verifyReceiveEnvelope` authenticate incoming data before retention. Optional
  `controlVerification` and `controlHistory` preserve verified continuity after cache truncation; `SyncContext.onCancel`
  enables immediate transport cancellation.
- Public/private timelines and `ConcordChatTimelineModel` react to current bans while retaining raw events for
  diagnostics.

### Fixed (patch)

- Historical community and channel sync now includes verified cached wraps when negentropy only returns missing events,
  and reports an error when every relay fails or is skipped. Startup can be retried with `start()` after recovery.
- Upgrade the sync loader to include relay result-cap pagination, fallback timeout and authentication fixes from
  Applesauce v7. Newly discovered public-channel catch-up failures are reported instead of becoming unhandled
  rejections.
- Malformed control documents and edition tags no longer crash folds or models. Unauthorized same-version candidates
  cannot suppress valid editions. Delegation converges without a depth limit; unresolved cycles grant no authority.
- Revoked, banned or suspended authority cannot survive through stale citations or cached state. Grant revokes,
  demotions, Role edits and removals enforce current permissions and strict rank; accepted removals prevent stale
  resurrection.
- Incoming wraps and seals are verified before insertion, including with permissive custom stores or cached SDK
  verification. Invalid rekey chunks no longer suppress valid siblings; compaction preserves original signed seals.
- Key transitions persist complete material before exposure and reject stale work across signing and storage awaits.
  Failed saves remain retryable, disposal prevents delayed adoption, and startup completes epoch/plane synchronization
  before live subscriptions. Concurrent membership changes and device snapshots no longer overwrite newer state.

See the [admin](docs/guide/admin.md), [client](docs/guide/client.md) and [storage](docs/guide/storage.md) guides for
migration and durability requirements.

## 0.1.0

First JSR release as `@applesauce/concord`, a hard fork of the unreleased npm package `applesauce-concord`. The package
version resets from the monorepo's `6.2.0` to `0.1.0`; the npm name is retired. The earlier history below is retained
for provenance, not a published npm upgrade path.

### Distribution

- Deno-native TypeScript published directly to JSR, with no build step or separate declaration output.
- Seven supported entrypoints: `@applesauce/concord` and `/helpers`, `/operations`, `/factories`, `/casts`, `/models`
  and `/client`. Replace wildcard/deep imports with these barrels.

### API changes

- Removed runtime exports `RotationCoordinator`, `shouldAdoptRotation`, `InviteRevocationPublishError` and
  `requireInviteRevocationAck`. Rotation types remain available; use `StreamSigners` for supported auth integration.
  `createUserAuthHandler`, `lookupRelayStatus` and `connectedRelays$` remain internal.
- Replaced ambient `User` getter augmentation with `ConcordCommunityListUser` and `ConcordInviteListUser` from
  `@applesauce/concord/casts`. Import that barrel at runtime to register the getters, then cast to the relevant
  interface or declare a local augmentation. Getter behavior is unchanged.
- Added named type exports for `ConcordRumorStore`, `ConcordStorage`, `ConcordStoreFactory`, `ConcordUploader`,
  `ConcordUploadProgress` and `ConcordUploadOptions` in `/client`, and `RuleKind`, `RuleForPresent`, `AssertNever` and
  `RuleTableKeysExactly` in `/helpers`. These add no runtime exports.

## 6.2.0

Initial release as a standalone package.
