# @applesauce/concord

## Unreleased

### Added

- `channel.media.load` and `community.media.readImage` verify encrypted downloads with optional partitioned ciphertext
  caching through `mediaFactory` and explicit download policy through `mediaTransport`.
- `client.retryStorageCleanup()` and `community.retryStorageCleanup()` retry failed local deletions while preventing
  affected storage from reopening.
- `ConcordCommunity.relays$` exposes the current transport relay set, including extra relays and migration overlap.
- `decryptionCache` lets clients reuse decrypted Community and Invite Lists across sessions, with optional cache support
  on list casts and unlock helpers.

### Fixed

- Community startup and live rotation checks preserve a newer held epoch when older saved history reveals an
  intermediate rotation, keeping recent channel messages available.
- `ConcordClient.joinByLink` ignores unauthenticated relay events when selecting the current invite or revocation.
- Communities now follow `admin.editMetadata({ relays })` reactively, updating persisted relay snapshots, new invite
  bundles, connection status, and public/private channel transport.
- `communityListDirty$` no longer flags unchanged memberships restored at startup, while auto-save still recovers
  unpublished membership and key-material updates.

### Changed

- Leaving or losing a private channel, deleting it, or making it public now erases its private cached messages and media
  instead of retaining that history until community leave.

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
