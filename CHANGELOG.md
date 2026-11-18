# @applesauce/concord

## Unreleased

### Added

- `ConcordCommunity.privateChannelStatus$` exposes sync, connection, epoch and error snapshots for spawned private
  channels.
- `ConcordCommunity.relays$` exposes the current transport relay set, including extra relays and migration overlap.
- `decryptionCache` lets clients reuse decrypted Community and Invite Lists across sessions, with optional cache support
  on list casts and unlock helpers.

### Fixed

- Private-channel `status$` releases relay status observers on unsubscribe and disposal, including late subscriptions.
- Communities now follow `admin.editMetadata({ relays })` reactively, updating persisted relay snapshots, new invite
  bundles, connection status, and public/private channel transport.
- `communityListDirty$` no longer flags unchanged memberships restored at startup, while auto-save still recovers
  unpublished membership and key-material updates.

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
