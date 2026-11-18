# Investigation: native Concord categories and channel arrangement

Reported from: Accordion (`../accordion`), consuming `@applesauce/concord` 0.1.0 from JSR. Date: 2026-11-18.

## Outcome and scope

Implement native Concord categories in this library, rather than standardizing Armada's legacy category convention.
Accordion can optionally interpret legacy Armada metadata in its presentation layer afterward. This report records
investigation and implementation requirements; it does not add protocol support or promise API names.

There are two different models:

- Armada currently groups channels using client-defined metadata on each channel.
- The Concord specification now defines independent Category control entities, channel assignments, rank-key ordering,
  and a separate category permission-sync mechanism.

Similar sidebar appearances do not imply compatible wire formats or permission behavior.

## Sources and revision

Protocol references were read from `../accordion/refs/concord`, at commit `e28efe0ae4e41eb635df29932c93b58ca84cac72`:

- CORD-03 §2: channel metadata, category assignment, ordering, and private-channel metadata.
- CORD-03 §4: Category entities and lifecycle.
- CORD-04 §1: edition chains and authority.
- CORD-04 §3: rank-key alphabet and ordering.
- CORD-04 §8: overwrites, category permission sync, and access resolution.
- CORD-02 §6: round-tripping unknown metadata.
- `examples.md`: vsk 15 Category and vsk 17 Channel Sync examples.

These files are in a sibling checkout, not this package's source tree. Before implementation, verify the intended
upstream specification revision and update the package's conformance references accordingly. This is not a claim that
the installed 0.1.0 SDK implements that revision.

## Armada's current implementation

Evidence:

- `../armada/src/concord/lib/channelCategory.ts`
- `../armada/src/concord/lib/channelOrder.ts`
- `../armada/src/concord/lib/channelArrangement.ts`
- `../armada/src/concord/hooks/useCommunityActions.ts` (`setChannelCategory`)
- `../armada/CORD.md` (Channel Ordering and Categories)

Each channel may carry:

```json
{
  "custom": {
    "armada.category": { "name": "Team" },
    "armada.order": { "position": 0 }
  }
}
```

Armada trims category names, rejects blank or over-64-byte values, and groups names case-insensitively. Categories have
no ID or independent entity: they exist only while visible channels name them. Renaming a category re-files every member
channel. Uncategorized channels render first; categories follow the position of their first channel. Channel positions
are non-negative safe integers, with unpositioned channels sorting afterward by name.

Writes are authorized channel editions under `MANAGE_CHANNELS`, preserving unrelated metadata. Thus this convention
syncs through Concord across devices; it is not just local storage. Collapse preferences, however, are per-device. The
convention is organizational only and does not implement category permission inheritance.

## Native protocol requirements

### Category entities

CORD-03 §4 defines a Category as a Control Plane entity with vsk 15 and a random 32-byte category ID:

```json
{ "name": "Staff", "position": "B" }
```

- Editing requires `MANAGE_CHANNELS`, using the existing authorized edition-chain machinery.
- Names cap at 64 UTF-8 bytes. Writers reject empty names; readers apply the specification's type and truncation rules.
- Position is an optional rank key, not a numeric index.
- Readers retain at most 100 live categories, choosing the lowest category IDs.
- Unknown Category fields survive edits.
- Deletion is terminal over the authorized chain and carries only `{ "deleted": true }`.
- Apply the specification's entity-targeting rules; do not accept an edition just because its JSON looks like a
  category.

### Channel assignment and ordering

Channels use top-level metadata fields:

```json
{ "name": "announcements", "private": false, "category": "<64 hex characters>", "position": "M" }
```

- Assignment names a category ID, never its display name. Duplicate names do not merge entities.
- Missing, malformed, unknown, or deleted category references render uncategorized.
- Deleting a category does not rewrite its channels: their old references remain until explicitly changed.
- Uncategorized channels render first. Categories order among themselves; channels order within their group.
- Rank keys use CORD-04 §3's `0-9A-Za-z` alphabet, 1–32 bytes, never ending in `0`.
- Compare valid positions bytewise, positioned entries before unpositioned entries, then names as UTF-8 bytes, then IDs
  as raw bytes. Do not substitute locale-sensitive comparison.
- A move normally publishes one channel edition with a position between its neighbors; first key any unkeyed or
  out-of-order neighbors necessary to make room.
- Private metadata must retain the existing encryption and key-access boundary.

A client shows a category heading only when its viewer can see at least one channel inside it. Category names themselves
are readable on the Control Plane; they are not secrets. Keep complete protocol state distinct from a viewer's
displayable grouping.

### Permission sync is separate from filing

CORD-04 §8 defines overwrites at vsk 14 and Channel Sync at vsk 17:

```json
{ "channel": "<channel ID>", "sync": "<category ID>" }
```

Omitting `sync` resolves the channel against its own overwrites again. Category assignment and permission sync are
different entities and must not be conflated:

- Moving an existing channel into a category is not, by itself, a permission-sync operation.
- A new public channel created inside a category syncs to it; a new private channel keeps its own overwrites.
- Deleting a category leaves its ACL in place. Channels synced to the deleted ID continue resolving those rules.
- A sync to a non-existent category ID still resolves overwrites at that scope.
- Validate derived coordinates, target forms, permission masks, authority and rank under CORD-04 §8.
- Permission changes affecting private-channel readership need the protocol's key-delivery/rotation behavior, not just a
  sidebar update.

The current SDK still exposes legacy channel-scoped roles. Native category permission support therefore needs an
explicit review of the broader Roles v2 / overwrite dependencies. A display-only category milestone must not be
advertised as implementing category permissions.

## Current SDK gaps and integration points

The local source and Accordion's installed package expose open `ChannelMetadata` with preserved unknown fields and
`custom` extensions, but no native Category model or category observation/administration API was found.

- `src/types.ts`: add reviewed native entity types/constants and typed channel arrangement fields.
- `src/helpers/control.ts`, `editions.ts`, `edition-lineage.ts`, and `permissions.ts`: integrate decoding, authority,
  terminal deletion, entity limits, and deterministic arrangement into the owning protocol layers.
- `src/client/state/control.ts` and `community.ts`: compose verified category state without introducing a second fold.
- `src/client/community.ts` and `src/client/channels/channel-view.ts`: expose granular observations and arrangement
  metadata while preserving stable `ConcordChannel` handles.
- `src/client/administration/admin.ts`: currently offers channel creation/deletion but no general channel metadata edit
  method. Add safe native assignment/order edits as well as category lifecycle operations.
- Public barrels and `src/__tests__/index.test.ts`: consciously expose the supported surface through the six public
  entrypoints, not internal paths.

Names above identify current modules, not a requirement to put all new logic in existing large files. Keep pure
codecs/folds separate from client lifecycle and network work.

## Proposed implementation sequence

1. Pin/review the protocol revision and map its category and permission dependencies against current conformance.
2. Implement Category codecs, authorized folding, deletion, limits, typed assignment and rank-key ordering.
3. Expose a granular category observable and pure arrangement helpers; keep viewer visibility decisions separate from
   complete folded state. Preserve stable channel handles when a category is renamed or reordered.
4. Add administration for category create/edit/delete, channel filing/unfiling, and rank-key moves. Preserve unrelated
   metadata and selected-head guards across asynchronous signing/publication.
5. Implement the required overwrite/sync and access-management dependencies before offering category permission
   management or claiming complete native category support. Ensure public-channel creation inside a category follows the
   required sync semantics.
6. Add concise consumer guidance, public export coverage, conformance citations and a consumer-facing changelog entry
   when the feature actually ships.

API design should make category identity, display assignment, and permission sync distinct. Exact method names remain to
be designed against the current administration API.

## Acceptance coverage

- Wire fixtures for category creation, edits, terminal deletion, assignment, position and Channel Sync.
- Malformed names, positions and IDs are handled according to reader rules without aborting the fold.
- Unauthorized or wrongly targeted editions cannot create, rename, delete or resurrect categories.
- Authorized deletion remains terminal despite forks and later editions; the 100-category cap is deterministic.
- Unknown fields survive category/channel edits, including other clients' `custom` extensions.
- Duplicate category names remain distinct; rename does not require updating every member channel.
- Unknown/deleted references render uncategorized without rewriting metadata.
- Ordering is deterministic across input order, locale, non-ASCII names and tied positions.
- Moves use valid between-neighbor keys and safely prepare missing/out-of-order neighbor positions.
- Native metadata updates re-emit granular views but do not replace stable channel handles.
- Private-channel assignment/editing preserves encryption, key material and accessibility.
- Viewer-facing grouping produces no empty heading for an all-inaccessible category.
- Channel filing and permission sync behave independently; public/private creation follows the specified defaults.
- Category deletion preserves scoped ACL behavior, including sync to absent category IDs.
- Permission changes trigger required private-channel access updates; concurrent edits and partial publication failures
  cannot silently report a fully applied operation.
- Category state survives reload, history sync and refounding/compaction through the existing Control Plane machinery.
- End-to-end: two members converge on category create, rename, filing, reorder and delete.

For implementation, run the repository's check, lint, formatting and test gates, docs build, and public API publish
dry-run. This investigation-only change does not change runtime behavior.

## Accordion follow-up and optional legacy compatibility

Accordion currently renders a flat list in `../accordion/src/views/App.tsx` and reads `community.channelViews$`. After
consuming a native-support release, it should render native groups, add local collapse preferences, and expose
management only when permitted. Collapse behavior, selected/unread row visibility, and drag interactions remain app UI.

If useful, Accordion can separately read `custom["armada.category"]` and `custom["armada.order"]` for communities still
using Armada's convention:

- Native category assignment takes precedence where applicable; design explicit handling for stale native references
  rather than silently resurrecting deleted groups through legacy metadata.
- Never merge native IDs solely because their names match, including legacy case-insensitive names.
- Do not interpret Armada grouping as ACL inheritance.
- Do not automatically create native categories, rewrite communities, or dual-write both formats.
- Any migration is a separately authorized community-management operation with a reviewed mapping and partial-failure
  behavior.

Legacy metadata remains round-tripped as unknown client data by this SDK. Parsing and displaying the Armada convention
is optional downstream compatibility, not part of native Concord category semantics.
