# Storage and media

`ConcordClient` stays I/O-agnostic through three injectable interfaces. `storage` is a key/value store for membership
state and cursors, `databaseFactory` supplies per-plane databases for decrypted rumors, and `uploader` encrypts and
uploads media. This page explains what each one holds, what to protect, and how to write your own.

```ts
const client = new ConcordClient({
  signer,
  pool,
  storage, // ConcordStorage: membership + key material mirror, cursors
  databaseFactory, // ConcordDatabaseFactory: per-plane rumor databases
  uploader, // ConcordUploader: encrypt + upload attachments and community images
});
```

All three options are optional, and the same three options exist on `ConcordCommunityOptions`. `ConcordClient` passes
its `storage`, `uploader` and `databaseFactory` through to every community it starts. A standalone `ConcordCommunity`
uses `storage` only for pending Refounding records; the membership mirror and dismissed Direct Invites are written by
`ConcordClient`. The options are typed by the interfaces below, which are exported from `@applesauce/concord` and
`@applesauce/concord/client`.

## The `Storage` namespace

`Storage` is exported from both `@applesauce/concord` and `@applesauce/concord/client`:

- `memoryStorage()`: an in-memory `ConcordStorage`, lost on reload. Good for tests and throwaway sessions.
- `defaultStorage()`: wraps `globalThis.localStorage` if it exists, otherwise falls back to `memoryStorage()`.
- `PendingRefoundingStore`: self-encrypted, durable record of an in-progress Refounding. Used internally.
- `MAX_CHANNEL_CACHE`: `300`. A suggested limit on cached rumors per channel. The engine does not enforce it.
- `CachedEntry`, `CachePlane`: types describing a decoded-rumor cache entry. The engine does not use them.
- `ConcordStorage`, `ConcordDatabaseFactory`, `ConcordRumorStore`, `ConcordUploader`, `ConcordUploadOptions`,
  `ConcordUploadProgress`: the interfaces covered below.

**Default:** if you omit `storage`, the client uses `defaultStorage()`. In a browser, that means **plaintext
`localStorage`**. Pass your own storage explicitly. See [What is sensitive](#what-is-sensitive) below.

## `ConcordStorage`

```ts
interface ConcordStorage {
  getItem(key: string): Promise<string | null>; // null when the key was never written
  setItem(key: string, value: string): Promise<void>; // replaces any existing value
  removeItem(key: string): Promise<void>; // removing a missing key is not an error
}
```

It is an async version of the Web Storage API, so anything that can store strings can back it: IndexedDB, Deno KV,
SQLite, the OS keychain, or a file.

### What the client writes

- `<pubkey>` (the user's raw hex pubkey), written by `ConcordClient`: JSON mirror of the Community List:
  `{ entries, tombstones, ... }`. Each entry holds the full `JoinMaterial`. **Plaintext key material.**
- `concord:list-fragments:<pubkey>`, written by `ConcordClient`: one JSON record per user holding the user's Community
  List fragments (kind 33302) exactly as received, plus an advisory fragment count. **Signed NIP-44 ciphertext, not
  plaintext.** It is rewritten after every accepted fragment.
- `concord:direct-invites:<pubkey>:cursor`, written by the direct-invite watcher: Unix-seconds cursor for the inbox
  fetch.
- `concord:direct-invites:<pubkey>:dismissed`, written by the direct-invite watcher: ids of invites the user dismissed
  locally.
- `concord:pending-refounding:v1:<sha256>`, written by `ConcordCommunity`: an in-progress Refounding, including the next
  epoch's keys and captured current authority/material, recipient classification and exclusion/channel scope. **NIP-44
  self-encrypted** with the user's signer. Preparation is checked before/after self-encryption and writes; a write that
  completes after invalidation is retained as explicitly blocked work. Initiation is serialized so a concurrent
  different keep list cannot overwrite a pending signed operation.

How the client uses these:

- **Membership mirror.** On `start()`, the client loads the mirror first, so joined communities resume instantly and
  offline. It then merges the copy fetched from relays using the Community List CRDT, which means a stale mirror cannot
  override a leave recorded on another device. The mirror is rewritten on every join, leave, key delivery, channel
  rotation and Refounding. Membership mutations and mirror writes share one serialized lane, so a delayed device
  restoration cannot erase a concurrent leave tombstone, new join or involuntary removal.
- **Fragment record.** On `start()` the client reads the record, re-verifies every event like a relay arrival (author,
  kind, one canonical `d` tag, signature) and restores the survivors locked, before the first relay read. They never
  count as a relay read. A record or event that fails verification is dropped and reported on `diagnostics$` as
  `fragment-restore`. When reading the record fails (a storage error, not an invalid record), that is reported as
  `fragment-restore` too, but the record is kept: nothing is written over it until a later `start()` reads it. The first
  write refused for that reason is also reported as `fragment-persist`, with an error named
  `FragmentRecordUnreadableError`, and repacks and repairs stay paused until that later `start()`; they are not retried
  before it. The count is only a hint and never decides a write. A fragment is published only once every earlier
  accepted fragment is stored; the fragment itself is stored once the relay accepts it. A save or repack waits for the
  record before it asks the signer. A failed write is reported as `fragment-persist`. A write that `setItem` has not
  finished after 10 seconds counts as failed, so a store that never answers cannot stall the Community List; until that
  write finishes, later waits fail at once, and `stop()` ends any wait still pending. A repack, or the repair of an
  interrupted one, then stops before the signer is asked or before its next fragment until a later write succeeds,
  because a restarted device repairs from the record. A join or leave that would make its fragment too large needs a
  repack, so it stops the same way and publishes nothing. Other joins, leaves and saves still publish, so a full store
  does not keep an ordinary leave from reaching your other devices. A very large list on a small quota is the case where
  a join is most likely to need a repack, so free storage space to let it through. The key starts with `concord:`, so
  the logout step below removes it. See [Fragments survive restarts](./client#managing-memberships).
- **Dismissed Direct Invites.** Only dismissed wrap and invite ids are stored, under
  `concord:direct-invites:<pubkey>:dismissed`. Decryption progress and plaintext are not persisted unless you pass the
  client a `giftWrapReceiverOptions.processingStore` or `giftWrapReceiverOptions.decryptionCache`, or share a receiver
  that has them.
- **Pending Refounding.** This record lets an interrupted Refounding resume after a reload. Its key is a hash of
  `pubkey:communityId`, so neither value appears in the key. The record requires a NIP-44-capable signer. See
  [Admin](./admin). Its durable stages are `prepared`, `root-confirmed`, `mandatory-confirmed`, `adopted`, and
  `snapshot-attempted`. Signed event bytes, complete next material, normalized protocol relay membership, and partial
  acknowledgements survive reload. The loader authenticates envelopes and key bindings, reconstructs derived maps, and
  downgrades unsupported stage claims before recovery. Older version-1 records preserve original signed bytes, including
  historical legacy control descriptors; a missing relay set is recovered from consistent recorded evidence or durably
  captured before the first resumed batch. Crash recovery requires durable storage and an awaited material persistence
  callback for a standalone community. A displaced local Refounding authenticates the committed lower winning pair
  before preparing channel-only repairs. Each repair preserves the original branch channel secret and its own
  membership, binds signed bytes to the winning root and independent channel predecessor, and records `prepared`,
  `confirmed`, then `adopted`. One common protocol majority covers the repair set before its material commit. Current
  authority, disposal or a changed winning coordinate blocks stale work visibly. Completed losing operations remain
  self-encrypted under `concord:pending-refounding:v1:<account-community-hash>:recovered:<rotation-id>`;
  `PendingRefoundingStore.archive()` returns this history key, which an explicitly keyed store can reopen. The active
  pending slot is cleared afterwards.

Because the mirror's key is just the bare pubkey, give Concord its own storage namespace, for example a dedicated
IndexedDB object store or a key prefix. Otherwise the mirror can collide with other app data.

### What is sensitive

The membership mirror contains, for every community you belong to:

- `community_root`: lets anyone decrypt every public channel and the control and guestbook planes for that epoch,
- `channels[].key` (and `held`): the keys for each private channel you hold, including keys for older epochs,
- `held_roots`: community roots from earlier epochs.
- `control_pk`: each split epoch's public Control Plane address, with `control_root` only when this device holds that
  epoch's staff signing capability. Retained roots can carry their own held public coordinate and staff root.

Treat this value like a password store. Anyone who reads it can read the community and also impersonate the community's
held stream keys on relays. A split member's read material does not provide the control signing secret. Your own
identity is still safe, because sealing always uses your signer. Recommendations:

- In browsers, avoid plain `localStorage` for real users. Encrypt values at rest (see below), or keep them in a store
  your app already protects.
- Never sync this storage to a server or a third party without your own end-to-end encryption.
- On logout, remove the `<pubkey>` key and the `concord:` keys for that user.

The relay copy of the Community List is always NIP-44-encrypted to yourself, so only the local mirror is plaintext. The
fragment record is ciphertext, but it reveals the fragment count, their indexes and timestamps, which relays also see.

### Material commit contract

The owning `ConcordClient` supplies an awaited material callback that writes the complete selected Community List mirror
through its serialized storage lane. Root adoption and staff restoration await this local write before changing engine
keys, folded material, epoch or live authentication coordinates. Relay Community List publication can follow later; it
is not the local commit barrier.

A standalone `ConcordCommunity` exposes the optional callback
`onMaterialChange?: (material: JoinMaterial) => void | Promise<void>`. To provide crash recovery, return a promise that
resolves only after the complete supplied material is durably stored, and use durable `ConcordStorage` for pending
operations. A callback that returns before storage finishes, an omitted callback, or `memoryStorage()` supplies no
durable recovery guarantee. Current verified staff authority cannot replace a missing held signing root; reads continue,
and valid own-Grant delivery or matching private-list restoration can recover signing after persistence.

Never save only `community_root`: the selected control coordinate, optional held secret, channels, winning/losing
history and candidate provenance belong to the same commit. Startup and live readers preserve their old pair during a
blocked or failed save. Startup failure permits explicit `start()` retry; live failure permits a later candidate
notification to retry. The engine rechecks signed evidence, current authority and lifecycle after awaits, reconciles
concurrent channel changes, and restores held durable material if an accepted save becomes obsolete before exposure.
Disposal still completes that compensating storage write while cancelling new key exposure and network work. Standalone
callbacks must allow this cleanup to finish; the owning client keeps it in its document lane, rejects writes from
retired engines after removal or replacement, and reads restart material only after pending cleanup completes.

Persist `community_root`, `root_epoch`, `control_pk`, optional held `control_root`, `prev_root`, private `channels` and
every `held_roots` entry together. Retained entries carry their own epoch/root/control pair, `refounder`, `prev_root`,
`candidate_id` and exact `vac` where present. Preserve absent optional provenance on older records; do not invent it or
move a staff root to another coordinate. The encrypted list's `seed`/`current` selection and owning-current preservation
are described below and in
[pinned CORD-02 §8](https://github.com/concord-protocol/concord/blob/f84d55523593688c70c1b1a1b765992103157f1b/02.md).

Pending stage writes are also barriers: save `root-confirmed` successfully before compaction, then require one common
protocol-relay majority across all mandatory signed artifacts before complete material adoption. On reload, retry the
authenticated original signatures, timestamps, ciphertexts and seals; fresh signing would create a different operation.
Genuine historical 72-byte pending base operations keep their signed bytes, while every fresh base operation emits
104-byte member / 136-byte staff split material. Independent channel payloads remain 72 bytes.

The checked-in signed peer tests use finite injected transport and deferred in-memory storage to demonstrate ordering,
rejection and retry. They do not establish production disk durability or relay availability. A production adapter must
make a successful write survive the failures your application promises to recover from, round-trip the complete value,
and propagate a failed commit. Encrypting a value at rest does not add durability to the underlying adapter.

### Device capabilities

The private Community List persists `seed`, `current` and retained epoch material with exactly the capabilities held:
members keep read roots and split `control_pk` addresses; staff also keep validated `control_root` values. Legacy
material without split fields keeps its historical read/signing derivation. Do not build a private vault through
`buildInviteBundle`: ordinary invite projection deliberately strips staff roots.

The relay copy (kind 33302 fragments) is shared with Armada, so it uses Armada's history fields: settled `held_roots`
(hex keys with `refounder`, `control_pk` and `retired_at`, but never provisional candidate evidence), the current
`refounder`, and each Private Channel's prior keys as `priors`. Fragments that omit empty `relays`, `channels`,
`entries` or `tombstones` read as empty. Armada's per-membership `channel_cuts` (the highest wins and drops keys below
it) and `excluded_at_epoch` (the highest wins while it is ahead of `current`) merge field by field, and two same-epoch
copies of a membership union their Private Channel keys.

Same-epoch device merges preserve a valid held staff root only when community identity, owner proof, community read
root, epoch and `control_pk` all match. They validate that the root derives the held public address; a conflicting or
malformed root cannot supply a signing capability. Both merge orders, local refreshes and matching `seed`/`current`
snapshots preserve valid capability enrichment. Existing canonical selection and leave tombstones still apply. Archived
legacy and split pairs are unioned at their complete epoch/read-root/public-key coordinates. Validated staff roots stay
with their own pair; candidate identifiers, predecessor roots and exact Grant citations survive encrypted device reload
as evidence, without becoming canonical authority. The seed remains the original backfill anchor.

The owning client preserves its durable selected pair when a stale device sends a different same-epoch pair at the same
continuity coordinate. The engine selects protocol corrections; canonical JSON ordering only merges device documents.
Same-read-root control conflicts retain the held pair and evidence and cannot enrich it with a staff secret. A selected
strictly lower unambiguous correction survives subsequent stale merges and reload. Local and remote material writes
share the durable lane; failed or delayed writes expose no staged replacement.

Matching staff capability restored while startup backfill is running survives installation of the selected tip. For the
same exact coordinate, channel grants, rotations and deliberate local channel leaves made during backfill or a pending
material save also survive tip installation. The complete selected material is saved before the engine changes its
public keys, folded material, epoch or live authentication coordinates. Private-channel streams start after the complete
tip barrier; an old walk snapshot cannot restore a channel key that the holder deliberately dropped.

Live readers keep the canonical predecessor's rekey address alongside the tip. A late same-epoch sibling can therefore
correct the held root only downward, carrying its own control pair and retaining displaced read history. Equal-read-root
conflicts preserve the held pair, stores and current reads, retain authenticated evidence and emit bounded diagnostics.
A later strictly lower unambiguous pair can still recover automatically.

Before adoption, a conflicting lowest-root class parks rather than falling through to a higher unambiguous root. This is
the accepted defensive D-13 policy, not a control-public-key or secret comparator supplied by CORD-06. Already-held
pairs, stores and reads remain usable, and conflicting material cannot enrich a held pair with a staff secret.

A fresh tip remains the initial read anchor when predecessor secrets are absent, even after parked future pairs are
persisted and reloaded. Those evidence records do not become established history or bypass continuity between held
anchors. Startup syncs the held tip's compaction, Guestbook and public channels before live; an empty walk fails.

Concord requires Applesauce v7. Historical sync uses negentropy where available and paginated requests otherwise,
including the loader's relay result-cap and authentication handling. Epoch folds include verified wraps already in the
shared EventStore, so a negentropy run with no missing events still restores cached community and channel history. If
every relay fails or is skipped, startup reports an error rather than opening live on an unverified empty history; call
`start()` again after relay access recovers. A completed relay permits progress when another relay fails, so completion
does not guarantee history from an unavailable relay. Partial failures are recorded in sync debug logs.

A rejected live material save preserves the active pair and its live reads. The engine reports a bounded
`"transition-failed"` rotation diagnostic with the original failure in `cause`; a later rekey notification can retry the
same candidate. A failed startup save leaves the engine in `"error"`; call `start()` again after storage recovers.
Signed sibling evidence, current authority and local channel changes are checked again after an awaited save, so an
obsolete completion cannot replace newer material. If storage accepted a candidate before new signed evidence retired
it, the same lane saves the still-held material before reevaluation, keeping durable reload aligned with active keys.
Startup applies the same guard to every selected hop, including earlier staff rotations below an owner-authored tip. A
revocation or changed signed candidate evidence during storage restores the held complete material and reruns startup
from that held coordinate before opening live subscriptions. Repeated invalidation eventually reports a retryable
startup error. Disposal cancels pending sync transports immediately and prevents a delayed save from opening streams or
adopting keys.

When a device receives valid own-Grant delivery or merges a restored staff root, the client persists replacement
material before adopting it in the existing engine. Its stores and engine references survive; the newly held signer is
registered for authentication and `materialChanged$` emits. Persistence failure leaves the active keys unchanged. If a
private-channel grant changes held material during restoration, restoration rebuilds and persists the latest snapshot
before adopting the root, preserving both capabilities. Possession alone grants no permission: each write still needs
current verified authority. See [Staff signing capability](./admin#staff-signing-capability) for recovery by Grant
reissue.

Community List saves serialize publication separately from document and mirror writes. A membership or capability change
retires an older draft even if its remote signer is still waiting, so a completed leave cannot be superseded by that
draft. Saves recheck the document and lifecycle after encryption and signing; outstanding changes remain dirty until a
current snapshot is published. Stopping the client retires its pending list drafts.

A selected remote Community List must finish decryption, document merge and engine/mirror reconciliation before a newer
list can be published. A save requested while that edition is locked or still merging returns with changes dirty and
retries after successful reconciliation, preserving remote staff roots and leave tombstones alongside local changes.
With `autoUnlock: false`, the application still calls the selected cast's `unlock(signer)`; saving does not prompt an
automatic unlock. A failed automatic decryption is logged and leaves the selected edition and dirty state intact. The
application can retry its unlock after correcting the failure. Start the client before changing memberships: a join,
leave or `createNewCommunity` on a client that is not started rejects with `ConcordClientNotStartedError` and leaves the
list and the mirror unchanged.

### Custom storage: encrypt at rest

The example below wraps any `ConcordStorage` (here `Storage.defaultStorage()`) and encrypts each value with AES-GCM. You
decide where the `CryptoKey` comes from: a non-extractable key kept in IndexedDB, a key derived from a passphrase, or
the OS keychain.

```ts
import { type ConcordStorage, Storage } from "@applesauce/concord";

function bytesToHex(bytes: Uint8Array): string {
  return Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
}
function hexToBytes(hex: string): Uint8Array<ArrayBuffer> {
  const out = new Uint8Array(hex.length / 2);
  for (let i = 0; i < out.length; i++) out[i] = parseInt(hex.slice(i * 2, i * 2 + 2), 16);
  return out;
}

/** Wraps any ConcordStorage so values are AES-GCM encrypted at rest. */
function encryptedStorage(inner: ConcordStorage, key: CryptoKey): ConcordStorage {
  return {
    async getItem(k) {
      const stored = await inner.getItem(k);
      if (stored === null) return null;
      const [iv, data] = stored.split(":");
      const plain = await crypto.subtle.decrypt({ name: "AES-GCM", iv: hexToBytes(iv) }, key, hexToBytes(data));
      return new TextDecoder().decode(plain);
    },
    async setItem(k, v) {
      const iv = crypto.getRandomValues(new Uint8Array(12));
      const data = await crypto.subtle.encrypt({ name: "AES-GCM", iv }, key, new TextEncoder().encode(v));
      await inner.setItem(k, `${bytesToHex(iv)}:${bytesToHex(new Uint8Array(data))}`);
    },
    removeItem: (k) => inner.removeItem(k),
  };
}

const storage = encryptedStorage(Storage.defaultStorage(), atRestKey);
```

Rules for any implementation:

- `getItem` must resolve to `null` (not `undefined`, and not throw) for a missing key.
- Values must round-trip exactly. The client stores JSON and hex strings and expects them back unchanged.
- Writes must be durable once the promise resolves. The client persists key material **before** it starts using a new
  key, so a write that is lost after resolving can leave you without a key you need.
- When the client loads the mirror at start, or saves it after a join or removal, it catches and logs any failure. A
  broken storage therefore means no offline start rather than a crash. A failure while persisting a key change is
  different: it propagates, and the new key is not adopted.

## Browser IndexedDB

Use the built-in account-scoped factory to persist decrypted rumors in a browser:

```ts
import { ConcordClient, createIndexedDBDatabaseFactory } from "@applesauce/concord/client";

const databaseFactory = createIndexedDBDatabaseFactory(await signer.getPublicKey());
const client = new ConcordClient({ signer, databaseFactory });
await client.start();

// At account teardown, release clients before their database connections.
client.dispose();
await databaseFactory.close();
```

The factory returns database adapters synchronously and opens IndexedDB lazily. It uses `nostr-idb`'s schema and indexed
queries, with a separate database for each account/community/plane tuple. All planes persist by default, including
private channels discovered later. An optional `{ prefix: "my-app:concord:rumors:v1" }` separates applications sharing
an origin; use the same prefix and account to reopen history after a reload. Public keys are normalized to lowercase.

`close()` waits for pending operations and closes connections without erasing data. The factory also implements
`Symbol.asyncDispose`, so `await using` closes it at scope exit. The closed factory and its adapters cannot be reused;
create a new factory to reconnect. Disposing a community only releases its reactive stores and leaves the factory usable
for other communities. Browser version-change requests release old connections automatically.

Writes resolve after their transaction completes. Replaceable versions and deletion inputs are retained for Concord's
folds; filtering and removal stay within the selected partition. Queries support ids, authors, kinds, tags, time ranges
and per-filter limits, including empty filters for a full history; full-text `search` is unsupported and returns no
rows. The adapter does not broadcast cross-tab changes into another tab's reactive stores.

This is plaintext device storage, not encryption at rest. The browser controls quota and eviction; failures reject the
database operation. Original authenticated seals/wraps are not included in rumor-field persistence (see
[Control history and verification](#control-history-and-verification)).

## Rumor databases: `ConcordDatabaseFactory`

```ts
type ConcordRumorStore = RumorStore | AsyncRumorStore; // from applesauce-core
type ConcordDatabaseFactory = (communityId: string, planeKey: string) => IAsyncEventDatabase<Rumor> | undefined;
```

Each community constructs and keeps one rumor store per plane. The factory is called the first time each plane is
needed, and Concord wraps its database in an `AsyncRumorStore`. Omitting the factory or returning `undefined` creates an
in-memory `RumorStore`, so history is synced again from relays after every reload. The community's state observations
and `channelTimeline` run on these stores (see [Client](./client)), and `community.controlStore`,
`community.guestbookStore` and `community.channelStore(id)` expose them.

The `planeKey` values are:

- `control`: control-plane editions (metadata, channels, roles, grants, banlist, invite registry).
- `guestbook@<epoch>`: joins, leaves, kicks and snapshots for one root epoch. After a Refounding, the community disposes
  and drops the stores of epochs it no longer holds a root for.
- `channels`: shared chat inputs for public channels, exposed as `community.rumorStore`; channel objects provide
  filtered views.
- `channel:<id>`: a private channel's dedicated chat store, exposed by its handle's `rumorStore`.
- `dissolved`: the owner's Dissolution tombstone, if any.
- `rekey`: root rekey events, used to follow Refoundings.

To keep history across reloads, return an `IAsyncEventDatabase<Rumor>` from applesauce-core:

```ts
import type { IAsyncEventDatabase } from "applesauce-core";
import type { Rumor } from "applesauce-core/helpers/event";
import type { ConcordDatabaseFactory } from "@applesauce/concord";

declare function openRumorDatabase(name: string): IAsyncEventDatabase<Rumor>; // your IndexedDB/SQLite adapter
declare const accountPubkey: string;

const databaseFactory: ConcordDatabaseFactory = (communityId, planeKey) => {
  // Persist chat. Keep the small protocol planes in memory, since they re-sync quickly.
  if (planeKey === "channels" || planeKey.startsWith("channel:")) {
    return openRumorDatabase(`concord/${accountPubkey}/${communityId}/${planeKey}`);
  }
  return undefined;
};
```

Things to know:

- **The app owns the databases; Concord owns the stores.** Community disposal releases reactive stores, without closing
  app-owned database connections or erasing data. Reopening a community creates fresh stores over the same partitions.
- **Partition every operation by account, community and plane.** A shared physical connection is fine, but each adapter
  must isolate reads, writes and removals. Capture the account in the factory closure.
- **The factory returns synchronously.** Open connections before constructing the client, or return an adapter whose
  async methods await initialization internally; the factory itself cannot return a promise.
- **Migration:** replace `storeFactory` with `databaseFactory` and return the database previously passed to
  `new AsyncRumorStore({ database })`; return `undefined` where you previously returned `new RumorStore()`.
- **Stored rumors are decrypted plaintext.** They are the message bodies themselves, plus `imeta` tags that hold
  per-file decryption keys. A persistent rumor database is as sensitive as the messages, so encrypt it at rest if the
  device is not trusted.
- **Only verified rumors are stored.** The engine adds a rumor only after decrypting it, verifying its seal and author,
  and checking its channel and epoch binding. A store never receives raw relay data. Both `RumorStore` and
  `AsyncRumorStore` also check that each non-deletion rumor's id matches its content hash.
- **Nothing is trimmed automatically.** `MAX_CHANNEL_CACHE` is only a suggestion. Your database is responsible for any
  limit or eviction. Typing indicators (kind `23311`) are also stored, so drop them from a persistent store if you do
  not want them kept (see [Messaging](./messaging#typing-indicators)).
- **Client channel ingestion retains deletion requests and originals.** Authenticated kind `5` inputs reach the database
  without invoking the upstream store's destructive delete manager. `channelTimeline` and private `timeline` remove
  currently banned authors from every requested kind. Consumers then recompute author/moderator deletion effects from
  those filtered inputs and current authority; see [Applying deletes](./messaging#applying-deletes). Calling raw
  `store.add(delete)` yourself still invokes the upstream delete manager and can permanently discard originals.
- `community.dispose()` calls `dispose()` on every store it created. It does not delete any data.
- `community.leaveChannel(id)` drops the channel's key, but leaves its store and cached history in place.
  `community.purgeExpiredMessages()` still sweeps that store for as long as the community lists the channel.

Deletion inputs enter memory and emit an insertion only after their database write succeeds. A transient failure can be
retried by replaying the same authenticated input; concurrent duplicates share persistence and preserve canonical
identity and metadata merging.

### Expired messages

`await community.purgeExpiredMessages()` removes expired Chat (CORD-08) from your local stores and resolves the number
of rumors it removed. Call it when you want a sweep; see [Disappearing messages](./messaging#disappearing-messages) for
the timer itself.

What the engine sweeps:

- The store of every channel the community still lists, public or private. That includes private channels you left with
  `leaveChannel`, whose history stays in place, and databases your `databaseFactory` used in an earlier session: the
  engine opens them through the factory to sweep them, even if nothing else opened them this session. After a restart a
  private channel you left looks the same as one you never held, so a purge also asks `databaseFactory` for the database
  of a private channel you never held, and may create an empty one; keep store creation cheap or lazy if that matters.
- The shared wrap cache for those channels, decrypted with every key the engine holds: the current epoch, the
  community's held roots and a private channel's held epochs.
- The expired messages a channel store already held, when the store opens: the first `channelStore(id)` or
  `channelTimeline(id)`, a received message, a private channel starting or a purge. The engine deletes them once per
  store, judged only by the signed tag, so a cached disappearing message is never kept. `channelTimeline` hides expired
  messages even before that sweep finishes, while the raw `channelStore(id)` is diagnostic and may return one until it
  does. Deletion requests are never removed.

What your app must sweep:

- Caches outside `databaseFactory` that mirror decrypted messages, such as search indexes, notification previews and
  exports.
- The stores of deleted channels, which the engine never opens.
- The channel stores of communities you left, were removed from or were excluded from by a Refounding: the client
  disposes their engine, which never opens or sweeps those stores again.
- A dissolved community's channel stores once dissolution has ended its purge schedule: call
  `community.purgeExpiredMessages()` yourself while you keep the engine, or sweep them.
- Wraps whose keys are gone: epochs older than the held roots or a private channel's held keys, private channels you
  never held a key for, and communities you left.

How to judge expiry in your own sweeps:

- Only the signed rumor's `expiration` tag counts. It must have exactly two elements and a canonical decimal
  Unix-seconds value, and the message is expired at or after that second. Use `isRumorExpired` and `rumorExpiration`
  from `@applesauce/concord/helpers`.
- Kinds 5 (deletions), 1740 (timer notices) and 20000-29999 never expire. Never purge a deletion: it is what keeps an
  already removed message from coming back.
- The tag on the outer wrap is a relay hint, never the rule.
- An applesauce-core store applies its own, more lenient NIP-40 check when you add a rumor, so it can refuse a message
  with a malformed tag that the library would keep. A compliant sender never produces one.

### Control history and verification

Complete retained authenticated control histories reconstruct verified heads, exact historical Grant evidence and
accepted removal floors. Preserve that history across root epochs and reloads. Evicting it can remove the predecessor or
Grant pin an apparently current edition needs; a relay may also have pruned those events.

If you truncate the control cache, save the latest `community.state$.value.controlVerification` alongside it and pass
the restored value to a standalone `ConcordCommunity` through `controlVerification`. The same optional input is accepted
by `ConcordControlModel`, community-model options and `foldControl` as `previous`. Direct `syncEpoch`/`syncEpochs`
callers carry both `controlVerification` and authenticated `controlHistory` from their previous result into the next
call. The client retains these values during its sequential epoch walk and keeps the hard per-epoch plane barrier.

Verification contains `Map` and `Set` values; your persistence adapter must round-trip them explicitly. Plain
`JSON.stringify`/`JSON.parse` does not restore them. Restore only evidence you previously verified for this same
community; these inputs are trusted continuity, not a parser for relay-supplied snapshots. `ConcordStorage` does not
automatically serialize this optional verification object.

During a gap, a tracking model keeps its last verified head for display and suspends enforcement for that entity.
Completing the exact chain restores eligibility without downgrading its floor. A fresh joiner may bootstrap an
authorized compacted head, while a compacted staff head without its exact historical Grant pin stays parked. Bounded
refetches cannot recover evidence absent from every relay. Current snapshot Roles/Grants alone cannot replace verified
continuity.

Keep the original authenticated plaintext seals, or their original wraps and keys, when your client may compact the
Control Plane after a reload. Persisting only rumor JSON loses that signed envelope. Refounding recovers only matching
selected unsuspended identities and fails before publication when an original selected seal is unavailable.

Raw `channelStore` and private `store` access remain diagnostic APIs. They include retained banned authors and deletion
requests. Render through the filtered timeline APIs and recompute cached message, edit, reaction and delete effects on
each ban/authority update. A filter cannot restore inputs your own database has already evicted or destructively
deleted.

## Media uploads

```ts
interface ConcordUploader {
  upload(file: Blob, communityId: string, options?: ConcordUploadOptions): Promise<MediaAttachment>;
}
interface ConcordUploadOptions {
  onProgress?: (phase: "encrypting" | "uploading") => void;
}
interface ConcordUploadProgress {
  total: number; // files in this send
  done: number; // files finished; the file in progress is done + 1
  phase: "encrypting" | "uploading";
}
```

The core library has no Blossom or HTTP dependency. Your app supplies the uploader. It is used by:

- `community.sendMessage(..., files)`: uploads each file in order before publishing, and requires a returned `url`
  (otherwise it throws `uploader did not return a url`). Each URL is appended to the message text on its own line.
  `encryption` is added to the message's `imeta` tag, and the other fields you return (`type`, `sha256`,
  `originalSha256`, `size`, `dimensions`, `blurhash`, `alt`, ...) are written into the `imeta` tag as well.
- `community.setCommunityImage("icon" | "banner", file)`: requires `url`, `encryption` **and** `originalSha256`.
  Otherwise it throws `uploader did not return an encrypted attachment`. These become the `BlobPointer`
  `{ url, key, nonce, hash: originalSha256 }`.

Without an uploader, both methods throw before anything is published.

**Never upload plaintext.** `sendMessage` does not check that you returned `encryption`: if your uploader returns only
`{ url }`, the file was uploaded unencrypted and the message will point at a public plaintext blob. Always generate a
fresh key and nonce for each file, using these parameters:

- algorithm `"aes-gcm"`,
- key: 32 bytes, lowercase hex,
- nonce: 16 bytes, lowercase hex,
- ciphertext: in WebCrypto's format, with the GCM tag appended.

`parseImeta` does not throw on bad parameters. It reports them on the attachment's `encryptionError`: an
`UnsupportedMediaAttachmentAlgorithmError` for any algorithm other than `aes-gcm`, or an
`InvalidMediaAttachmentEncryptionError` for a missing algorithm or a malformed key or nonce. Readers should refuse to
render such an attachment.

### Example: a Blossom uploader

```ts
import type { ConcordUploader, ConcordUploadOptions } from "@applesauce/concord";
import type { MediaAttachment } from "@applesauce/concord/helpers";

// Your Blossom client: PUT /upload with a signed auth event, returning the blob descriptor.
declare function uploadToBlossom(blob: Blob): Promise<{ url: string; sha256: string; size: number }>;

const bytesToHex = (b: Uint8Array) => Array.from(b, (x) => x.toString(16).padStart(2, "0")).join("");

const blossomUploader: ConcordUploader = {
  async upload(file: Blob, _communityId: string, options?: ConcordUploadOptions): Promise<MediaAttachment> {
    options?.onProgress?.("encrypting");
    const plain = await file.arrayBuffer();
    const keyBytes = crypto.getRandomValues(new Uint8Array(32));
    const nonce = crypto.getRandomValues(new Uint8Array(16));
    const key = await crypto.subtle.importKey("raw", keyBytes, "AES-GCM", false, ["encrypt"]);
    const cipher = await crypto.subtle.encrypt({ name: "AES-GCM", iv: nonce }, key, plain);
    const originalSha256 = bytesToHex(new Uint8Array(await crypto.subtle.digest("SHA-256", plain)));

    options?.onProgress?.("uploading");
    // Upload the ciphertext as an opaque octet stream so the server learns nothing about the content.
    const blob = await uploadToBlossom(new Blob([cipher], { type: "application/octet-stream" }));

    return {
      url: blob.url,
      type: file.type || "application/octet-stream", // the plaintext type, so readers know how to render it
      sha256: blob.sha256, // hash of the ciphertext (the Blossom blob id)
      originalSha256, // hash of the plaintext, checked after decryption
      size: blob.size,
      encryption: { algorithm: "aes-gcm", key: bytesToHex(keyBytes), nonce: bytesToHex(nonce) },
    };
  },
};
```

`communityId` is passed so you can choose servers or credentials per community. Calling `onProgress` is optional, but it
is what lets `sendMessage`'s `onUploadProgress` tell the UI whether a file is being encrypted or uploaded. To read
attachments back, see [Messaging](./messaging#media-attachments).

## Putting it together

```ts
import { EventStore } from "applesauce-core";
import { RelayPool } from "applesauce-relay";
import { ConcordClient, Storage } from "@applesauce/concord";

const client = new ConcordClient({
  signer,
  pool: new RelayPool(),
  eventStore: new EventStore(),
  storage: encryptedStorage(Storage.defaultStorage(), atRestKey),
  databaseFactory,
  uploader: blossomUploader,
  relays: ["wss://relay.example.com"],
});
await client.start();
```

See [Client](./client) for the other options and the client lifecycle.
