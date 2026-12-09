# Storage and media

`ConcordClient` does no storage or upload I/O of its own; you plug it in through three options. This page explains what
each one holds, what to protect, and how to write your own.

```ts
const client = new ConcordClient({
  signer,
  storage, // key/value store: membership mirror and recovery records
  envelopeDatabaseFactory, // account- and community-scoped history
  uploader, // encrypts and uploads attachments and community images
});
```

All three are optional:

- `storage` defaults to `KeyValue.defaultStorage()`: `localStorage` when it exists, otherwise memory. In a browser that
  means **plaintext `localStorage`**, so pass your own (see [Encrypt at rest](#encrypt-at-rest)).
- `envelopeDatabaseFactory` defaults to memory, so history is fetched again after a reload.
- With a durable envelope database, NIP-77 synchronization reuses retained outer gift-wrap IDs and timestamps across
  relays and restarts, even when the previous sync stopped halfway through an epoch.
- Durable envelope databases also retain historical synchronization timestamps and outcomes through the existing
  partition checkpoints; no adapter changes are needed, and erasing a partition erases its history receipts.
- `uploader` defaults to none, so sending files and setting community images throw.

`ConcordCommunity` accepts the same three options; the client passes its own to every community it runs.

Each kind of storage has its own namespace, exported from `@applesauce/concord` and `@applesauce/concord/client`,
holding its interface and the prebuilt stores:

- `KeyValue`: `ConcordStorage`, `memoryStorage()`, `defaultStorage()` and `normalizeStorage()`.
- `Envelopes`: the envelope database interface, memory, IndexedDB and SQLite factories, and scoped storage handles.
- `Drafts`: `ConcordDraftStore` and the memory, key/value, IndexedDB and SQLite draft stores (see
  [Drafts](./messaging#drafts)).
- `Media`: `ConcordUploader`, the memory and IndexedDB media store factories, and `createFetchMediaTransport()`.

### Reconciliation inventory

The inventory is a filtered view of retained envelopes, not another persisted cache: built-in databases answer it from
their envelope indexes, and deleting an envelope also removes it from the inventory. Control evidence is replayed
locally before its IDs suppress relay downloads; channel messages stay in scoped storage.

Full API details live in the JSR documentation.

## Remembering decryptions

Pass an optional `decryptionCache` to `ConcordClient` so the signer is never asked twice for the same plaintext, even
after reloads. Every decryption the client requests goes through it: Community and Invite Lists by event id, and every
other signer decryption (rekeys, channel key deliveries, writer and history material) by a hash of the account, peer and
ciphertext. It uses applesauce's `EncryptedContentCache` interface: `getItem(key)` returns plaintext or `null`, and
`setItem(key, plaintext)` stores it. Protect this storage: it contains community, channel and invite keys. The app owns
cache retention and clearing on logout. Without a cache, repeated decryptions are still reused within the session, and
concurrent requests for the same ciphertext share one signer call. `client.signer` is this caching wrapper.

With `autoUnlock: false`, lists remain locked until explicitly unlocked, even when cached. Fragment unlocking and
`client.invites.unlock()` use the configured cache; standalone list casts accept it as `.unlock(signer, cache)`, and
`unlockCommunityList` / `unlockInviteList` accept it as their third argument. Cache failures fall back to ordinary
decryption. Direct Invites retain their separate `giftWrapReceiverOptions.decryptionCache` setting.

Restoring the membership mirror does not itself mark `communityListDirty$` true; the client compares it with the
decrypted remote list to identify unpublished changes.

## Caching plane keys

Every plane address and its encryption key is derived from a community root with secp256k1 math, which is the most
expensive thing the library does. Derived keys are kept in a process-wide cache (32,768 keys by default) that every
community and client shares. Public channels share the community root but each channel and root epoch uses a separate
derived key, so size the cache for the channels and epochs held across all communities. Apps can swap it from
`@applesauce/concord/helpers`:

```ts
setGroupKeyCache(createGroupKeyCache(65_536)); // larger in-memory cache
setGroupKeyCache(myPersistentCache); // { get, set, clear }: preload entries, write behind
setGroupKeyCache(null); // derive every time
setGroupKeyDeriver(wasmGroupKey); // bring your own secp256k1; must match deriveGroupKeyDefault
```

Cached entries include plane secret keys, so a persistent cache needs the same protection as the Community List cache.

## Key/value storage

`storage` is an async version of the Web Storage API, so anything that stores strings can back it: IndexedDB, Deno KV,
SQLite, the OS keychain or a file. Keys and values are always strings, and the client never lists, expires or
batch-writes keys.

`KeyValue.memoryStorage()` gives an in-memory store for tests and throwaway sessions.

```ts
storage = {
  getItem(key)          // resolves the value, or null/undefined when missing
  setItem(key, value)   // replaces any existing value
  removeItem(key)       // removing a missing key is not an error
}
```

### Adapting common stores

localforage, React Native AsyncStorage and unstorage fit as-is. Other stores only need their method names mapped:

```ts
// keyv (use `del` instead of `delete` for idb-keyval)
storage = { getItem: (k) => kv.get(k), setItem: (k, v) => kv.set(k, v), removeItem: (k) => kv.delete(k) };

// Redis (ioredis / node-redis)
storage = { getItem: (k) => redis.get(k), setItem: (k, v) => redis.set(k, v), removeItem: (k) => redis.del(k) };

// Deno KV
storage = {
  getItem: async (k) => (await kv.get<string>([k])).value,
  setItem: (k, v) => kv.set([k], v),
  removeItem: (k) => kv.delete([k]),
};
```

Mind per-value size limits: the membership mirror grows with every community joined and the fragment record with the
Community List, so stores capped at small values (Deno KV allows 64 KiB per value, browser extension sync storage 8 KB
per item) can reject writes. `localStorage` is limited to about 5 MB per origin.

### What the client keeps there

Every key starts with `concord:`. The client stores:

- the **membership mirror**: the user's Community List in plaintext, including every community's keys, so joined
  communities resume instantly and offline;
- the user's **Community List fragments** as received from relays (still encrypted), so a restart does not depend on the
  first relay that answers;
- the ids of **Direct Invites** the user dismissed;
- a community's verified **Dissolution** notice, so a dissolved community stays closed offline;
- **pending Refoundings**, encrypted to the user, so an interrupted Refounding can resume after a reload, and archived
  copies of Refoundings that lost a race, which are never deleted automatically.

Good to know:

- Writes must be durable once the promise resolves, and values must round-trip unchanged. The client saves new keys
  before it starts using them.
- A failing store means no offline start rather than a crash, but a key change that cannot be saved is not adopted.
- Disposing the client keeps durable data. Use `client.leave()` to erase a membership through the cleanup coordinator;
  if your app also clears storage at logout, do so only for that account after its active engines have stopped.

### What is sensitive

The membership mirror holds, for every community the user belongs to, the community root, the private channel keys and
the keys of earlier epochs. Anyone who reads it can read those communities. The user's own identity stays safe because
signing always goes through the signer.

- In browsers, do not use plain `localStorage` for real users. Encrypt values at rest or use a store your app already
  protects.
- Never sync this storage to a server without your own end-to-end encryption.

The relay copy of the Community List is always encrypted to the user; only the local mirror is plaintext.

### Encrypt at rest

Wrap any storage so each value is encrypted with AES-GCM. You choose where the key comes from: a non-extractable key in
IndexedDB, a key derived from a passphrase, or the OS keychain.

```ts
import { KeyValue } from "@applesauce/concord";

function encryptedStorage(inner, key) {
  return {
    async getItem(k) {
      const stored = await inner.getItem(k);
      if (stored == null) return null;
      const [iv, data] = stored.split(":");
      return decode(await crypto.subtle.decrypt({ name: "AES-GCM", iv: hexToBytes(iv) }, key, hexToBytes(data)));
    },
    async setItem(k, v) {
      const iv = crypto.getRandomValues(new Uint8Array(12));
      const data = await crypto.subtle.encrypt({ name: "AES-GCM", iv }, key, encode(v));
      await inner.setItem(k, `${bytesToHex(iv)}:${bytesToHex(new Uint8Array(data))}`);
    },
    removeItem: (k) => inner.removeItem(k),
  };
}

const storage = encryptedStorage(KeyValue.defaultStorage(), atRestKey);
```

## Message databases

Each envelope database belongs to one account and community. It stores authenticated wraps and signed evidence alongside
decrypted messages and their indexes. The built-in persistent adapters do not encrypt stored data; protect it like other
private app data. Use community and channel APIs for message reads so visibility and expiry rules are applied.

```ts
import { ConcordClient, Envelopes } from "@applesauce/concord/client";

const client = new ConcordClient({
  signer,
  storage: durableAccountStorage,
  envelopeDatabaseFactory: Envelopes.createIndexedDBEnvelopeDatabaseFactory(),
});
```

Pair a persistent envelope database with durable account-scoped `storage` so keys and cleanup records survive with it.
On the web, pass a stable `{ prefix: "my-app:concord" }` to give the IndexedDB databases an app namespace. Prefixes do
not isolate mutually untrusted same-origin code.

```ts
const envelopeDatabaseFactory = Envelopes.createSqliteEnvelopeDatabaseFactory(
  (account, community) => openDedicatedConnection(account, community),
);
```

With SQLite, supply a dedicated connection to its own database file for each account and community, and close it after
the adapter has closed. The tables have fixed names, so two communities cannot share one file. With memory, reuse one
`createMemoryEnvelopeDatabaseFactory()` instance to share data across opens in the same process.

Each factory also takes a `retention` option to change how many not-yet-visible messages are held per community, channel
and author, for example `{ retention: { authorMaxCount: 20 } }`; omitted caps keep `Envelopes.DEFAULT_RETENTION_POLICY`.

The built-in SQLite and IndexedDB stores upgrade an existing database in place the first time it opens; stored messages
are kept. A SQLite file created with a custom `tablePrefix` is refused rather than opened empty. SQLite reuses the space
an upgrade frees but does not return it to the disk until the app runs `VACUUM`.

Retention changes expose committed receipts through `changes$` and successful `transition` results. They describe the
final rows and removals per partition, including evictions, so consumers can update local views from the write itself.
Use a complete receipt only against its matching generation and previous revision; reconcile missing or incomplete
receipts from storage instead. A removed wrap does not imply every copy of its rumor is gone. Channel admission uses
these committed rows directly for durable-input notifications, falling back to confirmation reads when receipts are
unavailable or incomplete.

### Standalone private channels

Give a standalone `ConcordPrivateChannel` a scoped handle from your own store. The handle limits the engine to one
partition of one account and community, and stops working when that generation closes. Pass the community material and
rotation permissions as one `authority` value stream (a `BehaviorSubject` works) and push a new snapshot whenever they
change. In `commitKeyChange`, persist the new key, recheck the guards, then install it; only install a removal once your
durable cleanup intent and material update have been accepted. Subscribe to `admission$` to see messages as they become
stored history.

For standalone channels, `bans` controls visibility and which new messages are kept. If you supply it, use `settledBans`
to confirm when pending history can become visible and when already held messages from banned authors can be erased.
Emit `undefined` while the policy is unsettled and an empty set when it is settled with no bans.

```ts
import { BehaviorSubject } from "rxjs";
import { ConcordPrivateChannel, Envelopes } from "@applesauce/concord/client";

const database = envelopeDatabaseFactory(pubkey, communityId);
const store = new Envelopes.ConcordEnvelopeStore(database);
const authority = new BehaviorSubject({ material, isAuthorized: (rotator: string) => rotator === owner });
const channel = new ConcordPrivateChannel({
  ...channelOptions,
  authority,
  channelKey,
  partition: await store.partition(`channel:${channelKey.id}`),
  commitKeyChange: async (key, guards) => {
    await saveChannelKey(key);
    if (!guards.validate()) return false;
    guards.install();
    return true;
  },
});
await channel.start();

channel.dispose();
await channel.drain();
// When all users of the store are done:
store.dispose();
await store.drain();
await database.close();
```

Envelope storage queues local work with limited execution concurrency and priority for authority work. Download bursts
do not hit a default queue-count, aggregate-byte, or operation-time limit; sync batches wait for persistence before
requesting the next batch. Applications can still opt into hard admission limits or operation deadlines through store
options.

To read a store directly, subscribe to `partition.view$(filters, { mode: "window", limit, maxRows, maxBytes })` (the
newest `limit` rumors) or `{ mode: "resident", maxRows, maxBytes }`: it emits bounded rows together with their
`hydration`, and only `hydration.status === "ready"` means the rows are complete. A `provisional` view with `covers` is
reconciling cached history and still holds every row of that earlier complete read.

Covered views incorporate committed insertions and relay observations directly in memory; successful writes and
unchanged duplicates do not require a confirmation scan. Evidence views also merge arrivals while hydrating older cached
rows. Persistence acknowledgment is separate from hydration coverage and protocol authority.

Evidence views with complete, bounded wrap coverage also apply retention changes and removals directly, retaining
another wrap when the displayed representative disappears. Resident and window views can reuse a matching wrap supplied
by the same commit; otherwise they recover missing representatives from storage. Removing a nonresident rumor does not
reload these views. With receipt-less adapters, disposition and held-source filters withdraw unconfirmed rows until
storage reconciles their visibility.

Small exact-ID rumor and envelope queries use bounded primary-key reads, so resolving a few known messages does not scan
unrelated history.

Use `count(filters, scope)` to count distinct stored rumors in a single local snapshot. SQLite computes the count in
SQL. IndexedDB counts an index range directly when possible; compound filters can still take time proportional to the
candidate range, but do not collect the matching IDs or messages in application memory.

Channel timelines ignore writes known to affect only other channels, even when they share a public-history partition.
Relay-observation updates do not reload timelines or replay covered membership activity; visibility changes still
refresh the affected projections.

Covered membership activity applies committed additions, source changes and removals directly, keeping unaffected
members visible without replaying the partition. Missing coverage, revision gaps and exceeded resident budgets trigger
reconciliation instead of reporting the old activity as ready; source restrictions and removals withdraw affected
membership evidence immediately.

Channel readiness updates reuse resident content rather than restarting timeline reads. Membership readiness alone does
not restart channel visibility work; changed membership and access evidence still do.

### When history is deleted

- Leaving a community or being removed by a Refounding erases its managed history, media and recovery records.
- Leaving or losing access to a private channel erases its private history and media, not the channel's public-era
  history. Making the channel public keeps private-era history readable to existing holders, not new members.
- Dissolution preserves held history. A deletion in Control is not itself proof that the reader lost private access.

Cleanup is recorded before erasure and resumes on account startup even if the community is no longer open.
`client.retryStorageCleanup()` retries failed work. Rejoining waits for cleanup to finish and gets a fresh generation;
an old channel handle cannot write into it.

Observe `client.cleanupStatus$` for current fenced scopes, including removed communities; a completed retry can still
leave failed scopes listed. Live admission failures belong to `community.ingestionStatus$`, not deletion cleanup.

### Expired messages

`community.purgeExpiredMessages()` removes expired messages from the stores of every channel the community still lists,
and from the cached wraps it can still decrypt. See [Messaging](./messaging) for disappearing messages and scheduled
purges.

`community.expirationStatus$` tracks the current sweep separately from sync; an explicit purge rejects if any partition
fails, and a later successful full sweep clears that failure.

What your app must sweep itself:

- app caches that copy decrypted messages, such as search indexes, notification previews and exports;
- the stores of deleted channels;
- the stores of communities the user left, was removed from or was refounded out of, and of a dissolved community once
  its purge schedule has ended;
- wraps whose keys the client no longer holds.

For your own sweeps, use `isRumorExpired` from `@applesauce/concord/helpers` and never delete deletion requests. Note
that applesauce-core stores apply their own, more lenient expiration check when a rumor is added.

## Media uploads

The library has no Blossom or HTTP dependency; your app supplies the uploader:

```ts
uploader = {
  async upload(file, communityId, options) {
    // encrypt, upload, and return a media attachment
  },
};
```

It is used by `sendMessage` with files and by `setCommunityImage`. Both throw before publishing if no uploader is set.

### Choosing servers

The library decides where each upload goes and passes it as `options.targets`:

- the community's own media servers, when an admin has set them (`community.admin.setMediaServers`, stored in the
  metadata's `custom.blossom_servers`);
- otherwise the uploading user's Blossom server list (kind 10063), read through the event store; each upload also asks
  relays for the newest list, so one published from another app reaches the next upload.

```ts
import type { Media } from "@applesauce/concord/client";

async function uploadToTargets(ciphertext: Blob, options: Media.ConcordUploadOptions) {
  const { servers, source } = options.targets; // source: "community" | "user" | "none"
  for (const server of servers) {
    try {
      return await uploadTo(server, ciphertext); // your Blossom upload
    } catch {
      // try the next one
    }
  }
  throw new Error(source === "none" ? "no media server configured" : "no media server accepted the upload");
}
```

When every community server refuses, fail and let the user retry: the admin chose where community media lives. The
library never uses `targets.fallback` (the user's own servers, filled only from a list already loaded) and apps should
not either when `source` is `"community"`. With `source: "none"` use your own defaults or ask the user to add a server.
Show the current choice with `community.uploadTargets$`; if you call your uploader yourself, pass it
`{ targets: await community.resolveUploadTargets({ signal }) }`.

**Never upload plaintext.** `sendMessage` does not check that your uploader returned `encryption`; if it returns only a
`url`, the message points at a public plaintext file. Encrypt every file with AES-GCM and a fresh key and nonce.
`setCommunityImage` also needs the plaintext hash as `originalSha256`.

### Example: a Blossom uploader

```ts
const blossomUploader = {
  async upload(file, communityId, options) {
    options.onProgress?.("encrypting");
    const plain = await file.arrayBuffer();
    const keyBytes = crypto.getRandomValues(new Uint8Array(32));
    const nonce = crypto.getRandomValues(new Uint8Array(16));
    const key = await crypto.subtle.importKey("raw", keyBytes, "AES-GCM", false, ["encrypt"]);
    const cipher = await crypto.subtle.encrypt({ name: "AES-GCM", iv: nonce }, key, plain);

    options.onProgress?.("uploading");
    const blob = await uploadToBlossom(
      options.targets.servers,
      new Blob([cipher], { type: "application/octet-stream" }),
    );

    return {
      url: blob.url,
      type: file.type, // the plaintext type, so readers know how to render it
      sha256: blob.sha256, // hash of the ciphertext
      originalSha256: await sha256Hex(plain), // hash of the plaintext
      size: blob.size,
      encryption: { algorithm: "aes-gcm", key: bytesToHex(keyBytes), nonce: bytesToHex(nonce) },
    };
  },
};
```

`options.targets` says where to upload and `communityId` lets you pick credentials per community. Calling `onProgress`
lets `sendMessage`'s `onUploadProgress` show whether a file is being encrypted or uploaded. To read attachments back,
see [Messaging](./messaging).

## Reading encrypted media

For a channel message or thread reply rumor, `parseImeta(message.tags)` returns attachments keyed by URL. Pass a map
value directly to `channel.media.load()` to read the file.

```ts
import { ConcordClient, Media } from "@applesauce/concord/client";
import { parseImeta } from "@applesauce/concord/helpers";

const mediaFactory = Media.createIndexedDBMediaStoreFactory(pubkey);
const client = new ConcordClient({
  signer,
  mediaFactory,
  mediaTransport: Media.createFetchMediaTransport({ allowedOrigins: ["https://media.example.com"] }),
});
const [attachment] = parseImeta(message.tags).values();
if (attachment) {
  const result = await channel.media.load(attachment, { signal });
  if (result.status === "ready") {
    // Use result.blob as the decrypted file.
  }
}

const icon = await community.media.readImage("icon", { signal });
if (icon.status === "ready") {
  const url = URL.createObjectURL(icon.blob);
  // Display it, then revokeObjectURL(url) when done.
}
```

Reads are explicit: incoming messages never trigger downloads. The client selects partitions from current channel
visibility and verifies authenticated decryption and supplied hashes before retaining ciphertext. Missing encryption
never falls back to plaintext. Images accept PNG, JPEG, GIF and WebP signatures, not SVG or HTTP Content-Type.
Unavailable outcomes carry a reason; a later explicit read retries. A changed icon/banner returns `stale`. Pass
`onDownload` to learn when a read actually goes to the network: it is not called for a cache hit or a refused host.

Without a factory, reads use bounded session-memory ciphertext storage; without a transport they are cache-only. The
fetch transport accepts only explicitly allowlisted HTTP or HTTPS origins (so `.onion` servers work through a
Tor-capable fetch) and denies redirects and credentials; it is not a DNS-rebinding-safe SSRF filter. The client and the
fetch transport refuse private and LAN addresses (`.local`, `10.x`, `192.168.x`, loopback) for message attachments and
community icons and banners alike, reporting `"refused"`, unless a `networkPolicy` allows them. Community upload servers
follow the same policy, and uploads fail with `ConcordMediaRefused` when it refuses them all; the user's own kind 10063
list is trusted. See [Local network addresses](./client#local-network-addresses). Custom transports own the rest of
their destination policy and bounded, cancelable I/O.

Private partitions are erased with private history on access loss; public-channel media shares community storage.
Public-to-private changes do not erase other channels' shared public history. Rekeys and community refoundings retain
authorized history. Disposal cancels reads but does not delete durable caches or close injected factories. The app owns
injected factories: await `close()` to release connections, or `deleteAll()` for account-wide logout erasure, alongside
envelope/draft/list caches. Coordinate disposal across live browser tabs before deleting; separate databases do not
isolate mutually untrusted same-origin code.

## Putting it together

```ts
const client = new ConcordClient({
  signer,
  storage: encryptedStorage(KeyValue.defaultStorage(), atRestKey),
  envelopeDatabaseFactory: Envelopes.createIndexedDBEnvelopeDatabaseFactory(),
  uploader: blossomUploader,
  relays: ["wss://relay.example.com"],
});
await client.start();
```

See [Client](./client) for the other options and the lifecycle.
