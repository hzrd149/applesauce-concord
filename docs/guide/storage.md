# Storage and media

`ConcordClient` does no storage or upload I/O of its own; you plug it in through three options. This page explains what
each one holds, what to protect, and how to write your own.

```ts
const client = new ConcordClient({
  signer,
  storage, // key/value store: membership mirror and recovery records
  databaseFactory, // per-plane databases for decrypted messages
  uploader, // encrypts and uploads attachments and community images
});
```

All three are optional:

- `storage` defaults to `KeyValue.defaultStorage()`: `localStorage` when it exists, otherwise memory. In a browser that
  means **plaintext `localStorage`**, so pass your own (see [Encrypt at rest](#encrypt-at-rest)).
- `databaseFactory` defaults to in-memory stores, so history is synced again from relays after every reload.
- `uploader` defaults to none, so sending files and setting community images throw.

`ConcordCommunity` accepts the same three options; the client passes its own to every community it runs.

Each kind of storage has its own namespace, exported from `@applesauce/concord` and `@applesauce/concord/client`,
holding its interface and the prebuilt stores:

- `KeyValue`: `ConcordStorage`, `memoryStorage()`, `defaultStorage()` and `normalizeStorage()`.
- `Databases`: `ConcordDatabaseFactory`, `createIndexedDBDatabaseFactory()` and `createChannelInputStorage()`.
- `Drafts`: `ConcordDraftStore` and the memory, key/value, IndexedDB and SQLite draft stores (see
  [Drafts](./messaging#drafts)).
- `Media`: `ConcordUploader`.

## Remembering list decryptions

Pass an optional `decryptionCache` to `ConcordClient` to avoid asking the signer to decrypt unchanged Community and
Invite Lists after reloads. It uses applesauce's `EncryptedContentCache` interface: `getItem(eventId)` returns plaintext
or `null`, and `setItem(eventId, plaintext)` stores it. Protect this storage: it contains community keys and private
invite signing keys. The app owns cache retention and clearing on logout.

With `autoUnlock: false`, lists remain locked until explicitly unlocked, even when cached. Fragment unlocking and
`client.invites.unlock()` use the configured cache; standalone list casts accept it as `.unlock(signer, cache)`, and
`unlockCommunityList` / `unlockInviteList` accept it as their third argument. Cache failures fall back to ordinary
decryption. Direct Invites retain their separate `giftWrapReceiverOptions.decryptionCache` setting.

Restoring the membership mirror does not itself mark `communityListDirty$` true; the client compares it with the
decrypted remote list to identify unpublished changes.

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
- On logout, remove that user's `concord:` keys. With the IndexedDB factory, also call `databaseFactory.deleteAll()`.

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

Each community keeps one rumor store per plane: the control plane, the guestbook, public channels together, and each
private channel on its own. `databaseFactory(communityId, planeKey)` is called the first time a plane is needed. Return
a database to persist that plane, or `undefined` to keep it in memory.

Keep the full `planeKey` when naming a database: after the first community rotation each Control pair has its own cache.
On upgrade, Concord can re-fetch Control for a rotated community rather than reuse unscoped cache rows.

When you set a persistent `databaseFactory` on `ConcordClient` or `ConcordCommunity`, pair it with account-scoped
key/value `storage` that lasts as long as the database. Concord uses it to remember the verified stream behind each
cached message and apply its retirement cutoff after restart. The default in-memory fallback cannot preserve that
information across restarts; a failed write, including a browser storage quota error, fails intake of that message.

### Browser IndexedDB

The built-in factory persists every plane in IndexedDB, with a separate database per account, community and plane:

```ts
import { ConcordClient, Databases } from "@applesauce/concord/client";

const databaseFactory = Databases.createIndexedDBDatabaseFactory(await signer.getPublicKey());
const client = new ConcordClient({ signer, storage: durableAccountStorage, databaseFactory });
await client.start();

// at account teardown: release the client first, then the connections
client.dispose();
await databaseFactory.close(); // or `deleteAll()` at logout to also erase this account's databases
```

Pass `{ prefix: "my-app:concord" }` to keep apps on the same origin apart. `close()` keeps the data; the factory also
supports `await using`. The data is plaintext on the device. The factory implements `drop()`, so leaving a community
erases its databases (see [When history is deleted](#when-history-is-deleted)).

### A custom factory

Return any applesauce-core `IAsyncEventDatabase` for the planes you want to keep:

```ts
const databaseFactory = (communityId, planeKey) => {
  // keep chat; the small protocol planes re-sync quickly
  if (planeKey === "channels" || planeKey.startsWith("channel:")) {
    return openRumorDatabase(`concord/${accountPubkey}/${communityId}/${planeKey}`);
  }
  return undefined;
};
```

Good to know:

- The factory must return synchronously. Open connections first, or return an adapter that waits for them internally.
- Keep every adapter isolated by account, community and plane.
- Your app owns the connections. Disposing a community releases its stores but never closes or erases a database.
- Stored rumors are decrypted messages, including the keys of attached files. Treat the database as sensitive.
- Only decrypted and verified rumors reach a database, never raw relay data.
- Set size limits or general cache eviction in your database; Concord enforces message expiry and known stream
  retirement cutoffs.

### Standalone private channels

If you construct `ConcordPrivateChannel` directly, don't pass a bare `AsyncRumorStore`. Create the store and its
retention owner together using the channel key you've already accepted, so the factory can apply its known cutoffs
before you read the store. Persist updated keys in `onKeyChange` and restore them with the same account, community,
channel, database and key/value storage on restart. Use one handle per channel for that account and community, and omit
`database` for an in-memory store.

```ts
import { ConcordPrivateChannel, Databases } from "@applesauce/concord/client";

const input = Databases.createChannelInputStorage({ pubkey, communityId, channelKey, storage, database });
const channel = new ConcordPrivateChannel({
  ...channelOptions,
  channelKey,
  store: input.store,
  retention: input.retention,
  onKeyChange: saveChannelKey,
});
await channel.start();

// Teardown: stop the engine before releasing or deleting its store.
channel.dispose();
await channel.drain();
await input.dispose(); // keeps saved data
// To erase it instead: await input.drop(deleteChannelDatabase);
```

The handle drains its own writes but does not close your database connection.

### When history is deleted

Give the factory an optional `drop(communityId, planeKey?)` method to let Concord erase history it no longer needs. A
plain function without `drop` keeps everything.

```ts
const databaseFactory = Object.assign(
  (communityId: string, planeKey: string) => openRumorDatabase(name(communityId, planeKey)),
  {
    // no planeKey: erase every plane of the community
    drop: (communityId: string, planeKey?: string) => deleteRumorDatabases(communityId, planeKey),
  },
);
```

Concord calls `drop` after it has disposed the affected stores:

- **Leaving a community** with `client.leave()` or `community.leave()` drops every plane of that community and removes
  its saved Dissolution and pending Refounding keys. The leave still resolves if cleanup fails.
- **Being removed by a Refounding** does the same, in the background.
- **A guestbook epoch** whose root is no longer held is dropped as `guestbook@<epoch>`.
- **Leaving a private channel**, losing access, deleting it, or making it public erases its private rumor and media
  partitions; an ordinary rekey that preserves access keeps cached history.
- **A dissolved community** keeps everything; its history stays readable.

A later request for a dropped plane must return an empty database, so rejoining starts fresh. Failures are reported on
`diagnostics$` with stage `storage-cleanup`. Call `client.retryStorageCleanup()` (or the standalone community
equivalent) to retry failed deletions, even after disposal; affected partitions stay closed until cleanup succeeds.
Custom rumor factories must implement `drop` for durable history erasure.

Reopening a community waits for its removal cleanup to finish; a custom `drop` must settle without awaiting a rejoin of
that same community.

### Expired messages

`community.purgeExpiredMessages()` removes expired messages from the stores of every channel the community still lists,
and from the cached wraps it can still decrypt. See [Messaging](./messaging) for disappearing messages and scheduled
purges.

What your app must sweep itself:

- caches outside `databaseFactory` that copy decrypted messages, such as search indexes, notification previews and
  exports;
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

**Never upload plaintext.** `sendMessage` does not check that your uploader returned `encryption`; if it returns only a
`url`, the message points at a public plaintext file. Encrypt every file with AES-GCM and a fresh key and nonce.
`setCommunityImage` also needs the plaintext hash as `originalSha256`.

### Example: a Blossom uploader

```ts
const blossomUploader = {
  async upload(file, communityId, options) {
    options?.onProgress?.("encrypting");
    const plain = await file.arrayBuffer();
    const keyBytes = crypto.getRandomValues(new Uint8Array(32));
    const nonce = crypto.getRandomValues(new Uint8Array(16));
    const key = await crypto.subtle.importKey("raw", keyBytes, "AES-GCM", false, ["encrypt"]);
    const cipher = await crypto.subtle.encrypt({ name: "AES-GCM", iv: nonce }, key, plain);

    options?.onProgress?.("uploading");
    const blob = await uploadToBlossom(new Blob([cipher], { type: "application/octet-stream" }));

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

`communityId` lets you choose servers or credentials per community. Calling `onProgress` lets `sendMessage`'s
`onUploadProgress` show whether a file is being encrypted or uploaded. To read attachments back, see
[Messaging](./messaging).

## Reading encrypted media

```ts
const mediaFactory = Media.createIndexedDBMediaStoreFactory(pubkey);
const client = new ConcordClient({
  signer,
  mediaFactory,
  mediaTransport: Media.createFetchMediaTransport({ allowedOrigins: ["https://media.example.com"] }),
});
const attachment = await channel.media.load(message.attachments[0], { signal });
const icon = await community.media.readImage("icon", { signal });
if (icon.status === "ready") {
  const url = URL.createObjectURL(icon.blob);
  // Display it, then revokeObjectURL(url) when done.
}
```

Reads are explicit: incoming messages never trigger downloads. The client selects partitions from current channel
visibility and verifies authenticated decryption and supplied hashes before retaining ciphertext. Missing encryption
never falls back to plaintext. Images accept PNG, JPEG, GIF and WebP signatures, not SVG or HTTP Content-Type.
Unavailable outcomes carry a reason; a later explicit read retries. A changed icon/banner returns `stale`.

Without a factory, reads use bounded session-memory ciphertext storage; without a transport they are cache-only. The
fetch transport accepts only explicitly allowlisted HTTPS origins and denies redirects, credentials and obvious private
IP literals; it is not a DNS-rebinding-safe SSRF filter. Custom transports own destination policy and bounded,
cancelable I/O.

Private partitions are erased with private history on access loss; public-channel media shares community storage.
Public-to-private changes do not erase other channels' shared public history. Rekeys and community refoundings retain
authorized history. Disposal cancels reads but does not delete durable caches or close injected factories. The app owns
injected factories: await `close()` to release connections, or `deleteAll()` for account-wide logout erasure, alongside
rumor/draft/list caches. Coordinate disposal across live browser tabs before deleting; separate databases do not isolate
mutually untrusted same-origin code.

## Putting it together

```ts
const client = new ConcordClient({
  signer,
  storage: encryptedStorage(KeyValue.defaultStorage(), atRestKey),
  databaseFactory: Databases.createIndexedDBDatabaseFactory(pubkey),
  uploader: blossomUploader,
  relays: ["wss://relay.example.com"],
});
await client.start();
```

See [Client](./client) for the other options and the lifecycle.
