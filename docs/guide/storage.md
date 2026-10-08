# Storage and media

`ConcordClient` stays I/O-agnostic through three injectable interfaces. `storage` is a key/value store for membership
state and cursors, `storeFactory` creates the per-plane caches of decrypted rumors, and `uploader` encrypts and uploads
media. This page explains what each one holds, what to protect, and how to write your own.

```ts
const client = new ConcordClient({
  signer,
  pool,
  storage, // ConcordStorage: membership + key material mirror, cursors
  storeFactory, // ConcordStoreFactory: per-plane rumor caches
  uploader, // ConcordUploader: encrypt + upload attachments and community images
});
```

All three options are optional, and the same three options exist on `ConcordCommunityOptions`. They are typed by the
interfaces below, which are exported from `@applesauce/concord` and `@applesauce/concord/client`.

## The `Storage` namespace

`Storage` is exported from both `@applesauce/concord` and `@applesauce/concord/client`:

| Export                                                                                                                           | What it is                                                                               |
| -------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------- |
| `memoryStorage()`                                                                                                                | An in-memory `ConcordStorage`, lost on reload. Good for tests and throwaway sessions.    |
| `defaultStorage()`                                                                                                               | Wraps `globalThis.localStorage` if it exists, otherwise falls back to `memoryStorage()`. |
| `PendingRefoundingStore`                                                                                                         | Self-encrypted, durable record of an in-progress Refounding. Used internally.            |
| `MAX_CHANNEL_CACHE`                                                                                                              | `300`. A suggested limit on cached rumors per channel. The engine does not enforce it.   |
| `CachedEntry`, `CachePlane`                                                                                                      | Types describing a decoded-rumor cache entry. The engine does not use them.              |
| `ConcordStorage`, `ConcordStoreFactory`, `ConcordRumorStore`, `ConcordUploader`, `ConcordUploadOptions`, `ConcordUploadProgress` | The interfaces covered below.                                                            |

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

| Key                                         | Written by            | Contents                                                                                                                                 |
| ------------------------------------------- | --------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- |
| `<pubkey>` (the user's raw hex pubkey)      | `ConcordClient`       | JSON mirror of the Community List: `{ entries, tombstones, ... }`. Each entry holds the full `JoinMaterial`. **Plaintext key material.** |
| `concord:direct-invites:<pubkey>:cursor`    | Direct-invite watcher | Unix-seconds cursor for the inbox fetch.                                                                                                 |
| `concord:direct-invites:<pubkey>:dismissed` | Direct-invite watcher | Ids of invites the user dismissed locally.                                                                                               |
| `concord:pending-refounding:v1:<sha256>`    | `ConcordCommunity`    | An in-progress Refounding, including the next epoch's keys. **NIP-44 self-encrypted** with the user's signer.                            |

How the client uses these:

- **Membership mirror.** On `start()`, the client loads the mirror first, so joined communities resume instantly and
  offline. It then merges the copy fetched from relays using the Community List CRDT, which means a stale mirror cannot
  override a leave recorded on another device. The mirror is rewritten on every join, leave, key delivery, channel
  rotation and Refounding, and those writes are serialized.
- **Direct-invite keys.** The prefix can be overridden with the `cursorKey` option on a standalone `InviteWatcher`.
- **Pending Refounding.** This record lets an interrupted Refounding resume after a reload. Its key is a hash of
  `pubkey:communityId`, so neither value appears in the key. The record requires a NIP-44-capable signer. See
  [Admin](./admin).

Because the mirror's key is just the bare pubkey, give Concord its own storage namespace, for example a dedicated
IndexedDB object store or a key prefix. Otherwise the mirror can collide with other app data.

### What is sensitive

The membership mirror contains, for every community you belong to:

- `community_root`: lets anyone decrypt every public channel and the control and guestbook planes for that epoch,
- `channels[].key` (and `held`): the keys for each private channel you hold, including keys for older epochs,
- `held_roots`: community roots from earlier epochs.

Treat this value like a password store. Anyone who reads it can read the community and also impersonate the community's
stream keys on relays. Your own identity is still safe, because sealing always uses your signer. Recommendations:

- In browsers, avoid plain `localStorage` for real users. Encrypt values at rest (see below), or keep them in a store
  your app already protects.
- Never sync this storage to a server or a third party without your own end-to-end encryption.
- On logout, remove the `<pubkey>` key and the `concord:` keys for that user.

The relay copy of the Community List is always NIP-44-encrypted to yourself, so only the local mirror is plaintext.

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

## Rumor stores: `ConcordStoreFactory`

```ts
type ConcordRumorStore = RumorStore | AsyncRumorStore; // from applesauce-core
type ConcordStoreFactory = (communityId: string, planeKey: string) => ConcordRumorStore;
```

Each community keeps one rumor store per plane. The factory is called the first time each plane is needed, and the
result lives until the community is disposed. The default factory is `() => new RumorStore()`, which keeps everything in
memory, so history is synced again from relays after every reload.

The `planeKey` values are:

| `planeKey`          | Contents                                                                              |
| ------------------- | ------------------------------------------------------------------------------------- |
| `control`           | Control-plane editions (metadata, channels, roles, grants, banlist, invite registry). |
| `guestbook@<epoch>` | Joins, leaves, kicks and snapshots for one root epoch.                                |
| `channel:<id>`      | One channel's chat (public or private). Returned by `community.channelStore(id)`.     |
| `dissolved`         | The owner's Dissolution tombstone, if any.                                            |
| `rekey`             | Root rekey events, used to follow Refoundings.                                        |

To keep history across reloads, return an `AsyncRumorStore` backed by an `IAsyncEventDatabase<Rumor>` from
applesauce-core:

```ts
import { AsyncRumorStore, type IAsyncEventDatabase, RumorStore } from "applesauce-core";
import type { Rumor } from "applesauce-core/helpers/event";
import type { ConcordStoreFactory } from "@applesauce/concord";

declare function openRumorDatabase(name: string): IAsyncEventDatabase<Rumor>; // your IndexedDB/SQLite adapter

const storeFactory: ConcordStoreFactory = (communityId, planeKey) => {
  // Persist chat. Keep the small protocol planes in memory, since they re-sync quickly.
  if (planeKey.startsWith("channel:")) {
    return new AsyncRumorStore({ database: openRumorDatabase(`concord/${communityId}/${planeKey}`) });
  }
  return new RumorStore();
};
```

Things to know:

- **Stored rumors are decrypted plaintext.** They are the message bodies themselves, plus `imeta` tags that hold
  per-file decryption keys. A persistent rumor database is as sensitive as the messages, so encrypt it at rest if the
  device is not trusted.
- **Only verified rumors are stored.** The engine adds a rumor only after decrypting it, verifying its seal and author,
  and checking its channel and epoch binding. A store never receives raw relay data. An `AsyncRumorStore` additionally
  checks that each rumor's id matches its content hash.
- **Nothing is trimmed automatically.** `MAX_CHANNEL_CACHE` is only a suggestion. Your database is responsible for any
  limit or eviction. Typing indicators (kind `23311`) are also stored, so drop them from a persistent store if you do
  not want them kept (see [Messaging](./messaging#typing-indicators)).
- **Deletes are persisted like any other rumor.** The store's delete handling (author-scoped kind `5`) still applies
  after a reload.
- `community.dispose()` calls `dispose()` on every store it created. It does not delete any data.
- `community.leaveChannel(id)` drops the channel's key, but leaves its store and cached history in place.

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

- `community.sendMessage(..., files)`: requires a returned `url`. `encryption` is added to the message's `imeta` tag.
  The other fields you return (`type`, `sha256`, `size`, `dimensions`, `blurhash`, `alt`, ...) are written into the
  `imeta` tag as well.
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

Readers will reject any other parameters with `InvalidMediaAttachmentEncryptionError`.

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
  storeFactory,
  uploader: blossomUploader,
  relays: ["wss://relay.example.com"],
});
await client.start();
```

See [Client](./client) for the other options and the client lifecycle.
