# Invites

Concord has two ways to bring someone into a community: **invite links** (a shareable URL that opens an encrypted bundle
on a relay) and **Direct Invites** (the same bundle gift-wrapped to a known pubkey). This page covers minting, listing,
revoking, refreshing and redeeming both, plus private-channel grants. The protocol is CORD-05 in the
[Concord specs](https://github.com/concord-protocol/concord).

All client APIs below come from `@applesauce/concord/client`; helpers from `@applesauce/concord/helpers`. See
[Client](./client) for constructing and starting a `ConcordClient`.

The recommended flow goes through the client and community handles:

- **Create and share a link:** `client.invites.create(communityId, { base, ... })`, then share `invite.url`.
- **Accept a link:** `client.joinByLink(url)`.
- **Accept a Direct Invite:** read `client.directInviteWatcher.invites$`, then `client.joinByBundle(invite.bundle)`.
- **Revoke a link:** `client.invites.revoke(tokenOrLink)`, which also works after you have left the community.
- **Hand private-channel keys to a member:** `community.grantChannelAccess(channelIds, pubkey)`.

Drop to the helpers, factories and casts only for things the client does not do for you: previewing a link before
joining, or sending a plain community Direct Invite. Both are shown below.

## What an invite carries

Both delivery methods hand over the same document, an `InviteBundle`. It projects member-safe join material plus
presentation fields:

- `community_id`, `owner`, `owner_salt`: community identity. `community_id` must equal `sha256(owner || owner_salt)`
  (the owner proof).
- `community_root`, `root_epoch`, `refounder`: the **current** epoch's root key only. `held_roots` is never sent, so
  joiners get no older history.
- `control_pk`: the split epoch's public Control Plane address. Members decrypt control traffic using `community_root`,
  but receive no `control_root` or control signing secret. Legacy bundles without split fields retain their historical
  derivation.
- `channels`: keys for the private channels the invite explicitly grants (empty unless you pass `channels`).
- `relays`: the community's relay set (capped at 5 on validation).
- `name`, `icon`: preview data rendered before joining.
- `creator_npub`, `label`: attribution echoed in the joiner's guestbook Join.
- `expires_at`: optional expiry in **Unix seconds**. Joining is refused after it.

Anyone holding the bundle can read the community at its current epoch, so treat invite URLs and Direct Invites as
secrets.

Ordinary links and Direct Invites omit current and historical staff secrets, even when factories receive staff join
material directly. The encryption boundary applies the member-safe projection. Their channel entries contain only the
explicitly granted channel's id, key, epoch and held channel history. Becoming staff requires a separate validated Grant
delivery; see [Staff signing capability](./admin#staff-signing-capability). Private device lists preserve capabilities
already held; see [Device capabilities](./storage#device-capabilities).

## Invite link format

```
https://chat.example.com/invite/naddr1...#<fragment>
```

- The path ends in an `naddr` for the kind `33301` bundle event at coordinate `(33301, link_signer, "")`. The
  `link_signer` is a fresh throwaway keypair minted per link. It signs the bundle, not your user key.
- The `#fragment` never reaches a web server. It is base64url bytes: a version byte (currently `4`), a flags byte, up to
  3 bootstrap relays (or a single "stock set" flag for the four built-in `STOCK_RELAYS`), then a 16-byte unlock
  **token**.
- The bundle content is NIP-44 encrypted under a key derived from the token, so the public event is useless without the
  fragment.
- The base URL is arbitrary. `joinByLink` only reads the last path segment and the fragment.

Codec helpers, all from `@applesauce/concord/helpers`:

- `parseInviteLink(url)`: returns `{ linkSigner, token, bootstrapRelays }`. Throws on a malformed URL.
- `buildInviteLink(base, linkSignerPubkey, token, relays)`: builds `$base/invite/<naddr>#<fragment>` (trailing `/` on
  `base` is stripped).
- `encodeFragment(token, relays)` / `decodeFragment(frag)`: raw fragment codec. Decoding rejects any other version and
  any token that is not 16 bytes.
- `isSafeInviteRelayURL(url)`: the gate applied to every relay taken from a link or bundle: `wss://` only, no `ws://`.
- `newInviteToken()`: 16 random bytes.

`parseInviteLink` throws `"invite link missing fragment"`, `"invalid invite naddr"`,
`"unsupported invite fragment version"` or `"invite fragment truncated: ..."`. Relays that fail `isSafeInviteRelayURL`
are dropped silently.

## Creating an invite link

Mint through the client's invite manager. It calls the community's admin surface and records the link in your private
Invite List:

```ts
import { PERM } from "@applesauce/concord";
import type { ConcordClient, ConcordCommunity } from "@applesauce/concord/client";
import { unixNow } from "applesauce-core/helpers";

declare const client: ConcordClient;
declare const community: ConcordCommunity;
declare const secretChannelId: string;

if (!community.canDo(PERM.CREATE_INVITE)) throw new Error("you cannot invite to this community");

const invite = await client.invites.create(community.communityId, {
  base: "https://chat.example.com",
  label: "Conference attendees", // private note, stays in your own encrypted list and the bundle attribution
  expiresAt: unixNow() + 7 * 24 * 60 * 60, // Unix SECONDS, one week
  channels: [secretChannelId], // optional: also hand over these private channel keys
});

console.log(invite.url); // share this
```

`community.createInvite(options)`, `community.admin.createInvite(options)` and `community.admin.invites.create(options)`
do the same thing for one community. When the community was started by a `ConcordClient`, each of them also records the
link in `client.invites`.

### `CreateInviteOptions`

- `base` (`string`, required): base URL the link is built on, e.g. your web app origin.
- `label` (`string`, optional): your note for the link. Stored in your Invite List and also carried in the bundle's
  `label` (joiners can read it).
- `expiresAt` (`number`, optional): expiry in **Unix seconds** (not milliseconds). Becomes the bundle's `expires_at`.
- `channels` (`string[]`, optional): private channel ids to grant. Each must be a channel you hold a key for, or minting
  throws.

### What minting does

1. Checks `CREATE_INVITE` (or ownership) and rejects before anything is generated or published if you lack it.
2. Generates a 16-byte token and a fresh `link_signer` keypair.
3. Builds the bundle from your current join material, the community's folded name and icon, and `creator_npub` set to
   your pubkey.
4. Signs the kind `33301` event (tag `vsk: 6`) with the link key and publishes it to the community relays. This publish
   is **fire-and-forget**: `createInvite` does not wait for a relay to accept it; if no relay accepts it, `diagnostics$`
   reports `invite-bundle-publish` keyed by the link signer pubkey.
5. Publishes a Control-Plane registry edition adding the link-signer pubkey to your invite registry (CORD-05 §5).
6. Builds the URL with the community's own relays in the fragment (never your `extraRelays`) and returns a
   `ConcordInviteLink`. When the community belongs to a `ConcordClient`, the link is also recorded in your Invite List.

### Permissions

Minting requires `CREATE_INVITE` (or ownership). Without it, `createInvite` rejects with
`"need CREATE_INVITE to create an invite"` before any bundle is published. The receiving fold applies the same rule: it
ignores registry editions from authors without `CREATE_INVITE`, so their links never show up in
`community.inviteLinks$`. Gate your UI with `community.canDo(PERM.CREATE_INVITE)` or the reactive
`community.can$(PERM.CREATE_INVITE)`. See [Admin](./admin) for roles and permissions.

Granting private channels through a link (`channels`) has no extra permission check beyond holding the channel key.

## Listing your invite links

Your minted links live in a self-encrypted, replaceable Invite List (kind `13303`) that syncs across your devices.
`client.invites` is a `ConcordInviteManager` that merges remote copies and exposes app-friendly records:

```ts
import type { ConcordClient, ConcordCommunity } from "@applesauce/concord/client";
import { unixNow } from "applesauce-core/helpers";

declare const client: ConcordClient;
declare const community: ConcordCommunity;

// The list is NIP-44 encrypted to yourself. Without `autoUnlock: true`, decrypt it on demand.
client.inviteList$.subscribe((list) => {
  if (list && !list.unlocked) void client.invites.unlock();
});

client.invites.live$.subscribe((links) => {
  for (const link of links) {
    const expired = link.expiresAt !== undefined && unixNow() > link.expiresAt;
    console.log(link.label ?? link.url, expired ? "expired" : "live");
  }
});

const mine = client.invites.forCommunity(community.communityId); // revoked links included
console.log(`${mine.filter((link) => !link.revoked).length} active links`);

// Public/Private status: every authorized creator's live link coordinates, folded from the Control Plane.
community.inviteLinks$.subscribe((links) => console.log(links.size > 0 ? "Public" : "Private"));
```

`ConcordInviteManager` members:

- `entries$`: every known link, revoked included.
- `live$`: links without a tombstone. **Expiry is not applied**, so expired links still appear here.
- `revoked$`: tombstoned links.
- `event$`: the `ConcordInviteList` cast (also `client.inviteList$`).
- `dirty$`: `true` while local changes are unpublished, including after a save that no relay accepted.
- `diagnostics$`: `InviteListDiagnostic` for each malformed entry that was skipped (`field`, `reason`, `entryIndex`).
- `get(token)`: look up one link by token.
- `forCommunity(communityId)`: all links for one community.
- `create(communityId, opts)`: mint and record (requires membership).
- `revoke(tokenOrLink)`: revoke and tombstone (works after leaving, see below).
- `unlock()` / `refresh()`: decrypt the held list / re-fetch it from relays.
- `record(link)` / `tombstone(link)` / `save()`: low-level list edits. `save()` publishes only when the plaintext
  differs from the last list a relay accepted. If the pool throws or no relay accepts it, `client.diagnostics$` reports
  `invite-list-publish` and `dirty$` turns `true`; nothing is retried on its own, so call `save()` again (for example
  once relays are reachable) to republish the same links and tombstones. Overlapping `save()` calls run one after
  another, each dated after the last, so the newest list wins.

Each `ConcordInviteLink` has `token`, `signerSk`, `signerPubkey`, `communityId`, `url`, `label?`, `channels?`,
`createdAt` and `expiresAt?` (both Unix seconds), and `revoked`. `token` and `signerSk` are secrets: never publish them.

For lower-level access, the `ConcordInviteList` cast (from `@applesauce/concord/casts`) exposes `invites`, `tombstones`,
`liveInvites` and their `$` observables, plus `bundles$`, which pairs each entry with its kind `33301` bundle cast. See
[Casts](../reference/casts).

## Revoking a link

```ts
import { type ConcordClient, InviteRevocationPublishError } from "@applesauce/concord/client";

declare const client: ConcordClient;
declare const token: string;

try {
  const revoked = await client.invites.revoke(token); // or pass the ConcordInviteLink
  console.log(revoked.revoked); // true
} catch (err) {
  // No relay accepted the tombstone. The link is still live, so retry later.
  if (err instanceof InviteRevocationPublishError) console.warn(err.message);
  else throw err;
}
```

Revocation:

1. Re-posts the bundle coordinate as an empty `vsk: 9` tombstone signed by the stored link key. At least one relay must
   acknowledge it, or the call throws `InviteRevocationPublishError` (exported from `/client`; its `stage` and
   `responses` say which step failed and what each relay answered). It extends `RequiredPublishError`, so
   `instanceof RequiredPublishError` catches any required-acknowledgment failure, while the invite class and message are
   unchanged.
2. While you are still a member, removes the link from your Control-Plane registry (also requires a relay ack, and
   `CREATE_INVITE`). If this step fails for a reason other than a missing ack, the call throws
   `"invite registry unregister failed after bundle publication"`: the bundle is already dead, but the registry entry
   remains. After you have left the community, this step is skipped and only the bundle is tombstoned, so old links can
   still be killed.
3. Adds a tombstone to your Invite List. Tombstones are **terminal**: a stale device can never bring a revoked link
   back.

`community.revokeInvite(link)` / `community.admin.invites.revoke(link)` do steps 1 and 2 for a link object you already
have. When the community belongs to a `ConcordClient`, they also record the tombstone in `client.invites`.

## Expiry

`expires_at` / `expiresAt` are **Unix seconds** everywhere: the bundle, the Invite List and `ConcordInviteLink`. Compare
them against `unixNow()` or `Math.floor(Date.now() / 1000)`, never against `Date.now()`.

- Joining (`joinByLink` or `joinByBundle`) throws `"invite expired"` once `now > expires_at`. A preview can still be
  rendered.
- Nothing auto-revokes an expired link. The bundle stays on relays and the entry stays in `live$`. Revoke it if you want
  it gone.
- `InviteWatcher.invites$` hides expired Direct Invites, and `ConcordDirectInvite.expired(now?)` checks one.

## Refreshing bundles

A bundle embeds the community root, so it goes stale after a [Refounding](./admin#refounding) (root rotation). The
client handles this for you: whenever a community adopts a Refounding, whether you ran it or another admin did, it calls
`community.refreshInviteBundles()` with every non-revoked link from `client.invites.forCommunity(id)`. Each bundle is
rebuilt from the current material (new root, epoch, control address and channel keys) and re-signed with the same link
key, so **shared URLs keep working**. A private-channel rotation does not trigger a refresh.

Two caveats:

- Only links the manager knows about are refreshed. If the Invite List is still locked (no `autoUnlock`, no
  `client.invites.unlock()`), links minted on another device are missed.
- Only a Refounding triggers it. To re-post bundles at other times (for example after rotating a channel a link grants),
  call it yourself:

```ts
import type { ConcordClient, ConcordCommunity } from "@applesauce/concord/client";

declare const client: ConcordClient;
declare const community: ConcordCommunity;

const live = client.invites.forCommunity(community.communityId).filter((link) => !link.revoked);
await community.refreshInviteBundles(live);
```

Refresh is best-effort per link: a link whose granted channel you no longer hold is skipped and reported on
`community.diagnostics$` as `invite-bundle-refresh-skipped`, keyed by the link signer pubkey (never the token), and
publishes are not awaited.

## Joining with a link

```ts
import type { ConcordClient } from "@applesauce/concord/client";

declare const client: ConcordClient;
declare const inviteUrl: string;

const community = await client.joinByLink(inviteUrl);
community.state$.subscribe((state) => console.log("joined", state.metadata?.name));
```

`joinByLink(url)` verifies before it joins:

1. Parses the link and keeps only safe `wss://` bootstrap relays. If none survive, it uses the client's `relays`.
2. Fetches kind `33301` from those relays (plus `extraRelays`) for `authors: [linkSigner]`, `#d: [""]`, waiting up to 10
   seconds.
3. Discards any returned event that is not at the exact coordinate, since relay filters are not proof. It then picks the
   newest event (ties go to the lowest id) **before** checking revocation, so a stale relay copy cannot beat a
   tombstone.
4. Throws `"invite bundle not found or revoked"` if there is no winner or the winner is `vsk: 9`.
5. Decrypts with the token. A wrong token throws from NIP-44 decryption.
6. Runs `validateInviteBundle`: it bounds every field (channels at most 256, relays at most 5, text at most 256 chars,
   and so on), drops unknown keys and checks the owner proof. Failure throws `"invite failed owner verification"`.
7. Throws `"invite expired"` if expired.
8. If you are already a member, it re-publishes your guestbook Join with your existing attribution, saves your Community
   List and returns the existing `ConcordCommunity`, so calling it again finishes a failed join. Otherwise it records
   the membership, starts the engine, publishes a guestbook Join (attributed to `creator_npub`/`label`) and publishes
   your Community List.

The joined community uses the bundle's `relays`, or the bootstrap relays if the bundle has none.

## Previewing a link before joining

There is no `previewLink` method on the client. Use the same helpers `joinByLink` uses to show the name and icon before
the user confirms:

```ts
import {
  getInviteBundle,
  INVITE_BUNDLE_KIND,
  isInviteBundleRevoked,
  isValidInviteBundle,
  parseInviteLink,
  validateInviteBundle,
} from "@applesauce/concord/helpers";
import type { InviteBundle } from "@applesauce/concord";
import { getReplaceableIdentifier } from "applesauce-core/helpers";
import type { RelayPool } from "applesauce-relay";
import { lastValueFrom, timeout, toArray } from "rxjs";

export async function previewInvite(pool: RelayPool, url: string, fallbackRelays: string[]): Promise<InviteBundle> {
  const { linkSigner, token, bootstrapRelays } = parseInviteLink(url);
  const relays = bootstrapRelays.length ? bootstrapRelays : fallbackRelays;
  const events = await lastValueFrom(
    pool
      .request(relays, [{ kinds: [INVITE_BUNDLE_KIND], authors: [linkSigner], "#d": [""] }])
      .pipe(toArray(), timeout(10_000)),
  );
  // Re-check the coordinate locally, then take the newest edition before looking at revocation.
  const newest = events
    .filter((e) => isValidInviteBundle(e) && e.pubkey === linkSigner && getReplaceableIdentifier(e) === "")
    .sort((a, b) => b.created_at - a.created_at || a.id.localeCompare(b.id))[0];
  if (!newest || isInviteBundleRevoked(newest)) throw new Error("invite not found or revoked");

  const bundle = validateInviteBundle(getInviteBundle(newest, token));
  if (!bundle) throw new Error("invite failed owner verification");
  return bundle; // bundle.name, bundle.icon, bundle.expires_at, bundle.channels.length ...
}
```

Then call `client.joinByLink(url)` to join. It fetches and verifies again on its own. If you already hold the bundle
event in a store, the `ConcordInviteBundle` cast offers `revoked`, `live`, `unlock(token)`, `bundle` and `bundle$`. The
icon is an encrypted `BlobPointer` (`url`, `key`, `nonce`, `hash`), so fetch and decrypt it before displaying it.

## Direct Invites

A Direct Invite is a standard NIP-59 gift wrap (kind `1059`) addressed to the invitee's real pubkey. Inside is a kind
`13` seal signed by the inviter and a kind `3313` rumor whose content is the `InviteBundle` JSON. The outer wrap carries
`["p", recipient]` and an index tag `["k", "3313"]`, and may carry a NIP-40 `expiration`. There is no link signer or
token and nothing to revoke: once sent, the recipient holds the bundle.

### The watcher

`ConcordClient` starts an `InviteWatcher` during `start()` (`watchDirectInvites` defaults to `true`). If you turned that
off, call `client.startDirectInviteWatcher()`, which is idempotent. Reach the watcher through
`client.directInviteWatcher` or the reactive `client.directInviteWatcher$`.

The watcher reads through an `applesauce-extra` `GiftWrapReceiver`, which loads the inbox history, stays live, answers a
relay's auth challenge with your key only when that relay refuses a read, and decrypts wraps with a bounded number of
concurrent signer requests. By default the watcher creates its own receiver that reads your NIP-17 DM relays (kind
`10050`), your NIP-65 inboxes and the client's `relays`, plus any `extraRelays`. Channel grants from co-members land on
the community relays, so those fallback relays matter. It requests only `{ kinds: [1059], "#p": [me], "#k": ["3313"] }`,
and the watcher re-checks every wrap locally and rejects any whose decrypted plaintext exceeds the envelope cap.

```ts
import type { ConcordClient } from "@applesauce/concord/client";
import { getRumorGiftWraps } from "applesauce-common/helpers/gift-wrap";

declare const client: ConcordClient;

client.startDirectInviteWatcher(); // no-op if already running
const watcher = client.directInviteWatcher!;

// Locked wraps waiting for the user. Counting them never touches the signer.
watcher.pendingCount$.subscribe((n) => console.log(`${n} invites waiting`));

// Decrypt them when the user opens the inbox (prompts a NIP-07/NIP-46 signer once per wrap).
await watcher.readPending();

watcher.invites$.subscribe(async (invites) => {
  for (const invite of invites) {
    const bundle = invite.bundle!; // invites$ only contains valid, unexpired, undismissed invites
    if (client.getCommunity(bundle.community_id)) continue; // already a member

    console.log(`${invite.inviter} invited you to ${bundle.name}`);
    if (confirm(`Join ${bundle.name}?`)) {
      await client.joinByBundle(bundle);
    } else {
      // dismiss() takes the gift wrap (or its id), not the rumor
      const wrap = getRumorGiftWraps(invite.rumor)[0];
      if (wrap) await watcher.dismiss(wrap);
    }
  }
});
```

`InviteWatcher` surface:

- `pending$` / `pendingCount$`: locked, undismissed Direct Invite wraps.
- `invites$`: decrypted, valid `ConcordDirectInvite`s, minus dismissed and expired ones.
- `allInvites$`: every decrypted valid invite, including dismissed and expired ones.
- `wraps$`, `dismissed$`, `relays$`, `status$`: raw wraps, dismissed wrap ids, inbox relays in use, and progress text
  (`""` when idle).
- `readPending()`: decrypt every pending wrap. Returns the newly unlocked invites.
- `decrypt(wrapOrId)` / `decryptAll()`: decrypt one wrap / every wrap including dismissed ones.
- `lock(wrapOrId)`: drop the plaintext, moving the wrap back to `pending$`. A receiver with a decryption cache can
  restore it, so use `dismiss` to hide an invite reliably.
- `dismiss` / `restore` / `clearDismissed` / `isDismissed`: local, persisted hiding (via `ConcordStorage`). Nothing is
  deleted from relays.
- `refresh()`, `ingest(event)`, `ingestMany(events)`: reconcile the whole inbox history again / feed wraps from another
  source.
- `receiver`: the `GiftWrapReceiver` in use, for its `authRequests$`, `decryptionState$` or `errors$`.
- `start()` / `stop()` / `dispose()`: lifecycle. `stop()` pauses; `dispose()` is final.

A standalone `new InviteWatcher({ signer, pool, ... })` is also available. Its options include `inboxRelays` (to
override discovery), `relays` (fallbacks), `extraRelays`, `scanUntagged` (also read every `#p=me` wrap for invites sent
without the `k` tag), `autoDecrypt`, `requestTimeout` (cache and discovery timeout, default 10 s), `cursorKey`,
`receiver` (a shared receiver, below) and `receiverOptions` (`decryptionCache`, `processingStore`, `cacheRequest`,
concurrency, timeout and retry settings for the receiver it creates). `overlapSeconds` is deprecated and ignored.

### Sharing a gift wrap receiver

If your app already reads the user's gift wrap inbox, for example with `WrappedMessagesClient` from
`applesauce-extra/messages`, pass that receiver to the client so invites and messages share one set of relay
subscriptions and one decryption queue:

```ts
import { GiftWrapReceiver } from "applesauce-extra/gift-wrap";

const receiver = new GiftWrapReceiver({ pubkey, signer, pool, eventStore, extraRelays: clientRelays });
const client = new ConcordClient({ signer, pool, eventStore, relays: clientRelays, giftWrapReceiver: receiver });
await receiver.start();
```

The receiver must use the client's `eventStore` and belong to the signer's pubkey. Your app owns it: the watcher never
starts, stops or disposes it, and its relays and `autoUnlock` setting apply instead of the client's. Add the client's
`relays` to its `extraRelays` so channel grants from co-members are read. The watcher picks Direct Invites out of every
wrap the receiver decrypts, so an invite unlocked by the messages client shows up in `invites$` too.

`ConcordDirectInvite` (the cast of the unwrapped rumor) exposes `inviter` (the seal author, cryptographically bound),
`bundle` (validated, or `undefined`), `valid`, `communityId`, `expiresAt` and `expired(now?)`.

### Accepting

`client.joinByBundle(bundle)` runs `validateInviteBundle` (bounds plus owner proof, throwing
`"invite failed validation"`) and the expiry check, then joins exactly like `joinByLink`. It falls back to the client's
`relays` if the bundle lists none. Revocation does not apply. If you are already a member, it re-publishes your Join
with your existing attribution, saves your list and returns the existing community.

The client **never auto-joins** a new community from a Direct Invite. It does handle one case automatically: when a
decrypted Direct Invite targets a community you are **already in** and carries channel keys, those keys are merged into
the community (`receiveChannelKeys`) and the private channels start syncing. A Direct Invite that arrives before you
join its community is applied the same way once you join it in this session.

### `autoUnlock` interplay

`ConcordClientOptions.autoUnlock` (default `false`) is the single switch for signer decryption of user-owned data:

- **`autoUnlock: false`**
  - Invite List (`client.invites`): stays locked until `client.invites.unlock()`.
  - Direct Invites (`InviteWatcher`): wraps are fetched but stay in `pending$` until `readPending()` / `decrypt()`.
- **`autoUnlock: true`**
  - Invite List (`client.invites`): decrypted as it arrives (one attempt per event).
  - Direct Invites (`InviteWatcher`): decrypted on arrival (`autoDecrypt`), so channel grants apply without any user
    action.

With `autoUnlock: false`, channel grants for communities you are already in only take effect after the app unlocks the
pending wraps. Call `readPending()` at a sensible moment, such as when the user opens the app or the inbox.

## Private-channel invites

A private channel's key reaches a new holder in one of two ways:

- **Through a link:** `createInvite({ base, channels: [channelId] })`. Everyone who joins through that link gets the
  channel keys, including prior keys held for that channel, so they can read its earlier history.
- **To a specific member:** `community.grantChannelAccess(channels, member)`, also available as
  `community.admin.grantChannelAccess`.

```ts
import type { ConcordCommunity } from "@applesauce/concord/client";

declare const community: ConcordCommunity;
declare const memberPubkey: string;

const secret = community.state$.value.channels.find((c) => c.private && !c.deleted && c.name === "mods");
if (secret) await community.grantChannelAccess(secret.channel_id, memberPubkey); // string or string[]
```

`grantChannelAccess`:

- requires `MANAGE_CHANNELS` (throws `"need MANAGE_CHANNELS to grant channel access"`) and at least one channel id;
- builds a bundle with **only** the requested channels (your other private channels are never included) and sends it as
  a Direct Invite signed by you;
- publishes to the community relays, best-effort. Publish failures are logged, not thrown;
- does not rotate keys or bump an epoch. Use `community.admin.rotateChannel` to remove access (see [Admin](./admin)).

The recipient's client merges the keys automatically if it is already a member (see
[`autoUnlock`](#autounlock-interplay)). The bundle is also a complete community invite, so a non-member who receives it
can `joinByBundle` it.

### Sending a community Direct Invite yourself

There is no client method for a plain "invite this npub" Direct Invite without channels. Compose one from the factories:

```ts
import type { ConcordCommunity } from "@applesauce/concord/client";
import { DirectInviteFactory } from "@applesauce/concord/factories";
import { buildInviteBundle } from "@applesauce/concord/helpers";
import type { RelayPool } from "applesauce-relay";

declare const community: ConcordCommunity;
declare const pool: RelayPool;
declare const recipient: string;
declare const recipientInboxRelays: string[]; // their kind 10050 relays

const state = community.state$.value;
const bundle = buildInviteBundle(community.material, {
  name: state.metadata?.name,
  icon: state.metadata?.icon,
  creator_npub: community.pubkey,
  expires_at: Math.floor(Date.now() / 1000) + 3 * 24 * 60 * 60, // Unix seconds
});
const wrap = await DirectInviteFactory.create(bundle, recipient, community.signer, {
  expiration: bundle.expires_at, // optional NIP-40 hint so relays may prune it
});
await pool.publish(recipientInboxRelays, wrap);
```

## Related

- [Concepts](./concepts): epochs, planes, Refounding.
- [Admin](./admin): permissions, channel rotation, Refounding.
- [Kinds reference](../reference/kinds): `33301`, `13303`, `3313`, `1059`.
- [Helpers reference](../reference/helpers), [Operations and factories](../reference/operations-factories),
  [Casts](../reference/casts).
