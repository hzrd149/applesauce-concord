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
- **Accept a Direct Invite:** read `client.directInvites$`, then `client.joinByBundle(invite.bundle)`.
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
- `relays`: the community's relay set (validation keeps the first 5 distinct entries; may be absent).
- `name`, `icon`: preview data rendered before joining.
- `creator_npub`, `label`: attribution echoed in the joiner's guestbook Join. A `label` over 64 UTF-8 bytes or a
  `creator_npub` that is not 64 hex characters is dropped on validation.
- `expires_at`: optional expiry in **Unix milliseconds** (CORD-05 §1). Joining is refused after it. Read it with
  `getInviteBundleExpiry(bundle)`, which returns Unix seconds and also accepts bundles minted with a seconds value.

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
- `isSafeInviteRelayURL(url)`: the gate applied to every relay taken from a link or bundle: `wss://`, or `ws://` on a
  non-loopback host (Armada communities may run on a plain `ws://` relay, for example on a LAN). Loopback hosts such as
  `localhost` and `127.0.0.1` are always refused.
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

The bundle's wire `expires_at` is **Unix milliseconds** (CORD-05 §1). Everything else is **Unix seconds**: the
`expiresAt` option and field on `ConcordInviteLink`, the Invite List entry's `expires_at`, and the Direct Invite cast's
`expiresAt`. `createInvite` converts for you. When reading a bundle yourself, use `getInviteBundleExpiry(bundle)` (Unix
seconds) or `isInviteBundleExpired(bundle, unixNow())`; both read a value below 1e11 as legacy Unix seconds.

- Joining (`joinByLink` or `joinByBundle`) throws `"invite expired"` once `now > expires_at`. A preview can still be
  rendered.
- Nothing auto-revokes an expired link. The bundle stays on relays and the entry stays in `live$`. Revoke it if you want
  it gone.
- `client.directInvites$` keeps expired Direct Invites out of `invites` (they stay in `all`), and
  `ConcordDirectInvite.expired(now?)` checks one.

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
2. Fetches kind `33301` from those relays (plus `extraRelays`) for `authors: [linkSigner]`, waiting up to 10 seconds.
   The filter carries no `#d`, because relays index an empty `d` inconsistently (CORD-05 §2).
3. Discards any returned event that is not at the exact coordinate (empty `d` included), since relay filters are not
   proof. It then picks the newest event (ties go to the lowest id) **before** checking revocation, so a stale relay
   copy cannot beat a tombstone.
4. Throws `"invite bundle not found or revoked"` if there is no winner or the winner is `vsk: 9`.
5. Decrypts with the token. A wrong token throws from NIP-44 decryption.
6. Runs `validateInviteBundle`: it bounds every field (channels at most 256, the first 5 distinct relays, a `label` of
   at most 64 bytes, and so on), drops unknown keys and checks the owner proof. Failure throws
   `"invite failed owner verification"`.
7. Throws `"invite expired"` if expired.
8. If you are already a member, the bundle's `community_root`, `control_pk` and `root_epoch` must match the ones you
   hold, or it throws `HeldCommunityMismatchError` and changes nothing (CORD-05 §1). A matching bundle adds any Channel
   keys you lack, re-sends your standing guestbook Join (the same signed event, never a second Join, CORD-02 §5) or
   publishes one when none stands, saves your Community List and returns the existing `ConcordCommunity`, so calling it
   again finishes a failed join.
9. Otherwise it authenticates the delivered root before recording anything: the owner's genesis metadata edition must
   open under the delivered keys (on a rotated epoch, a metadata edition bound to the community plus an owner-signed
   edition). An anchor already in your event store counts; otherwise it reads the Control Plane from the community's
   relays. A read that no relay completes, an empty plane or a plane without the anchor throws
   `CommunityRootUnverifiedError` (with `reason` `"unreachable"`, `"empty"` or `"no-anchor"`), and nothing is recorded
   or published, so you can retry later.
10. It then records the membership, starts the engine, publishes a guestbook Join (attributed to `creator_npub`/`label`)
    and publishes your Community List.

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

### Reading Direct Invites

During `start()` the client folds the user's gift wrap inbox into `client.directInvites$`, a `ConcordDirectInvites`
value:

- `pending`: locked wraps indexed as Direct Invites that are not dismissed. Counting them never touches the signer.
- `invites`: decrypted invites with a valid bundle that are neither dismissed nor expired.
- `all`: every decrypted valid invite, including dismissed and expired ones.
- `dismissed`: the dismissed wrap and invite ids.

Reading goes through an `applesauce-extra` `GiftWrapReceiver`, exposed as `client.giftWrapReceiver`. It loads the inbox
history, stays live, answers a relay's auth challenge with your key only when that relay refuses a read, and bounds
concurrent signer requests. Unless you share your own receiver (below), the client creates one that reads your NIP-17 DM
relays (kind `10050`), your NIP-65 inboxes and the client's `relays`, plus any `extraRelays`, requesting only
`{ kinds: [1059], "#p": [me], "#k": ["3313"] }`. This library delivers channel grants to your inbox relays and the
community relays, so the client's relays matter. Every wrap is re-checked locally, and one whose decrypted plaintext
exceeds the envelope cap is never listed. With `watchDirectInvites: false` the receiver is created but not started; call
`client.giftWrapReceiver.start()` when you want it to read.

```ts
import type { ConcordClient } from "@applesauce/concord/client";

declare const client: ConcordClient;

client.directInvites$.subscribe(({ pending }) => console.log(`${pending.length} invites waiting`));

// Decrypt them when the user opens the inbox (prompts a NIP-07/NIP-46 signer once per wrap).
await client.readPendingDirectInvites();

client.directInvites$.subscribe(async ({ invites }) => {
  for (const invite of invites) {
    const bundle = invite.bundle!; // invites only holds valid, unexpired, undismissed invites
    if (client.getCommunity(bundle.community_id)) continue; // already a member

    if (confirm(`Join ${bundle.name}?`)) await client.joinByBundle(bundle);
    else await client.dismissDirectInvite(invite);
  }
});
```

Direct Invite methods on the client, all of which need a started client:

- `readPendingDirectInvites()`: decrypt every pending wrap, one signer request at a time. Returns the newly unlocked
  invites; wraps that fail stay pending.
- `unlockDirectInvite(wrapOrId)`: decrypt one wrap. Returns the invite, or `undefined` when the wrap is not a valid
  Direct Invite, and rejects when the signer refuses.
- `dismissDirectInvite(target)` / `restoreDirectInvite(target?)`: hide or show an invite by its wrap, wrap id, invite or
  invite id, persisted in `ConcordStorage`. Dismissing an invite also hides copies of it in other wraps, and nothing is
  deleted from relays. `restoreDirectInvite()` without a target restores every dismissal.

To fold Direct Invites without the client, use `ConcordDirectInvitesModel(pubkey, dismissed$)` from
`@applesauce/concord/models` on the store that holds the wraps. It emits validated rumors; cast them with
`castEvent(rumor, ConcordDirectInvite, store)`. `readDirectInviteRumor(wrap)` from `@applesauce/concord/helpers` checks
one unlocked wrap, including Armada's invites, whose sealed rumor has no `id` (the id is computed from its contents);
`getDirectInviteRumor(wrap)` reads only rumors that carry their id.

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

The receiver must use the client's `eventStore` and belong to the signer's pubkey. Your app owns it: the client never
starts, stops or disposes it, and its relays and `autoUnlock` setting apply instead of the client's. Add the client's
`relays` to its `extraRelays` so channel grants from co-members are read. Every wrap the receiver decrypts is checked
for a Direct Invite, so an invite unlocked by the messages client shows up in `directInvites$` too, even one sent
without the `k` tag.

Without a shared receiver, `giftWrapReceiverOptions` configures the client's own, for example a `decryptionCache` or
`processingStore` so invites are not decrypted again after a reload.

### Accepting

`client.joinByBundle(bundle)` runs `validateInviteBundle` (bounds plus owner proof, throwing
`"invite failed validation"`) and the expiry check, then joins exactly like `joinByLink`, root authentication and the
held-community check included. It falls back to the client's `relays` if the bundle lists none. Revocation does not
apply. If you are already a member, it adds the bundle's missing Channel keys, re-sends your standing Join (or publishes
one when none stands), saves your list and returns the existing community.

The client **never auto-joins** a new community from a Direct Invite. It does handle one case automatically: when a
decrypted Direct Invite targets a community you are **already in** and carries channel keys, those keys are merged into
the community (`receiveChannelKeys`) and the private channels start syncing. A Direct Invite that arrives before you
join its community is applied the same way once you join it in this session.

### `autoUnlock` interplay

`ConcordClientOptions.autoUnlock` (default `false`) is the single switch for signer decryption of user-owned data:

- **`autoUnlock: false`**
  - Invite List (`client.invites`): stays locked until `client.invites.unlock()`.
  - Direct Invites: wraps are fetched but stay in `directInvites$.pending` until `readPendingDirectInvites()` or
    `unlockDirectInvite()`.
- **`autoUnlock: true`**
  - Invite List (`client.invites`): decrypted as it arrives (one attempt per event).
  - Direct Invites: decrypted on arrival by the client's own receiver, so channel grants apply without any user action.
    A shared receiver follows its own `autoUnlock` setting.

With `autoUnlock: false`, channel grants for communities you are already in only take effect after the app unlocks the
pending wraps. Call `readPendingDirectInvites()` at a sensible moment, such as when the user opens the app or the inbox.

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
- publishes to the recipient's inbox (their kind `10050` relays, else their NIP-65 read relays, else the stock relays,
  as CORD-05 §6 and Armada expect) and to the community relays, best-effort. Publish failures are logged, not thrown;
- does not rotate keys or bump an epoch. Use `community.admin.rotateChannel` to remove access (see [Admin](./admin)).

The recipient's client merges the keys automatically if it is already a member (see
[`autoUnlock`](#autounlock-interplay)). The bundle is also a complete community invite, so a non-member who receives it
can `joinByBundle` it.

### Sending a community Direct Invite yourself

There is no client method for a plain "invite this npub" Direct Invite without channels. Compose one from the factories:

```ts
import type { ConcordCommunity } from "@applesauce/concord/client";
import { DirectInviteFactory } from "@applesauce/concord/factories";
import { buildInviteBundle, getInviteBundleExpiry, inviteBundleExpiryFromSeconds } from "@applesauce/concord/helpers";
import { unixNow } from "applesauce-core/helpers/time";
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
  expires_at: inviteBundleExpiryFromSeconds(unixNow() + 3 * 24 * 60 * 60), // the bundle field is Unix ms
});
const wrap = await DirectInviteFactory.create(bundle, recipient, community.signer, {
  expiration: getInviteBundleExpiry(bundle), // optional NIP-40 hint (Unix seconds) so relays may prune it
});
await pool.publish(recipientInboxRelays, wrap);
```

## Related

- [Concepts](./concepts): epochs, planes, Refounding.
- [Admin](./admin): permissions, channel rotation, Refounding.
- [Kinds reference](../reference/kinds): `33301`, `13303`, `3313`, `1059`.
- [Helpers reference](../reference/helpers), [Operations and factories](../reference/operations-factories),
  [Casts](../reference/casts).
